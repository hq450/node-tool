//! Compile one complete snapshot. This module has no device, filesystem,
//! process, DNS, network or clock dependency. Its outputs are projections.
const std = @import("std");
const profile = @import("shunt_profile.zig");
const resolver = @import("shunt_resolver.zig");
const migration = @import("shunt_migration.zig");
const ctx = @import("shunt_plan_context.zig");
const kernel = @import("shunt_plan_kernel.zig");
const fields = @import("shunt_fields.zig");
const outbound = @import("shunt_plan_outbounds.zig");
const groups_mod = @import("shunt_groups.zig");
const routes = @import("shunt_plan_routes.zig");
const conflicts = @import("shunt_plan_conflicts.zig");
const Allocator = ctx.Allocator;
const Text = ctx.Text;
const Value = ctx.Value;
const eq = ctx.eq;

const System = struct {
    // These are reserved dependencies, not additional device rules.
    guardDomains: []const Text = &ctx.direct_204,
    bypassAction: Text = "return",
    localServices: []const Text = &.{ "api", "socks", "dns", "probe" },
    beforeDeviceSelection: []const Text = &.{ "router_local", "system_probe", "ignlist" },
    beforeUserRouting: []const Text = &.{ "api", "socks", "dns", "system_204", "whitelist" },
    beforeUserRoutingDirect: []const Text = &.{ "system_204", "whitelist" },
    kernelOrder: []const Text = &.{ "system_exemptions", "lock_first_source", "gate", "destination", "inbound" },
    tcp: Text = "nat/PREROUTING/REDIRECT",
    udp: Text = "mangle/PREROUTING/TPROXY",
    quic: Text = "mangle/RETURN,filter/FORWARD/REJECT",
    mark: Text = "0x07",
    // Isolated bit 11 (0x0800 = 2048): avoids Broadcom BCM4916 lethal bit 4
    // (SKBMARK_SQ_MARK = 0x10), SKBMARK_Q [4:0], SKBMARK_TC_ID / LIMITER_MASK [10:5],
    // fancyss TPROXY (0x07), VPN Director [15:12], Tailscale [23:16],
    // SKBMARK_PORT [26:20], and Multi-WAN/LB [31:24].
    bypassMark: u32 = 0x0800,
    bypassMarkExpr: Text = "0x0800/0x0800",
    routeTable: u16 = 310,
    apiPort: u16 = 10085,
    socksPort: u16 = 23456,
    directTag: Text = "direct",
    blockTag: Text = "reject",
};

pub const Resources = struct {
    devices: usize,
    kernelCards: usize,
    xrayCards: usize,
    logicalRules: usize,
    physicalRules: usize,
    lowerBound: bool,
    routingEntries: usize,
    targets: usize,
    nodeGroups: usize = 0,
    activeGroups: usize = 0,
    sidecars: usize,
    sidecarProcesses: usize,
    ssr: usize,
    tuic: usize,
    anytls: usize,
    listeners: usize,
    listenerFds: usize,
    dnsGroups: usize,
    dnsGroupsAdded: usize,
    dnsGroupsLimit: ?u32,
    limits: ctx.Limits,

    fn check(r: Resources, log: *ctx.Log) !void {
        const lim = r.limits;
        try log.quota("maxDevices", r.devices, lim.maxDevices);
        try log.quota("maxKernelCards", r.kernelCards, lim.maxKernelCards);
        try log.quota("maxXrayCards", r.xrayCards, lim.maxXrayCards);
        try log.quota("maxRules", r.logicalRules, lim.maxRules);
        try log.quota("maxPhysicalRules", r.physicalRules, lim.maxPhysicalRules);
        try log.quota("maxTargets", r.targets, lim.maxTargets);
        try log.quota("maxGroups", r.nodeGroups, lim.maxGroups);
        try log.quota("maxSidecars", r.sidecars, lim.maxSidecars);
        try log.quota("maxSidecarProcesses", r.sidecarProcesses, lim.maxSidecarProcesses);
        try log.quota("maxTuic", r.tuic, lim.maxTuic);
        try log.quota("maxSsr", r.ssr, lim.maxSsr);
        try log.quota("maxAnytls", r.anytls, lim.maxAnytls);
        try log.quota("maxListenerFds", r.listenerFds, lim.maxListenerFds);
        try log.quota("dnsGroupsMax", r.dnsGroups, r.dnsGroupsLimit);
    }
};

pub const ResolvedLocalSocks = struct {
    enabled: bool = false,
    requestedPort: u16 = 10808,
    port: u16 = 0,
    scope: Text = "lan",
    mode: Text = "proxy",
    ipv6: bool = false,
    auth: bool = false,
};

pub const Plan = struct {
    ok: bool,
    status: enum { planned, blocked },
    planVersion: u8 = 1,
    schemaVersion: u8 = 2,
    offline: bool = true,
    profileRev: i64,
    profileDigest: Text,
    catalogRev: Text,
    rulesetRev: Text,
    mainMode: u8,
    mainId: Text,
    mainTargetKind: Text = "main",
    mainGroupId: Text = "",
    mainOutboundTag: Text = "",
    proxyIpv6: bool,
    routerProxy: bool = false,
    dnsHijack: u8 = 1,
    localSocks: ResolvedLocalSocks = .{},
    xrayListsDigest: Text = "",
    defaultAclMode: Value,
    system: System = .{},
    capabilities: ctx.Capabilities,
    devices: []const kernel.Device,
    ipv4: kernel.Family,
    ipv6: kernel.Family,
    slots: []const kernel.Slot,
    listeners: []const kernel.Listener,
    references: resolver.Report,
    outbounds: []const outbound.Outbound,
    sidecars: []const outbound.Sidecar,
    nodeGroups: []const groups_mod.ResolvedGroup = &.{},
    activeGroups: usize = 0,
    observatory: groups_mod.Observatory = .{},
    routingCompiled: bool,
    routing: routes.Result,
    dnsFilterAAAA: bool,
    conflicts: []const conflicts.Conflict,
    resources: Resources,
    errors: []const ctx.Diagnostic,
    warnings: []const ctx.Diagnostic,
};

fn checkRefs(report: resolver.Report, log: *ctx.Log) !void {
    for (report.references) |ref| {
        if (ref.status != .exact) {
            const item = ctx.Diagnostic{
                .code = @tagName(ref.status),
                .deviceId = ref.cardId,
                .ruleId = ref.ruleId,
                .nodeId = ref.nodeId,
                .message = if (ref.status == .rebound) "按唯一身份重绑，请核对出口。" else if (ref.active)
                    "活动引用不可用，不能改投主节点或直连。"
                else
                    "保留引用当前未使用，重新启用时必须复查。",
            };
            if (ref.active and !ref.status.valid()) try log.fail(item) else try log.warn(item);
        }
        if (ref.presetId.len != 0 and !eq(ref.presetStatus, "exact")) {
            const item = ctx.Diagnostic{ .code = "unresolved_preset", .deviceId = ref.cardId, .ruleId = ref.ruleId, .field = ref.presetId, .message = "规则集缺失、重名或内容不可用。" };
            if (ref.active) try log.fail(item) else try log.warn(item);
        }
    }
}

fn sanitizeListPreview(a: Allocator, s: Text) !Text {
    const max_bytes: usize = 64;
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    var truncated = false;
    while (i < s.len) {
        const ch = s[i];
        if (ch < 0x20 or ch == 0x7f) {
            if (out.items.len + 1 > max_bytes) {
                truncated = true;
                break;
            }
            try out.append(a, ' ');
            i += 1;
            continue;
        }
        const seq_len = std.unicode.utf8ByteSequenceLength(ch) catch 1;
        if (i + seq_len > s.len or !std.unicode.utf8ValidateSlice(s[i .. i + seq_len])) {
            if (out.items.len + 1 > max_bytes) {
                truncated = true;
                break;
            }
            try out.append(a, '?');
            i += 1;
            continue;
        }
        if (out.items.len + seq_len > max_bytes) {
            truncated = true;
            break;
        }
        try out.appendSlice(a, s[i .. i + seq_len]);
        i += seq_len;
    }
    if (truncated) try out.appendSlice(a, "...");
    return out.toOwnedSlice(a);
}

fn validateXrayLists(a: Allocator, raw: ?Value) !?profile.Result {
    const lists = raw orelse return null;
    if (lists != .object or lists.object.count() != 4) {
        return profile.Result.failure(.corrupted, "invalid_lists", "【黑白名单】结构不完整（需包含域名/IP 黑白名单 4 项）。");
    }
    const specs = [_]struct { key: Text, label: Text, domain: bool }{
        .{ .key = "whiteDomains", .label = "域名白名单", .domain = true },
        .{ .key = "whiteCidrs", .label = "IP/CIDR 白名单", .domain = false },
        .{ .key = "blackDomains", .label = "域名黑名单", .domain = true },
        .{ .key = "blackCidrs", .label = "IP/CIDR 黑名单", .domain = false },
    };
    for (specs) |spec| {
        const items = lists.object.get(spec.key) orelse {
            const path = try std.fmt.allocPrint(a, "xrayLists.{s}", .{spec.key});
            const msg = try std.fmt.allocPrint(a, "【黑白名单】缺少「{s}」字段。", .{spec.label});
            return .{ .status = .corrupted, .issue = .{ .path = path, .code = "invalid_lists", .message = msg } };
        };
        if (items != .array) {
            const path = try std.fmt.allocPrint(a, "xrayLists.{s}", .{spec.key});
            const msg = try std.fmt.allocPrint(a, "【黑白名单】「{s}」格式无效（必须为列表）。", .{spec.label});
            return .{ .status = .corrupted, .issue = .{ .path = path, .code = "invalid_lists", .message = msg } };
        }
        if (items.array.items.len > 65536) {
            const path = try std.fmt.allocPrint(a, "xrayLists.{s}", .{spec.key});
            const msg = try std.fmt.allocPrint(a, "【黑白名单】「{s}」条目数超过上限（65536）。", .{spec.label});
            return .{ .status = .corrupted, .issue = .{ .path = path, .code = "invalid_lists", .message = msg } };
        }
        for (items.array.items, 0..) |v, idx| {
            if (v != .string) {
                const path = try std.fmt.allocPrint(a, "xrayLists.{s}[{d}]", .{ spec.key, idx });
                const msg = try std.fmt.allocPrint(a, "【黑白名单】{s} 第 {d} 项类型无效（必须为文本）。", .{ spec.label, idx + 1 });
                return .{ .status = .corrupted, .issue = .{ .path = path, .code = "invalid_lists", .message = msg } };
            }
            if (!fields.validListItem(v.string, spec.domain)) {
                const path = try std.fmt.allocPrint(a, "xrayLists.{s}[{d}]", .{ spec.key, idx });
                const preview = try sanitizeListPreview(a, v.string);
                const msg = try std.fmt.allocPrint(a, "【黑白名单】{s} 第 {d} 项「{s}」格式无效。", .{ spec.label, idx + 1, preview });
                return .{ .status = .corrupted, .issue = .{ .path = path, .code = "invalid_lists", .message = msg } };
            }
        }
    }
    return null;
}

fn listsDigest(a: Allocator, raw: ?Value, list_failure: *?profile.Result) !Text {
    const lists = raw orelse return "";
    if (try validateXrayLists(a, lists)) |failure| {
        list_failure.* = failure;
        return error.InvalidLists;
    }
    return migration.canonicalDigest(a, lists);
}

fn isReservedLocalSocksPort(port: u16) bool {
    if (port < 1024) return true;
    if (port >= 3341 and port <= 3399) return true;
    return switch (port) {
        803, 1053, 3333, 3334, 3335, 10085, 23456 => true,
        else => false,
    };
}

fn isLocalSocksPortBusy(port: u16, input: Value, listeners: []const kernel.Listener) bool {
    if (isReservedLocalSocksPort(port)) return true;
    for (listeners) |l| if (l.port == port) return true;
    if (input.object.get("occupiedPorts")) |ports| {
        if (ports == .array) {
            for (ports.array.items) |item| {
                if (profile.number(item)) |n| {
                    if (n == port) return true;
                }
            }
        }
    }
    return false;
}

fn resolveLocalSocks(input: Value, caps: ctx.Capabilities, listeners: []const kernel.Listener, log: *ctx.Log) !ResolvedLocalSocks {
    const ls = caps.localSocks;
    if (!ls.enabled) {
        return .{
            .enabled = false,
            .requestedPort = ls.requestedPort,
            .port = 0,
            .scope = ls.scope,
            .mode = ls.mode,
            .ipv6 = false,
            .auth = ls.hasAuth(),
        };
    }
    if (ls.requestedPort < 1024) {
        try log.fail(.{
            .code = "local_socks_invalid_port",
            .field = "localSocks.port",
            .message = "本机 SOCKS5 端口必须在 1024–65535 之间。",
        });
    }
    if (eq(ls.scope, "wan") and !ls.hasAuth()) {
        try log.fail(.{
            .code = "local_socks_wan_auth_required",
            .field = "localSocks.auth",
            .message = "本机 SOCKS5 开放至 WAN 时必须同时设置账号和密码。",
        });
    } else if ((ls.user.len > 0) != (ls.pass.len > 0)) {
        try log.fail(.{
            .code = "local_socks_auth_incomplete",
            .field = "localSocks.auth",
            .message = "本机 SOCKS5 的账号和密码需要同时填写，或同时留空。",
        });
    }
    var cand: u16 = if (ls.port >= 1024) ls.port else if (ls.requestedPort >= 1024) ls.requestedPort else 10808;
    var found = false;
    const total_range: usize = 65535 - 1024 + 1;
    for (0..total_range) |_| {
        if (!isLocalSocksPortBusy(cand, input, listeners)) {
            found = true;
            break;
        }
        cand = if (cand == 65535) 1024 else cand + 1;
    }
    if (!found) {
        try log.fail(.{
            .code = "local_socks_port_exhausted",
            .field = "localSocks.port",
            .message = "未找到可用的本机 SOCKS5 监听端口。",
        });
        cand = 0;
    } else if (ls.requestedPort >= 1024 and cand != ls.requestedPort) {
        try log.warn(.{
            .code = "local_socks_port_shifted",
            .field = "localSocks.port",
            .used = cand,
            .message = "本机 SOCKS5 设定端口已被占用或属于系统保留端口，已自动顺延至可用端口。",
        });
    }
    return .{
        .enabled = true,
        .requestedPort = ls.requestedPort,
        .port = cand,
        .scope = ls.scope,
        .mode = ls.mode,
        .ipv6 = caps.ip6tables,
        .auth = ls.hasAuth(),
    };
}

fn compilePlan(a: Allocator, input: Value, doc: Value, list_failure: *?profile.Result) !Plan {
    const keys = [_]Text{
        "profiles",    "nodes",     "mainId",       "mainMode", "sourceNodes",   "presets", "customPresets", "rulesetRev",
        "catalogRev",  "proxyIpv6", "capabilities", "limits",   "occupiedPorts", "slots",   "xrayLists",
    };
    for (input.object.keys()) |key| {
        for (keys) |valid| {
            if (eq(valid, key)) break;
        } else return error.InvalidContext;
    }
    const mode = profile.number(try ctx.required(input, "mainMode")) orelse return error.InvalidContext;
    switch (mode) {
        1, 2, 3, 5, 6, 7 => {},
        else => return error.InvalidContext,
    }
    const main: u8 = @intCast(mode);
    const ipv6 = try ctx.required(input, "proxyIpv6");
    if (ipv6 != .bool) return error.InvalidContext;
    const caps = try ctx.Capabilities.parse(a, try ctx.required(input, "capabilities"));
    const router_proxy = caps.routerProxy and main != 6;
    const limits = try ctx.Limits.parse(input.object.get("limits"), caps);
    const reason = caps.v6Reason(ipv6.bool);
    const six = reason.len == 0;
    var log = ctx.Log{ .arena = a };
    if (ipv6.bool and !six) try log.warn(.{ .code = reason, .message = "请求了 IPv6，但运行条件不足。本次只规划 IPv4，并过滤代理 AAAA。" });
    if (ipv6.bool and caps.ip6tables and !caps.redirectV6 and !eq(reason, "redirect6_unavailable"))
        try log.warn(.{ .code = "redirect6_unavailable", .message = "IPv6 三表可读，但无法安装 TCP REDIRECT 端口规则。" });
    const supplied = input.object.get("limits");
    for ([_]Text{ "maxDevices", "maxKernelCards", "maxXrayCards", "maxRules", "maxTargets", "maxSidecars" }) |key| {
        if (supplied == null or !supplied.?.object.contains(key)) {
            try log.warn(.{ .code = "estimated_limits", .message = "未完整提供平台配额，未指定项使用开发基准值估算。" });
            break;
        }
    }
    const k = try kernel.project(a, input, doc, main, caps, reason, router_proxy, &log);
    const local_socks = try resolveLocalSocks(input, caps, k.listeners, &log);
    const directory = try resolver.Directory.init(a, input);
    const refs = try resolver.scanIndexed(a, input, k.effective, directory);
    try checkRefs(refs, &log);
    const grp = try groups_mod.resolveAll(a, input, k.effective, main, caps, limits, &directory, &log);
    const inventory = try outbound.collect(a, input, main, caps, &directory, refs, k, grp, &log);
    const overlaps = try conflicts.analyze(a, doc, main, caps.xtMacV4, six and caps.xtMacV6);
    for (overlaps) |c| try log.warn(.{
        .code = c.kind,
        .deviceId = c.deviceId,
        .message = "上方设备与本行的匹配范围可能重叠，详见逐族覆盖证据。",
    });
    const routing = if (refs.ok) try routes.compileWithGroups(a, k.effective, refs, grp, main, six, six and caps.xtMacV6, caps.xtMacV4, router_proxy) else routes.Result{};
    if (!refs.ok) try log.fail(.{ .code = "routing_unresolved", .message = "活动引用无效，未生成可误用的部分路由或 DNS 候选。" });
    const dns = routing.dns;
    if (dns.contributors.len > 1) try log.warn(.{
        .code = "shared_ondemand_pool",
        .message = "按需候选跨设备共享，同一 CDN 地址可能引入其他设备的流量或触发其 QUIC 拒绝。",
    });
    if (dns.unprojectable.len > 0) try log.warn(.{
        .code = "conditional_ondemand",
        .message = "部分条件只能在进入 Xray 后判定，不能单独保证引流。",
    });
    const china = eq(caps.dnsPlan, "chinadns-ng");
    // Invalid references block routing, but cannot make active rules or
    // their known costs disappear from the capacity check.
    const demand = if (refs.ok) routes.Demand{
        .logicalRules = routing.logicalRules,
        .physicalRules = routing.physicalRules,
        .additionalGroups = dns.additionalGroups,
    } else try routes.estimate(a, k.effective, refs);
    const added = if (china) demand.additionalGroups else 0;
    const resources = Resources{
        .devices = k.devices.len,
        .kernelCards = k.kernelCards,
        .xrayCards = k.xrayCards,
        .lowerBound = !refs.ok,
        .logicalRules = demand.logicalRules,
        .physicalRules = demand.physicalRules,
        .routingEntries = routing.totalEntries,
        .targets = inventory.outbounds.len,
        .nodeGroups = grp.groups.len,
        .activeGroups = grp.activeCount,
        .sidecars = inventory.sidecars.len,
        .sidecarProcesses = inventory.processes,
        .ssr = inventory.ssr,
        .tuic = inventory.tuic,
        .anytls = inventory.anytls,
        .listeners = k.listeners.len,
        .listenerFds = k.listenerFds,
        .dnsGroups = std.math.add(usize, caps.dnsGroupsUsed, added) catch return error.TooLarge,
        .dnsGroupsAdded = added,
        .dnsGroupsLimit = if (china) @min(caps.dnsGroupsMax, 20) else null,
        .limits = limits,
    };
    try resources.check(&log);
    return .{
        .ok = log.errors.items.len == 0,
        .status = if (log.errors.items.len == 0) .planned else .blocked,
        .profileRev = profile.number(doc.object.get("rev").?).?,
        .profileDigest = try migration.canonicalDigest(a, doc),
        .catalogRev = try ctx.read(input, "catalogRev", ""),
        .rulesetRev = refs.rulesetRev,
        .mainMode = main,
        .mainId = ctx.get(input, "mainId"),
        .mainTargetKind = grp.mainTargetKind,
        .mainGroupId = grp.mainGroupId,
        .mainOutboundTag = grp.mainOutboundTag,
        .proxyIpv6 = ipv6.bool,
        .routerProxy = router_proxy,
        .dnsHijack = caps.dnsHijack,
        .localSocks = local_socks,
        .xrayListsDigest = try listsDigest(a, input.object.get("xrayLists"), list_failure),
        .defaultAclMode = doc.object.get("default_acl_mode").?,
        .capabilities = caps,
        .devices = k.devices,
        .ipv4 = k.ipv4,
        .ipv6 = k.ipv6,
        .slots = k.slots,
        .listeners = k.listeners,
        .references = refs,
        .outbounds = inventory.outbounds,
        .sidecars = inventory.sidecars,
        .nodeGroups = grp.groups,
        .activeGroups = grp.activeCount,
        .observatory = grp.observatory,
        .routingCompiled = refs.ok,
        .routing = routing,
        .dnsFilterAAAA = !six,
        .conflicts = overlaps,
        .resources = resources,
        .errors = log.errors.items,
        .warnings = log.warnings.items,
    };
}

fn failed(output: *std.Io.Writer, err: anyerror) !bool {
    const failure = switch (err) {
        error.InvalidLists => profile.Result.failure(.corrupted, "invalid_lists", "Xray 用户名单缺项或格式错误。"),
        error.InvalidSlots => profile.Result.failure(.corrupted, "invalid_slots", "槽位或占用端口快照冲突、越界或格式错误。"),
        error.InvalidCatalog => profile.Result.failure(.corrupted, "invalid_catalog", "节点或预设目录不合法。"),
        error.OutOfMemory, error.TooLarge => profile.Result.failure(.@"error", "too_large", "计划超出离线资源保护上限，未截断输出。"),
        error.InvalidResolution => profile.Result.failure(.corrupted, "invalid_resolution", "有效设备与引用来源不一致。"),
        else => profile.Result.failure(.corrupted, "invalid_context", "缺少主模式、设备能力或平台配额等有效上下文。"),
    };
    try failure.write(output);
    return false;
}

pub const Compiled = struct { document: Value, plan: Plan, xray_lists: ?Value = null };
pub const Build = union(enum) { failure: profile.Result, compiled: Compiled };

/// Compile both CLI and preview inputs through the same B02/B06 boundary.
pub fn build(a: Allocator, input: Value) !Build {
    const checked = try profile.validateValue(a, try ctx.required(input, "profiles"));
    const doc = checked.profiles orelse return .{ .failure = checked };
    var list_failure: ?profile.Result = null;
    const compiled_plan = compilePlan(a, input, doc, &list_failure) catch |err| {
        if (err == error.InvalidLists) {
            if (list_failure) |failure| return .{ .failure = failure };
        }
        return err;
    };
    return .{ .compiled = .{ .document = doc, .plan = compiled_plan, .xray_lists = input.object.get("xrayLists") } };
}

pub fn run(a: Allocator, input: Value, output: *std.Io.Writer) !bool {
    const result = build(a, input) catch |err| return failed(output, err);
    const plan = switch (result) {
        .failure => |issue| {
            try issue.write(output);
            return false;
        },
        .compiled => |compiled| compiled.plan,
    };
    var buf: [2048]u8 = undefined;
    var counter = std.Io.Writer.Discarding.init(&buf);
    try std.json.Stringify.value(plan, .{}, &counter.writer);
    if (counter.fullCount() > profile.max_input) return failed(output, error.TooLarge);
    try std.json.Stringify.value(plan, .{}, output);
    try output.writeByte('\n');
    return plan.ok;
}

test "bypassMark avoids Broadcom BCM4916 SQ/Q/TC/PORT, Tailscale, VPN Director, Multi-WAN, and TPROXY bits" {
    const s = System{};
    const m = s.bypassMark;
    try std.testing.expect(m != 0);
    try std.testing.expectEqual(@as(u32, 0), m & 0x00000010);
    try std.testing.expectEqual(@as(u32, 0), m & 0x0000001F);
    try std.testing.expectEqual(@as(u32, 0), m & 0x000007E0);
    try std.testing.expectEqual(@as(u32, 0), m & 0x0000F000);
    try std.testing.expectEqual(@as(u32, 0), m & 0x00FF0000);
    try std.testing.expectEqual(@as(u32, 0), m & 0xFFF80000);
    try std.testing.expectEqualStrings("0x0800/0x0800", s.bypassMarkExpr);
}

test "capabilities.routerProxy parsed inside capabilities and snapshot stays clean" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const auth = @import("shunt_confirmation.zig");
    const raw =
        \\{"mainMode":2,"capabilities":{"arch":"hnd_v8","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"routerProxy":true,"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":8,"supportedSidecars":[],"unsupportedProtocols":[]}}
    ;
    const val = try std.json.parseFromSliceLeaky(Value, a, raw, .{});
    const norm = try auth.snapshot(a, val);
    try std.testing.expect(!norm.object.contains("routerProxy"));
    const caps = try ctx.Capabilities.parse(a, norm.object.get("capabilities").?);
    try std.testing.expect(caps.routerProxy);
    try std.testing.expectEqual(@as(u8, 1), caps.dnsHijack);
    try std.testing.expectEqual(@as(u16, 1053), caps.dnsHijackPort());
}

test "capabilities.dnsHijack parses 0/1/2 cleanly and rejects out-of-range values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tpl =
        \\{{"arch":"hnd_v8","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsHijack":{d},"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":8,"supportedSidecars":[],"unsupportedProtocols":[]}}
    ;
    for ([_]struct { m: u8, port: u16 }{ .{ .m = 0, .port = 0 }, .{ .m = 1, .port = 1053 }, .{ .m = 2, .port = 53 } }) |tc| {
        const raw = try std.fmt.allocPrint(a, tpl, .{tc.m});
        const val = try std.json.parseFromSliceLeaky(Value, a, raw, .{});
        const caps = try ctx.Capabilities.parse(a, val);
        try std.testing.expectEqual(tc.m, caps.dnsHijack);
        try std.testing.expectEqual(tc.port, caps.dnsHijackPort());
    }
    const bad = try std.fmt.allocPrint(a, tpl, .{@as(u8, 3)});
    const bad_val = try std.json.parseFromSliceLeaky(Value, a, bad, .{});
    try std.testing.expectError(error.InvalidContext, ctx.Capabilities.parse(a, bad_val));
}

test "validateXrayLists reports exact list name, index and offending token" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const ok_raw =
        \\{"whiteDomains":["example.com","full:api.example.com"],"whiteCidrs":["1.1.1.1","2001:db8::/32"],"blackDomains":["google.com"],"blackCidrs":["8.8.8.0/24"]}
    ;
    const ok_val = try std.json.parseFromSliceLeaky(Value, a, ok_raw, .{});
    try std.testing.expect((try validateXrayLists(a, ok_val)) == null);

    const bad_dom_raw =
        \\{"whiteDomains":["good.example.com","*.example.com*"],"whiteCidrs":[],"blackDomains":[],"blackCidrs":[]}
    ;
    const bad_dom_val = try std.json.parseFromSliceLeaky(Value, a, bad_dom_raw, .{});
    const dom_res = (try validateXrayLists(a, bad_dom_val)).?;
    try std.testing.expectEqual(profile.Status.corrupted, dom_res.status);
    try std.testing.expectEqualStrings("invalid_lists", dom_res.issue.?.code);
    try std.testing.expectEqualStrings("xrayLists.whiteDomains[1]", dom_res.issue.?.path);
    try std.testing.expect(std.mem.indexOf(u8, dom_res.issue.?.message, "域名白名单") != null);
    try std.testing.expect(std.mem.indexOf(u8, dom_res.issue.?.message, "第 2 项") != null);
    try std.testing.expect(std.mem.indexOf(u8, dom_res.issue.?.message, "*.example.com*") != null);

    const bad_ip_raw =
        \\{"whiteDomains":[],"whiteCidrs":[],"blackDomains":[],"blackCidrs":["0.0.0.0/0"]}
    ;
    const bad_ip_val = try std.json.parseFromSliceLeaky(Value, a, bad_ip_raw, .{});
    const ip_res = (try validateXrayLists(a, bad_ip_val)).?;
    try std.testing.expectEqualStrings("invalid_lists", ip_res.issue.?.code);
    try std.testing.expectEqualStrings("xrayLists.blackCidrs[0]", ip_res.issue.?.path);
    try std.testing.expect(std.mem.indexOf(u8, ip_res.issue.?.message, "IP/CIDR 黑名单") != null);
    try std.testing.expect(std.mem.indexOf(u8, ip_res.issue.?.message, "0.0.0.0/0") != null);
}

test "resolveLocalSocks validates WAN auth, shifts conflicted/reserved ports, and redacts pass in JSON" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Secret redaction in Capabilities.localSocks JSON serialization
    const raw_caps =
        \\{"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"ip6tables":true,"dnsPlan":"chinadns-ng","dnsGroupsUsed":2,"dnsGroupsMax":20,"supportedSidecars":[],"unsupportedProtocols":[],"localSocks":{"enabled":true,"requestedPort":10808,"port":10808,"scope":"wan","mode":"proxy","user":"alice","pass":"TopSecret!99"}}
    ;
    const caps_val = try std.json.parseFromSliceLeaky(Value, a, raw_caps, .{});
    const caps = try ctx.Capabilities.parse(a, caps_val);
    try std.testing.expectEqualStrings("TopSecret!99", caps.localSocks.pass);
    const dumped = try std.json.Stringify.valueAlloc(a, caps, .{});
    try std.testing.expect(std.mem.indexOf(u8, dumped, "TopSecret!99") == null);
    try std.testing.expect(std.mem.indexOf(u8, dumped, "\"passDigest\":\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, dumped, "\"auth\":true") != null);

    // 2. Occupied port shifts +1 with warning and preserves ipv6=caps.ip6tables even when ipv6Ready=false
    const inp_occ = try std.json.parseFromSliceLeaky(Value, a, "{\"occupiedPorts\":[10808,10809]}", .{});
    var log1 = ctx.Log{ .arena = a };
    const r1 = try resolveLocalSocks(inp_occ, caps, &.{}, &log1);
    try std.testing.expectEqual(@as(usize, 0), log1.errors.items.len);
    try std.testing.expectEqual(@as(u16, 10810), r1.port);
    try std.testing.expectEqual(@as(u16, 10808), r1.requestedPort);
    try std.testing.expect(r1.ipv6);
    try std.testing.expect(log1.warnings.items.len == 1 and eq(log1.warnings.items[0].code, "local_socks_port_shifted"));

    // 3. WAN scope without credentials fails clearly
    var caps_wan_noauth = caps;
    caps_wan_noauth.localSocks.user = "";
    caps_wan_noauth.localSocks.pass = "";
    var log2 = ctx.Log{ .arena = a };
    _ = try resolveLocalSocks(inp_occ, caps_wan_noauth, &.{}, &log2);
    try std.testing.expect(log2.errors.items.len == 1 and eq(log2.errors.items[0].code, "local_socks_wan_auth_required"));

    // 4. Reserved port (23456) auto-shifts to 23457
    var caps_res = caps;
    caps_res.localSocks.scope = "lan";
    caps_res.localSocks.user = "";
    caps_res.localSocks.pass = "";
    caps_res.localSocks.requestedPort = 23456;
    caps_res.localSocks.port = 23456;
    var log3 = ctx.Log{ .arena = a };
    const r3 = try resolveLocalSocks(try std.json.parseFromSliceLeaky(Value, a, "{}", .{}), caps_res, &.{}, &log3);
    try std.testing.expectEqual(@as(usize, 0), log3.errors.items.len);
    try std.testing.expectEqual(@as(u16, 23457), r3.port);
}

test {
    _ = conflicts;
    _ = routes;
    _ = kernel;
    _ = outbound;
    _ = groups_mod;
    _ = ctx;
    _ = @import("shunt_dual.zig");
}
