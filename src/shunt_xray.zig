//! B11 exports a private, offline Xray candidate. The compiled B06 plan is
//! the only source of device selection, tree order, slots and route targets.
//! No access to DBus, live caches, services, shell generators or the network.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const planner = @import("shunt_plan.zig");
const groups_mod = @import("shunt_groups.zig");
const profile = @import("shunt_profile.zig");
const fields = @import("shunt_fields.zig");
const routes = @import("shunt_plan_routes.zig");
const migration = @import("shunt_migration.zig");
const files = @import("shunt_migration_files.zig");
const token = @import("shunt_confirmation.zig");
const Text = ctx.Text;
const Value = ctx.Value;
const Allocator = ctx.Allocator;
const eq = ctx.eq;
const Plan = planner.Plan;
const Texts = []const Text;

fn json(a: Allocator, value: anytype, options: std.json.Stringify.Options) !Text {
    var buffer: [2048]u8 = undefined;
    var counter = std.Io.Writer.Discarding.init(&buffer);
    try std.json.Stringify.value(value, options, &counter.writer);
    if (counter.fullCount() > profile.max_input) return error.TooLarge;
    return std.json.Stringify.valueAlloc(a, value, options);
}

fn valueOf(a: Allocator, value: anytype) !Value {
    return std.json.parseFromSliceLeaky(Value, a, try json(a, value, .{}), .{});
}

fn list(a: Allocator, obj: Value, key: Text, domain: bool) !Texts {
    const values = obj.object.get(key) orelse return error.InvalidLists;
    if (values != .array or values.array.items.len > 65536) return error.InvalidLists;
    var unique: std.StringArrayHashMapUnmanaged(void) = .empty;
    for (values.array.items) |item| {
        if (item != .string or !fields.validListItem(item.string, domain)) return error.InvalidLists;
        const term = if (domain and std.mem.indexOfScalar(u8, item.string, ':') == null)
            try std.mem.concat(a, u8, &.{ "domain:", item.string })
        else
            item.string;
        try unique.put(a, term, {});
    }
    return unique.keys();
}

const Rule = struct {
    type: Text = "field",
    ruleTag: Text,
    inboundTag: Texts,
    outboundTag: ?Text = null,
    balancerTag: ?Text = null,
    network: ?Text = null,
    port: ?Text = null,
    domain: ?Texts = null,
    ip: ?Texts = null,
    protocol: ?Texts = null,
};

fn assignTarget(rule: *Rule, target_tag: Text) void {
    if (groups_mod.isBalancerTag(target_tag)) {
        rule.balancerTag = target_tag;
        rule.outboundTag = null;
    } else {
        rule.outboundTag = target_tag;
        rule.balancerTag = null;
    }
}

fn ruleTargetTag(rule: Rule) Text {
    return rule.balancerTag orelse rule.outboundTag orelse "";
}

const Origin = struct {
    ruleTag: Text,
    inboundTag: Texts,
    outboundTag: Text,
    cardId: Text,
    ruleId: Text,
    branch: Text,
};

const Builder = struct {
    a: Allocator,
    main: Text,
    rules: std.ArrayList(Rule) = .empty,
    index: std.ArrayList(Origin) = .empty,
    seen: std.StringHashMapUnmanaged(void) = .empty,

    fn add(self: *Builder, rule: Rule, card: Text, id: Text, branch: Text) !void {
        const tgt = ruleTargetTag(rule);
        if (rule.inboundTag.len == 0 or tgt.len == 0 or
            (rule.ip != null and rule.domain != null)) return error.InvalidRoute;
        if ((try self.seen.getOrPut(self.a, rule.ruleTag)).found_existing) return error.InvalidRoute;
        try self.rules.append(self.a, rule);
        try self.index.append(self.a, .{
            .ruleTag = rule.ruleTag,
            .inboundTag = rule.inboundTag,
            .outboundTag = tgt,
            .cardId = card,
            .ruleId = id,
            .branch = branch,
        });
    }

    fn render(self: *Builder, p: *const Plan, lists: Value) !void {
        if (lists != .object or lists.object.count() != 4) return error.InvalidLists;
        const white = try list(self.a, lists, "whiteDomains", true);
        const white_ip = try list(self.a, lists, "whiteCidrs", false);
        const black = try list(self.a, lists, "blackDomains", true);
        const black_ip = try list(self.a, lists, "blackCidrs", false);
        // ChinaDNS and local probes use the loopback SOCKS listener. A
        // blanket port-53 rule would also capture unrelated device traffic.
        var socks_rule = Rule{ .ruleTag = "fss_socks_in", .inboundTag = &.{"socks-in"} };
        assignTarget(&socks_rule, self.main);
        try self.add(socks_rule, "__system__", "socks-in", "socks");
        try self.add(.{ .ruleTag = "fss_api_in", .inboundTag = &.{"api-in"}, .outboundTag = "api" }, "__system__", "api-in", "api");
        const uses_xray = p.mainMode == 7 or p.resources.xrayCards > 0 or p.activeGroups > 0;
        if (!uses_xray) {
            // Pure kernel mode (no active mode-7 device cards or node groups).
            if (p.routing.trees.len != 0 or p.listeners.len > 1) return error.InvalidRoute;
            if (p.listeners.len != 0) {
                var main_rule = Rule{ .ruleTag = "fss_current_main", .inboundTag = &.{"redir-in"} };
                assignTarget(&main_rule, self.main);
                try self.add(main_rule, "__system__", "redir-in", "main");
            }
            return;
        }
        const trees = p.routing.trees;
        if (trees.len != p.listeners.len) return error.InvalidRoute;
        if (trees.len == 0) return;
        const tags = try self.a.alloc(Text, trees.len);
        for (trees, tags) |t, *tag| tag.* = t.inboundTag;
        try self.add(.{ .ruleTag = "fss_internal_204", .inboundTag = tags, .outboundTag = p.system.directTag, .domain = p.system.guardDomains }, "__system__", "system_204", "domain");
        if (white.len != 0) try self.add(.{ .ruleTag = "fss_internal_direct_site", .inboundTag = tags, .outboundTag = p.system.directTag, .domain = white }, "__system__", "whitelist", "domain");
        if (white_ip.len != 0) try self.add(.{ .ruleTag = "fss_internal_direct_cidr", .inboundTag = tags, .outboundTag = p.system.directTag, .ip = white_ip }, "__system__", "whitelist", "ip");

        for (trees) |t| {
            const scope = try self.a.alloc(Text, 1);
            scope[0] = t.inboundTag;
            for (t.entries) |e| {
                if (!eq(e.inboundTag, t.inboundTag) or !eq(e.cardId, t.cardId)) return error.InvalidRoute;
                var rule = Rule{
                    .ruleTag = e.ruleTag,
                    .inboundTag = scope,
                    .network = e.network,
                    .port = if (e.port.len == 0) null else e.port,
                };
                assignTarget(&rule, e.outboundTag);
                switch (e.kind) {
                    .blacklist => {
                        // This placeholder can expand into zero, one or two
                        // adjacent branches. An empty catch-all is never safe.
                        if (black.len != 0) {
                            rule.ruleTag = try routes.blacklistTag(self.a, e.ruleTag, true);
                            rule.domain = black;
                            try self.add(rule, e.cardId, e.ruleId, "domain");
                        }
                        if (black_ip.len != 0) {
                            rule.ruleTag = try routes.blacklistTag(self.a, e.ruleTag, false);
                            rule.domain = null;
                            rule.ip = black_ip;
                            try self.add(rule, e.cardId, e.ruleId, "ip");
                        }
                        continue;
                    },
                    .domain => rule.domain = e.domain,
                    .ip => rule.ip = e.ip,
                    .protocol => rule.protocol = e.protocol,
                    .any, .default, .implicit_direct, .pin_main => {},
                }
                try self.add(rule, e.cardId, e.ruleId, @tagName(e.kind));
            }
        }
    }
};

fn inbounds(a: Allocator, p: *const Plan) ![]const Value {
    const rows = try a.alloc(Value, p.listeners.len + 2);
    rows[0] = try valueOf(a, .{
        .tag = "socks-in",
        .listen = "127.0.0.1",
        .port = p.system.socksPort,
        .protocol = "socks",
        .settings = .{ .auth = "noauth", .udp = true, .ip = "127.0.0.1" },
    });
    rows[1] = try valueOf(a, .{
        .tag = "api-in",
        .listen = "127.0.0.1",
        .port = p.system.apiPort,
        .protocol = "dokodemo-door",
        .settings = .{ .address = "127.0.0.1" },
    });
    const uses_xray = p.mainMode == 7 or p.resources.xrayCards > 0 or p.activeGroups > 0;
    for (p.listeners, rows[2..]) |l, *row| {
        if (!uses_xray) {
            if (!l.tcp or !eq(l.inboundTag, "redir-in") or l.port != 3333 or !eq(l.protocol, "current-core")) return error.InvalidRoute;
        } else if (!l.tcp or !l.udp or !l.followRedirect or !l.routeOnly or !eq(l.protocol, "dokodemo-door")) return error.InvalidRoute;
        row.* = try valueOf(a, .{
            .tag = l.inboundTag,
            .port = l.port,
            .protocol = "dokodemo-door",
            .listen = if (l.ipv6) @as(Text, "::") else "0.0.0.0",
            .settings = .{ .network = if (l.udp) @as(Text, "tcp,udp") else "tcp", .followRedirect = true },
            .sniffing = .{ .enabled = true, .routeOnly = true, .destOverride = .{ "http", "tls", "quic" } },
        });
    }
    return rows;
}

// B12 supplies exactly one ready fragment per planned tag. Bind content,
// not just the tag. Never skip a missing fragment or invent a direct proxy.
fn outbounds(a: Allocator, p: *const Plan, raw: Value) ![]const Value {
    if (raw != .array or raw.array.items.len != p.outbounds.len) return error.InvalidOutbound;
    var by_tag: std.StringHashMapUnmanaged(Value) = .empty;
    for (raw.array.items) |item| {
        if (item != .object) return error.InvalidOutbound;
        const tag = try ctx.read(item, "tag", "");
        const proto = try ctx.read(item, "protocol", "");
        if (tag.len == 0 or proto.len == 0 or ctx.includes(&.{ "freedom", "direct", "blackhole", "block", "dns", "loopback" }, proto)) return error.InvalidOutbound;
        const slot = try by_tag.getOrPut(a, tag);
        if (slot.found_existing) return error.InvalidOutbound;
        slot.value_ptr.* = item;
    }
    const rows = try a.alloc(Value, p.outbounds.len + 2);
    for (p.outbounds, rows[0..p.outbounds.len]) |target, *row| {
        const fragment = by_tag.get(target.tag) orelse return error.InvalidOutbound;
        if (!eq(target.configDigest, try migration.canonicalDigest(a, fragment))) return error.OutboundMismatch;
        row.* = try migration.sortedCopy(a, fragment);
    }
    rows[p.outbounds.len] = try valueOf(a, .{ .tag = p.system.directTag, .protocol = "freedom", .settings = struct {}{} });
    rows[p.outbounds.len + 1] = try valueOf(a, .{ .tag = p.system.blockTag, .protocol = "blackhole", .settings = struct {}{} });
    // Xray registers the API handler itself under its reserved tag.
    return rows;
}

pub const Verified = struct { plan: Plan, plan_digest: Text, stamp: token.Stamp };

// Both consumers recompile the exact same graph and enforce the same risk gate.
pub fn verify(a: Allocator, snapshot: Value, expected: Value, writer: *std.Io.Writer) !?Verified {
    return verifyMode(a, snapshot, expected, writer, false);
}

pub fn verifyMode(a: Allocator, snapshot: Value, expected: Value, writer: *std.Io.Writer, cold: bool) !?Verified {
    const compiled = switch (try planner.build(a, snapshot)) {
        .failure => |issue| {
            try issue.write(writer);
            return null;
        },
        .compiled => |c| c,
    };
    const checked = try verifyCompiled(a, snapshot, &compiled, writer, cold) orelse return null;
    if (!eq(checked.plan_digest, try migration.canonicalDigest(a, expected))) return error.PlanMismatch;
    return checked;
}

// Only callers holding a freshly compiled in-process plan use this path.
// The independent file/CLI path above always authenticates the supplied plan.
pub fn verifyCompiled(a: Allocator, snapshot: Value, compiled: *const planner.Compiled, writer: *std.Io.Writer, cold: bool) !?Verified {
    const p = &compiled.plan;
    if (!p.ok or !p.routingCompiled) {
        try std.json.Stringify.value(.{ .ok = false, .status = "blocked", .errors = p.errors }, .{}, writer);
        try writer.writeByte('\n');
        return null;
    }
    const uses_xray = p.mainMode == 7 or p.resources.xrayCards > 0 or p.activeGroups > 0;
    const non_shunt_ok = cold and p.outbounds.len >= 1 and eq(p.outbounds[0].nodeId, p.mainId) and
        (p.outbounds.len == 1 or (p.outbounds.len == 2 and eq(p.outbounds[0].protocol, "chain") and eq(p.outbounds[1].nodeId, p.outbounds[0].relayId)));
    if (!uses_xray and !non_shunt_ok) return error.Inactive;
    // Release the canonical JSON scratch before rendering the three outputs.
    const plan_digest = blk: {
        var temp = std.heap.ArenaAllocator.init(std.heap.c_allocator);
        defer temp.deinit();
        const scratch = temp.allocator();
        break :blk try a.dupe(u8, try migration.canonicalDigest(scratch, try valueOf(scratch, p.*)));
    };
    const stamp = try token.stamp(a, snapshot, compiled);
    var log = ctx.Log{ .arena = a };
    const risks = try token.risks(a, compiled, snapshot, stamp, &log);
    if (log.errors.items.len > 0) {
        try std.json.Stringify.value(.{ .ok = false, .status = "blocked", .errors = log.errors.items, .risks = risks }, .{}, writer);
        try writer.writeByte('\n');
        return null;
    }
    return .{ .plan = p.*, .plan_digest = plan_digest, .stamp = stamp };
}

fn compileCandidate(a: Allocator, input: Value, dir: Text, writer: *std.Io.Writer, cold: bool) !bool {
    if (input != .object or input.object.count() != 3) return error.InvalidContext;
    const snapshot = try token.snapshot(a, try ctx.required(input, "snapshot"));
    const expected = try ctx.required(input, "plan");
    const lists = snapshot.object.get("xrayLists") orelse return error.InvalidLists;
    const artifacts = try ctx.required(input, "outbounds");
    const verified = try verifyMode(a, snapshot, expected, writer, cold) orelse return false;
    const product = try renderVerified(a, verified, lists, artifacts);
    try files.publishCandidate(dir, &product);
    try writer.writeAll(product[2].bytes);
    try writer.writeByte('\n');
    return true;
}

fn buildBalancerItem(a: Allocator, g: groups_mod.ResolvedGroup) !?Value {
    if (!g.active or g.selectors.len == 0 or eq(g.strategy, "manual")) return null;
    const single = g.selectors.len <= 1;
    const st_type: Text = if (single)
        "roundRobin"
    else if (eq(g.strategy, "failover"))
        "failover"
    else if (eq(g.strategy, "least_ping"))
        "leastPing"
    else if (eq(g.strategy, "least_load"))
        "leastLoad"
    else
        "roundRobin";
    return if (!single and eq(g.strategy, "least_load"))
        try valueOf(a, .{
            .tag = g.balancerTag,
            .selector = g.selectors,
            .strategy = .{
                .type = st_type,
                .settings = .{
                    .expected = @as(u32, 1),
                    .maxRTT = "3s",
                    .tolerance = @as(f64, 0.25),
                },
            },
            .fallbackTag = g.fallbackTag,
        })
    else
        try valueOf(a, .{
            .tag = g.balancerTag,
            .selector = g.selectors,
            .strategy = .{ .type = st_type },
            .fallbackTag = g.fallbackTag,
        });
}

fn buildBalancers(a: Allocator, p: *const Plan) !?[]const Value {
    if (p.activeGroups == 0) return null;
    var list_bal: std.ArrayList(Value) = .empty;
    for (p.nodeGroups) |g| {
        if (try buildBalancerItem(a, g)) |item| {
            try list_bal.append(a, item);
        }
    }
    if (list_bal.items.len == 0) return null;
    return list_bal.items;
}

fn buildBurstObservatory(a: Allocator, p: *const Plan) !?Value {
    if (!p.observatory.enabled or p.observatory.subjectSelector.len == 0) return null;
    const iv = try std.fmt.allocPrint(a, "{d}s", .{p.observatory.intervalSec});
    const to = try std.fmt.allocPrint(a, "{d}ms", .{p.observatory.timeoutMs});
    return try valueOf(a, .{
        .subjectSelector = p.observatory.subjectSelector,
        .pingConfig = .{
            .destination = p.observatory.destination,
            .interval = iv,
            .sampling = p.observatory.sampling,
            .timeout = to,
            .httpMethod = "HEAD",
        },
    });
}

pub fn renderVerified(a: Allocator, verified: Verified, lists: Value, artifacts: Value) ![3]files.Artifact {
    const p = &verified.plan;
    const plan_digest = verified.plan_digest;
    const stamp = verified.stamp;
    const main = if (p.mainOutboundTag.len > 0) p.mainOutboundTag else try std.mem.concat(a, u8, &.{ "proxy", p.mainId });
    var b = Builder{ .a = a, .main = main };
    try b.render(p, lists);
    const balancers = try buildBalancers(a, p);
    const burst_obs = try buildBurstObservatory(a, p);
    const services_with_obs = [_]Text{ "StatsService", "HandlerService", "RoutingService", "ObservatoryService" };
    const services_plain = [_]Text{ "StatsService", "HandlerService", "RoutingService" };
    const services: []const Text = if (burst_obs != null) &services_with_obs else &services_plain;
    const config = try json(a, .{
        .log = .{ .access = "none", .@"error" = "none", .loglevel = "warning" },
        .api = .{ .tag = "api", .services = services },
        .stats = struct {}{},
        .policy = .{ .system = .{ .statsOutboundUplink = true, .statsOutboundDownlink = true } },
        .burstObservatory = burst_obs,
        .inbounds = try inbounds(a, p),
        .outbounds = try outbounds(a, p, artifacts),
        .routing = .{ .domainStrategy = "AsIs", .balancers = balancers, .rules = b.rules.items },
    }, .{ .emit_null_optional_fields = false });
    const index = try json(a, b.index.items, .{});
    const receipt = try json(a, .{
        .ok = true,
        .status = "candidate",
        .offline = true,
        .applied = false,
        .planDigest = plan_digest,
        .candidateDigest = stamp.binding,
        .rulesetRev = p.rulesetRev,
        .listsDigest = p.xrayListsDigest,
        .configDigest = try migration.digest(a, config),
        .indexDigest = try migration.digest(a, index),
        .transparentListeners = p.listeners.len,
        .physicalRules = b.index.items.len,
        .logicalRules = p.routing.logicalRules,
        .proxyOutbounds = p.outbounds.len,
    }, .{});
    return .{
        .{ .name = "xray.json", .bytes = config },
        .{ .name = "rules.json", .bytes = index },
        .{ .name = "receipt.json", .bytes = receipt },
    };
}

pub fn run(a: Allocator, input: Value, dir: Text, writer: *std.Io.Writer, cold: bool) !bool {
    return compileCandidate(a, input, dir, writer, cold) catch |err| {
        const problem = switch (err) {
            error.Inactive => profile.Result.failure(.corrupted, "inactive_mode", if (cold) "冷启动试验仅支持主模式 7 或主模式 2 的单个原生 Xray 出口。" else "需在主模式 7 下生成高级分流候选。"),
            error.PlanMismatch => profile.Result.failure(.corrupted, "plan_mismatch", "计划与当前快照不一致，请重新规划。"),
            error.InvalidLists => profile.Result.failure(.corrupted, "invalid_lists", "请提供完整、有效的 Xray 用户域名和地址黑白名单。"),
            error.InvalidOutbound => profile.Result.failure(.corrupted, "invalid_outbound", "出站材料缺失、重复或协议不支持。"),
            error.OutboundMismatch => profile.Result.failure(.corrupted, "outbound_mismatch", "出站配置与计划中的内容摘要不符。"),
            error.InvalidRoute => profile.Result.failure(.corrupted, "invalid_route", "入站、规则范围或物理标签不一致。"),
            error.OutputConflict => profile.Result.failure(.corrupted, "output_conflict", "候选目录已存在且内容不同，保留原文件。"),
            error.UnsafeOutput => profile.Result.failure(.corrupted, "unsafe_output", "候选目录须位于 /tmp 下的私有工作区内。"),
            error.OutOfMemory, error.TooLarge => profile.Result.failure(.@"error", "too_large", "候选配置超出资源上限，未裁剪规则。"),
            else => profile.Result.failure(.@"error", "candidate_failed", "无法生成隔离候选，请核对输入和工作目录。"),
        };
        try problem.write(writer);
        return false;
    };
}

test "buildBalancerItem emits single-winner leastLoad without baselines and skips manual" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const selectors = [_]Text{ "=proxy1", "=proxy2", "=proxy3" };
    const members = [_]Text{ "1", "2", "3" };
    const tags = [_]Text{ "proxy1", "proxy2", "proxy3" };
    const base = groups_mod.ResolvedGroup{
        .id = "grp_mix",
        .name = "mix",
        .balancerTag = "bal_grp_mix",
        .strategy = "least_load",
        .sourceMode = "manual",
        .enabled = true,
        .active = true,
        .memberNodeIds = &members,
        .memberTags = &tags,
        .selectors = &selectors,
        .fallbackTag = "proxy1",
        .probeUrl = "http://www.gstatic.com/generate_204",
        .probeIntervalSec = 60,
        .probeTimeoutMs = 3000,
        .probeSampling = 3,
        .status = "ok",
    };

    const ll_val = (try buildBalancerItem(a, base)) orelse return error.TestUnexpectedResult;
    const strat = ll_val.object.get("strategy").?.object;
    try std.testing.expectEqualStrings("leastLoad", strat.get("type").?.string);
    const settings = strat.get("settings").?.object;
    try std.testing.expectEqual(@as(i64, 1), settings.get("expected").?.integer);
    try std.testing.expectEqualStrings("3s", settings.get("maxRTT").?.string);
    try std.testing.expect(settings.get("baselines") == null);

    var manual_g = base;
    manual_g.strategy = "manual";
    try std.testing.expect((try buildBalancerItem(a, manual_g)) == null);
}
