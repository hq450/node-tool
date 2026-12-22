//! Offline migration only. Read the complete source before preparing any
//! artifacts. A successful export is not a confirmation of policy equivalence.
const std = @import("std");
const profile = @import("shunt_profile.zig");
const acl = @import("shunt_legacy_acl.zig");
const demo = @import("shunt_migrate_demo.zig");
const rules = @import("shunt_migrate_rules.zig");
const resolver = @import("shunt_resolver.zig");
const files = @import("shunt_migration_files.zig");
const Text = []const u8;
const Value = std.json.Value;
const Allocator = std.mem.Allocator;

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

fn contains(keys: []const Text, key: Text) bool {
    for (keys) |k| if (eq(k, key)) return true;
    return false;
}

fn read(obj: Value, key: Text) !Text {
    const value = obj.object.get(key) orelse return "";
    if (value != .string or !profile.singleLine(value.string)) return error.InvalidSnapshot;
    return value.string;
}

fn json(a: Allocator, value: anytype) !Text {
    return std.json.Stringify.valueAlloc(a, value, .{});
}

pub fn digest(a: Allocator, data: Text) !Text {
    var hash: [32]u8 = undefined;
    @import("shunt_sha256.zig").Sha256.hash(data, &hash);
    return std.fmt.allocPrint(a, "sha256:{s}", .{std.fmt.bytesToHex(hash, .lower)});
}

fn project(a: Allocator, obj: Value, keys: []const Text) !Value {
    var copy = std.json.ObjectMap.init(a);
    for (keys) |k| if (obj.object.get(k)) |v| try copy.put(k, v);
    return .{ .object = copy };
}

// Snapshot object order is not a binding. Array order matters, notably for
// rules and for the presentation order of ambiguous node candidates.
pub fn sortedCopy(a: Allocator, value: Value) Allocator.Error!Value {
    const Less = struct {
        keys: []const Text,
        pub fn lessThan(self: @This(), x: usize, y: usize) bool {
            return std.mem.lessThan(u8, self.keys[x], self.keys[y]);
        }
    };
    switch (value) {
        .object => |o| {
            var copy = try o.cloneWithAllocator(a);
            for (copy.values()) |*child| child.* = try sortedCopy(a, child.*);
            copy.sort(Less{ .keys = copy.keys() });
            return .{ .object = copy };
        },
        .array => |arr| {
            var items = try std.json.Array.initCapacity(a, arr.items.len);
            for (arr.items) |child| items.appendAssumeCapacity(try sortedCopy(a, child));
            return .{ .array = items };
        },
        else => return value,
    }
}

fn recordSource(plan: *Plan, input: Value, db: Value) !void {
    const a = plan.arena;
    plan.db_digest = try digest(a, try json(a, try sortedCopy(a, db)));
    // An ID-only rule can bind differently after a change in sourceNodes
    // even when every DBus byte is identical. Bind the evidence separately.
    const ctx = try project(a, input, &.{
        "sourceNodes", "nodes",        "mainId",      "presets",     "rulesetRev",
        "neighbors",   "runtime_mode", "udp_capable", "ipv6_active",
    });
    plan.context_digest = try digest(a, try json(a, try sortedCopy(a, ctx)));
}

pub const Issue = struct {
    code: Text,
    message: Text,
    blocking: bool = true,
    index: Text = "",
    rule_id: Text = "",
    key: Text = "",
    old_id: Text = "",
    new_id: Text = "",
};

const Plan = struct {
    arena: Allocator,
    source: Text,
    source_digest: Text,
    db_digest: ?Text = null,
    context_digest: ?Text = null,
    saved: ?Value = null,
    applied: ?Value = null,
    custom: ?Value = null,
    resolved: ?resolver.Report = null,
    existing: bool = false,
    issues: std.ArrayList(Issue) = .empty,

    fn note(self: *Plan, issue: Issue) !void {
        try self.issues.append(self.arena, issue);
    }

    fn receipt(self: Plan) !Text {
        var blocking = false;
        for (self.issues.items) |item| blocking = blocking or item.blocking;
        const status: Text = if (self.existing) "existing" else if (blocking) "review" else "candidate";
        return json(self.arena, .{
            .ok = true,
            .status = status,
            .source = self.source,
            .sourceDigest = self.source_digest,
            .legacySourceDigest = self.db_digest,
            .contextDigest = self.context_digest,
            .migrationVerified = false,
            .issues = self.issues.items,
        });
    }

    fn exportTo(self: Plan, path: Text, raw: Text) !Text {
        const report = try self.receipt();
        if (self.existing) return report;
        var list = std.ArrayList(files.Artifact).empty;
        try list.append(self.arena, .{ .name = "source.json", .bytes = raw });
        try list.append(self.arena, .{ .name = "profiles.json", .bytes = try json(self.arena, self.saved.?) });
        if (self.applied) |v| try list.append(self.arena, .{ .name = "applied_profiles.json", .bytes = try json(self.arena, v) });
        if (self.custom) |v| try list.append(self.arena, .{ .name = "custom_presets.json", .bytes = try json(self.arena, v) });
        if (self.resolved) |v| try list.append(self.arena, .{ .name = "resolved.json", .bytes = try json(self.arena, v) });
        try list.append(self.arena, .{ .name = "report.json", .bytes = report });
        try files.publish(path, list.items);
        return report;
    }
};

fn version(doc: Value) !i64 {
    if (doc != .object) return error.InvalidSnapshot;
    const n = profile.number(doc.object.get("version") orelse return error.InvalidSnapshot) orelse return error.InvalidSnapshot;
    if (n > 2) return error.FutureSchema;
    if (n == 0) return error.InvalidSnapshot;
    return n;
}

fn existing(a: Allocator, raw: Value) !void {
    // Validate a separate parse so the copy of a v2 snapshot remains intact.
    if (try version(raw) != 2) return error.TargetConflict;
    const result = try profile.validate(a, try json(a, raw));
    if (result.status != .ok) return error.TargetConflict;
}

fn demoVersion(a: Allocator, input: Value, rev: ?i64) !Value {
    if (try version(input) == 2) {
        try existing(a, input);
        return input;
    }
    var doc = try demo.convert(a, input);
    if (rev) |n| try doc.object.put("rev", .{ .integer = n });
    return doc;
}

fn revision(doc: Value, key: Text) !?i64 {
    const value = doc.object.get(key) orelse return null;
    return profile.number(value) orelse error.RevisionConflict;
}

fn content(a: Allocator, doc: Value) !Text {
    var copy = try project(a, doc, doc.object.keys());
    _ = copy.object.orderedRemove("rev");
    _ = copy.object.orderedRemove("updated_at");
    return json(a, copy);
}

fn migrateDemo(plan: *Plan, input: Value) !void {
    const a = plan.arena;
    const allowed = [_]Text{ "source", "profiles", "appliedProfiles", "savedRev", "appliedRev", "runtimeState", "existingProfiles" };
    for (input.object.keys()) |key| if (!contains(&allowed, key)) return error.InvalidSnapshot;
    const saved = input.object.get("profiles") orelse return error.InvalidSnapshot;
    const applied = input.object.get("appliedProfiles");
    const sv = try version(saved);
    const av = if (applied) |prior| try version(prior) else sv;
    const sr = try revision(input, "savedRev");
    const ar = try revision(input, "appliedRev");
    const state = try read(input, "runtimeState");
    const saved_rev = try revision(saved, "rev");
    const applied_rev = if (applied) |prior| try revision(prior, "rev") else null;
    if (sr != null or ar != null or input.object.contains("runtimeState")) {
        if (sr == null or ar == null or !contains(&.{ "applied", "draft_pending", "rolled_back", "rollback_failed" }, state))
            return error.RevisionConflict;
        if ((saved_rev != null and saved_rev != sr) or (applied_rev != null and applied_rev != ar) or
            (sr != ar and (applied == null or eq(state, "applied")))) return error.RevisionConflict;
    }
    const current = sr orelse saved_rev orelse 1;
    const running = ar orelse applied_rev orelse current;
    if (current < running) return error.RevisionConflict;
    if (applied) |prior| {
        if (current == running and !eq(try content(a, saved), try content(a, prior))) return error.RevisionConflict;
        plan.applied = try demoVersion(a, prior, running);
    }
    plan.saved = try demoVersion(a, saved, current);
    if (sv == 2 and av == 2) {
        plan.existing = true;
        return;
    }
    if (sv != av) try plan.note(.{
        .code = "mixed_versions",
        .blocking = false,
        .message = "保存版与运行版独立处理，保留已有的 v2 内容。",
    });
    if (sv == 1) try demoNotes(plan, saved, plan.saved.?, "profiles");
    if (av == 1 and applied != null) try demoNotes(plan, applied.?, plan.applied.?, "appliedProfiles");
}

fn demoNotes(plan: *Plan, original: Value, converted: Value, which: Text) !void {
    const fallback = original.object.get("default_acl_mode").?;
    if ((profile.number(fallback) == 0 or (fallback == .string and eq(fallback.string, "0"))) and
        converted.object.get("default_acl_mode").? == .string)
        try plan.note(.{
            .code = "demo_default_follow",
            .key = which,
            .blocking = false,
            .message = "旧普通设备没有启用项，默认 0 原本跟随主模式，候选保留跟随。",
        });
    for (original.object.get("kernel_cards").?.array.items) |card| {
        if (profile.number(card.object.get("mode").?) == 7) try plan.note(.{
            .code = "demo_kernel_seven",
            .index = card.object.get("id").?.string,
            .key = which,
            .blocking = false,
            .message = "旧演示的普通模式 7 对应大陆白名单，候选使用普通模式 2，保留出口策略。",
        });
    }
}

const Gate = struct {
    ports: Text,
    custom_ports: Text,
    udp: bool,
    quic_block: bool,
    ingress_mode: Text,
    legacy_udp_port_coupling: bool = true,
};

fn field(a: Allocator, db: Value, name: Text, idx: Text) !Text {
    return read(db, try std.fmt.allocPrint(a, "ss_acl_{s}_{s}", .{ name, idx }));
}

fn gate(a: Allocator, row: acl.Row, db: Value, ingress: u8) !Gate {
    var ports = row.ports;
    var udp = row.udp;
    var quic = row.quic;
    if (row.mode == 0) {
        // Direct bypasses the gate. Preserve dormant selections for later
        // editing instead of replacing them with the forced "all" gate.
        const fallback = row.index.len == 0;
        const raw = if (fallback) blk: {
            const modern = try read(db, "ss_acl_default_ports");
            break :blk if (modern.len != 0) modern else try read(db, "ss_acl_default_port");
        } else try field(a, db, "port", row.index);
        if (raw.len != 0) ports = try acl.portsFor(2, raw);
        const u = if (fallback) try read(db, "ss_acl_default_udp") else try field(a, db, "udp", row.index);
        const q = if (fallback) try read(db, "ss_acl_default_quic") else try field(a, db, "quic", row.index);
        if (u.len != 0) udp = eq(u, "1");
        if (q.len != 0) quic = eq(q, "1");
    }
    const preset: Text = if (eq(ports, "all") or eq(ports, "443")) ports else if (eq(ports, "80,443")) "web" else if (eq(ports, "22,80,443,8080,8443")) "common" else "custom";
    return .{
        .ports = preset,
        .custom_ports = if (eq(preset, "custom")) try std.mem.replaceOwned(u8, a, ports, ":", "-") else "",
        .udp = udp,
        .quic_block = quic,
        .ingress_mode = if (ingress == 5) "all" else "chnroute",
    };
}

const Member = struct {
    id: Text,
    label: Text = "",
    enabled: bool = true,
    match_mode: Text,
    ip: Text,
    mac: Text,
    mac_hint: Text,
    ipv6_mode: Text,
};

const Device = struct {
    id: Text,
    name: Text,
    enabled: bool = true,
    members: []const Member,
    mode: u8,
    outbound_policy: Text,
    gate: Gate,
    port_slot: ?u16 = null,
    rules: []const Value = &.{},
    default_target: struct { kind: Text = "main" } = .{},
    outbound_order: []const Text = &.{},
    global_ack: bool = false,
    global_ack_digest: Text = "",
};

fn describeRisk(reason: Text) Text {
    const pairs = [_][2]Text{
        .{ "port_fallthrough", "旧版端口未命中时可继续匹配后续设备或默认行。新版锁定首设备，TCP、联动 UDP 及未拦截的 UDP 443 可能改走直连。" },
        .{ "black_before_white", "目的地址同时在黑白名单时，旧版黑名单优先，新版白名单优先，代理或拒绝可能变为直连。" },
        .{ "home_gfw_order", "回国模式下黑名单与 GFWList 重叠时，新版会优先直连。" },
        .{ "home_tcp_tail", "回国模式旧 TCP 链尾放行，新版会进入代理。旧 UDP 链尾已经转发或拒绝。" },
        .{ "default_zero_ignored", "旧版没有完整 ACL 时忽略默认直连，候选按实际行为跟随主模式。" },
        .{ "legacy_format_overwrite", "默认跟随缺格式标记，请核对安装或恢复前的端口和 UDP 原值。" },
        .{ "dynamic_mac", "旧匹配方式依赖邻居信息，换机或重拨后可能变化，请核对来源范围。" },
        .{ "no_source", "旧行没有可用来源，却仍影响默认策略，不能丢弃或推测设备。" },
        .{ "incomplete", "旧行字段不完整，未参与旧规则。只保留在原始快照中，请核对。" },
        .{ "unknown_match", "旧版未识别匹配方式，候选按旧自动选择结果生成。" },
        .{ "incompatible_mac", "旧 MAC 不符合 v2 单播要求，需先确认正确的 MAC。" },
        .{ "incompatible_ip", "旧 IP 或网段无法用 v2 表达，不能擅自改变范围。" },
        .{ "cidr_mac_cleanup", "MAC 规则带有网段，旧版清理后再读取可能改变默认策略。" },
        .{ "cold_start_mode_change", "节点不支持 UDP，完整启动与 NAT 重挂的游戏主模式可能不同。" },
        .{ "observed_mode_change", "存储主模式与运行主模式不同，按运行快照生成，请确认。" },
        .{ "mode_seven_fallback", "旧设备模式 7 仅动作链回退主模式，端口与 UDP 保持旧值，需核对将来主模式切换。" },
        .{ "ipv6_state_unknown", "未提供运行时 IPv6 状态，不能仅从开关推定实际挂链。" },
        .{ "ipv6_state_changed", "IPv6 开关与实际挂链状态不同，请核对暂缓和回退情况。" },
        .{ "unrecognized_default", "旧默认模式未识别，原脚本将其作为跟随主模式处理。" },
    };
    for (pairs) |pair| if (eq(pair[0], reason)) return pair[1];
    return "旧版 ACL 存在未核实差异，请确认。";
}

fn devicesFor(plan: *Plan, db: Value, prior: acl.Report) ![]const Device {
    var invalid = false;
    for (prior.review) |risk| {
        const code = @tagName(risk.reason);
        if (risk.reason == .no_source or risk.reason == .incompatible_ip or risk.reason == .incompatible_mac) invalid = true;
        try plan.note(.{ .index = risk.index, .code = code, .message = describeRisk(code), .blocking = risk.reason != .default_zero_ignored });
    }
    if (invalid) return error.UnrepresentableSource;
    const a = plan.arena;
    const devices = try a.alloc(Device, prior.rows.len);
    for (prior.rows, devices) |row, *device| {
        const mode = if (row.action_mode == 7) prior.shunt_ingress else row.action_mode;
        if (row.action_mode == 7) try plan.note(.{
            .code = "shared_shunt_ingress",
            .index = row.index,
            .blocking = false,
            .message = if (mode == 5) "旧 SHU 全量引流转为普通模式 5，继续使用共享树。" else "旧 SHU 大陆白名单引流转为普通模式 2，继续使用共享树。",
        });
        const dev_name = try field(a, db, "name", row.index);
        const members = try a.alloc(Member, 1);
        members[0] = .{
            .id = try std.mem.concat(a, u8, &.{ "m_", row.index }),
            .label = dev_name,
            .enabled = true,
            .match_mode = @tagName(row.match),
            .ip = row.ip,
            .mac = row.mac,
            .mac_hint = row.mac_hint,
            .ipv6_mode = if (row.source6 == null) "skip" else "mac",
        };
        device.* = .{
            .id = try std.mem.concat(a, u8, &.{ "acl_", row.index }),
            .name = dev_name,
            .members = members,
            .mode = mode,
            .outbound_policy = if (prior.main_mode == 7 and mode != 0) "follow_shunt" else "pin_main",
            .gate = try gate(a, row, db, prior.shunt_ingress),
        };
    }
    return devices;
}

fn knownKey(k: Text) bool {
    if (contains(&.{
        "ss_basic_mode",                        "ss_basic_type",        "ss_basic_ss_obfs",              "ss_basic_block_quic",
        "ss_basic_udpall",                      "ss_basic_proxy_ipv6",  "ss_basic_shunt_ingress_mode",   "ss_basic_shunt_default_node",
        "ss_basic_shunt_default_node_identity", "ss_basic_shunt_rules", "ss_basic_shunt_custom_presets", "ss_basic_shunt_rule_ts",
        "ss_basic_shunt_rule_backend",          "ss_acl_default_mode",  "ss_acl_default_mode_format",    "ss_acl_default_port",
        "ss_acl_default_ports",                 "ss_acl_default_udp",   "ss_acl_default_quic",
    }, k)) return true;
    if (!std.mem.startsWith(u8, k, "ss_acl_")) return false;
    const sep = std.mem.lastIndexOfScalar(u8, k, '_') orelse return false;
    if (sep <= 7 or sep + 1 == k.len or !contains(&.{ "ip", "mac", "match", "name", "mode", "port", "udp", "quic" }, k[7..sep])) return false;
    for (k[sep + 1 ..]) |c| if (!std.ascii.isDigit(c)) return false;
    return true;
}

fn array(a: Allocator) Value {
    return .{ .array = std.json.Array.init(a) };
}

fn resolveCatalog(a: Allocator, ctx: Value) !resolver.Report {
    return switch (try resolver.resolve(a, ctx)) {
        .report => |report| report,
        .validation => error.InvalidCandidate,
    };
}

// In ordinary modes a standalone Naive node is legitimate. It still must
// be present, and its UDP capability must agree with the captured old gate.
fn checkMain(plan: *Plan, ctx: Value, prior: acl.Report, db: Value, status: Text) !void {
    const id = try read(ctx, "mainId");
    var current: ?Value = null;
    for (ctx.object.get("nodes").?.array.items) |node| {
        if (eq(try read(node, "id"), id)) {
            current = node;
            break;
        }
    }
    if (current == null or (prior.main_mode == 7 and !eq(status, "exact"))) {
        return plan.note(.{ .code = "main_unavailable", .message = "主节点不可用，无法确认系统出口，不替换为首个可用节点。" });
    }
    const node = current.?;
    const typ = profile.number(node.object.get("type").?).?;
    const live = try std.fmt.allocPrint(plan.arena, "{d}", .{typ});
    const stored = try read(db, "ss_basic_type");
    if (!contains(&.{ "0", "1", "3", "4", "5", "6", "7", "8", "9", "10" }, live) or (try read(node, "cfgErr")).len > 0)
        try plan.note(.{ .code = "main_unavailable", .message = "主节点类型未知或配置异常，请确认实际运行节点。" });
    const obfs = if (node.object.contains("ss_obfs")) try read(node, "ss_obfs") else try read(db, "ss_basic_ss_obfs");
    const supports_udp = typ != 6 and !(typ == 0 and eq(obfs, "tls"));
    if ((stored.len > 0 and !eq(live, stored)) or supports_udp != prior.udp_capable)
        try plan.note(.{ .code = "main_capability_changed", .message = "当前主节点协议或 UDP 能力与旧快照不符，端口和 QUIC 策略仍按旧值生成，请核实。" });
}

fn checkReferences(plan: *Plan, input: Value, prior: acl.Report) !void {
    const a = plan.arena;
    var ctx = try project(a, input, &.{ "nodes", "mainId", "presets", "rulesetRev" });
    if (ctx.object.count() != 4) try plan.note(.{
        .code = "partial_catalog",
        .message = "节点、主节点或预设目录及其修订未完整提供，候选仅供查看。",
    });
    if (!ctx.object.contains("nodes")) try ctx.object.put("nodes", array(a));
    if (!ctx.object.contains("mainId")) try ctx.object.put("mainId", .{ .string = "" });
    if (!ctx.object.contains("presets")) try ctx.object.put("presets", array(a));
    if (!ctx.object.contains("rulesetRev")) try ctx.object.put("rulesetRev", .{ .string = "unverified" });
    try ctx.object.put("mainMode", .{ .integer = prior.main_mode });
    try ctx.object.put("customPresets", plan.custom.?);
    try ctx.object.put("profiles", plan.saved.?);
    const before = try resolveCatalog(a, ctx);
    try checkMain(plan, ctx, prior, input.object.get("dbus").?, before.mainStatus);
    var preset_ids: std.StringHashMapUnmanaged(void) = .empty;
    for (ctx.object.get("presets").?.array.items) |p| try preset_ids.put(a, p.object.get("id").?.string, {});
    for (plan.custom.?.array.items) |p| {
        const id = p.object.get("id").?.string;
        if (preset_ids.contains(id)) try plan.note(.{
            .code = "preset_collision",
            .key = id,
            .message = "内置和定制规则集 ID 冲突，请先消除歧义。",
        });
    }

    // DBus has exactly one shared tree. Pair by rule ID, never by a guessed
    // device offset, and revalidate the resulting bindings after a move.
    const tree = plan.saved.?.object.getPtr("remaining_xray").?;
    var targets: std.StringHashMapUnmanaged(*Value) = .empty;
    for (tree.object.get("rules").?.array.items) |*r| {
        try targets.put(a, r.object.get("id").?.string, r.object.getPtr("target").?);
    }
    try targets.put(a, "__default__", tree.object.getPtr("default_target").?);
    var changed = false;
    for (before.references) |ref| {
        if (!eq(ref.cardId, "remaining_xray")) continue;
        if (ref.presetId.len != 0 and !eq(ref.presetStatus, "exact")) try plan.note(.{
            .code = "unresolved_preset",
            .key = ref.presetId,
            .rule_id = ref.ruleId,
            .blocking = ref.active,
            .message = "规则集缺失、冲突或内容不可用。保留原引用，启用前必须重新核对。",
        });
        switch (ref.status) {
            .exact => {},
            .rebound => {
                const target = targets.get(ref.ruleId).?;
                const old = try read(target.*, "node_id");
                try target.object.put("node_id", .{ .string = ref.nodeId });
                try plan.note(.{
                    .code = "node_rebound",
                    .rule_id = ref.ruleId,
                    .old_id = old,
                    .new_id = ref.nodeId,
                    .message = "按唯一身份更新固定节点编号。旧版可能使用已复用的编号，请确认实际出口。",
                });
                changed = true;
            },
            else => try plan.note(.{
                .code = @tagName(ref.status),
                .rule_id = ref.ruleId,
                .blocking = ref.active,
                .message = "出站身份不唯一、缺失或不受支持。保留原选择，启用前必须重新选择。",
            }),
        }
    }
    plan.resolved = if (changed) try resolveCatalog(a, ctx) else before;
}

fn migrateDbus(plan: *Plan, input: Value) !void {
    const a = plan.arena;
    const keys = [_]Text{ "dbus", "udp_capable", "neighbors", "runtime_mode", "ipv6_active" };
    for (input.object.keys()) |k| if (!contains(&keys, k) and
        !contains(&.{ "source", "sourceNodes", "nodes", "mainId", "presets", "rulesetRev", "existingProfiles" }, k))
        return error.InvalidSnapshot;
    const legacy = try acl.inspect(a, try project(a, input, &keys));
    const db = input.object.get("dbus").?;
    try recordSource(plan, input, db);
    for (db.object.keys()) |k| if (!knownKey(k)) try plan.note(.{
        .code = "unknown_legacy_key",
        .key = k,
        .message = "未识别旧键，原文已保留，请确认用途。",
    });
    const devices = try devicesFor(plan, db, legacy);
    var location: Text = "";
    const shared = rules.convertAt(a, db, input.object.get("sourceNodes") orelse array(a), &location) catch |err| {
        try plan.note(.{ .code = @errorName(err), .key = location, .message = message(err) });
        return err;
    };
    for (shared.notes) |n| try plan.note(.{
        .code = n.code,
        .rule_id = n.rule_id,
        .message = n.message,
        .blocking = n.blocking,
    });
    const doc = try json(a, .{
        .version = 2,
        .rev = 1,
        .updated_at = 0,
        .migration_meta = .{ .legacy_source_digest = plan.db_digest.? },
        .blacklist_policy = "legacy_before_user_rules",
        .devices = devices,
        .default_acl_mode = if (legacy.default.mode == 0) Value{ .integer = 0 } else Value{ .string = "follow" },
        .default_gate = try gate(a, legacy.default, db, legacy.shunt_ingress),
        .remaining_xray = shared.tree,
    });
    const validated = try profile.validate(a, doc);
    if (validated.issue) |issue| try plan.note(.{
        .code = issue.code,
        .message = issue.message,
        .key = issue.path,
        .rule_id = issue.rule_id orelse "",
    });
    plan.saved = validated.profiles orelse return error.InvalidCandidate;
    plan.custom = shared.custom_presets;
    try checkReferences(plan, input, legacy);
}

fn convert(plan: *Plan, input: Value) !void {
    if (input.object.get("existingProfiles")) |target| {
        try existing(plan.arena, target);
        plan.existing = true;
        if (eq(plan.source, "dbus")) {
            const db = input.object.get("dbus") orelse return error.InvalidSnapshot;
            if (db != .object) return error.InvalidSnapshot;
            try recordSource(plan, input, db);
            const meta = target.object.get("migration_meta") orelse Value.null;
            const previous = if (meta == .object) try read(meta, "legacy_source_digest") else "";
            if (!eq(plan.db_digest.?, previous)) try plan.note(.{
                .code = "existing_source_changed",
                .message = "已存在 v2，旧键已变化或无法核实来源，保留已有档案。",
            });
            const old_context = try read(input, "existingContextDigest");
            if (!eq(old_context, plan.context_digest.?)) try plan.note(.{
                .code = if (old_context.len == 0) "existing_context_unverified" else "existing_context_changed",
                .message = "已有 v2 缺少相同的节点、邻居或规则库证据，不能仅据旧键摘要判定绑定不变。",
            });
        }
    } else if (eq(plan.source, "demo")) {
        try migrateDemo(plan, input);
    } else try migrateDbus(plan, input);
}

fn message(err: anyerror) Text {
    return switch (err) {
        error.InvalidDemoProfile => "Demo v1 档案字段不完整或不合法，不能生成 v2。",
        error.RevisionConflict => "保存版与运行版修订号、状态或内容不一致。",
        error.FutureSchema => "已有更高版本的档案，仅允许读取。",
        error.TargetConflict => "目标已存在且无法确认是有效的 v2，保留原件。",
        error.InvalidLegacyRules => "旧分流规则、目标或自定义内容不完整，不能无损转换。",
        error.InvalidCustomPresets => "旧定制规则集损坏、为空或存在冲突。",
        error.InvalidSourceNodes, error.InvalidCatalog => "节点或规则集目录格式错误，无法核实引用。",
        error.UnsupportedDefault => "旧版不支持 REJECT 作为兜底，请先确认实际默认出口。",
        error.UnrepresentableSource => "有旧设备无法保留原匹配范围，详见 issues。未生成部分档案。",
        error.InvalidCandidate => "转换后未通过 Schema v2 复查，未生成候选。",
        error.UnsafeOutput => "请指定 /tmp 下独立的临时子目录，禁止软链接、路径跳转及公开下载区。",
        error.OutputConflict => "输出目录已存在且与本次结果不完全一致，未覆盖。",
        error.OutOfMemory => "迁移资源不足。",
        error.InvalidSnapshot => "输入必须为 dbus 或 demo 类型的单份迁移快照。",
        error.InvalidPorts, error.AmbiguousAddress, error.InvalidMode, error.InvalidFlag, error.MissingCapability, error.ConflictingCapability, error.UnknownNodeType => acl.failure(err).issue.?.message,
        else => "快照处理或临时目录写入失败，未应用配置。",
    };
}

fn reject(plan: Plan, err: anyerror, out: *std.Io.Writer) !bool {
    try std.json.Stringify.value(.{
        .ok = false,
        .status = "blocked",
        .migrationVerified = false,
        .sourceDigest = plan.source_digest,
        .legacySourceDigest = plan.db_digest,
        .errors = [_]Issue{.{ .code = @errorName(err), .message = message(err) }},
        .issues = plan.issues.items,
    }, .{}, out);
    try out.writeByte('\n');
    return false;
}

fn prepare(plan: *Plan, input: Value) !void {
    const a = plan.arena;
    if (input != .object) return error.InvalidSnapshot;
    var doc = input;
    if (doc.object.contains("version") and !doc.object.contains("source")) {
        var wrapper = std.json.ObjectMap.init(a);
        try wrapper.put("source", .{ .string = "demo" });
        try wrapper.put("profiles", doc);
        doc = .{ .object = wrapper };
    }
    plan.source = try read(doc, "source");
    if (!eq(plan.source, "dbus") and !eq(plan.source, "demo")) return error.InvalidSnapshot;
    try convert(plan, doc);
}
/// The archive uses the identical strict B05 converter, including all
/// review blockers. No caller supplied migration verdict is accepted.
pub const Import = struct {
    saved: Value,
    applied: ?Value,
    custom: ?Value,
    report: Value,
};

pub fn forArchive(a: Allocator, input: Value) !Import {
    const raw = try json(a, input);
    var plan = Plan{ .arena = a, .source = "", .source_digest = try digest(a, raw) };
    if (input != .object or input.object.contains("existingProfiles")) return error.InvalidSnapshot;
    try prepare(&plan, input);
    return .{
        .saved = plan.saved orelse return error.InvalidSnapshot,
        .applied = plan.applied,
        .custom = plan.custom,
        .report = try std.json.parseFromSliceLeaky(Value, a, try plan.receipt(), .{}),
    };
}

pub fn run(a: Allocator, raw: Text, input: Value, output: Text, out: *std.Io.Writer) !bool {
    var plan = Plan{ .arena = a, .source = "", .source_digest = try digest(a, raw) };
    prepare(&plan, input) catch |err| return reject(plan, err, out);
    const report = plan.exportTo(output, raw) catch |err| return reject(plan, err, out);
    try out.writeAll(report);
    try out.writeByte('\n');
    return true;
}

/// Rebuild the offline export in memory. The caller cannot clear a review
/// by editing report.json or swapping in a different candidate/catalog.
pub const Evidence = struct {
    source: Text,
    sourceDigest: Text,
    legacySourceDigest: ?Text,
    contextDigest: ?Text,
    issues: []const Issue,
    matches: bool,
    migrationVerified: bool = false,
};

pub fn canonicalDigest(a: Allocator, value: Value) !Text {
    return digest(a, try json(a, try sortedCopy(a, value)));
}

fn sameValue(a: Allocator, left: Value, right: Value) !bool {
    return eq(try canonicalDigest(a, left), try canonicalDigest(a, right));
}

// Transport statistics do not identify an endpoint. Do not strip fields
// nested in real protocol settings, or replace old source evidence.
pub fn nodeConfiguration(a: Allocator, row: Value) !Value {
    if (row != .object) return error.InvalidCatalog;
    var out = std.json.ObjectMap.init(a);
    for (row.object.keys(), row.object.values()) |k, v| {
        if (ctxMetric(k)) continue;
        try out.put(k, v);
    }
    return .{ .object = out };
}

fn ctxMetric(k: Text) bool {
    return contains(&.{
        "latency",     "ping",         "delay",    "webtest",  "speed",       "lastTest",   "lastSeen",    "lastChecked",
        "traffic",     "trafficStats", "stats",    "statsRev", "telemetry",   "uptime",     "rx",          "tx",
        "rxBytes",     "txBytes",      "upload",   "download", "bytesUp",     "bytesDown",  "cpu",         "memory",
        "connections", "uplink",       "downlink", "total",    "lastUpdated", "updated_at", "_updated_at", "selected",
        "expanded",    "color",
    }, k);
}

fn catalogEvidence(a: Allocator, value: Value) !Value {
    if (value == .null) return value;
    if (value != .array) return error.InvalidCatalog;
    var rows = try std.json.Array.initCapacity(a, value.array.items.len);
    for (value.array.items) |row| rows.appendAssumeCapacity(try nodeConfiguration(a, row));
    return .{ .array = rows };
}

pub fn replay(a: Allocator, snapshot: Value, ipv6_active: bool) !?Evidence {
    const proof = snapshot.object.get("migration") orelse return null;
    if (proof != .object) return error.BadEvidence;
    for (proof.object.keys()) |key| if (!contains(&.{ "sourceJson", "report", "applied" }, key)) return error.BadEvidence;
    const raw = proof.object.get("sourceJson") orelse return error.BadEvidence;
    const receipt = proof.object.get("report") orelse return error.BadEvidence;
    const applied = proof.object.get("applied") orelse Value{ .bool = false };
    if (raw != .string or receipt != .object or applied != .bool) return error.BadEvidence;
    const input = switch (try profile.readDocument(a, raw.string)) {
        .failure => return error.BadEvidence,
        .value => |v| v,
    };
    var plan = Plan{ .arena = a, .source = "", .source_digest = try digest(a, raw.string) };
    try prepare(&plan, input);
    if (plan.existing) return error.BadEvidence;
    const generated = try std.json.parseFromSliceLeaky(Value, a, try plan.receipt(), .{});
    const candidate = if (applied.bool) plan.applied else plan.saved;
    var matches = try sameValue(a, receipt, generated) and
        try sameValue(a, snapshot.object.get("profiles").?, candidate orelse return error.BadEvidence);
    if (eq(plan.source, "dbus")) {
        for ([_]Text{ "nodes", "mainId", "presets", "rulesetRev", "sourceNodes" }) |key| {
            const have = snapshot.object.get(key) orelse Value.null;
            const original = input.object.get(key) orelse Value.null;
            if (eq(key, "sourceNodes") and have == .null) continue;
            if (eq(key, "nodes") or eq(key, "sourceNodes")) {
                if (!try sameValue(a, try catalogEvidence(a, original), try catalogEvidence(a, have))) matches = false;
            } else if (!try sameValue(a, original, have)) matches = false;
        }
        const custom = snapshot.object.get("customPresets") orelse array(a);
        if (!try sameValue(a, custom, plan.custom.?)) matches = false;
        const main = if (input.object.get("runtime_mode")) |v| profile.number(v).? else try std.fmt.parseUnsigned(u8, try read(input.object.get("dbus").?, "ss_basic_mode"), 10);
        if (main != profile.number(snapshot.object.get("mainMode").?)) matches = false;
        if (input.object.get("ipv6_active")) |v| {
            if (v.bool != ipv6_active) matches = false;
        }
    }
    return .{
        .source = plan.source,
        .sourceDigest = plan.source_digest,
        .legacySourceDigest = plan.db_digest,
        .contextDigest = plan.context_digest,
        .issues = plan.issues.items,
        .matches = matches,
    };
}
