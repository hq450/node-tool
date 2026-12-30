//! Virtual Nodes / Native Xray Balancers + Shared BurstObservatory.
//! Resolves ordered member lists against the immutable node catalog by stable
//! identity, enforces protocol/member caps, and emits balancer + observatory
//! projections consumed by shunt_plan, shunt_plan_outbounds, shunt_xray and
//! shunt_plan_diff.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const profile = @import("shunt_profile.zig");
const refs = @import("shunt_resolver.zig");
const Value = ctx.Value;
const Text = ctx.Text;
const Allocator = ctx.Allocator;
const eq = ctx.eq;

pub const default_probe_url: Text = "http://www.gstatic.com/generate_204";
pub const default_probe_connectivity: Text = "";
pub const default_probe_interval_sec: u32 = 60;
pub const default_probe_timeout_ms: u32 = 3000;
pub const default_probe_sampling: u32 = 3;
pub const default_least_load_max_rtt_ms: u32 = 1000;
pub const default_least_load_tolerance_pct: u32 = 1;
pub const default_fast_interval_level: u32 = 2;
pub const default_fast_c1_count: u32 = 3;
pub const default_fast_c2_window: u32 = 15;
pub const default_fast_c2_limit: u32 = 4;
pub const default_fast_c3_window: u32 = 10;
pub const default_fast_c3_rtt_ms: u32 = 500;

pub fn balancerTag(a: Allocator, group_id: Text) !Text {
    return std.mem.concat(a, u8, &.{ "bal_", group_id });
}

pub fn isBalancerTag(tag: Text) bool {
    return std.mem.startsWith(u8, tag, "bal_");
}

pub const ResolvedGroup = struct {
    id: Text,
    name: Text,
    balancerTag: Text,
    strategy: Text, // failover | least_ping | least_load | round_robin | manual
    active: bool,
    usesBalancer: bool = false,
    memberNodeIds: []const Text,
    memberTags: []const Text,
    selectors: []const Text, // exact "=proxy<id>"
    selectedNodeId: Text = "",
    selectedTag: Text = "",
    fallbackTag: Text,
    fallbackNodeId: Text = "",
    probeUrl: Text,
    probeConnectivity: Text = default_probe_connectivity,
    probeIntervalSec: u32,
    probeTimeoutMs: u32,
    probeSampling: u32,
    leastLoadMaxRttMs: u32 = default_least_load_max_rtt_ms,
    leastLoadTolerancePct: u32 = default_least_load_tolerance_pct,
    competeEnabled: bool = true,
    switchToleranceMs: u32 = 30,
    switchCooldownSec: u32 = 180,
    failbackEnabled: bool = true,
    fastEnabled: bool = true,
    fastIntervalLevel: u32 = default_fast_interval_level,
    fastC1Enabled: bool = true,
    fastC1Count: u32 = default_fast_c1_count,
    fastC2Enabled: bool = false,
    fastC2Window: u32 = default_fast_c2_window,
    fastC2Limit: u32 = default_fast_c2_limit,
    fastC3Enabled: bool = false,
    fastC3Window: u32 = default_fast_c3_window,
    fastC3RttMs: u32 = default_fast_c3_rtt_ms,
    unresolvedCount: usize = 0,
    status: Text, // ok | empty | partial
};

pub const Observatory = struct {
    enabled: bool = false,
    subjectSelector: []const Text = &.{},
    destination: Text = default_probe_url,
    connectivity: Text = default_probe_connectivity,
    intervalSec: u32 = default_probe_interval_sec,
    timeoutMs: u32 = default_probe_timeout_ms,
    sampling: u32 = default_probe_sampling,
};

pub const Result = struct {
    groups: []const ResolvedGroup = &.{},
    activeCount: usize = 0,
    mainTargetKind: Text = "main",
    mainGroupId: Text = "",
    mainOutboundTag: Text = "",
    observatory: Observatory = .{},

    pub fn byId(self: Result, id: Text) ?ResolvedGroup {
        for (self.groups) |g| if (eq(g.id, id)) return g;
        return null;
    }
};

fn protocolName(row: Value) Text {
    const n = profile.number(row.object.get("type") orelse return "unknown") orelse return "unknown";
    return switch (n) {
        0 => "ss",
        1 => "ssr",
        3 => "v2ray",
        4 => "xray",
        5 => "trojan",
        6 => "naive",
        7 => "tuic",
        8 => "hysteria2",
        9 => "anytls",
        10 => "chain",
        11 => "mieru",
        else => "unknown",
    };
}

const SidecarRef = struct { id: Text, proto: Text };

fn isSidecarProto(proto: Text) bool {
    return eq(proto, "ssr") or eq(proto, "tuic") or eq(proto, "anytls");
}

fn nodeSidecarRef(row: Value, nodes_by_id: *const std.StringHashMapUnmanaged(Value), dir: *const refs.Directory) ?SidecarRef {
    const proto = protocolName(row);
    if (isSidecarProto(proto)) return .{ .id = ctx.get(row, "id"), .proto = proto };
    if (eq(proto, "chain")) {
        const rid = if (row.object.get("chain_relay_id")) |v| (if (v == .string) v.string else "") else "";
        const rident = if (row.object.get("chain_relay_identity")) |v| (if (v == .string) v.string else "") else "";
        var ref = refs.Reference{ .cardId = "__group__", .ruleId = "", .kind = "node", .active = true };
        dir.resolve(&ref, rid, rident);
        if (ref.status.valid() and ref.nodeId.len > 0) {
            if (nodes_by_id.get(ref.nodeId)) |rrow| {
                const rproto = protocolName(rrow);
                if (isSidecarProto(rproto)) return .{ .id = ref.nodeId, .proto = rproto };
            }
        }
    }
    return null;
}

fn nodeEligibleForGroup(row: Value, caps: ctx.Capabilities) bool {
    const proto = protocolName(row);
    if (eq(proto, "unknown") or eq(proto, "naive")) return false;
    if (ctx.includes(caps.unsupportedProtocols, proto)) return false;
    if (row.object.get("retired")) |v| if (v == .bool and v.bool) return false;
    if (row.object.get("shuntSupported")) |v| if (v == .bool and !v.bool) return false;
    if (row.object.get("cfgErr")) |v| if (v == .string and v.string.len > 0) return false;
    if (eq(proto, "ss")) {
        const obfs = if (row.object.get("ss_obfs")) |v| (if (v == .string) v.string else "") else "";
        if (!ctx.includes(&.{ "", "0", "http" }, obfs)) return false;
    }
    return true;
}

fn collectReferencedGroups(a: Allocator, doc: Value, main_mode: u8) !std.StringHashMapUnmanaged(void) {
    var active: std.StringHashMapUnmanaged(void) = .empty;
    if (doc.object.get("main_target")) |mt| {
        if (mt == .object) {
            if (mt.object.get("kind")) |k| {
                if (k == .string and eq(k.string, "group")) {
                    if (mt.object.get("group_id")) |gid| {
                        if (gid == .string and gid.string.len > 0) try active.put(a, gid.string, {});
                    }
                }
            }
        }
    }
    const shared = doc.object.get("default_acl_mode").? == .string;
    for (doc.object.get("devices").?.array.items) |card| {
        const card_enabled = card.object.get("enabled").?.bool;
        const card_mode = profile.number(card.object.get("mode").?).?;
        var has_active_member = false;
        if (card.object.get("members")) |mv| {
            for (mv.array.items) |m| {
                if (m.object.get("enabled").?.bool) {
                    has_active_member = true;
                    break;
                }
            }
        }
        const effective_active = card_enabled and has_active_member;
        if (effective_active and card_mode == 7) {
            try scanTreeGroups(a, card, card.object.get("gate").?, &active);
        }
    }
    if (main_mode == 7 and shared) {
        try scanTreeGroups(a, doc.object.get("remaining_xray").?, doc.object.get("default_gate").?, &active);
    }
    return active;
}

fn scanTreeGroups(a: Allocator, obj: Value, gate: Value, out: *std.StringHashMapUnmanaged(void)) !void {
    for (obj.object.get("rules").?.array.items) |r| {
        if (!r.object.get("enabled").?.bool) continue;
        try recordTargetGroup(a, r.object.get("target").?, out);
    }
    const on_demand = eq(ctx.get(gate, "ingress_mode"), "on_demand");
    if (!on_demand) {
        try recordTargetGroup(a, obj.object.get("default_target").?, out);
    }
}

fn recordTargetGroup(a: Allocator, t: Value, out: *std.StringHashMapUnmanaged(void)) !void {
    if (t != .object) return;
    const k = t.object.get("kind") orelse return;
    if (k != .string or !eq(k.string, "group")) return;
    const gid = t.object.get("group_id") orelse return;
    if (gid == .string and gid.string.len > 0) try out.put(a, gid.string, {});
}

fn readU32(obj: Value, key: Text, fallback: u32, min_v: u32, max_v: u32) u32 {
    const v = obj.object.get(key) orelse return fallback;
    const n = profile.number(v) orelse return fallback;
    if (n < min_v) return min_v;
    if (n > max_v) return max_v;
    return @intCast(n);
}

fn readBool(obj: Value, key: Text, fallback: bool) bool {
    const v = obj.object.get(key) orelse return fallback;
    if (v == .bool) return v.bool;
    return fallback;
}

fn appendMemberRef(
    a: Allocator,
    dir: *const refs.Directory,
    nodes_by_id: *const std.StringHashMapUnmanaged(Value),
    caps: ctx.Capabilities,
    m: Value,
    seen: *std.StringHashMapUnmanaged(void),
    ids: *std.ArrayList(Text),
    tags: *std.ArrayList(Text),
    sels: *std.ArrayList(Text),
    unresolved: *usize,
) !void {
    const raw_id = if (m.object.get("node_id")) |v| (if (v == .string) v.string else "") else "";
    const raw_ident = if (m.object.get("identity")) |v| (if (v == .string) v.string else "") else "";
    var ref = refs.Reference{ .cardId = "__group__", .ruleId = "", .kind = "node", .active = true };
    dir.resolve(&ref, raw_id, raw_ident);
    if (!ref.status.valid() or ref.nodeId.len == 0) {
        unresolved.* += 1;
        return;
    }
    const row = nodes_by_id.get(ref.nodeId) orelse {
        unresolved.* += 1;
        return;
    };
    if (!nodeEligibleForGroup(row, caps)) {
        unresolved.* += 1;
        return;
    }
    if ((try seen.getOrPut(a, ref.nodeId)).found_existing) return;
    const tag = try std.mem.concat(a, u8, &.{ "proxy", ref.nodeId });
    const sel = try std.mem.concat(a, u8, &.{ "=", tag });
    try ids.append(a, ref.nodeId);
    try tags.append(a, tag);
    try sels.append(a, sel);
}

pub fn resolveAll(
    a: Allocator,
    input: Value,
    doc: Value,
    main_mode: u8,
    caps: ctx.Capabilities,
    limits: ctx.Limits,
    dir: *const refs.Directory,
    log: *ctx.Log,
) !Result {
    const main_id = ctx.get(input, "mainId");
    const default_main_tag = if (main_id.len > 0) try std.mem.concat(a, u8, &.{ "proxy", main_id }) else "";
    const raw_groups = doc.object.get("node_groups") orelse return .{
        .mainTargetKind = "main",
        .mainOutboundTag = default_main_tag,
    };
    if (raw_groups != .array or raw_groups.array.items.len == 0) {
        return .{
            .mainTargetKind = "main",
            .mainOutboundTag = default_main_tag,
        };
    }

    var nodes_by_id: std.StringHashMapUnmanaged(Value) = .empty;
    const all_nodes = input.object.get("nodes").?.array.items;
    for (all_nodes) |row| try nodes_by_id.put(a, ctx.get(row, "id"), row);

    const referenced = try collectReferencedGroups(a, doc, main_mode);

    var resolved = std.ArrayList(ResolvedGroup).empty;
    var obs_tags: std.StringArrayHashMapUnmanaged(void) = .empty;
    var active_count: usize = 0;
    var obs_url: Text = default_probe_url;
    var obs_url_set = false;
    var obs_conn: Text = default_probe_connectivity;
    var obs_conn_set = false;
    var obs_interval: u32 = default_probe_interval_sec;
    var obs_interval_set = false;
    var obs_timeout: u32 = default_probe_timeout_ms;
    var obs_sampling: u32 = default_probe_sampling;

    for (raw_groups.array.items) |g| {
        const gid = ctx.get(g, "id");
        const gname = try ctx.read(g, "name", gid);
        const strategy = ctx.get(g, "strategy");
        const active = referenced.contains(gid);
        const strat_cap: u32 = if (eq(strategy, "round_robin"))
            @min(limits.maxGroupMembers, limits.maxRoundRobinMembers)
        else
            limits.maxGroupMembers;
        const hard_member_cap: usize = @max(@as(usize, 1), @as(usize, strat_cap));

        // Probe, competition & fast-track yield settings
        const supports_fast = eq(strategy, "least_load") or eq(strategy, "least_ping") or eq(strategy, "failover");
        const def_switch_tol: u32 = if (eq(strategy, "least_ping")) 20 else 30;
        const def_switch_cool: u32 = if (eq(strategy, "least_ping")) 60 else 180;
        var p_url: Text = default_probe_url;
        var p_conn: Text = default_probe_connectivity;
        var p_interval: u32 = default_probe_interval_sec;
        var p_timeout: u32 = default_probe_timeout_ms;
        var p_sampling: u32 = default_probe_sampling;
        var p_max_rtt: u32 = default_least_load_max_rtt_ms;
        var p_tolerance_pct: u32 = default_least_load_tolerance_pct;
        var p_compete_enabled: bool = true;
        var p_switch_tol_ms: u32 = def_switch_tol;
        var p_switch_cool_sec: u32 = def_switch_cool;
        var p_failback_enabled: bool = true;
        var p_fast_enabled: bool = supports_fast;
        var p_fast_level: u32 = default_fast_interval_level;
        var p_fast_c1_on: bool = true;
        var p_fast_c1_count: u32 = default_fast_c1_count;
        var p_fast_c2_on: bool = false;
        var p_fast_c2_win: u32 = default_fast_c2_window;
        var p_fast_c2_limit: u32 = default_fast_c2_limit;
        var p_fast_c3_on: bool = false;
        var p_fast_c3_win: u32 = default_fast_c3_window;
        var p_fast_c3_rtt: u32 = default_fast_c3_rtt_ms;
        if (g.object.get("probe")) |pv| {
            if (pv == .object) {
                const raw_url = try ctx.read(pv, "url", "");
                if (raw_url.len > 0) p_url = raw_url;
                const raw_conn = try ctx.read(pv, "connectivity", "");
                if (raw_conn.len > 0) p_conn = raw_conn;
                p_interval = readU32(pv, "interval_sec", default_probe_interval_sec, 15, 600);
                p_timeout = readU32(pv, "timeout_ms", default_probe_timeout_ms, 500, 15000);
                p_sampling = readU32(pv, "sampling", default_probe_sampling, 1, 10);
                if (pv.object.get("max_rtt_ms")) |mv| {
                    if (profile.number(mv)) |n| {
                        p_max_rtt = if (n <= 0) 0 else if (n < 100) 100 else if (n > 15000) 15000 else @intCast(n);
                    }
                }
                p_tolerance_pct = readU32(pv, "tolerance_pct", default_least_load_tolerance_pct, 0, 100);
                p_compete_enabled = readBool(pv, "compete_enabled", true);
                p_switch_tol_ms = readU32(pv, "switch_tolerance_ms", def_switch_tol, 0, 500);
                p_switch_cool_sec = readU32(pv, "switch_cooldown_sec", def_switch_cool, 0, 3600);
                p_failback_enabled = readBool(pv, "failback_enabled", true);
                p_fast_enabled = if (supports_fast) readBool(pv, "fast_enabled", true) else false;
                p_fast_level = readU32(pv, "fast_interval_level", default_fast_interval_level, 1, 5);
                p_fast_c1_on = readBool(pv, "fast_c1_enabled", true);
                p_fast_c1_count = readU32(pv, "fast_c1_count", default_fast_c1_count, 2, 5);
                p_fast_c2_on = readBool(pv, "fast_c2_enabled", false);
                p_fast_c2_win = readU32(pv, "fast_c2_window", default_fast_c2_window, 5, 20);
                p_fast_c2_limit = readU32(pv, "fast_c2_limit", default_fast_c2_limit, 1, if (p_fast_c2_win > 1) p_fast_c2_win - 1 else 1);
                p_fast_c3_on = readBool(pv, "fast_c3_enabled", false);
                p_fast_c3_win = readU32(pv, "fast_c3_window", default_fast_c3_window, 3, 20);
                p_fast_c3_rtt = readU32(pv, "fast_c3_rtt_ms", default_fast_c3_rtt_ms, 100, 5000);
                if (p_fast_enabled and !p_fast_c1_on and !p_fast_c2_on and !p_fast_c3_on) {
                    p_fast_c1_on = true;
                }
            }
        }

        var seen: std.StringHashMapUnmanaged(void) = .empty;
        var member_ids: std.ArrayList(Text) = .empty;
        var member_tags: std.ArrayList(Text) = .empty;
        var selectors: std.ArrayList(Text) = .empty;
        var unresolved: usize = 0;

        if (g.object.get("members")) |mv| {
            for (mv.array.items) |m| {
                if (member_ids.items.len >= hard_member_cap) break;
                try appendMemberRef(a, dir, &nodes_by_id, caps, m, &seen, &member_ids, &member_tags, &selectors, &unresolved);
            }
        }

        // Resolve selected_member for manual strategy (falls back to first resolved member)
        var selected_node_id: Text = "";
        var selected_tag: Text = "";
        if (eq(strategy, "manual") and member_ids.items.len > 0) {
            if (g.object.get("selected_member")) |sm| {
                if (sm == .object) {
                    const raw_id = if (sm.object.get("node_id")) |v| (if (v == .string) v.string else "") else "";
                    const raw_ident = if (sm.object.get("identity")) |v| (if (v == .string) v.string else "") else "";
                    var ref = refs.Reference{ .cardId = "__group__", .ruleId = gid, .kind = "node", .active = active };
                    dir.resolve(&ref, raw_id, raw_ident);
                    if (ref.status.valid() and ref.nodeId.len > 0 and seen.contains(ref.nodeId)) {
                        selected_node_id = ref.nodeId;
                        selected_tag = try std.mem.concat(a, u8, &.{ "proxy", ref.nodeId });
                    }
                }
            }
            if (selected_node_id.len == 0) {
                selected_node_id = member_ids.items[0];
                selected_tag = member_tags.items[0];
            }
        }

        var seen_sc: std.StringHashMapUnmanaged(void) = .empty;
        var tuic_cnt: usize = 0;
        var ssr_cnt: usize = 0;
        var anytls_cnt: usize = 0;
        for (member_ids.items) |nid| {
            if (nodes_by_id.get(nid)) |row| {
                if (nodeSidecarRef(row, &nodes_by_id, dir)) |sc| {
                    if (!(try seen_sc.getOrPut(a, sc.id)).found_existing) {
                        if (eq(sc.proto, "tuic")) tuic_cnt += 1 else if (eq(sc.proto, "ssr")) ssr_cnt += 1 else if (eq(sc.proto, "anytls")) anytls_cnt += 1;
                    }
                }
            }
        }
        const sc_total = tuic_cnt + ssr_cnt + anytls_cnt;
        const sc_procs = tuic_cnt + ssr_cnt + @as(usize, @intFromBool(anytls_cnt > 0));
        const sidecars_fit = tuic_cnt <= limits.maxTuic and
            ssr_cnt <= limits.maxSsr and
            sc_total <= limits.maxSidecars and
            (limits.maxAnytls == null or anytls_cnt <= limits.maxAnytls.?) and
            (limits.maxSidecarProcesses == null or sc_procs <= limits.maxSidecarProcesses.?);
        const is_active = active and member_ids.items.len > 0;
        const uses_balancer = is_active and (!eq(strategy, "manual") or sidecars_fit);

        // Resolve fallbackTag
        const fb_mode = try ctx.read(g, "fallback_mode", "first_member");
        var fb_tag: Text = if (!uses_balancer and selected_tag.len > 0)
            selected_tag
        else if (member_tags.items.len > 0)
            member_tags.items[0]
        else
            "";
        var fb_node_id: Text = "";
        if (eq(fb_mode, "direct")) {
            fb_tag = "direct";
        } else if (eq(fb_mode, "block")) {
            fb_tag = "reject";
        } else if (eq(fb_mode, "main")) {
            fb_tag = default_main_tag;
            fb_node_id = main_id;
        } else if (eq(fb_mode, "node")) {
            if (g.object.get("fallback_target")) |ft| {
                if (ft == .object and eq(try ctx.read(ft, "kind", ""), "node")) {
                    var ref = refs.Reference{ .cardId = "__group__", .ruleId = gid, .kind = "node", .active = active };
                    dir.resolve(&ref, try ctx.read(ft, "node_id", ""), try ctx.read(ft, "identity", ""));
                    if (ref.status.valid() and ref.nodeId.len > 0) {
                        fb_tag = ref.outboundTag;
                        fb_node_id = ref.nodeId;
                    } else if (active) {
                        try log.fail(.{ .code = "group_fallback_missing", .deviceId = gid, .message = "节点分组指定的兜底节点已失效，请重新选择。" });
                    }
                }
            }
        }

        const status: Text = if (member_ids.items.len == 0) "empty" else if (unresolved > 0) "partial" else "ok";
        if (active and member_ids.items.len == 0) {
            try log.fail(.{ .code = "group_empty", .deviceId = gid, .message = "活动节点分组没有可用的成员节点，无法生成出站。" });
        } else if (active and unresolved > 0) {
            try log.warn(.{ .code = "group_partial_members", .deviceId = gid, .message = "节点分组中有部分失效或不支持的成员已跳过，剩余有效成员继续运行。" });
        }

        const btag = try balancerTag(a, gid);
        const needs_observatory = uses_balancer and member_ids.items.len > 1;
        if (is_active) {
            active_count += 1;
            if (needs_observatory) {
                for (selectors.items) |sel| try obs_tags.put(a, sel, {});
                if (!obs_url_set) {
                    obs_url = p_url;
                    obs_url_set = true;
                }
                if (!obs_conn_set and p_conn.len > 0) {
                    obs_conn = p_conn;
                    obs_conn_set = true;
                }
                if (!obs_interval_set or p_interval < obs_interval) {
                    obs_interval = p_interval;
                    obs_interval_set = true;
                }
                if (p_timeout > obs_timeout) obs_timeout = p_timeout;
                if (p_sampling > obs_sampling) obs_sampling = p_sampling;
            }
        }

        try resolved.append(a, .{
            .id = gid,
            .name = gname,
            .balancerTag = btag,
            .strategy = strategy,
            .active = is_active,
            .usesBalancer = uses_balancer,
            .memberNodeIds = member_ids.items,
            .memberTags = member_tags.items,
            .selectors = selectors.items,
            .selectedNodeId = selected_node_id,
            .selectedTag = selected_tag,
            .fallbackTag = fb_tag,
            .fallbackNodeId = fb_node_id,
            .probeUrl = p_url,
            .probeConnectivity = p_conn,
            .probeIntervalSec = p_interval,
            .probeTimeoutMs = p_timeout,
            .probeSampling = p_sampling,
            .leastLoadMaxRttMs = p_max_rtt,
            .leastLoadTolerancePct = p_tolerance_pct,
            .competeEnabled = p_compete_enabled,
            .switchToleranceMs = p_switch_tol_ms,
            .switchCooldownSec = p_switch_cool_sec,
            .failbackEnabled = p_failback_enabled,
            .fastEnabled = p_fast_enabled,
            .fastIntervalLevel = p_fast_level,
            .fastC1Enabled = p_fast_c1_on,
            .fastC1Count = p_fast_c1_count,
            .fastC2Enabled = p_fast_c2_on,
            .fastC2Window = p_fast_c2_win,
            .fastC2Limit = p_fast_c2_limit,
            .fastC3Enabled = p_fast_c3_on,
            .fastC3Window = p_fast_c3_win,
            .fastC3RttMs = p_fast_c3_rtt,
            .unresolvedCount = unresolved,
            .status = status,
        });
    }

    // Sort deduplicated observatory selectors for deterministic xray.json output
    const sel_keys = try a.dupe(Text, obs_tags.keys());
    std.mem.sort(Text, sel_keys, {}, struct {
        fn less(_: void, x: Text, y: Text) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.less);

    var main_kind: Text = "main";
    var main_gid: Text = "";
    var main_out: Text = default_main_tag;
    if (doc.object.get("main_target")) |mt| {
        if (mt == .object and eq(try ctx.read(mt, "kind", "main"), "group")) {
            main_kind = "group";
            main_gid = try ctx.read(mt, "group_id", "");
            var found_main: ?ResolvedGroup = null;
            for (resolved.items) |rg| if (eq(rg.id, main_gid)) {
                found_main = rg;
                break;
            };
            if (found_main) |fg| {
                if (fg.active) {
                    main_out = if (fg.usesBalancer) fg.balancerTag else if (eq(fg.strategy, "manual") and fg.selectedTag.len > 0) fg.selectedTag else fg.balancerTag;
                }
            } else {
                try log.fail(.{ .code = "main_group_missing", .deviceId = main_gid, .message = "全局主出口绑定的节点分组不存在。" });
            }
        }
    }

    return .{
        .groups = resolved.items,
        .activeCount = active_count,
        .mainTargetKind = main_kind,
        .mainGroupId = main_gid,
        .mainOutboundTag = main_out,
        .observatory = .{
            .enabled = active_count > 0 and sel_keys.len > 0,
            .subjectSelector = sel_keys,
            .destination = obs_url,
            .connectivity = obs_conn,
            .intervalSec = obs_interval,
            .timeoutMs = obs_timeout,
            .sampling = obs_sampling,
        },
    };
}

test "resolveAll builds ordered failover/least_load groups, shared observatory pool, and skips naive" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raw_input =
        \\{
        \\  "mainMode": 7, "mainId": "1", "rulesetRev": "r1", "proxyIpv6": false,
        \\  "capabilities": {"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":2,"dnsGroupsMax":20,"supportedSidecars":["tuic","anytls","ssr"],"unsupportedProtocols":[]},
        \\  "presets": [{"id":"ai","site":["ai"],"ip":[]}],
        \\  "nodes": [
        \\    {"id":"1","type":4,"name":"🇺🇸 US Main","group":"self","identity":"id_1"},
        \\    {"id":"2","type":8,"name":"🇺🇸 US Backup","group":"self","identity":"id_2"},
        \\    {"id":"3","type":4,"name":"🇭🇰 Hong Kong 01","group":"airportA","identity":"id_3"},
        \\    {"id":"5","type":5,"name":"🇭🇰 HK 03","group":"airportA","identity":"id_5"},
        \\    {"id":"6","type":6,"name":"🇭🇰 HK Naive","group":"airportA","identity":"id_6"}
        \\  ],
        \\  "profiles": {
        \\    "version": 2, "rev": 1, "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":true,"quic_block":true},
        \\    "main_target": {"kind":"group","group_id":"grp_us_ai"},
        \\    "node_groups": [
        \\      {"id":"grp_us_ai","name":"US AI","strategy":"failover",
        \\       "members":[{"node_id":"2","identity":"id_2"},{"node_id":"1","identity":"id_1"}],
        \\       "probe":{"url":"https://www.gstatic.com/generate_204","interval_sec":45,"timeout_ms":2500,"sampling":3},
        \\       "fallback_mode":"first_member"},
        \\      {"id":"grp_hk","name":"HK Auto","strategy":"least_load",
        \\       "members":[{"node_id":"2","identity":"id_2"},{"node_id":"3","identity":"id_3"},{"node_id":"5","identity":"id_5"},{"node_id":"6","identity":"id_6"}],
        \\       "probe":{"interval_sec":60,"timeout_ms":3000,"sampling":3}},
        \\      {"id":"grp_idle","name":"Unused","strategy":"round_robin",
        \\       "members":[{"node_id":"5","identity":"id_5"}]}
        \\    ],
        \\    "devices": [],
        \\    "remaining_xray": {
        \\      "rules": [{"id":"r1","enabled":true,"name":"AI","match_type":"preset","preset_id":"ai","network":"tcp,udp","port":"","target":{"kind":"group","group_id":"grp_hk"}}],
        \\      "default_target": {"kind":"main"}, "outbound_order": ["group:grp_hk","main"], "global_ack": false, "global_ack_digest": ""
        \\    }
        \\  }
        \\}
    ;
    const input = try std.json.parseFromSliceLeaky(Value, a, raw_input, .{});
    const checked = try profile.validateValue(a, input.object.get("profiles").?);
    try std.testing.expectEqual(profile.Status.ok, checked.status);
    const doc = checked.profiles.?;
    const caps = try ctx.Capabilities.parse(a, input.object.get("capabilities").?);
    const limits = try ctx.Limits.parse(null, caps);
    const dir = try refs.Directory.init(a, input);
    var log = ctx.Log{ .arena = a };
    const res = try resolveAll(a, input, doc, 7, caps, limits, &dir, &log);
    try std.testing.expectEqual(@as(usize, 0), log.errors.items.len);
    try std.testing.expectEqual(@as(usize, 2), res.activeCount);
    try std.testing.expectEqualStrings("group", res.mainTargetKind);
    try std.testing.expectEqualStrings("bal_grp_us_ai", res.mainOutboundTag);

    // grp_us_ai preserves strict member priority order: proxy2 then proxy1
    const g0 = res.byId("grp_us_ai").?;
    try std.testing.expect(g0.active);
    try std.testing.expectEqual(@as(usize, 2), g0.selectors.len);
    try std.testing.expectEqualStrings("=proxy2", g0.selectors[0]);
    try std.testing.expectEqualStrings("=proxy1", g0.selectors[1]);
    try std.testing.expectEqualStrings("proxy2", g0.fallbackTag);

    // grp_hk keeps proxy2, proxy3, proxy5 and skips unsupported naive proxy6
    const g1 = res.byId("grp_hk").?;
    try std.testing.expect(g1.active);
    try std.testing.expectEqual(@as(usize, 3), g1.memberNodeIds.len);
    try std.testing.expectEqualStrings("2", g1.memberNodeIds[0]);
    try std.testing.expectEqualStrings("3", g1.memberNodeIds[1]);
    try std.testing.expectEqualStrings("5", g1.memberNodeIds[2]);
    try std.testing.expectEqual(@as(usize, 1), g1.unresolvedCount);

    // grp_idle is unreferenced -> inactive
    const g2 = res.byId("grp_idle").?;
    try std.testing.expect(!g2.active);

    // Shared observatory deduplicates proxy2 across grp_us_ai & grp_hk -> 4 unique tags, min interval 45s
    try std.testing.expect(res.observatory.enabled);
    try std.testing.expectEqual(@as(usize, 4), res.observatory.subjectSelector.len);
    try std.testing.expectEqual(@as(u32, 45), res.observatory.intervalSec);
}

test "resolveAll compiles quota-fitting manual group as balancer with observatory, while overflowing sidecar manual stays direct" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raw_input =
        \\{
        \\  "mainMode": 7, "mainId": "1", "rulesetRev": "r1", "proxyIpv6": false,
        \\  "capabilities": {"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":2,"dnsGroupsMax":20,"supportedSidecars":["tuic","anytls","ssr"],"unsupportedProtocols":[]},
        \\  "presets": [{"id":"ai","site":["ai"],"ip":[]},{"id":"google","site":["google"],"ip":[]}],
        \\  "nodes": [
        \\    {"id":"1","type":4,"name":"US 01","group":"self","identity":"id_1"},
        \\    {"id":"2","type":9,"name":"JP AnyTLS","group":"self","identity":"id_2"},
        \\    {"id":"3","type":4,"name":"SG 01","group":"self","identity":"id_3"},
        \\    {"id":"4","type":7,"name":"TUIC 01","group":"self","identity":"id_4"},
        \\    {"id":"5","type":7,"name":"TUIC 02","group":"self","identity":"id_5"},
        \\    {"id":"6","type":7,"name":"TUIC 03","group":"self","identity":"id_6"}
        \\  ],
        \\  "profiles": {
        \\    "version": 2, "rev": 1, "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":true,"quic_block":true},
        \\    "main_target": {"kind":"group","group_id":"grp_manual"},
        \\    "node_groups": [
        \\      {"id":"grp_manual","name":"Manual Pick","strategy":"manual",
        \\       "members":[{"node_id":"1","identity":"id_1"},{"node_id":"2","identity":"id_2"}],
        \\       "selected_member":{"node_id":"2","identity":"id_2"}},
        \\      {"id":"grp_manual_sc","name":"Manual Sidecar Overflow","strategy":"manual",
        \\       "members":[{"node_id":"4","identity":"id_4"},{"node_id":"5","identity":"id_5"},{"node_id":"6","identity":"id_6"}],
        \\       "selected_member":{"node_id":"5","identity":"id_5"}},
        \\      {"id":"grp_single","name":"Single Failover","strategy":"failover",
        \\       "members":[{"node_id":"3","identity":"id_3"}]}
        \\    ],
        \\    "devices": [],
        \\    "remaining_xray": {
        \\      "rules": [
        \\        {"id":"r1","enabled":true,"name":"AI","match_type":"preset","preset_id":"ai","network":"tcp,udp","port":"","target":{"kind":"group","group_id":"grp_single"}},
        \\        {"id":"r2","enabled":true,"name":"Google","match_type":"preset","preset_id":"google","network":"tcp,udp","port":"","target":{"kind":"group","group_id":"grp_manual_sc"}}
        \\      ],
        \\      "default_target": {"kind":"main"}, "outbound_order": ["group:grp_single","group:grp_manual_sc","main"], "global_ack": false, "global_ack_digest": ""
        \\    }
        \\  }
        \\}
    ;
    const input = try std.json.parseFromSliceLeaky(Value, a, raw_input, .{});
    const checked = try profile.validateValue(a, input.object.get("profiles").?);
    try std.testing.expectEqual(profile.Status.ok, checked.status);
    const doc = checked.profiles.?;
    const caps = try ctx.Capabilities.parse(a, input.object.get("capabilities").?);
    const limits = try ctx.Limits.parse(null, caps);
    const dir = try refs.Directory.init(a, input);
    var log = ctx.Log{ .arena = a };
    const res = try resolveAll(a, input, doc, 7, caps, limits, &dir, &log);
    try std.testing.expectEqual(@as(usize, 0), log.errors.items.len);
    try std.testing.expectEqual(@as(usize, 3), res.activeCount);
    try std.testing.expectEqualStrings("bal_grp_manual", res.mainOutboundTag);
    const gm = res.byId("grp_manual").?;
    try std.testing.expect(gm.usesBalancer);
    try std.testing.expectEqualStrings("2", gm.selectedNodeId);
    try std.testing.expectEqualStrings("proxy2", gm.selectedTag);
    try std.testing.expectEqualStrings("proxy1", gm.fallbackTag);
    const gsc = res.byId("grp_manual_sc").?;
    try std.testing.expect(!gsc.usesBalancer);
    try std.testing.expectEqualStrings("5", gsc.selectedNodeId);
    try std.testing.expectEqualStrings("proxy5", gsc.selectedTag);
    try std.testing.expect(res.observatory.enabled);
    try std.testing.expectEqual(@as(usize, 2), res.observatory.subjectSelector.len);
    try std.testing.expectEqualStrings("=proxy1", res.observatory.subjectSelector[0]);
    try std.testing.expectEqualStrings("=proxy2", res.observatory.subjectSelector[1]);
}

test "per-strategy member cap: round_robin conservative vs single-exit large pool" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Build 80 native SS nodes on 32-bit arm (maxGroupMembers=64, maxRoundRobinMembers=12)
    var nodes_buf = std.ArrayList(u8).empty;
    var members_buf = std.ArrayList(u8).empty;
    try nodes_buf.appendSlice(a, "[");
    try members_buf.appendSlice(a, "[");
    for (1..81) |i| {
        if (i > 1) {
            try nodes_buf.appendSlice(a, ",");
            try members_buf.appendSlice(a, ",");
        }
        try nodes_buf.writer(a).print("{{\"id\":\"{d}\",\"identity\":\"id_{d}\",\"name\":\"HK-{d}\",\"type\":0,\"group\":\"airportA\",\"server\":\"1.1.1.1\",\"port\":\"443\"}}", .{ i, i, i });
        try members_buf.writer(a).print("{{\"node_id\":\"{d}\",\"identity\":\"id_{d}\"}}", .{ i, i });
    }
    try nodes_buf.appendSlice(a, "]");
    try members_buf.appendSlice(a, "]");

    const raw_input = try std.fmt.allocPrint(a,
        \\{{
        \\  "mainMode": 7, "mainId": "1", "proxyIpv6": false, "rulesetRev": "r1",
        \\  "capabilities": {{"arch":"arm","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":1,"dnsGroupsMax":8,"supportedSidecars":["ssr","anytls","tuic"],"unsupportedProtocols":[]}},
        \\  "presets": [{{"id":"ai","site":["ai"],"ip":[]}},{{"id":"google","site":["google"],"ip":[]}}],
        \\  "nodes": {s},
        \\  "profiles": {{
        \\    "version": 2, "rev": 1, "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":true,"quic_block":true}},
        \\    "node_groups": [
        \\      {{"id":"grp_big","name":"BigPool","strategy":"least_load","members":{s}}},
        \\      {{"id":"grp_rr","name":"RRPool","strategy":"round_robin","members":{s}}}
        \\    ],
        \\    "devices": [],
        \\    "remaining_xray": {{
        \\      "rules": [
        \\        {{"id":"r1","enabled":true,"name":"R1","match_type":"preset","preset_id":"ai","network":"tcp,udp","port":"","target":{{"kind":"group","group_id":"grp_big"}}}},
        \\        {{"id":"r2","enabled":true,"name":"R2","match_type":"preset","preset_id":"google","network":"tcp,udp","port":"","target":{{"kind":"group","group_id":"grp_rr"}}}}
        \\      ],
        \\      "default_target": {{"kind":"main"}}, "outbound_order": ["group:grp_big","group:grp_rr","main"], "global_ack": false, "global_ack_digest": ""
        \\    }}
        \\  }}
        \\}}
    , .{ nodes_buf.items, members_buf.items, members_buf.items });

    const input = try std.json.parseFromSliceLeaky(Value, a, raw_input, .{});
    const checked = try profile.validateValue(a, input.object.get("profiles").?);
    try std.testing.expectEqual(profile.Status.ok, checked.status);
    const doc = checked.profiles.?;
    const caps = try ctx.Capabilities.parse(a, input.object.get("capabilities").?);
    const limits = try ctx.Limits.parse(null, caps);
    try std.testing.expectEqual(@as(u32, 64), limits.maxGroupMembers);
    try std.testing.expectEqual(@as(u32, 12), limits.maxRoundRobinMembers);
    try std.testing.expectEqual(@as(u32, 128), limits.maxTargets);

    const dir = try refs.Directory.init(a, input);
    var log = ctx.Log{ .arena = a };
    const res = try resolveAll(a, input, doc, 7, caps, limits, &dir, &log);
    try std.testing.expectEqual(@as(usize, 0), log.errors.items.len);
    try std.testing.expectEqual(@as(usize, 64), res.byId("grp_big").?.memberNodeIds.len);
    try std.testing.expectEqual(@as(usize, 12), res.byId("grp_rr").?.memberNodeIds.len);
}
