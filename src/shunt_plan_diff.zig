//! Artifact comparison for two independently compiled B06 snapshots.
//! Device priority is global. Xray rule order is local to an inbound.
//! Sets, listeners and physical endpoints must not depend on traversal order.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const compiled = @import("shunt_plan.zig");
const kernel = @import("shunt_plan_kernel.zig");
const routes = @import("shunt_plan_routes.zig");
const auth = @import("shunt_confirmation.zig");
const canonical = @import("shunt_migration.zig").canonicalDigest;
const Text = ctx.Text;
const Value = ctx.Value;
const Allocator = ctx.Allocator;
const eq = ctx.eq;
const get = ctx.get;
const remaining = "remaining_xray";

const Target = struct {
    ruleId: Text,
    kind: Text,
    nodeId: Text,
    outboundTag: Text,
};
const Scope = struct {
    position: ?usize,
    ipv4Priority: ?usize = null,
    ipv6Priority: ?usize = null,
    mode: u8,
    active: bool,
    inboundTag: Text = "",
    inboundPort: u16 = 0,
    gate: ?Value = null,
    defaultTag: Text = "",
    targets: []const Target = &.{},
};
pub const DeviceChange = struct {
    id: Text,
    name: Text,
    before: ?Scope,
    after: ?Scope,
    changes: []const Text,
    ruleIds: []const Text,
};
pub const Actions = struct {
    main: bool = false,
    listeners: bool = false,
    setLayout: bool = false,
    observatory: bool = false,
    balancers: bool = false,
    endpoints: bool = false,
    replaced: bool = false,
    sidecars: bool = false,
    chains: bool = false,
    demandPool: bool = false,
    dnsPolicy: bool = false,
    routing: bool = false,
    firewall: bool = false,
    staticSets: bool = false,
    dns: bool = false,

    fn tier(self: Actions, cold_tier: bool) u8 {
        if (cold_tier or self.listeners or self.setLayout) return 4;
        if (self.dns) return 3;
        if (self.firewall or self.staticSets or self.endpoints or self.replaced or self.main or self.sidecars or self.chains or self.observatory or self.balancers) return 2;
        return if (self.routing) 1 else 0;
    }
};
pub const Change = struct {
    tier: u8,
    changedServices: []const Text,
    actions: Actions,
    affectedDevices: []const DeviceChange,
    changedRuleCount: usize,
    hasAnyDiff: bool,
};

const Row = struct {
    name: Text,
    scope: Scope,
    body: Text,
    rules: std.StringArrayHashMapUnmanaged(Text) = .empty,
    targets: std.ArrayList(Target) = .empty,
    kernel4: Text = "",
    kernel6: Text = "",
    routing: Text = "",
    endpoints: Text = "",
    projected: bool = false,
    consumes_pool: bool = false,
};

const Index = std.StringHashMapUnmanaged(Text);

fn sameMap(a: Index, b: Index) bool {
    if (a.count() != b.count()) return false;
    var it = a.iterator();
    while (it.next()) |pair| if (!eq(pair.value_ptr.*, b.get(pair.key_ptr.*) orelse return false)) return false;
    return true;
}

fn recordSet(a: Allocator, tokens: []const routes.Token, rev: Text, rows: *std.StringArrayHashMapUnmanaged(Row)) !Index {
    var index: Index = .empty;
    for (tokens) |t| {
        const asset = std.mem.startsWith(u8, t.token, "geoip:") or std.mem.startsWith(u8, t.token, "geosite:");
        const signature = try auth.hash(a, .{ t.ipv4, t.ipv6, if (asset) rev else "" });
        try index.put(a, t.token, signature);
        for (t.sources) |src| rows.getPtr(src.cardId).?.projected = true;
    }
    return index;
}

fn kernelSignature(a: Allocator, e: kernel.Entry) !Text {
    // The direct gate and unused custom text remain editable preferences.
    const port = get(e.gate, "ports");
    const expression: Text = if (e.mode == 0) "" else if (eq(port, "custom")) get(e.gate, "custom_ports") else if (eq(port, "web")) "80,443" else if (eq(port, "common")) "22,80,443,8080,8443" else port;
    return auth.hash(a, .{ e.sources, e.policy, e.tcp, e.udp, e.udp443, e.inboundTag, e.port, expression });
}

const Projection = struct {
    rows: std.StringArrayHashMapUnmanaged(Row) = .empty,
    endpoints: Index = .empty,
    listeners: Index = .empty,
    trees: Index = .empty,
    helpers: Index = .empty,
    chains: Index = .empty,
    ordinary: Index = .empty,
    regular: Index = .empty,
    dynamic: Index = .empty,
    fixed: Index = .empty,
    balancersSig: Text = "",
    manualOverridesSig: Text = "",
    observatorySig: Text = "",

    fn add(self: *Projection, a: Allocator, id: Text, name: Text, body: Value, scope: Scope) !void {
        var row = Row{ .scope = scope, .name = name, .body = try canonical(a, body) };
        const obj = if (eq(id, remaining)) body.object.get("remaining_xray").? else body;
        for (obj.object.get("rules").?.array.items) |rule| {
            try row.rules.put(a, get(rule, "id"), try canonical(a, rule));
        }
        try self.rows.put(a, id, row);
    }

    fn init(a: Allocator, c: *const compiled.Compiled, stamp: auth.Stamp) !Projection {
        const p = &c.plan;
        var result = Projection{};
        for (c.document.object.get("devices").?.array.items, p.devices, 0..) |card, device, i| {
            const name = get(card, "name");
            try result.add(a, device.deviceId, if (name.len == 0) device.deviceId else name, card, .{
                .position = i + 1,
                .active = device.state == .active,
                .mode = device.mode,
            });
        }
        var def = std.json.ObjectMap.init(a);
        inline for (.{ "default_acl_mode", "default_gate", "remaining_xray" }) |key|
            try def.put(key, c.document.object.get(key).?);
        try result.add(a, remaining, "默认主机", .{ .object = def }, .{
            .position = null,
            .active = true,
            .mode = if (p.defaultAclMode == .string) p.mainMode else 0,
        });
        for ([_]kernel.Family{ p.ipv4, p.ipv6 }, 0..) |family, i| {
            for (family.entries, 0..) |e, pos| {
                const row = result.rows.getPtr(e.deviceId).?;
                if (i == 0) {
                    row.scope.ipv4Priority = pos + 1;
                    row.kernel4 = try kernelSignature(a, e);
                } else {
                    row.scope.ipv6Priority = pos + 1;
                    row.kernel6 = try kernelSignature(a, e);
                }
                row.scope.gate = e.gate;
                row.consumes_pool = e.mode == 7 and eq(get(e.gate, "ingress_mode"), "on_demand");
                row.scope.inboundTag = e.inboundTag;
                row.scope.inboundPort = e.port;
            }
        }
        for (p.listeners) |l| try result.listeners.put(a, l.inboundTag, try auth.hash(a, .{
            l.port,
            l.ipv4,
            l.ipv6,
            l.tcp,
            l.udp,
            l.protocol,
            l.routeOnly,
            if (l.routeOnly) @as([]const Text, &.{}) else p.capabilities.sniffExclude,
        }));
        if (p.localSocks.enabled) {
            try result.listeners.put(a, "local-socks-in", try auth.hash(a, .{
                p.localSocks.port,
                p.localSocks.scope,
                p.localSocks.ipv6,
                p.capabilities.localSocks.user,
                p.capabilities.localSocks.pass,
            }));
        }
        for (p.outbounds) |n| {
            const key = try auth.hash(a, .{
                n.identity, n.protocol,                 n.configDigest, stamp.nodes.get(n.nodeId),
                n.relayId,  stamp.nodes.get(n.relayId), n.landingId,    stamp.nodes.get(n.landingId),
            });
            try result.endpoints.put(a, n.tag, key);
            if (eq(n.protocol, "chain")) try result.chains.put(a, n.tag, key);
        }
        for (p.sidecars) |h| try result.helpers.put(a, h.nodeId, result.endpoints.get(h.outboundTag).?);
        for (p.references.references) |ref| {
            if (ref.active) try result.rows.getPtr(ref.cardId).?.targets.append(a, .{
                .ruleId = ref.ruleId,
                .kind = ref.kind,
                .nodeId = ref.nodeId,
                .outboundTag = ref.outboundTag,
            });
        }
        const main_tag = if (p.mainOutboundTag.len > 0) p.mainOutboundTag else try std.mem.concat(a, u8, &.{ "proxy", p.mainId });
        const endpoint = result.endpoints.get(main_tag) orelse "";
        var bal_list: std.ArrayList(Text) = .empty;
        var manual_list: std.ArrayList(Text) = .empty;
        for (p.nodeGroups) |g| {
            if (!g.active or !g.usesBalancer) continue;
            try bal_list.append(a, try auth.hash(a, .{
                g.balancerTag,
                g.strategy,
                g.selectors,
                g.fallbackTag,
                if (eq(g.strategy, "least_load")) g.leastLoadMaxRttMs else 0,
                if (eq(g.strategy, "least_load")) g.leastLoadTolerancePct else 0,
                if (eq(g.strategy, "least_load") or eq(g.strategy, "least_ping")) g.competeEnabled else false,
                if (eq(g.strategy, "least_load") or eq(g.strategy, "least_ping")) g.switchToleranceMs else 0,
                if (eq(g.strategy, "least_load") or eq(g.strategy, "least_ping")) g.switchCooldownSec else 0,
                if (eq(g.strategy, "failover")) g.failbackEnabled else false,
                g.fastEnabled,
                if (g.fastEnabled) g.fastIntervalLevel else 0,
                if (g.fastEnabled) g.fastC1Enabled else false,
                if (g.fastEnabled and g.fastC1Enabled) g.fastC1Count else 0,
                if (g.fastEnabled) g.fastC2Enabled else false,
                if (g.fastEnabled and g.fastC2Enabled) g.fastC2Window else 0,
                if (g.fastEnabled and g.fastC2Enabled) g.fastC2Limit else 0,
                if (g.fastEnabled) g.fastC3Enabled else false,
                if (g.fastEnabled and g.fastC3Enabled) g.fastC3Window else 0,
                if (g.fastEnabled and g.fastC3Enabled) g.fastC3RttMs else 0,
            }));
            if (eq(g.strategy, "manual")) {
                try manual_list.append(a, try auth.hash(a, .{ g.balancerTag, g.selectedTag }));
            }
        }
        result.balancersSig = try auth.hash(a, bal_list.items);
        result.manualOverridesSig = try auth.hash(a, manual_list.items);
        result.observatorySig = try auth.hash(a, p.observatory);
        for (result.rows.values()) |*row| {
            row.scope.targets = row.targets.items;
            if (row.scope.mode == 0) row.scope.defaultTag = "direct";
            if (eq(row.scope.inboundTag, "redir-in")) {
                row.scope.defaultTag = main_tag;
                row.endpoints = endpoint;
            }
        }
        for (p.routing.trees) |tree| {
            var endpoint_keys: std.ArrayList(Text) = .empty;
            var dat = false;
            for (tree.entries) |e| {
                if (result.endpoints.get(e.outboundTag)) |key| try endpoint_keys.append(a, key);
                var uses_dat = false;
                for (e.domain) |d| if (std.mem.startsWith(u8, d, "geosite:")) {
                    uses_dat = true;
                };
                for (e.ip) |ip| if (std.mem.startsWith(u8, ip, "geoip:")) {
                    uses_dat = true;
                };
                dat = dat or uses_dat;
                // Include preset expansion and both halves of an OR rule.
                // Endpoint configuration changes alone do not rewrite rules.
                if (result.rows.getPtr(tree.cardId)) |origin| {
                    if (origin.rules.getPtr(e.ruleId)) |sig| {
                        sig.* = try auth.hash(a, .{ sig.*, e, if (uses_dat) p.rulesetRev else "" });
                    }
                }
            }
            const key = try auth.hash(a, .{ tree.entries, if (dat) p.rulesetRev else "", p.xrayListsDigest });
            const endpoint_key = try auth.hash(a, endpoint_keys.items);
            try result.trees.put(a, tree.inboundTag, key);
            // Record the compiled routing signature on the tree's originating card row.
            if (result.rows.getPtr(tree.cardId)) |origin| origin.routing = key;
            for (tree.owners) |owner| {
                const row = result.rows.getPtr(owner) orelse continue;
                row.routing = key;
                row.endpoints = endpoint_key;
                row.scope.defaultTag = tree.entries[tree.entries.len - 1].outboundTag;
            }
        }
        const dns = p.routing.dns;
        result.ordinary = try recordSet(a, dns.ordinary, p.rulesetRev, &result.rows);
        // B20 writes regular.tokens from non-OD sources only. Removing
        // the last such owner can leave both ordinary and dynamic intact.
        var od_cards: std.StringHashMapUnmanaged(void) = .empty;
        for (dns.contributors) |id| try od_cards.put(a, id, {});
        for (dns.ordinary) |item| {
            for (item.sources) |source| {
                if (!od_cards.contains(source.cardId)) {
                    try result.regular.put(a, item.token, "");
                    break;
                }
            }
        }
        result.dynamic = try recordSet(a, dns.dynamic, p.rulesetRev, &result.rows);
        result.fixed = try recordSet(a, dns.static, p.rulesetRev, &result.rows);
        return result;
    }
};

fn changedRules(a: Allocator, old: ?Row, next: ?Row) ![]const Text {
    var ids: std.ArrayList(Text) = .empty;
    if (old) |before| {
        for (before.rules.keys(), before.rules.values(), 0..) |id, value, i| {
            const j = if (next) |after| after.rules.getIndex(id) else null;
            if (j == null or i != j.? or !eq(value, next.?.rules.values()[j.?])) try ids.append(a, id);
        }
    }
    if (next) |after| {
        for (after.rules.keys()) |id| if (old == null or !old.?.rules.contains(id)) try ids.append(a, id);
    }
    return ids.items;
}

fn compareRow(a: Allocator, id: Text, old: ?Row, next: ?Row, actions: *Actions) !?DeviceChange {
    var notes: std.ArrayList(Text) = .empty;
    if (old != null and next != null) {
        const l = old.?;
        const r = next.?;
        const shifted = l.scope.ipv4Priority != r.scope.ipv4Priority or l.scope.ipv6Priority != r.scope.ipv6Priority;
        const gate_changed = !eq(l.kernel4, r.kernel4) or !eq(l.kernel6, r.kernel6);
        if (shifted or gate_changed) actions.firewall = true;
        if (shifted) try notes.append(a, "匹配优先级或生效地址族变化");
        if (gate_changed) try notes.append(a, "来源、门闸或入口变化");
        if (!eq(l.routing, r.routing)) try notes.append(a, "当前入站的有序路由变化");
        if (!eq(l.endpoints, r.endpoints)) try notes.append(a, "出站绑定或节点配置变化");
        if (actions.demandPool and (l.consumes_pool or r.consumes_pool))
            try notes.append(a, "共享的按需候选集合变化");
        if (actions.dns and (l.projected or r.projected) and
            (actions.dnsPolicy or !eq(l.routing, r.routing)))
            try notes.append(a, "域名投射或 DNS 策略变化");
        if (l.scope.active != r.scope.active) try notes.append(a, if (r.scope.active) "启用" else "暂停或休眠");
        if (notes.items.len == 0 and (!eq(l.body, r.body) or l.scope.position != r.scope.position))
            try notes.append(a, "展示信息、确认状态或保留配置变化");
    } else {
        if ((next orelse old.?).scope.active) actions.firewall = true;
        try notes.append(a, if (next == null) "删除设备" else "新增设备");
    }
    if (notes.items.len == 0) return null;
    return .{ .id = id, .name = (next orelse old.?).name, .before = if (old) |r| r.scope else null, .after = if (next) |r| r.scope else null, .changes = notes.items, .ruleIds = try changedRules(a, old, next) };
}

fn sameLayout(a: Allocator, before: kernel.Family, after: kernel.Family, six: bool) !bool {
    const layout = @import("shunt_dual.zig").managedLayout;
    const old = try layout(a, before, six);
    const new = try layout(a, after, six);
    if (old.len != new.len) return false;
    for (old, new) |l, r| if (!eq(l, r)) return false;
    return true;
}

fn xrayNativeMain(p: *const compiled.Plan) bool {
    for (p.outbounds) |o| {
        if (eq(o.nodeId, p.mainId)) {
            return ctx.includes(&.{ "ss", "v2ray", "xray", "trojan", "hysteria2", "mieru", "chain" }, o.protocol);
        }
    }
    return false;
}

fn sidecarNeedsCold(left: *const compiled.Plan, right: *const compiled.Plan, l_helpers: Index, r_helpers: Index) bool {
    var l_any_count: usize = 0;
    var r_any_count: usize = 0;
    var any_overlap: usize = 0;
    var any_same_all = true;
    for (left.sidecars) |s| {
        if (!eq(s.protocol, "anytls")) continue;
        l_any_count += 1;
        if (r_helpers.get(s.nodeId)) |rk| {
            any_overlap += 1;
            const lk = l_helpers.get(s.nodeId) orelse "";
            if (!eq(lk, rk)) any_same_all = false;
        }
    }
    for (right.sidecars) |s| {
        if (eq(s.protocol, "anytls")) r_any_count += 1;
    }
    const any_reused = l_any_count > 0 and l_any_count == r_any_count and any_overlap == l_any_count and any_same_all;
    // Shared anytls-zig process cannot keep an existing node's loopback port
    // stable while adding/removing another node in the same process group.
    if (any_overlap > 0 and !any_reused) return true;

    var new_ssr: usize = 0;
    var new_tuic: usize = 0;
    for (right.sidecars) |s| {
        const lk = l_helpers.get(s.nodeId);
        const rk = r_helpers.get(s.nodeId) orelse "";
        const reused = lk != null and eq(lk.?, rk);
        if (reused) continue;
        if (eq(s.protocol, "ssr")) new_ssr += 1 else if (eq(s.protocol, "tuic")) new_tuic += 1;
    }
    const new_any_proc: usize = if (r_any_count > 0 and !any_reused) 1 else 0;
    const peak_ssr = left.resources.ssr + new_ssr;
    const peak_tuic = left.resources.tuic + new_tuic;
    const peak_procs = left.resources.sidecarProcesses + new_ssr + new_tuic + new_any_proc;
    const lim = right.resources.limits;
    const abi_ssr: usize = if (@sizeOf(usize) == 4) 2 else 3;
    const abi_tuic: usize = if (@sizeOf(usize) == 4) 1 else 2;
    if (peak_ssr > abi_ssr or peak_tuic > abi_tuic) return true;
    if (peak_ssr > lim.maxSsr or peak_tuic > lim.maxTuic) return true;
    if (lim.maxSidecarProcesses) |m| if (peak_procs > m) return true;
    return false;
}

pub fn compare(a: Allocator, running: *const compiled.Compiled, candidate: *const compiled.Compiled, prev: auth.Stamp, next: auth.Stamp) !Change {
    const l = try Projection.init(a, running, prev);
    const r = try Projection.init(a, candidate, next);
    const left = &running.plan;
    const right = &candidate.plan;
    var actions = Actions{
        .main = left.mainMode != right.mainMode or !eq(left.mainId, right.mainId) or !eq(left.mainOutboundTag, right.mainOutboundTag),
        .listeners = !sameMap(l.listeners, r.listeners),
        .setLayout = !try sameLayout(a, left.ipv4, right.ipv4, false) or !try sameLayout(a, left.ipv6, right.ipv6, true),
        .observatory = !eq(l.observatorySig, r.observatorySig),
        .balancers = !eq(l.balancersSig, r.balancersSig),
        .endpoints = !sameMap(l.endpoints, r.endpoints),
        .sidecars = !sameMap(l.helpers, r.helpers),
        .chains = !sameMap(l.chains, r.chains),
        .dnsPolicy = !eq(left.capabilities.dnsPlan, right.capabilities.dnsPlan) or left.dnsFilterAAAA != right.dnsFilterAAAA,
        .demandPool = !sameMap(l.dynamic, r.dynamic) or !sameMap(l.fixed, r.fixed),
        .routing = !sameMap(l.trees, r.trees) or !eq(l.balancersSig, r.balancersSig) or !eq(l.manualOverridesSig, r.manualOverridesSig) or !eq(l.observatorySig, r.observatorySig) or !eq(left.mainOutboundTag, right.mainOutboundTag) or (left.localSocks.enabled and right.localSocks.enabled and !eq(left.localSocks.mode, right.localSocks.mode)),
        .staticSets = !sameMap(l.fixed, r.fixed),
        .firewall = left.routerProxy != right.routerProxy or left.dnsHijack != right.dnsHijack or left.localSocks.enabled != right.localSocks.enabled or (right.localSocks.enabled and (left.localSocks.port != right.localSocks.port or !eq(left.localSocks.scope, right.localSocks.scope) or left.localSocks.ipv6 != right.localSocks.ipv6)),
        .dns = !sameMap(l.dynamic, r.dynamic) or !sameMap(l.ordinary, r.ordinary) or !sameMap(l.regular, r.regular) or
            !eq(left.capabilities.dnsPlan, right.capabilities.dnsPlan) or left.dnsFilterAAAA != right.dnsFilterAAAA or
            left.routing.dns.filterOnDemandAAAA != right.routing.dns.filterOnDemandAAAA or
            left.routerProxy != right.routerProxy or
            !eq(left.xrayListsDigest, right.xrayListsDigest),
    };
    var it = l.endpoints.iterator();
    while (it.next()) |entry| {
        if (r.endpoints.get(entry.key_ptr.*)) |other| {
            if (!eq(entry.value_ptr.*, other)) actions.replaced = true;
        }
    }
    var devices: std.ArrayList(DeviceChange) = .empty;
    var changed: usize = 0;
    for (r.rows.keys(), r.rows.values()) |id, after| {
        if (try compareRow(a, id, l.rows.get(id), after, &actions)) |d| {
            changed += d.ruleIds.len;
            try devices.append(a, d);
        }
    }
    for (l.rows.keys(), l.rows.values()) |id, before| {
        if (r.rows.contains(id)) continue;
        const deleted = (try compareRow(a, id, before, null, &actions)).?;
        changed += deleted.ruleIds.len;
        try devices.append(a, deleted);
    }
    const mode_changed = left.mainMode != right.mainMode;
    const uses_xray_left = left.mainMode == 7 or left.resources.xrayCards > 0 or left.activeGroups > 0;
    const uses_xray_right = right.mainMode == 7 or right.resources.xrayCards > 0 or right.activeGroups > 0;
    const left_is_xray = uses_xray_left or xrayNativeMain(left);
    const right_is_xray = uses_xray_right or xrayNativeMain(right);
    const core_kind_changed = left_is_xray != right_is_xray;
    const non_xray_main = !mode_changed and !left_is_xray and !right_is_xray and (actions.main or actions.endpoints);
    const sidecar_cold = actions.sidecars and sidecarNeedsCold(left, right, l.helpers, r.helpers);
    const tier = actions.tier(mode_changed or core_kind_changed or non_xray_main or sidecar_cold);
    if (tier != 0 and devices.items.len == 0) try devices.append(a, .{
        .id = "__system__",
        .name = "系统服务",
        .before = null,
        .after = null,
        .changes = &.{"主模式、系统出口或解析服务变化"},
        .ruleIds = &.{},
    });
    var services: std.ArrayList(Text) = .empty;
    if (actions.dns or actions.setLayout) {
        if (!eq(left.capabilities.dnsPlan, right.capabilities.dnsPlan)) try services.append(a, resolverName(left.capabilities.dnsPlan));
        try services.append(a, resolverName(right.capabilities.dnsPlan));
    }
    if (actions.firewall or actions.setLayout or actions.staticSets or !sameMap(l.dynamic, r.dynamic)) try services.append(a, "防火墙与地址集合");
    if (actions.main or actions.listeners or actions.setLayout or actions.observatory or actions.endpoints or actions.routing) try services.append(a, "代理核心");
    if (actions.sidecars) try services.append(a, "旁路进程");
    return .{ .tier = tier, .changedServices = services.items, .actions = actions, .affectedDevices = devices.items, .changedRuleCount = changed, .hasAnyDiff = tier > 0 or !eq(prev.document, next.document) };
}

fn resolverName(name: Text) Text {
    return if (eq(name, "smartdns")) "SmartDNS" else "ChinaDNS-NG";
}

test "switching selected_member on native manual balancer group is Tier 1 routing only" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const base_tpl =
        \\{{
        \\  "mainMode": 7, "mainId": "1", "rulesetRev": "r1", "proxyIpv6": false,
        \\  "capabilities": {{"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":2,"dnsGroupsMax":20,"supportedSidecars":["tuic","anytls","ssr"],"unsupportedProtocols":[]}},
        \\  "presets": [],
        \\  "nodes": [
        \\    {{"id":"1","type":4,"name":"HK 01","group":"airportA","identity":"id_1"}},
        \\    {{"id":"2","type":4,"name":"HK 02","group":"airportA","identity":"id_2"}}
        \\  ],
        \\  "profiles": {{
        \\    "version": 2, "rev": {d}, "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":true,"quic_block":true}},
        \\    "main_target": {{"kind":"group","group_id":"grp_m"}},
        \\    "node_groups": [
        \\      {{"id":"grp_m","name":"Manual HK","strategy":"manual",
        \\       "members":[{{"node_id":"1","identity":"id_1"}},{{"node_id":"2","identity":"id_2"}}],
        \\       "selected_member":{{"node_id":"{s}","identity":"{s}"}}}}
        \\    ],
        \\    "devices": [],
        \\    "remaining_xray": {{
        \\      "rules": [], "default_target": {{"kind":"main"}}, "outbound_order": ["main"], "global_ack": false, "global_ack_digest": ""
        \\    }}
        \\  }}
        \\}}
    ;
    const raw_l = try std.fmt.allocPrint(a, base_tpl, .{ @as(u32, 1), "1", "id_1" });
    const raw_r = try std.fmt.allocPrint(a, base_tpl, .{ @as(u32, 2), "2", "id_2" });
    const snap_l = try std.json.parseFromSliceLeaky(Value, a, raw_l, .{});
    const snap_r = try std.json.parseFromSliceLeaky(Value, a, raw_r, .{});
    const cl = switch (try compiled.build(a, snap_l)) {
        .compiled => |c| c,
        .failure => return error.TestUnexpectedResult,
    };
    const cr = switch (try compiled.build(a, snap_r)) {
        .compiled => |c| c,
        .failure => return error.TestUnexpectedResult,
    };
    const sl = try auth.stamp(a, snap_l, &cl);
    const sr = try auth.stamp(a, snap_r, &cr);
    const diff = try compare(a, &cl, &cr, sl, sr);
    try std.testing.expectEqual(@as(u8, 1), diff.tier);
    try std.testing.expect(diff.actions.routing);
    try std.testing.expect(!diff.actions.balancers);
    try std.testing.expect(!diff.actions.observatory);
    try std.testing.expect(!diff.actions.endpoints);
    try std.testing.expect(!diff.actions.main);
}

test "node to vnode and vnode to node switches are Tier 2 hot-reload" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tpl =
        \\{{
        \\  "mainMode": 7, "mainId": "1", "rulesetRev": "r1", "proxyIpv6": false,
        \\  "capabilities": {{"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":2,"dnsGroupsMax":20,"supportedSidecars":["tuic","anytls","ssr"],"unsupportedProtocols":[]}},
        \\  "presets": [],
        \\  "nodes": [
        \\    {{"id":"1","type":4,"name":"HK 01","group":"airportA","identity":"id_1"}},
        \\    {{"id":"2","type":4,"name":"HK 02","group":"airportA","identity":"id_2"}},
        \\    {{"id":"3","type":4,"name":"HK 03","group":"airportA","identity":"id_3"}}
        \\  ],
        \\  "profiles": {{
        \\    "version": 2, "rev": {d}, "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":true,"quic_block":true}},
        \\    {s}
        \\    "node_groups": [
        \\      {{"id":"grp_a","name":"Auto HK","strategy":"least_load",
        \\       "members":[{{"node_id":"1","identity":"id_1"}},{{"node_id":"2","identity":"id_2"}}]}},
        \\      {{"id":"grp_b","name":"Ping HK","strategy":"least_ping",
        \\       "members":[{{"node_id":"2","identity":"id_2"}},{{"node_id":"3","identity":"id_3"}}]}}
        \\    ],
        \\    "devices": [],
        \\    "remaining_xray": {{
        \\      "rules": [], "default_target": {{"kind":"main"}}, "outbound_order": ["main"], "global_ack": false, "global_ack_digest": ""
        \\    }}
        \\  }}
        \\}}
    ;
    const raw_node = try std.fmt.allocPrint(a, tpl, .{ @as(u32, 1), "" });
    const raw_va = try std.fmt.allocPrint(a, tpl, .{ @as(u32, 2), "\"main_target\": {\"kind\":\"group\",\"group_id\":\"grp_a\"}," });
    const raw_vb = try std.fmt.allocPrint(a, tpl, .{ @as(u32, 3), "\"main_target\": {\"kind\":\"group\",\"group_id\":\"grp_b\"}," });

    const s_node = try std.json.parseFromSliceLeaky(Value, a, raw_node, .{});
    const s_va = try std.json.parseFromSliceLeaky(Value, a, raw_va, .{});
    const s_vb = try std.json.parseFromSliceLeaky(Value, a, raw_vb, .{});

    const c_node = switch (try compiled.build(a, s_node)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c_va = switch (try compiled.build(a, s_va)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c_vb = switch (try compiled.build(a, s_vb)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };

    const st_node = try auth.stamp(a, s_node, &c_node);
    const st_va = try auth.stamp(a, s_va, &c_va);
    const st_vb = try auth.stamp(a, s_vb, &c_vb);

    const d1 = try compare(a, &c_node, &c_va, st_node, st_va);
    try std.testing.expectEqual(@as(u8, 2), d1.tier);
    try std.testing.expect(d1.actions.routing and d1.actions.observatory and d1.actions.balancers);

    const d2 = try compare(a, &c_va, &c_vb, st_va, st_vb);
    try std.testing.expectEqual(@as(u8, 2), d2.tier);
    try std.testing.expect(d2.actions.routing and d2.actions.observatory and d2.actions.balancers);

    const d3 = try compare(a, &c_va, &c_node, st_va, st_node);
    try std.testing.expectEqual(@as(u8, 2), d3.tier);
    try std.testing.expect(d3.actions.routing and d3.actions.observatory and d3.actions.balancers);
}

test "changing capabilities.dnsHijack is Tier 2 firewall-only hot-reload" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tpl =
        \\{{
        \\  "mainMode": 7, "mainId": "1", "rulesetRev": "r1", "proxyIpv6": false,
        \\  "capabilities": {{"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsHijack":{d},"dnsPlan":"chinadns-ng","dnsGroupsUsed":2,"dnsGroupsMax":20,"supportedSidecars":["tuic","anytls","ssr"],"unsupportedProtocols":[]}},
        \\  "presets": [],
        \\  "nodes": [{{"id":"1","type":4,"name":"HK 01","group":"airportA","identity":"id_1"}}],
        \\  "profiles": {{
        \\    "version": 2, "rev": 1, "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":true,"quic_block":true}},
        \\    "devices": [],
        \\    "remaining_xray": {{
        \\      "rules": [], "default_target": {{"kind":"main"}}, "outbound_order": ["main"], "global_ack": false, "global_ack_digest": ""
        \\    }}
        \\  }}
        \\}}
    ;
    const raw_1 = try std.fmt.allocPrint(a, tpl, .{@as(u8, 1)});
    const raw_2 = try std.fmt.allocPrint(a, tpl, .{@as(u8, 2)});
    const raw_0 = try std.fmt.allocPrint(a, tpl, .{@as(u8, 0)});
    const s1 = try std.json.parseFromSliceLeaky(Value, a, raw_1, .{});
    const s2 = try std.json.parseFromSliceLeaky(Value, a, raw_2, .{});
    const s0 = try std.json.parseFromSliceLeaky(Value, a, raw_0, .{});
    const c1 = switch (try compiled.build(a, s1)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c2 = switch (try compiled.build(a, s2)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c0 = switch (try compiled.build(a, s0)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const st1 = try auth.stamp(a, s1, &c1);
    const st2 = try auth.stamp(a, s2, &c2);
    const st0 = try auth.stamp(a, s0, &c0);

    for ([_]Change{ try compare(a, &c1, &c2, st1, st2), try compare(a, &c2, &c0, st2, st0) }) |d| {
        try std.testing.expectEqual(@as(u8, 2), d.tier);
        try std.testing.expect(d.actions.firewall);
        try std.testing.expect(!d.actions.dns);
        try std.testing.expect(!d.actions.routing);
        try std.testing.expect(!d.actions.setLayout);
    }
}

test "changing capabilities.sniffOverride or active sniffExclude triggers Tier 4 listener rebuild" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tpl =
        \\{{
        \\  "mainMode": 7, "mainId": "1", "rulesetRev": "r1", "proxyIpv6": false,
        \\  "capabilities": {{"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"sniffOverride":{s},"sniffExclude":{s},"dnsPlan":"chinadns-ng","dnsGroupsUsed":2,"dnsGroupsMax":20,"supportedSidecars":["tuic","anytls","ssr"],"unsupportedProtocols":[]}},
        \\  "presets": [],
        \\  "nodes": [{{"id":"1","type":4,"name":"HK 01","group":"airportA","identity":"id_1"}}],
        \\  "profiles": {{
        \\    "version": 2, "rev": 1, "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":true,"quic_block":true}},
        \\    "devices": [],
        \\    "remaining_xray": {{
        \\      "rules": [], "default_target": {{"kind":"main"}}, "outbound_order": ["main"], "global_ack": false, "global_ack_digest": ""
        \\    }}
        \\  }}
        \\}}
    ;
    const raw_on_empty = try std.fmt.allocPrint(a, tpl, .{ "true", "[]" });
    const raw_on_custom = try std.fmt.allocPrint(a, tpl, .{ "true", "[\"example.com\"]" });
    const raw_off_empty = try std.fmt.allocPrint(a, tpl, .{ "false", "[]" });
    const raw_off_custom = try std.fmt.allocPrint(a, tpl, .{ "false", "[\"example.com\"]" });

    const s_on_e = try std.json.parseFromSliceLeaky(Value, a, raw_on_empty, .{});
    const s_on_c = try std.json.parseFromSliceLeaky(Value, a, raw_on_custom, .{});
    const s_off_e = try std.json.parseFromSliceLeaky(Value, a, raw_off_empty, .{});
    const s_off_c = try std.json.parseFromSliceLeaky(Value, a, raw_off_custom, .{});

    const c_on_e = switch (try compiled.build(a, s_on_e)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c_on_c = switch (try compiled.build(a, s_on_c)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c_off_e = switch (try compiled.build(a, s_off_e)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c_off_c = switch (try compiled.build(a, s_off_c)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };

    try std.testing.expect(!c_on_e.plan.listeners[0].routeOnly);
    try std.testing.expect(c_off_e.plan.listeners[0].routeOnly);

    const st_on_e = try auth.stamp(a, s_on_e, &c_on_e);
    const st_on_c = try auth.stamp(a, s_on_c, &c_on_c);
    const st_off_e = try auth.stamp(a, s_off_e, &c_off_e);
    const st_off_c = try auth.stamp(a, s_off_c, &c_off_c);

    const d_toggle = try compare(a, &c_on_e, &c_off_e, st_on_e, st_off_e);
    try std.testing.expectEqual(@as(u8, 4), d_toggle.tier);
    try std.testing.expect(d_toggle.actions.listeners);

    const d_excl_on = try compare(a, &c_on_e, &c_on_c, st_on_e, st_on_c);
    try std.testing.expectEqual(@as(u8, 4), d_excl_on.tier);
    try std.testing.expect(d_excl_on.actions.listeners);

    const d_excl_off = try compare(a, &c_off_e, &c_off_c, st_off_e, st_off_c);
    try std.testing.expectEqual(@as(u8, 0), d_excl_off.tier);
    try std.testing.expect(!d_excl_off.actions.listeners);
}

test "localSocks mode toggle is Tier 1 routing while port, scope, auth, or enable changes trigger Tier 4" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tpl =
        \\{{
        \\  "mainMode": 7, "mainId": "1", "rulesetRev": "r1", "proxyIpv6": false,
        \\  "capabilities": {{"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"ip6tables":true,"localSocks":{s},"dnsPlan":"chinadns-ng","dnsGroupsUsed":2,"dnsGroupsMax":20,"supportedSidecars":["tuic","anytls","ssr"],"unsupportedProtocols":[]}},
        \\  "presets": [],
        \\  "nodes": [{{"id":"1","type":4,"name":"HK 01","group":"airportA","identity":"id_1"}}],
        \\  "profiles": {{
        \\    "version": 2, "rev": 1, "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":true,"quic_block":true}},
        \\    "devices": [],
        \\    "remaining_xray": {{
        \\      "rules": [], "default_target": {{"kind":"main"}}, "outbound_order": ["main"], "global_ack": false, "global_ack_digest": ""
        \\    }}
        \\  }}
        \\}}
    ;
    const raw_off = try std.fmt.allocPrint(a, tpl, .{"{\"enabled\":false}"});
    const raw_lan_proxy = try std.fmt.allocPrint(a, tpl, .{"{\"enabled\":true,\"port\":10808,\"scope\":\"lan\",\"mode\":\"proxy\"}"});
    const raw_lan_direct = try std.fmt.allocPrint(a, tpl, .{"{\"enabled\":true,\"port\":10808,\"scope\":\"lan\",\"mode\":\"direct\"}"});
    const raw_wan_direct = try std.fmt.allocPrint(a, tpl, .{"{\"enabled\":true,\"port\":10808,\"scope\":\"wan\",\"mode\":\"direct\",\"user\":\"u\",\"pass\":\"p\"}"});

    const s_off = try std.json.parseFromSliceLeaky(Value, a, raw_off, .{});
    const s_lp = try std.json.parseFromSliceLeaky(Value, a, raw_lan_proxy, .{});
    const s_ld = try std.json.parseFromSliceLeaky(Value, a, raw_lan_direct, .{});
    const s_wd = try std.json.parseFromSliceLeaky(Value, a, raw_wan_direct, .{});

    const c_off = switch (try compiled.build(a, s_off)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c_lp = switch (try compiled.build(a, s_lp)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c_ld = switch (try compiled.build(a, s_ld)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const c_wd = switch (try compiled.build(a, s_wd)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };

    const st_off = try auth.stamp(a, s_off, &c_off);
    const st_lp = try auth.stamp(a, s_lp, &c_lp);
    const st_ld = try auth.stamp(a, s_ld, &c_ld);
    const st_wd = try auth.stamp(a, s_wd, &c_wd);

    const d_en = try compare(a, &c_off, &c_lp, st_off, st_lp);
    try std.testing.expectEqual(@as(u8, 4), d_en.tier);
    try std.testing.expect(d_en.actions.listeners and d_en.actions.firewall);

    const d_mode = try compare(a, &c_lp, &c_ld, st_lp, st_ld);
    try std.testing.expectEqual(@as(u8, 1), d_mode.tier);
    try std.testing.expect(d_mode.actions.routing and !d_mode.actions.listeners and !d_mode.actions.firewall);

    const d_scope = try compare(a, &c_ld, &c_wd, st_ld, st_wd);
    try std.testing.expectEqual(@as(u8, 4), d_scope.tier);
    try std.testing.expect(d_scope.actions.listeners and d_scope.actions.firewall);
}
