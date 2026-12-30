//! One family projection for nat, mangle and filter. Match the source once
//! before testing any port or destination. A failed gate ends that branch.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const profile = @import("shunt_profile.zig");
const Text = ctx.Text;
const Value = ctx.Value;
const Allocator = ctx.Allocator;
const eq = ctx.eq;
const get = ctx.get;
const Log = ctx.Log;
const Capabilities = ctx.Capabilities;
const remaining = "remaining_xray";

pub const Source = struct { kind: Text, ip: Text = "", mac: Text = "" };
const Decision = struct { set: Text, forward: bool };
const white = Decision{ .set = "white_list", .forward = false };
const black = Decision{ .set = "black_list", .forward = true };
const proxy = Decision{ .set = "all", .forward = true };
const direct = Decision{ .set = "all", .forward = false };
const gfw = Decision{ .set = "gfwlist", .forward = true };

fn policy(mode: u8, gate: Value) []const Decision {
    const target = if (mode == 7) get(gate, "ingress_mode") else "";
    if (eq(target, "on_demand")) return &.{ white, black, .{ .set = "ondemand", .forward = true }, direct };
    if (eq(target, "all")) return &.{ white, proxy };
    return switch (mode) {
        0 => &.{direct},
        1 => &.{ white, black, gfw, direct },
        2, 3, 7 => &.{ white, black, .{ .set = "chnroute", .forward = false }, proxy },
        5 => &.{ white, proxy },
        6 => &.{ white, .{ .set = "gfwlist", .forward = false }, black, proxy },
        else => unreachable,
    };
}

pub const Entry = struct {
    deviceId: Text,
    sources: []const Source,
    mode: u8,
    gate: Value,
    terminal: bool = true,
    policy: []const Decision,
    inboundTag: Text,
    port: u16,
    tcp: enum { redirect_selected, bypass },
    udp: enum { tproxy_all, bypass },
    udp443: enum { return_then_filter, use_udp, bypass },
    filter443: enum { reject_forward, bypass },
};

pub const Family = struct {
    enabled: bool,
    reason: Text = "",
    entries: []const Entry,
    requiresUdpRoute: bool,
    needsQuicFilter: bool,
    bypassSet: Text,
    setSuffix: Text,
    routerProxy: bool = false,
    routerPort: u16 = 0,
    dnsHijackPort: u16 = 1053,
    portMiss: Text = "return",
    policyMiss: Text = "return",
};

pub const Device = struct {
    deviceId: Text,
    mode: u8,
    state: enum { active, paused, dormant, unavailable },
    ipv4: bool,
    ipv6: bool,
    ipv4Skip: Text,
    ipv6Skip: Text,
    savedSlot: ?u16,
};

pub const Listener = struct {
    inboundTag: Text,
    port: u16,
    owners: []const Text,
    ipv4: bool,
    ipv6: bool,
    tcp: bool = true,
    udp: bool,
    routeOnly: bool,
    followRedirect: bool,
    protocol: Text,
};

const Group = struct {
    tag: Text,
    port: u16,
    owners: std.ArrayList(Text) = .empty,
    ipv4: bool = false,
    ipv6: bool = false,
};

pub const Slot = struct {
    deviceId: Text,
    requested: ?u16,
    port: ?u16,
    active: bool,
};

const Slots = struct {
    const first = 3341;
    const last = 3399;
    const Bits = std.StaticBitSet(last - first + 1);
    byId: std.StringArrayHashMapUnmanaged(Slot) = .empty,
    taken: Bits = .initEmpty(),
    busy: Bits = .initEmpty(),
    shared_busy: bool = false,
    pin_busy: bool = false,

    fn store(self: *Slots, a: Allocator, id: Text, port: u16) !void {
        if (port < first or port > last or self.taken.isSet(port - first) or self.byId.contains(id))
            return error.InvalidSlots;
        self.taken.set(port - first);
        try self.byId.put(a, id, .{ .deviceId = id, .requested = port, .port = port, .active = false });
    }

    fn init(a: Allocator, input: Value, devices: []const Device, log: *Log) !Slots {
        var slots = Slots{};
        if (input.object.get("occupiedPorts")) |ports| {
            if (ports != .array) return error.InvalidSlots;
            for (ports.array.items) |item| {
                const port = try ctx.count(item);
                if (port == 0 or port > 65535) return error.InvalidSlots;
                if (port >= first and port <= last) slots.busy.set(port - first);
                if (port == 3333) slots.shared_busy = true;
                if (port == 3335) slots.pin_busy = true;
            }
        }
        // A previously allocated port keeps its owner even when that device
        // sleeps. A deleted owner's saved slot is reserved until B10 drains it.
        if (input.object.get("slots")) |map| {
            if (map != .object) return error.InvalidSlots;
            for (map.object.keys(), map.object.values()) |id, n| {
                if (id.len == 0 or id.len > 64) return error.InvalidSlots;
                for (id) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return error.InvalidSlots;
                const port = std.math.cast(u16, try ctx.count(n)) orelse return error.InvalidSlots;
                try slots.store(a, id, port);
            }
        }
        for (devices) |d| {
            // A confirmed local binding wins over the original profile hint,
            // including after a reassignment. Never evict a sleeping owner.
            if (d.savedSlot) |port| {
                if (port < first or port > last) return error.InvalidSlots;
                if (slots.byId.get(d.deviceId)) |prev| {
                    if (prev.port != port) try log.warn(.{ .code = "slot_local", .deviceId = d.deviceId, .used = prev.port.?, .message = "沿用本机已提交的槽位，忽略过期的档案端口。" });
                } else if (slots.taken.isSet(port - first)) {
                    try log.warn(.{ .code = "slot_reserved", .deviceId = d.deviceId, .used = port, .message = "档案端口已分配给其他设备，不能覆盖原有绑定。" });
                } else try slots.store(a, d.deviceId, port);
            }
            if (d.state != .active or d.mode != 7) continue;
            const item = try slots.byId.getOrPut(a, d.deviceId);
            if (!item.found_existing) item.value_ptr.* = .{
                .deviceId = d.deviceId,
                .requested = null,
                .port = null,
                .active = true,
            };
            item.value_ptr.active = true;
        }
        const Order = struct {
            keys: []const Text,
            pub fn lessThan(s: @This(), x: usize, y: usize) bool {
                return std.mem.lessThan(u8, s.keys[x], s.keys[y]);
            }
        };
        slots.byId.sort(Order{ .keys = slots.byId.keys() });
        slots.taken.setUnion(slots.busy);
        for (slots.byId.values()) |*slot| {
            if (!slot.active) continue;
            if (slot.requested) |port| {
                if (!slots.busy.isSet(port - first)) continue;
                try log.warn(.{ .code = "slot_reassigned", .deviceId = slot.deviceId, .used = port, .message = "原槽位被占用，试选空闲端口。未释放或结束占用者。" });
            }
            const free = slots.taken.complement().findFirstSet() orelse {
                slot.port = null;
                try log.fail(.{ .code = "slot_exhausted", .deviceId = slot.deviceId, .used = slots.taken.count(), .limit = last - first + 1, .message = "3341–3399 已全部分配、保留或被占用，无法创建专属监听。" });
                continue;
            };
            slots.taken.set(free);
            slot.port = @intCast(first + free);
        }
        return slots;
    }
};

pub const Projection = struct {
    effective: Value,
    devices: []const Device,
    slots: []const Slot,
    ipv4: Family,
    ipv6: Family,
    listeners: []const Listener,
    kernelCards: usize,
    xrayCards: usize,
    listenerFds: usize,
};

const Builder = struct {
    a: Allocator,
    main: u8,
    slots: Slots,
    groups: std.StringArrayHashMapUnmanaged(Group) = .empty,
    v4: std.ArrayList(Entry) = .empty,
    v6: std.ArrayList(Entry) = .empty,
    udp6_downgraded: bool = false,

    fn add(self: *Builder, card: Value, id: Text, mode: u8, gate: Value, v4: bool, v6: bool, fallback: bool, caps: Capabilities) !void {
        const fwd = mode != 0;
        const pin = !fallback and mode != 7;
        const dedicated = !fallback and mode == 7;
        const tag: Text = if (!fwd) "" else if (dedicated)
            try std.mem.concat(self.a, u8, &.{ "in_", id })
        else if (self.main != 7) "redir-in" else if (pin) "direct-main-in" else "tproxy-in";
        const port: u16 = if (!fwd) 0 else if (dedicated) self.slots.byId.get(id).?.port orelse 0 else if (eq(tag, "direct-main-in")) 3335 else 3333;
        if (port != 0) {
            const item = try self.groups.getOrPut(self.a, tag);
            if (!item.found_existing) item.value_ptr.* = .{ .tag = tag, .port = port };
            const group = item.value_ptr;
            try group.owners.append(self.a, id);
            group.ipv4 = group.ipv4 or v4;
            group.ipv6 = group.ipv6 or v6;
        }
        const udp = fwd and gate.object.get("udp").?.bool;
        const block = fwd and gate.object.get("quic_block").?.bool;
        const default_sources = [_]Source{.{ .kind = "default" }};
        var entry = Entry{
            .deviceId = id,
            .mode = mode,
            .gate = gate,
            .sources = &default_sources,
            .inboundTag = tag,
            .port = port,
            .policy = policy(mode, gate),
            .tcp = if (fwd) .redirect_selected else .bypass,
            .udp = if (udp) .tproxy_all else .bypass,
            .filter443 = if (block) .reject_forward else .bypass,
            .udp443 = if (block) .return_then_filter else if (udp) .use_udp else .bypass,
        };
        if (v4) {
            if (fallback) {
                const one = try self.a.alloc(Source, 1);
                one[0] = .{ .kind = "default" };
                entry.sources = one;
            } else {
                var list: std.ArrayList(Source) = .empty;
                for (card.object.get("members").?.array.items) |m| {
                    if (!m.object.get("enabled").?.bool) continue;
                    const match = get(m, "match_mode");
                    if (!eq(match, "ip") and !caps.xtMacV4) continue;
                    try list.append(self.a, .{
                        .kind = match,
                        .ip = if (eq(match, "mac")) "" else get(m, "ip"),
                        .mac = if (eq(match, "ip")) "" else get(m, "mac"),
                    });
                }
                entry.sources = list.items;
            }
            if (entry.sources.len > 0) try self.v4.append(self.a, entry);
        }
        if (v6) {
            var entry6 = entry;
            if (entry6.udp == .tproxy_all and (!caps.tproxyV6 or !caps.policyRoutingV6)) {
                entry6.udp = .bypass;
                if (entry6.udp443 == .use_udp) entry6.udp443 = .bypass;
                self.udp6_downgraded = true;
            }
            if (fallback) {
                const one = try self.a.alloc(Source, 1);
                one[0] = .{ .kind = "default" };
                entry6.sources = one;
            } else {
                var list: std.ArrayList(Source) = .empty;
                for (card.object.get("members").?.array.items) |m| {
                    if (!m.object.get("enabled").?.bool) continue;
                    if (!eq(get(m, "ipv6_mode"), "mac")) continue;
                    try list.append(self.a, .{ .kind = "mac", .mac = get(m, "mac") });
                }
                entry6.sources = list.items;
            }
            if (entry6.sources.len > 0) try self.v6.append(self.a, entry6);
        }
    }
};

fn family(rows: []const Entry, six: bool, reason: Text, router_proxy: bool, router_port: u16, dns_hijack_port: u16) Family {
    var udp = false;
    var quic = false;
    for (rows) |entry| {
        udp = udp or entry.udp != .bypass;
        quic = quic or entry.udp443 == .return_then_filter;
    }
    const enabled = reason.len == 0;
    return .{
        .enabled = enabled,
        .reason = reason,
        .entries = rows,
        .requiresUdpRoute = udp,
        .needsQuicFilter = quic,
        .bypassSet = if (six) "ignlist6" else "ignlist",
        .setSuffix = if (six) "6" else "",
        .routerProxy = enabled and router_proxy,
        .routerPort = if (enabled and router_proxy) router_port else 0,
        .dnsHijackPort = if (enabled) dns_hijack_port else 0,
    };
}

pub fn project(a: Allocator, input: Value, doc: Value, main: u8, caps: Capabilities, reason6: Text, router_proxy: bool, log: *Log) !Projection {
    const six = reason6.len == 0;
    const cards = doc.object.get("devices").?.array.items;
    const devices = try a.alloc(Device, cards.len);
    var effective = try doc.object.cloneWithAllocator(a);
    var filtered = try std.json.Array.initCapacity(a, cards.len);
    var kernel: usize = 0;
    var dedicated: usize = 0;
    for (cards, devices) |card, *d| {
        const mode: u8 = @intCast(profile.number(card.object.get("mode").?).?);
        const paused = !card.object.get("enabled").?.bool;
        const id = get(card, "id");
        const members = card.object.get("members").?.array.items;
        var enabled_members: usize = 0;
        var has_v4_member = false;
        var any_v4mac_missing = false;
        var wants6 = false;
        for (members) |m| {
            if (!m.object.get("enabled").?.bool) continue;
            enabled_members += 1;
            const ip_only = eq(get(m, "match_mode"), "ip");
            if (ip_only or caps.xtMacV4) {
                has_v4_member = true;
            } else {
                any_v4mac_missing = true;
            }
            if (eq(get(m, "ipv6_mode"), "mac")) wants6 = true;
        }
        const dormant = !paused and enabled_members == 0;
        const active = !paused and !dormant;
        const v4 = active and has_v4_member;
        const v6 = active and wants6 and six and caps.xtMacV6;
        const requested = profile.number(card.object.get("port_slot").?);
        d.* = .{
            .deviceId = id,
            .mode = mode,
            .ipv4 = v4,
            .ipv6 = v6,
            .state = if (paused) .paused else if (dormant) .dormant else if (!v4 and !v6) .unavailable else .active,
            .savedSlot = if (requested) |slot| @intCast(slot) else null,
            .ipv4Skip = if (!active or v4) "" else "xt_mac_unavailable",
            .ipv6Skip = if (!active) "" else if (!wants6) "ipv4_only" else if (!six) reason6 else if (!v6) "xt_mac_unavailable" else "",
        };
        var visible = card;
        if (active and any_v4mac_missing) try log.fail(.{ .code = "xt_mac_v4", .deviceId = id, .message = "IPv4 无法按 MAC 匹配，诊断投影继续检查后续设备和默认策略。" });
        if (active and wants6 and six and !v6) try log.warn(.{ .code = "xt_mac_v6", .deviceId = id, .message = "IPv6 无法按 MAC 匹配，本行跳过，继续检查后续设备和默认策略。" });
        if (dormant or (active and !v4 and !v6)) {
            visible.object = try card.object.cloneWithAllocator(a);
            try visible.object.put("enabled", .{ .bool = false });
        }
        filtered.appendAssumeCapacity(visible);
        if (d.state == .active) {
            if (mode == 7) dedicated += 1 else kernel += 1;
        }
    }
    try effective.put("devices", .{ .array = filtered });
    var b = Builder{ .a = a, .main = main, .slots = try Slots.init(a, input, devices, log) };
    for (cards, devices) |card, d| {
        if (d.state == .active) try b.add(card, d.deviceId, d.mode, card.object.get("gate").?, d.ipv4, d.ipv6, false, caps);
    }
    const def = doc.object.get("default_acl_mode").?;
    try b.add(doc, remaining, if (def == .string) main else 0, doc.object.get("default_gate").?, true, six, true, caps);
    const router_active = router_proxy and main != 6;
    const router_port: u16 = if (!router_active) 0 else if (main == 7) 3335 else 3333;
    if (router_active) {
        const router_tag: Text = if (main == 7) "direct-main-in" else "redir-in";
        const item = try b.groups.getOrPut(a, router_tag);
        if (!item.found_existing) item.value_ptr.* = .{ .tag = router_tag, .port = router_port };
        const group = item.value_ptr;
        try group.owners.append(a, "__router__");
        group.ipv4 = true;
        group.ipv6 = group.ipv6 or six;
    }
    const dns_hijack_port = caps.dnsHijackPort();
    const v4 = family(b.v4.items, false, "", router_active, router_port, dns_hijack_port);
    const v6 = family(b.v6.items, true, reason6, router_active, router_port, dns_hijack_port);
    if (v4.requiresUdpRoute and (!caps.tproxyV4 or !caps.policyRoutingV4)) try log.fail(.{
        .code = "udp_route_unavailable",
        .message = "IPv4 UDP 需要 TPROXY 和策略路由，当前能力不足。",
    });
    if (b.udp6_downgraded) try log.warn(.{
        .code = "udp6_route_unavailable",
        .message = "当前固件缺少 IPv6 TPROXY 或策略路由，IPv6 仅启用 TCP 透明代理（已跳过 IPv6 UDP）。",
    });
    var has_main_group = false;
    if (doc.object.get("main_target")) |mt| {
        if (mt == .object) {
            if (mt.object.get("kind")) |kv| {
                if (kv == .string and eq(kv.string, "group")) has_main_group = true;
            }
        }
    }
    const uses_xray = main == 7 or dedicated > 0 or has_main_group;
    const listeners = try a.alloc(Listener, b.groups.count());
    var fds: usize = 0;
    for (b.groups.values(), listeners) |group, *listener| {
        if ((group.port == 3333 and b.slots.shared_busy) or (group.port == 3335 and b.slots.pin_busy))
            try log.fail(.{ .code = "listener_busy", .used = group.port, .message = "固定透明入口端口已被占用。" });
        listener.* = .{
            .inboundTag = group.tag,
            .port = group.port,
            .owners = group.owners.items,
            .ipv4 = group.ipv4,
            .ipv6 = group.ipv6,
            .udp = uses_xray or v4.requiresUdpRoute or v6.requiresUdpRoute,
            .routeOnly = !caps.sniffOverride,
            .followRedirect = uses_xray,
            .protocol = if (uses_xray) "dokodemo-door" else "current-core",
        };
        fds += if (listener.udp) @as(usize, 2) else 1;
    }
    return .{ .effective = .{ .object = effective }, .devices = devices, .slots = b.slots.byId.values(), .ipv4 = v4, .ipv6 = v6, .listeners = listeners, .kernelCards = kernel, .xrayCards = dedicated, .listenerFds = fds };
}

test "policy ordering protects direct, white lists and HOM before the catch-all" {
    const empty = Value.null;
    try std.testing.expect(policy(0, empty).len == 1 and !policy(0, empty)[0].forward);
    for ([_]u8{ 1, 2, 3, 5, 6 }) |mode| {
        const steps = policy(mode, empty);
        try std.testing.expectEqualStrings("white_list", steps[0].set);
        try std.testing.expect(!steps[0].forward);
        try std.testing.expectEqualStrings("all", steps[steps.len - 1].set);
        try std.testing.expectEqual(mode != 1, steps[steps.len - 1].forward);
    }
    try std.testing.expectEqualStrings("gfwlist", policy(6, empty)[1].set);
    try std.testing.expect(!policy(6, empty)[1].forward);
    // Mode 1 PREROUTING must NEVER include router ipset (router is OUTPUT-only).
    for (policy(1, empty)) |step| {
        try std.testing.expect(!eq(step.set, "router"));
    }
}

test "IPv6 TCP stays enabled without policyRoutingV6/tproxyV6 while IPv6 UDP downgrades with warning" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const caps = Capabilities{
        .arch = "ipq32",
        .isLite = false,
        .ipv6Ready = true,
        .ipv6Deferred = false,
        .xtMacV4 = true,
        .xtMacV6 = true,
        .ipsetV6 = true,
        .ip6tables = true,
        .redirectV6 = true,
        .policyRoutingV6 = false,
        .tproxyV6 = false,
        .tproxyV4 = true,
        .policyRoutingV4 = true,
        .dnsPlan = "chinadns-ng",
        .dnsGroupsUsed = 0,
        .dnsGroupsMax = 20,
        .supportedSidecars = &.{},
        .unsupportedProtocols = &.{},
    };
    try std.testing.expectEqualStrings("", caps.v6Reason(true));

    var caps_no_redir = caps;
    caps_no_redir.redirectV6 = false;
    try std.testing.expectEqualStrings("redirect6_unavailable", caps_no_redir.v6Reason(true));

    const parsed_doc = try std.json.parseFromSlice(Value, a,
        \\{"devices":[],"default_acl_mode":"main","default_gate":{"udp":true,"quic_block":false,"ingress_mode":"chnroute"}}
    , .{});
    const parsed_input = try std.json.parseFromSlice(Value, a, "{}", .{});
    var log = Log{ .arena = a };
    const proj = try project(a, parsed_input.value, parsed_doc.value, 2, caps, caps.v6Reason(true), false, &log);

    try std.testing.expectEqual(@as(usize, 0), log.errors.items.len);
    try std.testing.expect(proj.ipv4.enabled);
    try std.testing.expect(proj.ipv4.requiresUdpRoute);
    try std.testing.expect(proj.ipv6.enabled);
    try std.testing.expectEqualStrings("", proj.ipv6.reason);
    try std.testing.expect(!proj.ipv6.requiresUdpRoute);
    try std.testing.expectEqual(@as(usize, 1), proj.ipv6.entries.len);
    try std.testing.expectEqual(@as(@TypeOf(proj.ipv6.entries[0].tcp), .redirect_selected), proj.ipv6.entries[0].tcp);
    try std.testing.expectEqual(@as(@TypeOf(proj.ipv6.entries[0].udp), .bypass), proj.ipv6.entries[0].udp);
    var saw_udp6_warn = false;
    for (log.warnings.items) |w| {
        if (eq(w.code, "udp6_route_unavailable")) saw_udp6_warn = true;
    }
    try std.testing.expect(saw_udp6_warn);
}
