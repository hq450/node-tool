//! Project both IPv4 and IPv6 netfilter tables for a confirmed bridge ingress.
//! Do not use the IPv4 source selector for IPv6, including IP+MAC bindings.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const fields = @import("shunt_fields.zig");
const kernel = @import("shunt_plan_kernel.zig");
const planner = @import("shunt_plan.zig");
const profile = @import("shunt_profile.zig");
const files = @import("shunt_migration_files.zig");
const xray = @import("shunt_xray.zig");
const Text = ctx.Text;
const Allocator = ctx.Allocator;
const Value = ctx.Value;
const fmt = std.fmt.allocPrint;
const eq = ctx.eq;
const Artifacts = std.ArrayList(files.Artifact);

const Table = struct {
    a: Allocator,
    table: Text,
    commands: std.ArrayList(Text) = .empty,
    inverses: std.ArrayList(Text) = .empty,

    fn chain(self: *Table, name: Text) !void {
        try self.commands.append(self.a, try fmt(self.a, "-N {s}", .{name}));
        try self.inverses.append(self.a, try fmt(self.a, "-X {s}", .{name}));
    }

    fn rule(self: *Table, name: Text, args: Text, insert: bool) !void {
        const line = try fmt(self.a, "{s} {s}{s} {s}", .{ if (insert) @as(Text, "-I") else "-A", name, if (insert) @as(Text, " 1") else "", args });
        try self.commands.append(self.a, line);
        try self.inverses.append(self.a, try fmt(self.a, "-D {s} {s}", .{ name, args }));
    }

    fn stream(self: Table, remove: bool) !Text {
        var data: std.ArrayList(u8) = .empty;
        const w = data.writer(self.a);
        try w.print("*{s}\n", .{self.table});
        const n = self.commands.items.len;
        for (0..n) |i| try w.print("{s}\n", .{if (remove) self.inverses.items[n - 1 - i] else self.commands.items[i]});
        try w.writeAll("COMMIT\n");
        if (data.items.len > profile.max_input) return error.TooLarge;
        return data.items;
    }
};

fn numbers(a: Allocator, ports: []const u16) !Text {
    var data: std.ArrayList(u8) = .empty;
    for (ports, 0..) |p, i| {
        if (i > 0) try data.append(a, ',');
        try data.writer(a).print("{d}", .{p});
    }
    return data.items;
}

fn selected(a: Allocator, gate: Value) !Text {
    const kind = ctx.get(gate, "ports");
    if (eq(kind, "all")) return "";
    if (eq(kind, "web")) return "80,443";
    if (eq(kind, "common")) return "22,80,443,8080,8443";
    if (eq(kind, "443")) return "443";
    if (!eq(kind, "custom")) return error.InvalidGate;
    const raw = ctx.get(gate, "custom_ports");
    if (!fields.validPorts(raw, true)) return error.InvalidGate;
    var out: std.ArrayList(u8) = .empty;
    var tokens = std.mem.splitScalar(u8, raw, ',');
    while (tokens.next()) |t| {
        if (out.items.len > 0) try out.append(a, ',');
        for (fields.trimField(t)) |b| try out.append(a, if (b == '-') ':' else b);
    }
    return out.items;
}

fn source(a: Allocator, s: kernel.Source) !Text {
    if (eq(s.kind, "default")) return "";
    if (s.ip.len > 0 and (!fields.validSource(s.ip, true) or !eq(s.ip, fields.trimField(s.ip)))) return error.InvalidGate;
    if (s.mac.len > 0 and (!fields.validMac(s.mac) or !eq(s.mac, fields.trimField(s.mac)))) return error.InvalidGate;
    if (eq(s.kind, "ip") and s.ip.len > 0) return fmt(a, "-s {s} ", .{s.ip});
    if (eq(s.kind, "mac") and s.mac.len > 0) return fmt(a, "-m mac --mac-source {s} ", .{s.mac});
    if (eq(s.kind, "ip_mac") and s.ip.len > 0 and s.mac.len > 0)
        return fmt(a, "-s {s} -m mac --mac-source {s} ", .{ s.ip, s.mac });
    return error.InvalidGate;
}

const Row = struct { deviceId: Text, nat: Text, mangle: Text, filter: Text, inboundTag: Text, port: u16 };
const Family = struct {
    prefix: Text,
    target: Text,
    sources: []const Text,
    udpRoute: bool,
    routerProxy: bool,
    routerPort: u16,
    dnsHijackPort: u16,
    rows: []const Row,
    sets: Value,
};

const Policy = struct {
    six: bool = false,
    sets: std.StringArrayHashMapUnmanaged(Text) = .empty,

    fn verdict(self: *const Policy, t: *Table, chain: Text, set: Text, action: Text) !void {
        const a = t.a;
        const proto: Text = if (eq(t.table, "nat")) "tcp" else "udp";
        if (eq(set, "all")) return t.rule(chain, try fmt(a, "-p {s} -j {s}", .{ proto, action }), false);
        const physical = self.sets.get(set) orelse return error.InvalidGate;
        try t.rule(chain, try fmt(a, "-p {s} -m set --match-set {s} dst -j {s}", .{ proto, physical, action }), false);
    }

    fn apply(self: *const Policy, t: *Table, chain: Text, e: kernel.Entry, forward: Text, direct: Text) !void {
        for (e.policy) |step| {
            const action = if (step.forward) forward else direct;
            if (eq(step.set, "ondemand")) {
                try self.verdict(t, chain, if (self.six) "shunt_od_static6" else "shunt_od_static", action);
                try self.verdict(t, chain, if (self.six) "shunt_od_dyn6" else "shunt_od_dyn", action);
            } else try self.verdict(t, chain, step.set, action);
            if (eq(step.set, "all")) return;
        }
        return error.InvalidGate;
    }

    fn tcpBranch(self: *const Policy, a: Allocator, table: *Table, row: Row, e: kernel.Entry) !void {
        if (e.tcp == .bypass) return table.rule(row.nat, "-j RETURN", false);
        if (!e.terminal or row.port == 0) return error.InvalidGate;
        const ports = try selected(a, e.gate);
        if (ports.len != 0) try table.rule(row.nat, try fmt(a, "-p tcp -m multiport ! --dports {s} -j RETURN", .{ports}), false);
        const redirect = try fmt(a, "REDIRECT --to-ports {d}", .{row.port});
        try self.apply(table, row.nat, e, redirect, "RETURN");
    }

    fn udpBranch(self: *const Policy, m: *Table, f: *Table, row: Row, e: kernel.Entry) !void {
        if (!e.terminal) return error.InvalidGate;
        if (e.filter443 == .reject_forward) {
            try self.apply(f, row.filter, e, if (self.six) "REJECT --reject-with icmp6-port-unreachable" else "REJECT --reject-with icmp-port-unreachable", "RETURN");
        } else try f.rule(row.filter, "-j RETURN", false);

        if (e.udp443 == .return_then_filter) try m.rule(row.mangle, "-p udp --dport 443 -j RETURN", false);
        if (e.udp == .bypass) return m.rule(row.mangle, "-j RETURN", false);
        if (row.port == 0) return error.InvalidGate;
        const proxy = try fmt(m.a, "TPROXY --on-port {d} --tproxy-mark 0x07", .{row.port});
        try self.apply(m, row.mangle, e, proxy, "RETURN");
    }
};

// Trusted client-side LAN bridge and VPN/mesh server interfaces allowed to enter
// transparent proxy and DNS hijack. WAN interfaces (ppp0, eth*, wgc*, tun1*, etc.)
// must never match this list. Because iptables prefix "et+" (EasyTier) also
// matches Ethernet WAN ports ("eth0", "eth4", ...), every chain iterating
// trusted_ifaces MUST guard "-i eth+" before the loop.
const trusted_ifaces = [_]Text{
    "br+",
    "tailscale+",
    "wgs+",
    "tun2+",
    "zt+",
    "easytier+",
    "et+",
    "pptp+",
};

// Share the actual set allocation order with preview, including resolver-only
// dependencies. A CIDR edit leaves these slots intact, while enabling the first
// on-demand gate changes the leases and requires an explicitly confirmed swap.
pub fn managedLayout(a: Allocator, plan: kernel.Family, six: bool) ![]const Text {
    var names: std.StringArrayHashMapUnmanaged(void) = .empty;
    if (!plan.enabled) return &.{};
    try names.put(a, plan.bypassSet, {});
    for (plan.entries) |e| {
        for (e.policy) |step| {
            if (eq(step.set, "all")) break;
            if (eq(step.set, "ondemand")) {
                try names.put(a, if (six) "shunt_od_static6" else "shunt_od_static", {});
                try names.put(a, if (six) "shunt_od_dyn6" else "shunt_od_dyn", {});
            } else try names.put(a, step.set, {});
        }
    }
    for ([_]Text{ "gfwlist", "chnroute", "white_list", "black_list" }) |logical| try names.put(a, logical, {});
    if (plan.routerProxy) try names.put(a, "router", {});
    return names.keys();
}

fn managedSetName(a: Allocator, logical: Text, six: bool, slot: u8) !Text {
    const label: Text = if (eq(logical, "ignlist") or eq(logical, "ignlist6"))
        "ignlist"
    else if (eq(logical, "white_list"))
        "white_list"
    else if (eq(logical, "black_list"))
        "black_list"
    else if (eq(logical, "chnroute"))
        "chnroute"
    else if (eq(logical, "gfwlist"))
        "gfwlist"
    else if (eq(logical, "router"))
        "router"
    else if (eq(logical, "shunt_od_static") or eq(logical, "shunt_od_static6"))
        "od_static"
    else if (eq(logical, "shunt_od_dyn") or eq(logical, "shunt_od_dyn6"))
        "od_dyn"
    else
        return error.InvalidGate;
    return fmt(a, "fss_{s}{s}_{c}", .{ label, if (six) @as(Text, "6") else "", slot });
}

fn appendLocalSocksGuard(a: Allocator, protect: *Table, ls: planner.ResolvedLocalSocks, six: bool) !void {
    if (!ls.enabled or ls.port == 0) return;
    if (six and !ls.ipv6) return;
    const chain_name: Text = if (six) "SHADOWSOCKS6_LSOCKS_IN" else "SHADOWSOCKS_LSOCKS_IN";
    try protect.chain(chain_name);
    if (eq(ls.scope, "wan")) {
        try protect.rule(chain_name, "-j ACCEPT", false);
    } else {
        try protect.rule(chain_name, "-i lo -j ACCEPT", false);
        try protect.rule(chain_name, "-i eth+ -j DROP", false);
        for (trusted_ifaces) |dev| {
            try protect.rule(chain_name, try fmt(a, "-i {s} -j ACCEPT", .{dev}), false);
        }
        try protect.rule(chain_name, "-j DROP", false);
    }
    for ([_]Text{ "tcp", "udp" }) |proto| {
        try protect.rule("INPUT", try fmt(a, "-p {s} --dport {d} -j {s}", .{ proto, ls.port, chain_name }), true);
    }
}

fn project(a: Allocator, artifacts: *Artifacts, plan: kernel.Family, id: Text, six: bool, ports: []const u16, local_socks: planner.ResolvedLocalSocks) !Family {
    const family: Text = if (six) "6" else "4";
    const ss_root: Text = if (six) "SHADOWSOCKS6" else "SHADOWSOCKS";
    const slot = id[id.len - 1];
    var policy = Policy{ .six = six };
    for (try managedLayout(a, plan, six)) |logical| {
        try policy.sets.put(a, logical, try managedSetName(a, logical, six, slot));
    }
    var n = Table{ .a = a, .table = "nat" };
    var m = Table{ .a = a, .table = "mangle" };
    var f = Table{ .a = a, .table = "filter" };
    var protect = Table{ .a = a, .table = "filter" };
    const guard: Text = if (six) "SHADOWSOCKS6_IN" else "SHADOWSOCKS_IN";
    const row_n = try fmt(a, "{s}_N", .{ss_root});
    const row_m = try fmt(a, "{s}_M", .{ss_root});
    const row_f = try fmt(a, "{s}_F", .{ss_root});
    const acl = try fmt(a, "{s}_ACL", .{ss_root});
    try n.chain(ss_root);
    try m.chain(ss_root);
    try f.chain(ss_root);
    try protect.chain(guard);
    try policy.verdict(&n, ss_root, plan.bypassSet, "RETURN");
    try policy.verdict(&m, ss_root, plan.bypassSet, "RETURN");
    try policy.verdict(&f, ss_root, plan.bypassSet, "RETURN");
    try n.chain(acl);
    try m.chain(acl);
    try f.chain(acl);
    try n.rule(ss_root, "-i eth+ -j RETURN", false);
    try m.rule(ss_root, "-i eth+ -j RETURN", false);
    try f.rule(ss_root, "-i eth+ -j RETURN", false);
    for (trusted_ifaces) |dev| {
        const gate_rule = try fmt(a, "-i {s} -g {s}", .{ dev, acl });
        try n.rule(ss_root, gate_rule, false);
        try m.rule(ss_root, gate_rule, false);
        try f.rule(ss_root, gate_rule, false);
    }
    const rows = try a.alloc(Row, plan.entries.len);
    for (plan.entries, rows, 0..) |e, *r, i| {
        r.* = .{
            .deviceId = e.deviceId,
            .inboundTag = e.inboundTag,
            .port = e.port,
            .nat = try fmt(a, "{s}{d}", .{ row_n, i }),
            .mangle = try fmt(a, "{s}{d}", .{ row_m, i }),
            .filter = try fmt(a, "{s}{d}", .{ row_f, i }),
        };
        try n.chain(r.nat);
        try m.chain(r.mangle);
        try f.chain(r.filter);
        try policy.tcpBranch(a, &n, r.*, e);
        try policy.udpBranch(&m, &f, r.*, e);
        for (e.sources) |src_item| {
            if (six and !eq(src_item.kind, "default") and !eq(src_item.kind, "mac")) return error.InvalidGate;
            const src = try source(a, src_item);
            try n.rule(acl, try fmt(a, "{s}-g {s}", .{ src, r.nat }), false);
            try m.rule(acl, try fmt(a, "{s}-g {s}", .{ src, r.mangle }), false);
            try f.rule(acl, try fmt(a, "{s}-g {s}", .{ src, r.filter }), false);
        }
    }
    // Single clean hook per table; only trusted_ifaces advance into SHADOWSOCKS_ACL.
    // Using -g + RETURN preserves downstream PREROUTING/mangle rules (VSERVER,
    // Tailscale DNAT, CONNMARK) and matches third-party FORWARD UDP/443 checks.
    try n.rule("PREROUTING", try fmt(a, "-p tcp ! --dport 53 -j {s}", .{ss_root}), true);
    try m.rule("PREROUTING", try fmt(a, "-p udp -m multiport ! --dports 53,67,68,123,546,547 -j {s}", .{ss_root}), true);
    if (plan.needsQuicFilter) try f.rule("FORWARD", try fmt(a, "-p udp --dport 443 -j {s}", .{ss_root}), true);
    if (plan.requiresUdpRoute) {
        const udp_in = try fmt(a, "{s}_UDP", .{ss_root});
        try f.chain(udp_in);
        try f.rule(udp_in, "-i eth+ -j RETURN", false);
        for (trusted_ifaces) |dev| {
            try f.rule(udp_in, try fmt(a, "-i {s} -j ACCEPT", .{dev}), false);
        }
        try f.rule("INPUT", try fmt(a, "-p udp -m mark --mark 0x07 -j {s}", .{udp_in}), true);
    }
    try protect.rule(guard, "-i eth+ -j DROP", false);
    for (trusted_ifaces) |dev| {
        try protect.rule(guard, try fmt(a, "-i {s} -p tcp -m conntrack --ctstate DNAT -j ACCEPT", .{dev}), false);
        if (plan.requiresUdpRoute) try protect.rule(guard, try fmt(a, "-i {s} -p udp -m mark --mark 0x07 -j ACCEPT", .{dev}), false);
    }
    if (plan.routerProxy) {
        if (plan.routerPort == 0) return error.InvalidGate;
        // Router-local transparent TCP proxy (OUTPUT only, never PREROUTING).
        // Anti-loop mark uses isolated bit 11 (0x0800 = 2048) to stay clear of
        // BCM4916 SKBMARK_SQ_MARK (0x10), SKBMARK_Q/TC_ID/PORT, TPROXY (0x07),
        // VPN Director [15:12], Tailscale [23:16], and Multi-WAN [31:24].
        // Order: Xray anti-loop SO_MARK bypass -> ignlist -> white_list -> router -> REDIRECT.
        const out_chain = try fmt(a, "{s}_OUT", .{ss_root});
        try n.chain(out_chain);
        try n.rule(out_chain, "-m mark --mark 0x0800/0x0800 -j RETURN", false);
        try policy.verdict(&n, out_chain, plan.bypassSet, "RETURN");
        try policy.verdict(&n, out_chain, "white_list", "RETURN");
        try policy.verdict(&n, out_chain, "router", try fmt(a, "REDIRECT --to-ports {d}", .{plan.routerPort}));
        try n.rule("OUTPUT", try fmt(a, "-p tcp ! --dport 53 -j {s}", .{out_chain}), true);
        // Scrub bit 11 in mangle POSTROUTING before packets reach driver / HW-offload
        // data planes (enet / flow cache / runner / GDX).
        const post_chain = try fmt(a, "{s}_POST", .{ss_root});
        try m.chain(post_chain);
        try m.rule(post_chain, "-m mark --mark 0x0800/0x0800 -j MARK --set-xmark 0x0/0x0800", false);
        try m.rule("POSTROUTING", try fmt(a, "-j {s}", .{post_chain}), false);
        // Allow locally REDIRECTed TCP connections arriving on loopback into the proxy port.
        try protect.rule(guard, "-i lo -p tcp -m conntrack --ctstate DNAT -j ACCEPT", false);
    }
    {
        // Resolver listens on 0.0.0.0:1053 (IPv4-only) or [::]:1053 (dual-stack when IPv6 is enabled),
        // guarded below by SHADOWSOCKS_DNS_IN / SHADOWSOCKS6_DNS_IN.
        const dns_in: Text = if (six) "SHADOWSOCKS6_DNS_IN" else "SHADOWSOCKS_DNS_IN";
        if (plan.dnsHijackPort > 0) {
            const dns_chain: Text = if (six) "SHADOWSOCKS6_DNS" else "SHADOWSOCKS_DNS";
            const dns_redir: Text = if (six) "SHADOWSOCKS6_DNS_R" else "SHADOWSOCKS_DNS_R";
            const magic_dns_return: Text = if (six) "-d fd7a:115c:a1e0::53/128 -j RETURN" else "-d 100.100.100.100/32 -j RETURN";
            try n.chain(dns_chain);
            try n.chain(dns_redir);
            try n.rule(dns_redir, try fmt(a, "-p udp -j REDIRECT --to-ports {d}", .{plan.dnsHijackPort}), false);
            try n.rule(dns_redir, try fmt(a, "-p tcp -j REDIRECT --to-ports {d}", .{plan.dnsHijackPort}), false);
            try n.rule(dns_chain, magic_dns_return, false);
            try n.rule(dns_chain, "-i eth+ -j RETURN", false);
            for (trusted_ifaces) |dev| {
                try n.rule(dns_chain, try fmt(a, "-i {s} -g {s}", .{ dev, dns_redir }), false);
            }
            for ([_]Text{ "tcp", "udp" }) |proto| {
                try n.rule("PREROUTING", try fmt(a, "-p {s} --dport 53 -j {s}", .{ proto, dns_chain }), true);
            }
        }
        try protect.chain(dns_in);
        try protect.rule(dns_in, "-i lo -j ACCEPT", false);
        try protect.rule(dns_in, "-i eth+ -j DROP", false);
        for (trusted_ifaces) |dev| {
            try protect.rule(dns_in, try fmt(a, "-i {s} -j ACCEPT", .{dev}), false);
        }
        try protect.rule(dns_in, "-j DROP", false);
        for ([_]Text{ "tcp", "udp" }) |proto| {
            try protect.rule("INPUT", try fmt(a, "-p {s} --dport 1053 -j {s}", .{ proto, dns_in }), true);
        }
    }
    try protect.rule(guard, "-j DROP", false);
    // A dual listener may accept mapped IPv4. Guard the union in both families.
    var offset: usize = 0;
    while (offset < ports.len) : (offset += 15) {
        const group = try numbers(a, ports[offset..@min(offset + 15, ports.len)]);
        for ([_]Text{ "tcp", "udp" }) |proto| try protect.rule("INPUT", try fmt(a, "-p {s} -m multiport --dports {s} -j {s}", .{ proto, group, guard }), true);
    }
    try appendLocalSocksGuard(a, &protect, local_socks, six);
    for ([_]*Table{ &protect, &f, &m, &n }) |table| {
        for ([_]bool{ false, true }) |remove| {
            try artifacts.append(a, .{
                .name = try fmt(a, "v{s}.{s}.{s}", .{ family, if (table == &protect) @as(Text, "guard") else table.table, if (remove) @as(Text, "del") else "add" }),
                .bytes = try table.stream(remove),
            });
        }
    }
    var sets = std.json.ObjectMap.init(a);
    for (policy.sets.keys(), policy.sets.values()) |key, value| try sets.put(key, .{ .string = value });
    return .{
        .prefix = ss_root,
        .target = "",
        .sources = &.{},
        .udpRoute = plan.requiresUdpRoute,
        .routerProxy = plan.routerProxy,
        .routerPort = plan.routerPort,
        .dnsHijackPort = plan.dnsHijackPort,
        .rows = rows,
        .sets = .{ .object = sets },
    };
}

pub fn validBridge(name: Text) bool {
    if (name.len < 3 or name.len > 6 or !std.mem.startsWith(u8, name, "br")) return false;
    for (name[2..]) |b| if (!std.ascii.isDigit(b)) return false;
    return true;
}

pub fn appendIngress(a: Allocator, checked: xray.Verified, entry: Value, allow_local_socks: bool, artifacts: *Artifacts) !void {
    if (entry != .object or entry.object.count() != 2) return error.InvalidScope;
    const id = try ctx.read(entry, "id", "");
    const iface = try ctx.read(entry, "bridge", "");
    if (!validBridge(iface) or id.len != 12) return error.InvalidScope;
    for (id) |b| if (!std.ascii.isHex(b)) return error.InvalidScope;
    const p = checked.plan;
    var ports: std.ArrayList(u16) = .empty;
    for (p.listeners) |l| try ports.append(a, l.port);
    const effective_ls = if (allow_local_socks and p.localSocks.enabled)
        p.localSocks
    else
        planner.ResolvedLocalSocks{
            .enabled = false,
            .requestedPort = p.localSocks.requestedPort,
            .port = 0,
            .scope = p.localSocks.scope,
            .mode = p.localSocks.mode,
            .ipv6 = false,
            .auth = p.localSocks.auth,
        };
    const four = try project(a, artifacts, p.ipv4, id, false, ports.items, effective_ls);
    const six = if (p.ipv6.enabled) try project(a, artifacts, p.ipv6, id, true, ports.items, effective_ls) else null;
    if (!p.ipv6.enabled and effective_ls.enabled and effective_ls.ipv6) {
        var protect6 = Table{ .a = a, .table = "filter" };
        try appendLocalSocksGuard(a, &protect6, effective_ls, true);
        for ([_]bool{ false, true }) |remove| {
            try artifacts.append(a, .{
                .name = if (remove) "v6.guard.del" else "v6.guard.add",
                .bytes = try protect6.stream(remove),
            });
        }
    }
    const data = try std.json.Stringify.valueAlloc(a, .{
        .ok = true,
        .applied = false,
        .planDigest = checked.plan_digest,
        .ingress = entry,
        .requested = p.proxyIpv6,
        .reason = p.ipv6.reason,
        .filterAAAA = p.dnsFilterAAAA,
        .listeners = ports.items,
        .localSocks = .{
            .active = effective_ls.enabled,
            .enabled = p.localSocks.enabled,
            .skippedStandalone = p.localSocks.enabled and !allow_local_socks,
            .requestedPort = p.localSocks.requestedPort,
            .port = if (effective_ls.enabled) effective_ls.port else @as(u16, 0),
            .scope = p.localSocks.scope,
            .mode = p.localSocks.mode,
            .ipv6 = effective_ls.enabled and effective_ls.ipv6,
            .auth = p.localSocks.auth,
        },
        .v4 = four,
        .v6 = six,
    }, .{});
    try artifacts.append(a, .{ .name = "dual.json", .bytes = data });
}

test "router ipset participates ONLY in nat OUTPUT with anti-loop mark and loopback DNAT guard" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const fam_on = kernel.Family{
        .enabled = true,
        .entries = &.{},
        .requiresUdpRoute = false,
        .needsQuicFilter = false,
        .bypassSet = "ignlist",
        .setSuffix = "",
        .routerProxy = true,
        .routerPort = 3335,
    };
    var arts: Artifacts = .empty;
    const res = try project(a, &arts, fam_on, "0123456789aa", false, &.{ 3333, 3335 }, .{});
    try std.testing.expect(res.routerProxy);
    try std.testing.expectEqual(@as(u16, 3335), res.routerPort);
    try std.testing.expectEqualStrings("fss_router_a", res.sets.object.get("router").?.string);

    var nat_add: Text = "";
    var guard_add: Text = "";
    var mangle_add: Text = "";
    for (arts.items) |item| {
        if (eq(item.name, "v4.nat.add")) nat_add = item.bytes;
        if (eq(item.name, "v4.guard.add")) guard_add = item.bytes;
        if (eq(item.name, "v4.mangle.add")) mangle_add = item.bytes;
    }
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-N SHADOWSOCKS_OUT\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-A SHADOWSOCKS_OUT -m mark --mark 0x0800/0x0800 -j RETURN\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-A SHADOWSOCKS_OUT -p tcp -m set --match-set fss_ignlist_a dst -j RETURN\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-A SHADOWSOCKS_OUT -p tcp -m set --match-set fss_white_list_a dst -j RETURN\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-A SHADOWSOCKS_OUT -p tcp -m set --match-set fss_router_a dst -j REDIRECT --to-ports 3335\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-I OUTPUT 1 -p tcp ! --dport 53 -j SHADOWSOCKS_OUT\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, mangle_add, "fss_router_a") == null);
    try std.testing.expect(std.mem.indexOf(u8, mangle_add, "-N SHADOWSOCKS_POST\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, mangle_add, "-A SHADOWSOCKS_POST -m mark --mark 0x0800/0x0800 -j MARK --set-xmark 0x0/0x0800\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, mangle_add, "-A POSTROUTING -j SHADOWSOCKS_POST\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, guard_add, "-A SHADOWSOCKS_IN -i lo -p tcp -m conntrack --ctstate DNAT -j ACCEPT\n") != null);

    // When disabled, no SHADOWSOCKS_OUT, no SHADOWSOCKS_POST, and no fss_router set at all.
    const fam_off = kernel.Family{
        .enabled = true,
        .entries = &.{},
        .requiresUdpRoute = false,
        .needsQuicFilter = false,
        .bypassSet = "ignlist",
        .setSuffix = "",
        .routerProxy = false,
        .routerPort = 0,
    };
    var arts_off: Artifacts = .empty;
    const res_off = try project(a, &arts_off, fam_off, "0123456789aa", false, &.{3333}, .{});
    try std.testing.expect(!res_off.routerProxy);
    try std.testing.expect(res_off.sets.object.get("router") == null);
    for (arts_off.items) |item| {
        if (eq(item.name, "v4.nat.add")) {
            try std.testing.expect(std.mem.indexOf(u8, item.bytes, "SHADOWSOCKS_OUT") == null);
            try std.testing.expect(std.mem.indexOf(u8, item.bytes, "fss_router") == null);
        }
        if (eq(item.name, "v4.mangle.add")) {
            try std.testing.expect(std.mem.indexOf(u8, item.bytes, "SHADOWSOCKS_POST") == null);
        }
    }
}

test "IPv6 projects SHADOWSOCKS6_DNS hijack and INPUT port 1053 guard with Tailscale MagicDNS exemption" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const fam6 = kernel.Family{
        .enabled = true,
        .entries = &.{},
        .requiresUdpRoute = false,
        .needsQuicFilter = false,
        .bypassSet = "ignlist6",
        .setSuffix = "6",
        .routerProxy = false,
        .routerPort = 0,
    };
    var arts: Artifacts = .empty;
    _ = try project(a, &arts, fam6, "0123456789aa", true, &.{3333}, .{});

    var nat_add: Text = "";
    var guard_add: Text = "";
    for (arts.items) |item| {
        if (eq(item.name, "v6.nat.add")) nat_add = item.bytes;
        if (eq(item.name, "v6.guard.add")) guard_add = item.bytes;
    }
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-N SHADOWSOCKS6_DNS\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-A SHADOWSOCKS6_DNS -d fd7a:115c:a1e0::53/128 -j RETURN\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-A SHADOWSOCKS6_DNS_R -p udp -j REDIRECT --to-ports 1053\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-A SHADOWSOCKS6_DNS_R -p tcp -j REDIRECT --to-ports 1053\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, nat_add, "-I PREROUTING 1 -p udp --dport 53 -j SHADOWSOCKS6_DNS\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, guard_add, "-N SHADOWSOCKS6_DNS_IN\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, guard_add, "-I INPUT 1 -p udp --dport 1053 -j SHADOWSOCKS6_DNS_IN\n") != null);
}

test "dnsHijackPort supports local 53 redirect and disabled mode while preserving port 1053 INPUT guard" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Mode 2: redirect LAN/VPN :53 to local :53 (dnsmasq / AdGuard Home) for both IPv4 and IPv6.
    for ([_]bool{ false, true }) |six| {
        const fam = kernel.Family{
            .enabled = true,
            .entries = &.{},
            .requiresUdpRoute = false,
            .needsQuicFilter = false,
            .bypassSet = if (six) "ignlist6" else "ignlist",
            .setSuffix = if (six) "6" else "",
            .routerProxy = false,
            .routerPort = 0,
            .dnsHijackPort = 53,
        };
        var arts: Artifacts = .empty;
        const res = try project(a, &arts, fam, "0123456789aa", six, &.{3333}, .{});
        try std.testing.expectEqual(@as(u16, 53), res.dnsHijackPort);
        const nat_name = if (six) "v6.nat.add" else "v4.nat.add";
        const guard_name = if (six) "v6.guard.add" else "v4.guard.add";
        var nat_add: Text = "";
        var guard_add: Text = "";
        for (arts.items) |item| {
            if (eq(item.name, nat_name)) nat_add = item.bytes;
            if (eq(item.name, guard_name)) guard_add = item.bytes;
        }
        const dns_redir = if (six) "SHADOWSOCKS6_DNS_R" else "SHADOWSOCKS_DNS_R";
        const dns_in = if (six) "SHADOWSOCKS6_DNS_IN" else "SHADOWSOCKS_DNS_IN";
        try std.testing.expect(std.mem.indexOf(u8, nat_add, try fmt(a, "-A {s} -p udp -j REDIRECT --to-ports 53\n", .{dns_redir})) != null);
        try std.testing.expect(std.mem.indexOf(u8, nat_add, try fmt(a, "-A {s} -p tcp -j REDIRECT --to-ports 53\n", .{dns_redir})) != null);
        try std.testing.expect(std.mem.indexOf(u8, nat_add, "--to-ports 1053") == null);
        try std.testing.expect(std.mem.indexOf(u8, guard_add, try fmt(a, "-N {s}\n", .{dns_in})) != null);
    }

    // Mode 0: disabled DNS hijack omits SHADOWSOCKS(6)_DNS chains but keeps INPUT :1053 guard.
    for ([_]bool{ false, true }) |six| {
        const fam = kernel.Family{
            .enabled = true,
            .entries = &.{},
            .requiresUdpRoute = false,
            .needsQuicFilter = false,
            .bypassSet = if (six) "ignlist6" else "ignlist",
            .setSuffix = if (six) "6" else "",
            .routerProxy = false,
            .routerPort = 0,
            .dnsHijackPort = 0,
        };
        var arts: Artifacts = .empty;
        const res = try project(a, &arts, fam, "0123456789aa", six, &.{3333}, .{});
        try std.testing.expectEqual(@as(u16, 0), res.dnsHijackPort);
        const nat_name = if (six) "v6.nat.add" else "v4.nat.add";
        const guard_name = if (six) "v6.guard.add" else "v4.guard.add";
        var nat_add: Text = "";
        var guard_add: Text = "";
        for (arts.items) |item| {
            if (eq(item.name, nat_name)) nat_add = item.bytes;
            if (eq(item.name, guard_name)) guard_add = item.bytes;
        }
        const dns_chain = if (six) "SHADOWSOCKS6_DNS" else "SHADOWSOCKS_DNS";
        const dns_in = if (six) "SHADOWSOCKS6_DNS_IN" else "SHADOWSOCKS_DNS_IN";
        try std.testing.expect(std.mem.indexOf(u8, nat_add, dns_chain) == null);
        try std.testing.expect(std.mem.indexOf(u8, nat_add, "-p udp --dport 53 ") == null);
        try std.testing.expect(std.mem.indexOf(u8, nat_add, "-p tcp --dport 53 ") == null);
        try std.testing.expect(std.mem.indexOf(u8, guard_add, try fmt(a, "-N {s}\n", .{dns_in})) != null);
        try std.testing.expect(std.mem.indexOf(u8, guard_add, try fmt(a, "-I INPUT 1 -p udp --dport 1053 -j {s}\n", .{dns_in})) != null);
    }
}

test "localSocks emits LAN-only DROP or WAN ACCEPT INPUT guards for IPv4 and IPv6" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const fam4 = kernel.Family{
        .enabled = true,
        .entries = &.{},
        .requiresUdpRoute = false,
        .needsQuicFilter = false,
        .bypassSet = "ignlist",
        .setSuffix = "",
    };
    // LAN scope: allows lo + trusted_ifaces, drops WAN.
    {
        var arts: Artifacts = .empty;
        const ls = planner.ResolvedLocalSocks{
            .enabled = true,
            .requestedPort = 10808,
            .port = 10808,
            .scope = "lan",
            .mode = "proxy",
            .ipv6 = true,
            .auth = false,
        };
        _ = try project(a, &arts, fam4, "0123456789aa", false, &.{3333}, ls);
        var guard_add: Text = "";
        var guard_del: Text = "";
        for (arts.items) |item| {
            if (eq(item.name, "v4.guard.add")) guard_add = item.bytes;
            if (eq(item.name, "v4.guard.del")) guard_del = item.bytes;
        }
        try std.testing.expect(std.mem.indexOf(u8, guard_add, "-N SHADOWSOCKS_LSOCKS_IN\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, guard_add, "-A SHADOWSOCKS_LSOCKS_IN -i lo -j ACCEPT\n") != null);
        const eth_drop_pos = std.mem.indexOf(u8, guard_add, "-A SHADOWSOCKS_LSOCKS_IN -i eth+ -j DROP\n") orelse return error.TestUnexpectedResult;
        const et_acc_pos = std.mem.indexOf(u8, guard_add, "-A SHADOWSOCKS_LSOCKS_IN -i et+ -j ACCEPT\n") orelse return error.TestUnexpectedResult;
        try std.testing.expect(eth_drop_pos < et_acc_pos);
        try std.testing.expect(std.mem.indexOf(u8, guard_add, "-A SHADOWSOCKS_LSOCKS_IN -i br+ -j ACCEPT\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, guard_add, "-A SHADOWSOCKS_LSOCKS_IN -j DROP\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, guard_add, "-I INPUT 1 -p tcp --dport 10808 -j SHADOWSOCKS_LSOCKS_IN\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, guard_add, "-I INPUT 1 -p udp --dport 10808 -j SHADOWSOCKS_LSOCKS_IN\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, guard_del, "-D INPUT -p tcp --dport 10808 -j SHADOWSOCKS_LSOCKS_IN\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, guard_del, "-X SHADOWSOCKS_LSOCKS_IN\n") != null);
    }
    // WAN scope: standalone IPv6 guard accepts TCP & UDP on INPUT 1.
    {
        var protect6 = Table{ .a = a, .table = "filter" };
        const ls_wan = planner.ResolvedLocalSocks{
            .enabled = true,
            .requestedPort = 10808,
            .port = 10809,
            .scope = "wan",
            .mode = "direct",
            .ipv6 = true,
            .auth = true,
        };
        try appendLocalSocksGuard(a, &protect6, ls_wan, true);
        const add6 = try protect6.stream(false);
        const del6 = try protect6.stream(true);
        try std.testing.expect(std.mem.indexOf(u8, add6, "-N SHADOWSOCKS6_LSOCKS_IN\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, add6, "-A SHADOWSOCKS6_LSOCKS_IN -j ACCEPT\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, add6, "-j DROP") == null);
        try std.testing.expect(std.mem.indexOf(u8, add6, "-I INPUT 1 -p tcp --dport 10809 -j SHADOWSOCKS6_LSOCKS_IN\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, add6, "-I INPUT 1 -p udp --dport 10809 -j SHADOWSOCKS6_LSOCKS_IN\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, del6, "-X SHADOWSOCKS6_LSOCKS_IN\n") != null);
    }
}
