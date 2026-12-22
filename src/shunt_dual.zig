//! Project both families for a confirmed bridge or an isolated B15 scope.
//! Do not use the IPv4 source selector for IPv6, including legacy IP+MAC.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const kernel = @import("shunt_plan_kernel.zig");
const tcp = @import("shunt_tcp.zig");
const udp = @import("shunt_udp.zig");
const profile = @import("shunt_profile.zig");
const files = @import("shunt_migration_files.zig");
const token = @import("shunt_confirmation.zig");
const xray = @import("shunt_xray.zig");
const Text = ctx.Text;
const Allocator = ctx.Allocator;
const Value = ctx.Value;
const fmt = std.fmt.allocPrint;
const eq = ctx.eq;
const Artifacts = std.ArrayList(files.Artifact);

const V6 = struct {
    sources: [2]Text,
    target: Text,

    fn parse(a: Allocator, input: Value) !V6 {
        const v = std.json.parseFromValueLeaky(V6, a, input, .{}) catch return error.InvalidScope;
        var addresses: [3]std.net.Ip6Address = undefined;
        for ([_]Text{ v.sources[0], v.sources[1], v.target }, 0..) |addr, i| {
            // Only the documentation prefix, no zone, prefix length or mapped IPv4.
            if (!std.mem.startsWith(u8, addr, "2001:db8:")) return error.InvalidScope;
            for (addr) |ch| if (!std.ascii.isHex(ch) and ch != ':') return error.InvalidScope;
            addresses[i] = try std.net.Ip6Address.parse(addr, 0);
            for (addresses[0..i]) |prior| if (std.meta.eql(prior.sa.addr, addresses[i].sa.addr)) return error.InvalidScope;
        }
        return v;
    }
};

const Row = struct { deviceId: Text, nat: Text, mangle: Text, filter: Text, inboundTag: Text, port: u16 };
const Family = struct {
    prefix: Text,
    target: Text,
    sources: []const Text,
    udpRoute: bool,
    rows: []const Row,
    sets: Value,
};

// Trusted client-side LAN bridge and VPN/mesh server interfaces allowed to enter
// transparent proxy and DNS hijack. WAN interfaces (ppp0, eth*, wgc*, tun1*, etc.)
// never match this list and return untouched.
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

fn tcpBranch(a: Allocator, policy: *udp.Policy, table: *tcp.Table, row: Row, e: kernel.Entry) !void {
    if (e.tcp == .bypass) return table.rule(row.nat, try fmt(a, "-j {s}", .{policy.direct}), false);
    if (!e.terminal or row.port == 0) return error.InvalidGate;
    const ports = try tcp.selected(a, e.gate);
    if (ports.len != 0) try table.rule(row.nat, try fmt(a, "-p tcp -m multiport ! --dports {s} -j {s}", .{ ports, policy.direct }), false);
    const redirect = try fmt(a, "REDIRECT --to-ports {d}", .{row.port});
    try policy.apply(table, row.nat, e, redirect, policy.direct);
}

// In the bridge host the physical suffix is the insertion index. Share the
// actual allocation order with preview, including resolver-only dependencies.
// A CIDR edit leaves these slots intact, while enabling the first on-demand
// gate changes the leases and requires an explicitly confirmed replacement.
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
    for ([_]Text{ "gfwlist", "white_list", "black_list" }) |logical| try names.put(a, logical, {});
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

fn project(a: Allocator, artifacts: *Artifacts, plan: kernel.Family, s: tcp.Scope, six: bool, sources: []const Text, target: Text, ports: []const u16) !Family {
    const family: Text = if (six) "6" else "4";
    const managed = sources.len == 0;
    const ss_root: Text = if (six) "SHADOWSOCKS6" else "SHADOWSOCKS";
    const base = if (managed) ss_root else try fmt(a, "F15{s}_{s}", .{ family, s.id });
    const direct: Text = if (managed) "RETURN" else "ACCEPT";
    var policy = udp.Policy{ .prefix = base, .six = six, .direct = direct };
    if (managed) {
        const slot = s.id[s.id.len - 1];
        for (try managedLayout(a, plan, six)) |logical| {
            try policy.sets.put(a, logical, try managedSetName(a, logical, six, slot));
        }
    }
    var n = tcp.Table{ .a = a, .table = "nat" };
    var m = tcp.Table{ .a = a, .table = "mangle" };
    var f = tcp.Table{ .a = a, .table = "filter" };
    var protect = tcp.Table{ .a = a, .table = "filter" };
    const nc = if (managed) ss_root else try fmt(a, "{s}_N", .{base});
    const mc = if (managed) ss_root else try fmt(a, "{s}_M", .{base});
    const fc = if (managed) ss_root else try fmt(a, "{s}_F", .{base});
    const guard = if (managed) (if (six) @as(Text, "SHADOWSOCKS6_IN") else "SHADOWSOCKS_IN") else try fmt(a, "{s}_I", .{base});
    const row_n = if (managed) try fmt(a, "{s}_N", .{ss_root}) else nc;
    const row_m = if (managed) try fmt(a, "{s}_M", .{ss_root}) else mc;
    const row_f = if (managed) try fmt(a, "{s}_F", .{ss_root}) else fc;
    try n.chain(nc);
    try m.chain(mc);
    try f.chain(fc);
    try protect.chain(guard);
    try policy.verdict(&n, nc, plan.bypassSet, direct);
    try policy.verdict(&m, mc, plan.bypassSet, direct);
    try policy.verdict(&f, fc, plan.bypassSet, "RETURN");
    const acl = if (managed) try fmt(a, "{s}_ACL", .{ss_root}) else "";
    if (managed) {
        try n.chain(acl);
        try m.chain(acl);
        try f.chain(acl);
        for (trusted_ifaces) |dev| {
            const gate_rule = try fmt(a, "-i {s} -g {s}", .{ dev, acl });
            try n.rule(nc, gate_rule, false);
            try m.rule(mc, gate_rule, false);
            try f.rule(fc, gate_rule, false);
        }
    }
    const n_dispatch = if (managed) acl else nc;
    const m_dispatch = if (managed) acl else mc;
    const f_dispatch = if (managed) acl else fc;
    const rows = try a.alloc(Row, plan.entries.len);
    for (plan.entries, rows, 0..) |e, *r, i| {
        r.* = .{ .deviceId = e.deviceId, .inboundTag = e.inboundTag, .port = s.physical(e.port), .nat = try fmt(a, "{s}{d}", .{ row_n, i }), .mangle = try fmt(a, "{s}{d}", .{ row_m, i }), .filter = try fmt(a, "{s}{d}", .{ row_f, i }) };
        try n.chain(r.nat);
        try m.chain(r.mangle);
        try f.chain(r.filter);
        try tcpBranch(a, &policy, &n, r.*, e);
        try policy.branch(&m, &f, .{ .deviceId = r.deviceId, .inboundTag = r.inboundTag, .port = e.port, .tproxyPort = r.port, .mangle = r.mangle, .filter = r.filter }, e);
        const hop: Text = if (managed) "-g" else "-j";
        for (e.sources) |src_item| {
            if (six and !eq(src_item.kind, "default") and !eq(src_item.kind, "mac")) return error.InvalidGate;
            const src = try tcp.source(a, src_item);
            try n.rule(n_dispatch, try fmt(a, "{s}{s} {s}", .{ src, hop, r.nat }), false);
            try m.rule(m_dispatch, try fmt(a, "{s}{s} {s}", .{ src, hop, r.mangle }), false);
            try f.rule(f_dispatch, try fmt(a, "{s}-g {s}", .{ src, r.filter }), false);
        }
    }
    if (managed) {
        // Single clean hook per table; only trusted_ifaces advance into SHADOWSOCKS_ACL.
        // Using -g + RETURN preserves downstream PREROUTING/mangle rules (VSERVER,
        // Tailscale DNAT, CONNMARK) and matches third-party FORWARD UDP/443 checks.
        try n.rule("PREROUTING", try fmt(a, "-p tcp ! --dport 53 -j {s}", .{nc}), true);
        try m.rule("PREROUTING", try fmt(a, "-p udp -m multiport ! --dports 53,67,68,123,546,547 -j {s}", .{mc}), true);
        if (plan.needsQuicFilter) try f.rule("FORWARD", try fmt(a, "-p udp --dport 443 -j {s}", .{fc}), true);
        if (plan.requiresUdpRoute) {
            const udp_in = try fmt(a, "{s}_UDP", .{ss_root});
            try f.chain(udp_in);
            for (trusted_ifaces) |dev| {
                try f.rule(udp_in, try fmt(a, "-i {s} -j ACCEPT", .{dev}), false);
            }
            try f.rule("INPUT", try fmt(a, "-p udp -m mark --mark 0x07 -j {s}", .{udp_in}), true);
        }
        for (trusted_ifaces) |dev| {
            try protect.rule(guard, try fmt(a, "-i {s} -p tcp -m conntrack --ctstate DNAT -j ACCEPT", .{dev}), false);
            if (plan.requiresUdpRoute) try protect.rule(guard, try fmt(a, "-i {s} -p udp -m mark --mark 0x07 -j ACCEPT", .{dev}), false);
        }
        if (!six) {
            // Resolver listens on 0.0.0.0:1053 (guarded below by SHADOWSOCKS_DNS_IN).
            const dns_chain = "SHADOWSOCKS_DNS";
            const dns_redir = "SHADOWSOCKS_DNS_R";
            const dns_in = "SHADOWSOCKS_DNS_IN";
            try n.chain(dns_chain);
            try n.chain(dns_redir);
            try n.rule(dns_redir, "-p udp -j REDIRECT --to-ports 1053", false);
            try n.rule(dns_redir, "-p tcp -j REDIRECT --to-ports 1053", false);
            try n.rule(dns_chain, "-d 100.100.100.100/32 -j RETURN", false);
            for (trusted_ifaces) |dev| {
                try n.rule(dns_chain, try fmt(a, "-i {s} -g {s}", .{ dev, dns_redir }), false);
            }
            try protect.chain(dns_in);
            try protect.rule(dns_in, "-i lo -j ACCEPT", false);
            for (trusted_ifaces) |dev| {
                try protect.rule(dns_in, try fmt(a, "-i {s} -j ACCEPT", .{dev}), false);
            }
            try protect.rule(dns_in, "-j DROP", false);
            for ([_]Text{ "tcp", "udp" }) |proto| {
                try n.rule("PREROUTING", try fmt(a, "-p {s} --dport 53 -j {s}", .{ proto, dns_chain }), true);
                try protect.rule("INPUT", try fmt(a, "-p {s} --dport 1053 -j {s}", .{ proto, dns_in }), true);
            }
        }
    }
    const list = try tcp.numbers(a, s.ports);
    for (sources) |src| {
        const origin = try fmt(a, "-i {s} -s {s}", .{ s.interface, src });
        const match = try fmt(a, "{s} -d {s}", .{ origin, target });
        const range = try fmt(a, "--sport {d}:{d}", .{ s.first, s.last });
        const datagram = try fmt(a, "{s} -p udp {s} -m multiport --dports {s}", .{ match, range, list });
        try n.rule("PREROUTING", try fmt(a, "{s} -p tcp {s} -m multiport --dports {s} -j {s}", .{ match, range, list, nc }), true);
        try m.rule("PREROUTING", try fmt(a, "{s} -j {s}", .{ datagram, mc }), true);
        if (std.mem.indexOfScalar(u16, s.ports, 443) != null)
            try f.rule("FORWARD", try fmt(a, "{s} -p udp {s} --dport 443 -j {s}", .{ match, range, fc }), true);
        if (plan.requiresUdpRoute) try f.rule("INPUT", try fmt(a, "{s} -m mark --mark 0x07 -j ACCEPT", .{datagram}), true);
        try protect.rule(guard, try fmt(a, "{s} -p tcp {s} -m conntrack --ctstate DNAT --ctorigdst {s} -j ACCEPT", .{ origin, range, target }), false);
    }
    try protect.rule(guard, "-j DROP", false);
    // A dual listener may accept mapped IPv4. Guard the union in both families.
    var offset: usize = 0;
    while (offset < ports.len) : (offset += 15) {
        const group = try tcp.numbers(a, ports[offset..@min(offset + 15, ports.len)]);
        for ([_]Text{ "tcp", "udp" }) |proto| try protect.rule("INPUT", try fmt(a, "-p {s} -m multiport --dports {s} -j {s}", .{ proto, group, guard }), true);
    }
    for ([_]*tcp.Table{ &protect, &f, &m, &n }) |table| {
        for ([_]bool{ false, true }) |remove| {
            try artifacts.append(a, .{ .name = try fmt(a, "v{s}.{s}.{s}", .{ family, if (table == &protect) @as(Text, "guard") else table.table, if (remove) @as(Text, "del") else "add" }), .bytes = try table.stream(remove) });
        }
    }
    var sets = std.json.ObjectMap.init(a);
    for (policy.sets.keys(), policy.sets.values()) |key, value| try sets.put(key, .{ .string = value });
    return .{ .prefix = base, .target = target, .sources = sources, .udpRoute = plan.requiresUdpRoute, .rows = rows, .sets = .{ .object = sets } };
}

pub fn validBridge(name: Text) bool {
    if (name.len < 3 or name.len > 6 or !std.mem.startsWith(u8, name, "br")) return false;
    for (name[2..]) |b| if (!std.ascii.isDigit(b)) return false;
    return true;
}

// Separate envelope: the existing trial contract never accepts wildcards.
fn bridgeTables(a: Allocator, input: Value, dir: Text, out: *std.Io.Writer) !bool {
    if (input.object.count() != 3) return error.InvalidScope;
    const entry = try ctx.required(input, "ingress");
    const snap = try token.snapshot(a, try ctx.required(input, "snapshot"));
    if (snap != .object or !snap.object.contains("xrayLists")) return error.InvalidGate;
    const checked = try xray.verifyMode(a, snap, try ctx.required(input, "plan"), out, true) orelse return false;
    var artifacts: Artifacts = .empty;
    try appendIngress(a, checked, entry, &artifacts);
    try files.publishCandidate(dir, artifacts.items);
    try out.writeAll(artifacts.items[artifacts.items.len - 1].bytes);
    try out.writeByte('\n');
    return true;
}

pub fn appendIngress(a: Allocator, checked: xray.Verified, entry: Value, artifacts: *Artifacts) !void {
    if (entry != .object or entry.object.count() != 2) return error.InvalidScope;
    const id = try ctx.read(entry, "id", "");
    const iface = try ctx.read(entry, "bridge", "");
    if (!validBridge(iface) or id.len != 12) return error.InvalidScope;
    for (id) |b| if (!std.ascii.isHex(b)) return error.InvalidScope;
    const scope = tcp.Scope{ .id = id, .interface = iface, .source = "", .target = "", .first = 0, .last = 0, .ports = &.{} };
    const p = checked.plan;
    var ports: std.ArrayList(u16) = .empty;
    for (p.listeners) |l| try ports.append(a, l.port);
    const four = try project(a, artifacts, p.ipv4, scope, false, &.{}, "", ports.items);
    const six = if (p.ipv6.enabled) try project(a, artifacts, p.ipv6, scope, true, &.{}, "", ports.items) else null;
    const data = try std.json.Stringify.valueAlloc(a, .{ .ok = true, .applied = false, .planDigest = checked.plan_digest, .ingress = entry, .requested = p.proxyIpv6, .reason = p.ipv6.reason, .filterAAAA = p.dnsFilterAAAA, .listeners = ports.items, .v4 = four, .v6 = six }, .{});
    try artifacts.append(a, .{ .name = "dual.json", .bytes = data });
}
fn render(a: Allocator, input: Value, dir: Text, out: *std.Io.Writer) !bool {
    if (input == .object and input.object.contains("ingress")) return bridgeTables(a, input, dir, out);
    if (input != .object or input.object.count() != (if (input.object.contains("secondSource")) @as(usize, 5) else 4)) return error.InvalidScope;
    const s = try tcp.Scope.parse(a, try ctx.required(input, "scope"));
    const v = try V6.parse(a, try ctx.required(input, "v6"));
    if (s.interface.len != 12 or !std.mem.startsWith(u8, s.interface, "b15c") or
        !std.mem.startsWith(u8, s.source, "192.0.2.") or !std.mem.startsWith(u8, s.target, "198.51.100.") or
        s.first < 61001 or std.mem.indexOfScalar(u16, s.ports, 53) != null) return error.InvalidScope;
    for (s.interface[4..]) |c| if (!std.ascii.isHex(c)) return error.InvalidScope;
    const raw = try token.snapshot(a, try ctx.required(input, "snapshot"));
    if (!raw.object.contains("xrayLists")) return error.InvalidGate;
    const verified = try xray.verifyMode(a, raw, try ctx.required(input, "plan"), out, true) orelse return false;
    const p = verified.plan;
    var ports: std.ArrayList(u16) = .empty;
    for (p.listeners) |l| {
        const port = s.physical(l.port);
        if (std.mem.indexOfScalar(u16, s.ports, port) != null) return error.InvalidScope;
        try ports.append(a, port);
    }
    var artifacts: Artifacts = .empty;
    // B20: two concurrent sources, limited to the two lab clients.
    var clients = [_]Text{ s.source, "192.0.2.20" };
    const count: usize = if (input.object.get("secondSource")) |other| blk: {
        if (other != .string or !eq(other.string, clients[1]) or !eq(s.source, "192.0.2.10")) return error.InvalidScope;
        break :blk 2;
    } else 1;
    const four = try project(a, &artifacts, p.ipv4, s, false, clients[0..count], s.target, ports.items);
    const six = if (p.ipv6.enabled) try project(a, &artifacts, p.ipv6, s, true, &v.sources, v.target, ports.items) else null;
    const data = try std.json.Stringify.valueAlloc(a, .{ .ok = true, .applied = false, .planDigest = verified.plan_digest, .scope = s, .requested = p.proxyIpv6, .reason = p.ipv6.reason, .filterAAAA = p.dnsFilterAAAA, .listeners = ports.items, .devices = p.devices, .v4 = four, .v6 = six }, .{});
    try artifacts.append(a, .{ .name = "dual.json", .bytes = data });
    try files.publishCandidate(dir, artifacts.items);
    try out.writeAll(data);
    try out.writeByte('\n');
    return true;
}

pub fn run(a: Allocator, input: Value, dir: Text, out: *std.Io.Writer) !bool {
    return render(a, input, dir, out) catch |err| {
        const issue = switch (err) {
            error.PlanMismatch => profile.Result.failure(.corrupted, "plan_mismatch", "计划或能力已变，请重新生成。"),
            error.OutputConflict => profile.Result.failure(.corrupted, "output_conflict", "候选已有不同内容，拒绝覆盖。"),
            else => profile.Result.failure(.corrupted, "invalid_dual", "双栈试验范围、入口或私有目录无效。"),
        };
        try issue.write(out);
        return false;
    };
}
