//! B13: private IPv4 TCP trial only. No process execution or netfilter I/O.
//! All hooks and inverses are fully scoped. The unchanged legacy PREROUTING
//! rules remain below this hook, so a direct verdict must terminate NAT.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const profile = @import("shunt_profile.zig");
const fields = @import("shunt_fields.zig");
const kernel = @import("shunt_plan_kernel.zig");
const files = @import("shunt_migration_files.zig");
const migration = @import("shunt_migration.zig");
const token = @import("shunt_confirmation.zig");
const xray = @import("shunt_xray.zig");
const Text = ctx.Text;
const Allocator = ctx.Allocator;
const Value = ctx.Value;
const eq = ctx.eq;

pub const Scope = struct {
    id: Text,
    interface: Text,
    source: Text,
    target: Text,
    first: u16,
    last: u16,
    ports: []const u16,
    sharedPort: u16 = 3333,

    pub fn parse(a: Allocator, input: Value) !Scope {
        const s = std.json.parseFromValueLeaky(Scope, a, input, .{}) catch return error.InvalidScope;
        if (s.id.len != 12 or s.interface.len == 0 or s.interface.len > 15 or eq(s.interface, "lo")) return error.InvalidScope;
        for (s.id) |b| if (!std.ascii.isHex(b)) return error.InvalidScope;
        for (s.interface) |b| {
            if (!std.ascii.isAlphanumeric(b) and b != '_' and b != '.' and b != '-') return error.InvalidScope;
        }
        if (!std.ascii.isAlphanumeric(s.interface[0])) return error.InvalidScope;
        for ([_]Text{ s.source, s.target }) |addr| {
            if (!fields.validSource(addr, false) or !eq(fields.trimField(addr), addr) or
                std.mem.startsWith(u8, addr, "0.") or std.mem.startsWith(u8, addr, "127.")) return error.InvalidScope;
        }
        if (eq(s.source, s.target) or s.first < 1024 or s.last < s.first or s.last - s.first >= 128 or
            s.ports.len == 0 or s.ports.len > 8) return error.InvalidScope;
        for (s.ports, 0..) |p, i| if (p == 0 or std.mem.indexOfScalar(u16, s.ports[0..i], p) != null) return error.InvalidScope;
        if (s.sharedPort != 3333 and (s.sharedPort < 38000 or s.sharedPort > 39999)) return error.InvalidScope;
        return s;
    }

    pub fn physical(self: Scope, port: u16) u16 {
        return if (port == 3333) self.sharedPort else port;
    }
};

pub const Table = struct {
    a: Allocator,
    table: Text,
    commands: std.ArrayList(Text) = .empty,
    inverses: std.ArrayList(Text) = .empty,

    pub fn chain(self: *Table, name: Text) !void {
        try self.commands.append(self.a, try std.fmt.allocPrint(self.a, "-N {s}", .{name}));
        try self.inverses.append(self.a, try std.fmt.allocPrint(self.a, "-X {s}", .{name}));
    }

    pub fn rule(self: *Table, name: Text, args: Text, insert: bool) !void {
        const line = try std.fmt.allocPrint(self.a, "{s} {s}{s} {s}", .{ if (insert) @as(Text, "-I") else "-A", name, if (insert) @as(Text, " 1") else "", args });
        try self.commands.append(self.a, line);
        try self.inverses.append(self.a, try std.fmt.allocPrint(self.a, "-D {s} {s}", .{ name, args }));
    }

    pub fn stream(self: Table, remove: bool) !Text {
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

pub fn numbers(a: Allocator, ports: []const u16) !Text {
    var data: std.ArrayList(u8) = .empty;
    for (ports, 0..) |p, i| {
        if (i > 0) try data.append(a, ',');
        try data.writer(a).print("{d}", .{p});
    }
    return data.items;
}

pub fn selected(a: Allocator, gate: Value) !Text {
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

pub fn source(a: Allocator, s: kernel.Source) !Text {
    if (eq(s.kind, "default")) return "";
    if (s.ip.len > 0 and (!fields.validSource(s.ip, true) or !eq(s.ip, fields.trimField(s.ip)))) return error.InvalidGate;
    if (s.mac.len > 0 and (!fields.validMac(s.mac) or !eq(s.mac, fields.trimField(s.mac)))) return error.InvalidGate;
    if (eq(s.kind, "ip") and s.ip.len > 0) return std.fmt.allocPrint(a, "-s {s} ", .{s.ip});
    if (eq(s.kind, "mac") and s.mac.len > 0) return std.fmt.allocPrint(a, "-m mac --mac-source {s} ", .{s.mac});
    if (eq(s.kind, "ip_mac") and s.ip.len > 0 and s.mac.len > 0)
        return std.fmt.allocPrint(a, "-s {s} -m mac --mac-source {s} ", .{ s.ip, s.mac });
    return error.InvalidGate;
}

const Row = struct {
    deviceId: Text,
    chain: Text,
    inboundTag: Text,
    port: u16,
    redirectPort: u16,
};

fn terminal(nat: *Table, name: Text, set: Text, action: Text) !void {
    const args = if (eq(set, "all")) try std.fmt.allocPrint(nat.a, "-p tcp -j {s}", .{action}) else try std.fmt.allocPrint(nat.a, "-p tcp -m set --match-set {s} dst -j {s}", .{ set, action });
    try nat.rule(name, args, false);
}

fn branch(nat: *Table, name: Text, e: kernel.Entry, port: u16) !void {
    const a = nat.a;
    if (e.tcp == .bypass) return terminal(nat, name, "all", "ACCEPT");
    if (!e.terminal or port == 0) return error.InvalidGate;
    const ports = try selected(a, e.gate);
    if (ports.len > 0) try nat.rule(name, try std.fmt.allocPrint(a, "-p tcp -m multiport ! --dports {s} -j ACCEPT", .{ports}), false);
    const redirect = try std.fmt.allocPrint(a, "REDIRECT --to-ports {d}", .{port});
    for (e.policy) |step| {
        const action: Text = if (step.forward) redirect else "ACCEPT";
        if (eq(step.set, "ondemand")) {
            try terminal(nat, name, "shunt_od_static", action);
            try terminal(nat, name, "shunt_od_dyn", action);
        } else try terminal(nat, name, step.set, action);
        if (eq(step.set, "all")) return;
    }
    return error.InvalidGate;
}

fn render(a: Allocator, input: Value, dir: Text, out: *std.Io.Writer) !bool {
    if (input != .object or input.object.count() != 3) return error.InvalidScope;
    const s = try Scope.parse(a, try ctx.required(input, "scope"));
    const raw = try token.snapshot(a, try ctx.required(input, "snapshot"));
    if (!raw.object.contains("xrayLists")) return error.InvalidGate;
    const verified = try xray.verify(a, raw, try ctx.required(input, "plan"), out) orelse return false;
    const p = verified.plan;
    const root = try std.mem.concat(a, u8, &.{ "F13_", s.id });
    const guard = try std.mem.concat(a, u8, &.{ root, "_I" });
    var nat = Table{ .a = a, .table = "nat" };
    var filter = Table{ .a = a, .table = "filter" };
    try nat.chain(root);
    try terminal(&nat, root, p.ipv4.bypassSet, "ACCEPT");
    const rows = try a.alloc(Row, p.ipv4.entries.len);
    for (p.ipv4.entries, rows, 0..) |e, *row, i| {
        const name = try std.fmt.allocPrint(a, "{s}_{d}", .{ root, i });
        const port = s.physical(e.port);
        try nat.chain(name);
        try branch(&nat, name, e, port);
        for (e.sources) |src_item| {
            try nat.rule(root, try std.fmt.allocPrint(a, "-p tcp {s}-j {s}", .{ try source(a, src_item), name }), false);
        }
        row.* = .{ .deviceId = e.deviceId, .chain = name, .inboundTag = e.inboundTag, .port = e.port, .redirectPort = port };
    }
    const match = try std.fmt.allocPrint(a, "-i {s} -s {s}/32 -p tcp --sport {d}:{d}", .{ s.interface, s.source, s.first, s.last });
    const hook = try std.fmt.allocPrint(a, "{s} -d {s}/32 -m multiport --dports {s} -j {s}", .{ match, s.target, try numbers(a, s.ports), root });
    try nat.rule("PREROUTING", hook, true);

    var ports: std.ArrayList(u16) = .empty;
    for (p.listeners) |l| if (l.ipv4 and l.tcp) {
        try ports.append(a, s.physical(l.port));
    };
    if (ports.items.len > 0) {
        try filter.chain(guard);
        for (s.ports) |dest| {
            try filter.rule(guard, try std.fmt.allocPrint(a, "{s} -m conntrack --ctstate DNAT --ctorigdst {s} --ctorigdstport {d} -j ACCEPT", .{ match, s.target, dest }), false);
        }
        try filter.rule(guard, "-j DROP", false);
        var i: usize = 0;
        while (i < ports.items.len) : (i += 15) {
            const chunk = ports.items[i..@min(i + 15, ports.items.len)];
            try filter.rule("INPUT", try std.fmt.allocPrint(a, "-p tcp -m multiport --dports {s} -j {s}", .{ try numbers(a, chunk), guard }), true);
        }
    }
    const artifacts = [_]files.Artifact{
        .{ .name = "filter.add", .bytes = try filter.stream(false) },
        .{ .name = "nat.add", .bytes = try nat.stream(false) },
        .{ .name = "nat.del", .bytes = try nat.stream(true) },
        .{ .name = "filter.del", .bytes = try filter.stream(true) },
        .{ .name = "tcp4.json", .bytes = try std.json.Stringify.valueAlloc(a, .{ .ok = true, .applied = false, .planDigest = verified.plan_digest, .scope = s, .root = root, .guard = guard, .listeners = ports.items, .rows = rows }, .{}) },
    };
    try files.publishCandidate(dir, &artifacts);
    try out.writeAll(artifacts[4].bytes);
    try out.writeByte('\n');
    return true;
}

pub fn run(a: Allocator, input: Value, dir: Text, out: *std.Io.Writer) !bool {
    return render(a, input, dir, out) catch |err| {
        const issue = switch (err) {
            error.PlanMismatch => profile.Result.failure(.corrupted, "plan_mismatch", "计划已变化，请重新生成。"),
            error.OutputConflict => profile.Result.failure(.corrupted, "output_conflict", "候选已有不同内容，拒绝覆盖。"),
            else => profile.Result.failure(.corrupted, "invalid_tcp4", "测试范围、入口或私有输出目录不符合 IPv4 TCP 试验要求。"),
        };
        try issue.write(out);
        return false;
    };
}
