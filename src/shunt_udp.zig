//! B14. Render only a scoped trial. No shell interpolation, DBus or apply.
//! Private target sets let a single controlled peer exercise different
//! policies without mutating the router's real lists. ignlist always wins.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const kernel = @import("shunt_plan_kernel.zig");
const tcp = @import("shunt_tcp.zig");
const profile = @import("shunt_profile.zig");
const files = @import("shunt_migration_files.zig");
const token = @import("shunt_confirmation.zig");
const xray = @import("shunt_xray.zig");
const Text = ctx.Text;
const Allocator = ctx.Allocator;
const Value = ctx.Value;
const Table = tcp.Table;
const fmt = std.fmt.allocPrint;
const eq = ctx.eq;

pub const Row = struct {
    deviceId: Text,
    mangle: Text,
    filter: Text,
    inboundTag: Text,
    port: u16,
    tproxyPort: u16,
};

pub const Policy = struct {
    prefix: Text,
    six: bool = false,
    direct: Text = "ACCEPT",
    sets: std.StringArrayHashMapUnmanaged(Text) = .empty,

    pub fn verdict(self: *Policy, t: *Table, chain: Text, set: Text, action: Text) !void {
        const a = t.a;
        const proto: Text = if (eq(t.table, "nat")) "tcp" else "udp";
        if (eq(set, "all")) return t.rule(chain, try fmt(a, "-p {s} -j {s}", .{ proto, action }), false);
        const item = try self.sets.getOrPut(a, set);
        if (!item.found_existing) item.value_ptr.* = try fmt(a, "{s}_s{d}", .{ self.prefix, item.index });
        try t.rule(chain, try fmt(a, "-p {s} -m set --match-set {s} dst -j {s}", .{ proto, item.value_ptr.*, action }), false);
    }

    pub fn apply(self: *Policy, t: *Table, chain: Text, e: kernel.Entry, forward: Text, direct: Text) !void {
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

    pub fn branch(self: *Policy, m: *Table, f: *Table, row: Row, e: kernel.Entry) !void {
        if (!e.terminal) return error.InvalidGate;
        if (e.filter443 == .reject_forward) {
            try self.apply(f, row.filter, e, if (self.six) "REJECT --reject-with icmp6-port-unreachable" else "REJECT --reject-with icmp-port-unreachable", "RETURN");
        } else try f.rule(row.filter, "-j RETURN", false);

        if (e.udp443 == .return_then_filter) try m.rule(row.mangle, try fmt(m.a, "-p udp --dport 443 -j {s}", .{self.direct}), false);
        if (e.udp == .bypass) return m.rule(row.mangle, try fmt(m.a, "-j {s}", .{self.direct}), false);
        if (row.tproxyPort == 0) return error.InvalidGate;
        if (e.udp == .tproxy_selected) {
            const ports = try tcp.selected(m.a, e.gate);
            if (ports.len > 0) try m.rule(row.mangle, try fmt(m.a, "-p udp -m multiport ! --dports {s} -j {s}", .{ ports, self.direct }), false);
        }
        const proxy = try fmt(m.a, "TPROXY --on-port {d} --tproxy-mark 0x07", .{row.tproxyPort});
        try self.apply(m, row.mangle, e, proxy, self.direct);
    }
};

fn render(a: Allocator, input: Value, dir: Text, out: *std.Io.Writer) !bool {
    if (input != .object or input.object.count() != 3) return error.InvalidScope;
    const s = try tcp.Scope.parse(a, try ctx.required(input, "scope"));
    // Leave bridge-specific DNS interception and its ACL exemptions intact.
    if (std.mem.indexOfScalar(u16, s.ports, 53) != null) return error.InvalidScope;
    const raw = try token.snapshot(a, try ctx.required(input, "snapshot"));
    if (!raw.object.contains("xrayLists")) return error.InvalidGate;
    const verified = try xray.verify(a, raw, try ctx.required(input, "plan"), out) orelse return false;
    const p = verified.plan;
    var m = Table{ .a = a, .table = "mangle" };
    var f = Table{ .a = a, .table = "filter" };
    const root = try fmt(a, "F14_{s}", .{s.id});
    var policy = Policy{ .prefix = root };
    const mc = try fmt(a, "{s}_M", .{root});
    const fc = try fmt(a, "{s}_F", .{root});
    try m.chain(mc);
    try f.chain(fc);
    try m.rule(mc, try fmt(a, "-m set --match-set {s} dst -j ACCEPT", .{p.ipv4.bypassSet}), false);
    try f.rule(fc, try fmt(a, "-m set --match-set {s} dst -j RETURN", .{p.ipv4.bypassSet}), false);
    const rows = try a.alloc(Row, p.ipv4.entries.len);
    for (p.ipv4.entries, rows, 0..) |e, *row, i| {
        row.* = .{
            .deviceId = e.deviceId,
            .inboundTag = e.inboundTag,
            .port = e.port,
            .tproxyPort = s.physical(e.port),
            .mangle = try fmt(a, "{s}{d}", .{ mc, i }),
            .filter = try fmt(a, "{s}{d}", .{ fc, i }),
        };
        try m.chain(row.mangle);
        try f.chain(row.filter);
        try policy.branch(&m, &f, row.*, e);
        for (e.sources) |src_item| {
            const src = try tcp.source(a, src_item);
            try m.rule(mc, try fmt(a, "{s}-j {s}", .{ src, row.mangle }), false);
            // Goto skips subsequent ACL rows, then the stock QUIC handler.
            // RETURN resumes FORWARD after its jump, preserving other firewalls.
            try f.rule(fc, try fmt(a, "{s}-g {s}", .{ src, row.filter }), false);
        }
    }
    const match = try fmt(a, "-i {s} -s {s}/32 -d {s}/32 -p udp --sport {d}:{d}", .{ s.interface, s.source, s.target, s.first, s.last });
    const scope = try fmt(a, "{s} -m multiport --dports {s}", .{ match, try tcp.numbers(a, s.ports) });
    try m.rule("PREROUTING", try fmt(a, "{s} -j {s}", .{ scope, mc }), true);
    if (std.mem.indexOfScalar(u16, s.ports, 443) != null)
        try f.rule("SHADOWSOCKS", try fmt(a, "{s} --dport 443 -g {s}", .{ match, fc }), true);
    var ports: std.ArrayList(u16) = .empty;
    if (p.ipv4.requiresUdpRoute) {
        for (p.listeners) |l| if (l.ipv4 and l.udp) {
            const port = s.physical(l.port);
            if (std.mem.indexOfScalar(u16, s.ports, port) != null) return error.InvalidScope;
            try ports.append(a, port);
        };
        var i: usize = 0;
        while (i < ports.items.len) : (i += 15) {
            const chunk = ports.items[i..@min(i + 15, ports.items.len)];
            try f.rule("INPUT", try fmt(a, "-p udp -m multiport --dports {s} -j DROP", .{try tcp.numbers(a, chunk)}), true);
        }
        try f.rule("INPUT", try fmt(a, "{s} -m mark --mark 0x07 -j ACCEPT", .{scope}), true);
    }
    var sets = std.json.ObjectMap.init(a);
    for (policy.sets.keys(), policy.sets.values()) |k, v| try sets.put(k, .{ .string = v });
    const artifacts = [_]files.Artifact{
        .{ .name = "filter.add", .bytes = try f.stream(false) },
        .{ .name = "mangle.add", .bytes = try m.stream(false) },
        .{ .name = "mangle.del", .bytes = try m.stream(true) },
        .{ .name = "filter.del", .bytes = try f.stream(true) },
        .{ .name = "udp4.json", .bytes = try std.json.Stringify.valueAlloc(a, .{
            .ok = true,
            .applied = false,
            .planDigest = verified.plan_digest,
            .scope = s,
            .root = root,
            .mangle = mc,
            .filter = fc,
            .sets = Value{ .object = sets },
            .requiresUdpRoute = p.ipv4.requiresUdpRoute,
            .listeners = ports.items,
            .rows = rows,
        }, .{}) },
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
            else => profile.Result.failure(.corrupted, "invalid_udp4", "测试范围、入口或私有输出目录不符合 IPv4 UDP 试验要求。"),
        };
        try issue.write(out);
        return false;
    };
}
