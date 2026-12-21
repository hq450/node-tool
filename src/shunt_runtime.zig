//! B12. Materialize a verified B06 target graph without DBus or global caches.
//! The host supplies free ports and only those leases whose live owners it
//! has checked. Reuse still requires the same identity and helper inputs.
const std = @import("std");
const main = @import("main.zig");
const ctx = @import("shunt_plan_context.zig");
const profile = @import("shunt_profile.zig");
const planner = @import("shunt_plan.zig");
const migration = @import("shunt_migration.zig");
const files = @import("shunt_migration_files.zig");
const auth = @import("shunt_confirmation.zig");
const Text = ctx.Text;
const Allocator = ctx.Allocator;
const Value = ctx.Value;
const eq = ctx.eq;
const get = ctx.get;

const Node = struct {
    nodeId: Text,
    refs: usize,
    port: u16 = 0,
};
const Group = struct {
    key: Text,
    protocol: Text,
    digest: Text = "",
    config: Text = "",
    nodes: []Node = &.{},
    reused: bool = false,
};

fn json(a: Allocator, obj: anytype) !Text {
    const data = try std.json.Stringify.valueAlloc(a, obj, .{});
    if (data.len > profile.max_input) return error.TooLarge;
    return data;
}

fn executable(a: Allocator, folder: Text, name: Text) !void {
    const path = try std.fs.path.join(a, &.{ folder, name });
    const f = std.fs.openFileAbsolute(path, .{ .mode = .read_only }) catch return error.MissingBinary;
    defer f.close();
    const stat = try std.posix.fstat(f.handle);
    if (!std.posix.S.ISREG(stat.mode) or stat.mode & 0o111 == 0) return error.MissingBinary;
    var header: [52]u8 = undefined;
    if (try f.readAll(&header) != header.len or !eq(header[0..4], "\x7fELF") or header[5] != 1) return error.InvalidAbi;
    const arch = @import("builtin").cpu.arch;
    const machine: u16 = switch (arch) {
        .arm, .thumb => 40,
        .aarch64 => 183,
        .x86_64 => 62,
        else => return error.InvalidAbi,
    };
    if (header[4] != @sizeOf(usize) / 4 or std.mem.readInt(u16, header[18..20], .little) != machine) return error.InvalidAbi;
    if (machine == 40 and std.mem.readInt(u32, header[36..40], .little) & 0x400 != 0 and
        @import("builtin").abi != .musleabihf and @import("builtin").abi != .gnueabihf) return error.InvalidAbi;
}

fn settings(a: Allocator, obj: *Value, key: Text) !*Value {
    if (obj.* != .object) return error.InvalidMaterial;
    if (!obj.object.contains(key)) try obj.object.put(key, .{ .object = std.json.ObjectMap.init(a) });
    const child = obj.object.getPtr(key).?;
    if (child.* != .object) return error.InvalidMaterial;
    return child;
}

/// Use the resolved endpoints, never the stale numeric references of a chain.
fn chain(a: Allocator, landing: Value, tag: Text, relay: Text) !Value {
    var doc = try profile.cloneValue(a, landing);
    if (doc != .object or doc.object.contains("proxySettings")) return error.InvalidChain;
    try doc.object.put("tag", .{ .string = tag });
    _ = doc.object.orderedRemove("sockopt");
    const stream = try settings(a, &doc, "streamSettings");
    const opts = try settings(a, stream, "sockopt");
    if (opts.object.contains("dialerProxy")) return error.InvalidChain;
    _ = opts.object.orderedRemove("tcpFastOpen");
    try opts.object.put("dialerProxy", .{ .string = try std.mem.concat(a, u8, &.{ "proxy", relay }) });
    return doc;
}

const Pool = struct {
    free: []const Value,
    pos: usize = 0,
    used: std.StaticBitSet(32000) = .initEmpty(),

    fn reserve(self: *Pool, v: Value) !u16 {
        const n = try ctx.count(v);
        if (n < 12000 or n >= 32000 or n == 23456 or self.used.isSet(n)) return error.InvalidPort;
        self.used.set(n);
        return @intCast(n);
    }

    fn next(self: *Pool) !u16 {
        if (self.pos == self.free.len) return error.InvalidPort;
        defer self.pos += 1;
        return self.reserve(self.free[self.pos]);
    }
};

fn fingerprint(a: Allocator, g: Group, nodes: std.StringHashMapUnmanaged(*Value)) !Text {
    var parts: std.ArrayList(Text) = .empty;
    for (g.nodes) |entry| {
        const row = nodes.get(entry.nodeId).?;
        var cfg = try migration.nodeConfiguration(a, row.*);
        for ([_]Text{ "configDigest", "name", "icon", "mode", "_rev", "_updated_at" }) |k| _ = cfg.object.orderedRemove(k);
        try parts.append(a, try migration.canonicalDigest(a, cfg));
    }
    return auth.hash(a, .{ "shunt-helper-v1", g.key, parts.items });
}

fn reuse(pool: *Pool, g: *Group, leases: Value) !void {
    for (leases.array.items) |lease| {
        if (lease != .object) return error.InvalidLease;
        if (!eq(try ctx.read(lease, "key", ""), g.key) or !eq(try ctx.read(lease, "digest", ""), g.digest)) continue;
        if (g.reused) return error.InvalidLease;
        const rows = try ctx.required(lease, "nodes");
        if (rows != .array or rows.array.items.len != g.nodes.len) return error.InvalidLease;
        for (rows.array.items, g.nodes) |r, *entry| {
            if (r != .object or !eq(try ctx.read(r, "nodeId", ""), entry.nodeId)) return error.InvalidLease;
            entry.port = try pool.reserve(try ctx.required(r, "port"));
        }
        g.reused = true;
    }
}

fn compile(a: Allocator, input: Value, output: Text, bins: Text, writer: *std.Io.Writer) !bool {
    const snap = try ctx.required(input, "snapshot");
    const free = try ctx.required(input, "availablePorts");
    const leases = try ctx.required(input, "leases");
    if (input.object.count() != 3 or free != .array or leases != .array or leases.array.items.len > 64) return error.InvalidLease;
    const c = switch (try planner.build(a, snap)) {
        .failure => |issue| {
            try issue.write(writer);
            return false;
        },
        .compiled => |c| c,
    };
    const p = c.plan;
    if (!p.ok or !p.routingCompiled) {
        try std.json.Stringify.value(.{ .ok = false, .status = "blocked", .errors = p.errors }, .{}, writer);
        try writer.writeByte('\n');
        return false;
    }
    if ((p.mainMode != 7 and p.mainMode != 2) or p.xrayListsDigest.len == 0) return error.InvalidMaterial;
    if (p.resources.ssr > (if (@sizeOf(usize) == 4) @as(usize, 2) else 3) or
        p.resources.tuic > (if (@sizeOf(usize) == 4) @as(usize, 1) else 2)) return error.AbiQuota;
    try executable(a, bins, "xray");
    var nodes: std.StringHashMapUnmanaged(*Value) = .empty;
    for (snap.object.get("nodes").?.array.items) |*row| try nodes.put(a, get(row.*, "id"), row);
    var groups: std.StringArrayHashMapUnmanaged(Group) = .empty;
    for (p.sidecars) |s| {
        const t = try groups.getOrPut(a, s.processKey);
        if (!t.found_existing) {
            const name: Text = if (eq(s.protocol, "ssr")) "rss-local" else if (eq(s.protocol, "tuic")) "tuic-client" else "anytls-zig";
            try executable(a, bins, name);
            t.value_ptr.* = .{ .key = s.processKey, .protocol = s.protocol };
        }
        var refs: usize = 0;
        for (p.outbounds) |o| {
            if (eq(o.nodeId, s.nodeId)) refs = o.owners.len;
        }
        if (refs == 0) return error.InvalidMaterial;
        const row = t.value_ptr;
        row.nodes = try a.realloc(row.nodes, row.nodes.len + 1);
        row.nodes[row.nodes.len - 1] = .{ .nodeId = s.nodeId, .refs = refs };
    }
    var pool = Pool{ .free = free.array.items };
    var exports: std.ArrayList(files.Artifact) = .empty;
    var leaves: std.StringHashMapUnmanaged(Value) = .empty;
    for (groups.values()) |*g| {
        std.mem.sort(Node, g.nodes, {}, struct {
            fn less(_: void, x: Node, y: Node) bool {
                return std.mem.lessThan(u8, x.nodeId, y.nodeId);
            }
        }.less);
        g.digest = try fingerprint(a, g.*, nodes);
        try reuse(&pool, g, leases);
    }
    for (groups.values(), 0..) |*g, i| {
        var endpoints = std.json.Array.init(a);
        for (g.nodes) |*n| {
            if (!g.reused) n.port = try pool.next();
            const material = try main.shuntLeaf(a, nodes.get(n.nodeId).?.*, n.port);
            try leaves.put(a, n.nodeId, material.outbound.?);
            try endpoints.append(material.helper.?);
        }
        const config = if (eq(g.protocol, "anytls")) try json(a, .{ .endpoints = endpoints.items }) else try json(a, endpoints.items[0]);
        g.config = try std.fmt.allocPrint(a, "helper-{d}.json", .{i});
        try exports.append(a, .{ .name = g.config, .bytes = config });
    }
    var rendered = std.json.Array.init(a);
    for (p.outbounds) |o| {
        const row = nodes.get(o.nodeId).?;
        const chain_node = eq(o.protocol, "chain");
        const id = if (chain_node) o.landingId else o.nodeId;
        const record = nodes.get(id) orelse return error.InvalidChain;
        if (chain_node) {
            for ([_]Text{ "chain_relay_identity", "chain_landing_identity" }) |k| {
                if ((try ctx.read(row.*, k, "")).len == 0) return error.InvalidChain;
            }
            const relay = nodes.get(o.relayId) orelse return error.InvalidChain;
            if ((try ctx.read(relay.*, "server", "")).len == 0 or (try ctx.read(record.*, "server", "")).len == 0) return error.InvalidChain;
        }
        const leaf = try leaves.getOrPut(a, id);
        if (!leaf.found_existing) leaf.value_ptr.* = (try main.shuntLeaf(a, record.*, null)).outbound.?;
        const item = if (chain_node) try chain(a, leaf.value_ptr.*, o.tag, o.relayId) else leaf.value_ptr.*;
        if (!eq(try ctx.read(item, "tag", ""), o.tag)) return error.InvalidMaterial;
        try row.object.put("configDigest", .{ .string = try migration.canonicalDigest(a, item) });
        try rendered.append(item);
    }
    const final = switch (try planner.build(a, snap)) {
        .failure => return error.InvalidMaterial,
        .compiled => |next| next.plan,
    };
    if (!final.ok or !final.routingCompiled) return error.InvalidMaterial;
    const packet = try json(a, .{ .snapshot = snap, .plan = final, .outbounds = rendered.items });
    const summary = try json(a, .{
        .ok = true,
        .version = 1,
        .groups = groups.values(),
        .outbounds = final.outbounds.len,
        .processes = final.resources.sidecarProcesses,
        .endpoints = final.resources.sidecars,
        .limits = final.resources.limits,
        .requestDigest = try migration.digest(a, packet),
    });
    try exports.append(a, .{ .name = "xray-request.json", .bytes = packet });
    try exports.append(a, .{ .name = "runtime.json", .bytes = summary });
    try files.publishCandidate(output, exports.items);
    try writer.writeAll(summary);
    try writer.writeByte('\n');
    return true;
}

pub fn run(a: Allocator, input: Value, output: Text, bins: Text, writer: *std.Io.Writer) !bool {
    return compile(a, input, output, bins, writer) catch |err| {
        const result = switch (err) {
            error.MissingBinary => profile.Result.failure(.corrupted, "missing_binary", "缺少可执行的 Xray 或旁路程序。"),
            error.InvalidAbi => profile.Result.failure(.corrupted, "invalid_abi", "旁路程序与目标 ABI 不兼容。"),
            error.AbiQuota => profile.Result.failure(.corrupted, "abi_quota", "旁路数量超过当前程序位宽上限。"),
            error.InvalidPort => profile.Result.failure(.corrupted, "invalid_port", "旁路端口无效、重复或不足。"),
            error.InvalidLease => profile.Result.failure(.corrupted, "invalid_lease", "旁路复用凭据无效。"),
            error.InvalidChain => profile.Result.failure(.corrupted, "invalid_chain", "链式端点身份或地址无法核实。"),
            error.OutputConflict => profile.Result.failure(.corrupted, "output_conflict", "已有候选内容不同，未覆盖。"),
            else => profile.Result.failure(.corrupted, "invalid_material", "无法生成完整出站材料，旧出口保持不变。"),
        };
        try result.write(writer);
        return false;
    };
}
