//! Canonical JSON hashing, node config normalization, and 3.6.11 DBus -> Schema v2
//! upgrade conversion used by shunt_archive during install and legacy backup restore.
const std = @import("std");
const profile = @import("shunt_profile.zig");
const acl = @import("shunt_legacy_acl.zig");
const rules = @import("shunt_migrate_rules.zig");
const resolver = @import("shunt_resolver.zig");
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

pub fn canonicalDigest(a: Allocator, value: Value) !Text {
    return digest(a, try json(a, try sortedCopy(a, value)));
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

const Gate = struct {
    ports: Text,
    custom_ports: Text,
    udp: bool,
    quic_block: bool,
    ingress_mode: Text,
};

fn field(a: Allocator, db: Value, name: Text, idx: Text) !Text {
    return read(db, try std.fmt.allocPrint(a, "ss_acl_{s}_{s}", .{ name, idx }));
}

fn gate(a: Allocator, row: acl.Row, db: Value, ingress: u8) !Gate {
    var ports = row.ports;
    var udp = row.udp;
    var quic = row.quic;
    if (row.mode == 0) {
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
    gate: Gate,
    port_slot: ?u16 = null,
    rules: []const Value = &.{},
    default_target: struct { kind: Text = "main" } = .{},
    outbound_order: []const Text = &.{},
    global_ack: bool = false,
    global_ack_digest: Text = "",
};

fn devicesFor(a: Allocator, db: Value, prior: acl.Report) ![]const Device {
    const devices = try a.alloc(Device, prior.rows.len);
    for (prior.rows, devices) |row, *device| {
        const mode = if (row.action_mode == 7) prior.shunt_ingress else row.action_mode;
        const name_key = try std.fmt.allocPrint(a, "ss_acl_name_{s}", .{row.index});
        const raw_name = if (db.object.get(name_key)) |v| (if (v == .string) v.string else "") else "";
        const dev_name = try profile.sanitizeSingleLine(a, raw_name);
        const members = try a.alloc(Member, 1);
        members[0] = .{
            .id = try std.mem.concat(a, u8, &.{ "m_", row.index }),
            .label = dev_name,
            .enabled = true,
            .match_mode = @tagName(row.match),
            .ip = row.ip,
            .mac = row.mac,
            .mac_hint = row.mac_hint,
            .ipv6_mode = if (row.ipv6_mac) "mac" else "skip",
        };
        device.* = .{
            .id = try std.mem.concat(a, u8, &.{ "acl_", row.index }),
            .name = dev_name,
            .members = members,
            .mode = mode,
            .gate = try gate(a, row, db, prior.shunt_ingress),
        };
    }
    return devices;
}

fn rebindTarget(dir: *const resolver.Directory, t: *Value) !void {
    if (t.* != .object or !eq(try read(t.*, "kind"), "node")) return;
    const id = try read(t.*, "node_id");
    const ident = try read(t.*, "identity");
    var ref = resolver.Reference{ .cardId = "remaining_xray", .ruleId = "", .kind = "node", .active = false };
    dir.resolve(&ref, id, ident);
    if (ref.status == .rebound and ref.nodeId.len != 0) {
        try t.object.put("node_id", .{ .string = ref.nodeId });
    }
}

fn rebindTree(a: Allocator, input: Value, doc: *Value) !void {
    if (!input.object.contains("nodes") or !input.object.contains("mainId")) return;
    const dir = resolver.Directory.init(a, input) catch return;
    const tree = doc.object.getPtr("remaining_xray") orelse return;
    for (tree.object.getPtr("rules").?.array.items) |*r| {
        try rebindTarget(&dir, r.object.getPtr("target").?);
    }
    try rebindTarget(&dir, tree.object.getPtr("default_target").?);
}

pub const Import = struct {
    saved: Value,
    custom: Value,
};

pub fn forArchive(a: Allocator, input: Value) !Import {
    if (input != .object) return error.InvalidSnapshot;
    if (!eq(try read(input, "source"), "dbus")) return error.InvalidSnapshot;
    const db = input.object.get("dbus") orelse return error.InvalidSnapshot;
    if (db != .object) return error.InvalidSnapshot;
    const legacy = try acl.inspect(a, input);
    const devices = try devicesFor(a, db, legacy);
    const source_nodes = input.object.get("sourceNodes") orelse Value{ .array = std.json.Array.init(a) };
    const shared = try rules.convert(a, db, source_nodes);
    const doc_json = try json(a, .{
        .version = 2,
        .rev = 1,
        .updated_at = 0,
        .devices = devices,
        .default_acl_mode = if (legacy.default.mode == 0) Value{ .integer = 0 } else Value{ .string = "follow" },
        .default_gate = try gate(a, legacy.default, db, legacy.shunt_ingress),
        .remaining_xray = shared.tree,
    });
    const validated = try profile.validate(a, doc_json);
    var saved = validated.profiles orelse return error.InvalidCandidate;
    try rebindTree(a, input, &saved);
    return .{
        .saved = saved,
        .custom = shared.custom_presets,
    };
}
