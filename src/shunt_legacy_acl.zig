//! Read-only reconstruction of the 3.6.11 LAN ACL snapshot for upgrade migration.
//! Malformed or incomplete legacy rows are skipped gracefully rather than blocking install.
const std = @import("std");
const fields = @import("shunt_fields.zig");
const profile = @import("shunt_profile.zig");
const Value = std.json.Value;
const Text = []const u8;
const Allocator = std.mem.Allocator;
const common_ports = "22,80,443,8080,8443";

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

fn text(value: Value) !Text {
    if (value != .string or !profile.singleLine(value.string)) return error.InvalidSnapshot;
    return value.string;
}

fn get(obj: Value, key: Text) !Text {
    return text(obj.object.get(key) orelse return "");
}

fn flag(s: Text, fallback: bool) !bool {
    if (s.len == 0) return fallback;
    if (eq(s, "1")) return true;
    if (eq(s, "0")) return false;
    return error.InvalidFlag;
}

fn modeNumber(s: Text) !u8 {
    if (s.len == 1) switch (s[0]) {
        '0', '1', '2', '3', '5', '6', '7' => return s[0] - '0',
        else => {},
    };
    return error.InvalidMode;
}

fn digits(s: Text) bool {
    for (s) |c| if (!std.ascii.isDigit(c)) return false;
    return s.len != 0;
}

fn legacyIp(value: Text) bool {
    var it = std.mem.splitScalar(u8, value, '/');
    const ip = it.first();
    if (it.next()) |mask| {
        if (!digits(mask) or (std.fmt.parseUnsigned(u8, mask, 10) catch return false) > 32 or it.next() != null) return false;
    }
    var octets = std.mem.splitScalar(u8, ip, '.');
    for (0..4) |_| {
        const part = octets.next() orelse return false;
        if (!digits(part)) return false;
        _ = std.fmt.parseUnsigned(u8, part, 10) catch return false;
    }
    return octets.next() == null;
}

fn legacyMac(s: Text) bool {
    if (s.len != 17 or eq(s, "00:00:00:00:00:00")) return false;
    for (s, 0..) |c, i| {
        if (i % 3 == 2) {
            if (c != ':') return false;
        } else if (!std.ascii.isHex(c)) return false;
    }
    return true;
}

fn legacyPort(raw: Text) !u16 {
    if (!digits(raw) or raw[0] == '0') return error.InvalidPorts;
    return std.fmt.parseUnsigned(u16, raw, 10) catch error.InvalidPorts;
}

pub fn portsFor(mode: u8, raw: Text) !Text {
    if (mode == 0 or mode == 3 or eq(raw, "all")) return "all";
    if (raw.len == 0) return if (mode == 1) "80,443" else common_ports;
    var slots: usize = 0;
    var parts = std.mem.splitScalar(u8, raw, ',');
    while (parts.next()) |part| {
        var range = std.mem.splitScalar(u8, part, ':');
        const start = try legacyPort(range.first());
        slots += 1;
        if (range.next()) |end| {
            if (try legacyPort(end) <= start or range.next() != null) return error.InvalidPorts;
            slots += 1;
        }
        if (slots > 15) return error.InvalidPorts;
    }
    return raw;
}

pub const Match = enum { ip, mac, ip_mac, auto, default };

const SnapshotRow = struct {
    index: Text,
    mode: Text = "",
    ip: Text = "",
    mac: Text = "",
    port: Text = "",
    match: Text = "",
    udp: Text = "",
    quic: Text = "",

    fn order(_: void, a: SnapshotRow, b: SnapshotRow) bool {
        const x = std.mem.trimStart(u8, a.index, "0");
        const y = std.mem.trimStart(u8, b.index, "0");
        if (x.len != y.len) return x.len < y.len;
        if (eq(x, y)) return std.mem.lessThan(u8, a.index, b.index);
        return std.mem.lessThan(u8, x, y);
    }

    fn matchType(self: SnapshotRow) Match {
        for ([_]Match{ .ip, .ip_mac, .mac }) |m| if (eq(self.match, @tagName(m))) return m;
        return .auto;
    }

    fn complete(self: SnapshotRow, kind: Match, cidr: bool) bool {
        if (self.mode.len == 0 or self.port.len == 0) return false;
        return switch (kind) {
            .mac => legacyMac(self.mac),
            .ip_mac => !cidr and legacyIp(self.ip) and legacyMac(self.mac),
            .ip, .auto => legacyIp(self.ip),
            .default => unreachable,
        };
    }
};

fn collectRows(arena: Allocator, db: Value) ![]SnapshotRow {
    var rows: std.StringArrayHashMapUnmanaged(SnapshotRow) = .empty;
    var it = db.object.iterator();
    while (it.next()) |pair| {
        const key = pair.key_ptr.*;
        if (!std.mem.startsWith(u8, key, "ss_acl_")) continue;
        const end = std.mem.lastIndexOfScalar(u8, key, '_') orelse continue;
        if (end <= 7) continue;
        const field = key[7..end];
        const idx = key[end + 1 ..];
        if (!digits(idx)) continue;
        inline for (.{ "mode", "ip", "mac", "match", "port", "udp", "quic", "name" }) |name| {
            if (eq(field, name)) {
                const entry = try rows.getOrPut(arena, idx);
                if (!entry.found_existing) entry.value_ptr.* = .{ .index = idx };
                if (comptime !eq(name, "name")) @field(entry.value_ptr, name) = try text(pair.value_ptr.*);
            }
        }
    }
    const values = rows.values();
    std.mem.sort(SnapshotRow, values, {}, SnapshotRow.order);
    return values;
}

pub const Row = struct {
    index: Text,
    mode: u8,
    action_mode: u8,
    ports: Text,
    udp: bool,
    quic: bool,
    match: Match = .default,
    ip: Text = "",
    mac: Text = "",
    mac_hint: Text = "",
    ipv6_mac: bool = false,
};

pub const Report = struct {
    main_mode: u8,
    shunt_ingress: u8,
    udp_capable: bool,
    default: Row,
    rows: []const Row,
};

const Builder = struct {
    arena: Allocator,
    main: u8,
    capable: bool,
    udp_all: bool,
    block_quic: bool,
    rows: std.ArrayList(Row) = .empty,

    fn gate(self: *Builder, idx: Text, mode: u8, raw_ports: Text, raw_udp: Text, raw_quic: Text) !Row {
        const device = idx.len != 0;
        const requested_udp = try flag(raw_udp, device and self.udp_all);
        const udp = self.capable and (mode == 3 or requested_udp);
        const requested_quic = try flag(raw_quic, !device or self.block_quic);
        const force_quic = mode != 0 and !udp and !requested_quic;
        return .{
            .index = idx,
            .mode = mode,
            .action_mode = if (mode == 7) self.main else mode,
            .ports = try portsFor(mode, raw_ports),
            .udp = udp,
            .quic = requested_quic or force_quic,
        };
    }

    fn readDevice(self: *Builder, raw: SnapshotRow) !void {
        const kind = raw.matchType();
        const cidr = std.mem.indexOfScalar(u8, raw.ip, '/') != null;
        if (!raw.complete(kind, cidr)) return;
        const mode = modeNumber(raw.mode) catch return;
        var row = self.gate(raw.index, mode, raw.port, raw.udp, raw.quic) catch return;
        row.ip = raw.ip;
        if (kind == .ip and !cidr and legacyMac(raw.mac)) {
            row.mac_hint = try std.ascii.allocLowerString(self.arena, raw.mac);
        }
        if (kind != .ip and !cidr and legacyMac(raw.mac)) {
            row.mac = try std.ascii.allocLowerString(self.arena, raw.mac);
        }
        row.match = if (kind == .auto) (if (row.mac.len != 0) .mac else .ip) else kind;
        // Skip rows that cannot be cleanly represented in Schema v2.
        if (row.match != .mac) {
            var parts = std.mem.tokenizeAny(u8, raw.ip, "./");
            while (parts.next()) |part| {
                if (part.len > 1 and part[0] == '0') return;
            }
            if (!fields.validSource(raw.ip, row.match != .ip_mac)) return;
        }
        if (row.match != .ip) {
            if (row.mac.len == 0 or !fields.validMac(row.mac)) return;
        }
        if (row.match == .mac) row.ipv6_mac = true;
        try self.rows.append(self.arena, row);
    }
};

fn capability(input: Value, db: Value) !bool {
    const typ = try get(db, "ss_basic_type");
    const supplied = input.object.get("udp_capable");
    if (supplied) |v| if (v != .bool) return error.InvalidSnapshot;
    if (typ.len == 0) return if (supplied) |v| v.bool else error.MissingCapability;
    if (!eq(typ, "10") and !(typ.len == 1 and std.mem.indexOfScalar(u8, "013456789", typ[0]) != null))
        return error.UnknownNodeType;
    const capable = !eq(typ, "6") and !(eq(typ, "0") and eq(try get(db, "ss_basic_ss_obfs"), "tls"));
    if (supplied) |v| if (v.bool != capable) return error.ConflictingCapability;
    return capable;
}

fn validateSnapshot(input: Value) !Value {
    if (input != .object) return error.InvalidSnapshot;
    const db = input.object.get("dbus") orelse return error.InvalidSnapshot;
    if (db != .object) return error.InvalidSnapshot;
    for (db.object.keys(), db.object.values()) |k, v| {
        if (!std.mem.startsWith(u8, k, "ss_") or v != .string) return error.InvalidSnapshot;
    }
    return db;
}

pub fn inspect(arena: Allocator, input: Value) !Report {
    const db = try validateSnapshot(input);
    const capable = try capability(input, db);
    const main = try modeNumber(try get(db, "ss_basic_mode"));
    if (main == 0) return error.InvalidMode;
    const ingress: u8 = if (eq(try get(db, "ss_basic_shunt_ingress_mode"), "5")) 5 else 2;
    var b = Builder{
        .arena = arena,
        .main = main,
        .capable = capable,
        .udp_all = try flag(try get(db, "ss_basic_udpall"), false),
        .block_quic = try flag(try get(db, "ss_basic_block_quic"), true),
    };
    for (try collectRows(arena, db)) |raw| try b.readDevice(raw);

    const raw_default = try get(db, "ss_acl_default_mode");
    const follow = !eq(raw_default, "0");
    const mode = if (follow or b.rows.items.len == 0) main else 0;
    const format = try get(db, "ss_acl_default_mode_format");
    const legacy = follow and !eq(format, "2");
    const modern = try get(db, "ss_acl_default_ports");
    const single = try get(db, "ss_acl_default_port");
    const default = try b.gate(
        "",
        mode,
        if (legacy) common_ports else if (modern.len != 0) modern else single,
        if (legacy) "0" else try get(db, "ss_acl_default_udp"),
        try get(db, "ss_acl_default_quic"),
    );
    return .{
        .main_mode = main,
        .shunt_ingress = ingress,
        .udp_capable = capable,
        .default = default,
        .rows = b.rows.items,
    };
}

fn fixture(arena: Allocator, bytes: Text) !Report {
    return inspect(arena, try std.json.parseFromSliceLeaky(Value, arena, bytes, .{}));
}

test "legacy ACL numeric order, sparse indexes and malformed row skipping" {
    var pool = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pool.deinit();
    const r = try fixture(pool.allocator(),
        \\{"dbus":{"ss_basic_mode":"7","ss_acl_default_mode":"0",
        \\ "ss_acl_mode_10":"5","ss_acl_port_10":"all","ss_acl_match_10":"mac","ss_acl_mac_10":"02:00:00:00:00:AB",
        \\ "ss_acl_mode_2":"2","ss_acl_port_2":"80,1000:1002","ss_acl_ip_2":"192.0.2.0/24","ss_acl_mac_2":"02:00:00:00:00:AB",
        \\ "ss_acl_mode_1":"3","ss_acl_ip_1":"192.0.2.1"},"udp_capable":true}
    );
    try std.testing.expectEqual(@as(usize, 2), r.rows.len);
    try std.testing.expectEqualStrings("2", r.rows[0].index);
    try std.testing.expectEqualStrings("10", r.rows[1].index);
    try std.testing.expect(!r.rows[0].ipv6_mac);
    try std.testing.expect(r.rows[1].ipv6_mac);
    try std.testing.expectEqual(@as(u8, 0), r.default.mode);
}

test "legacy ACL stored zero on an empty list falls back to main mode" {
    var pool = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pool.deinit();
    const a = pool.allocator();
    const zero = try fixture(a,
        \\{"dbus":{"ss_basic_mode":"5","ss_acl_default_mode":"0","ss_acl_default_port":"22","ss_acl_default_udp":"1"},"udp_capable":true}
    );
    try std.testing.expectEqual(@as(u8, 5), zero.default.mode);
    try std.testing.expectEqualStrings("22", zero.default.ports);
    try std.testing.expect(zero.default.udp);
}

test "legacy ACL game fallback and port validation" {
    var pool = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pool.deinit();
    const a = pool.allocator();
    const r = try fixture(a,
        \\{"dbus":{"ss_basic_mode":"3","ss_basic_type":"4","ss_acl_mode_1":"7","ss_acl_match_1":"ip",
        \\ "ss_acl_ip_1":"192.0.2.1","ss_acl_mac_1":"02:00:00:00:00:01","ss_acl_quic_1":"0","ss_acl_port_1":"80"}}
    );
    const first = r.rows[0];
    try std.testing.expectEqual(@as(u8, 7), first.mode);
    try std.testing.expectEqual(@as(u8, 3), first.action_mode);
    try std.testing.expectEqualStrings("80", first.ports);
    try std.testing.expectEqualStrings("02:00:00:00:00:01", first.mac_hint);
    try std.testing.expect(!first.ipv6_mac and !first.udp and first.quic);
    try std.testing.expect(r.default.udp and eq(r.default.ports, "all"));
    try std.testing.expectError(error.InvalidPorts, portsFor(2, "22,443:80"));
    try std.testing.expectError(error.InvalidPorts, portsFor(2, "80:80"));
    try std.testing.expectEqualStrings("65534:65535", try portsFor(2, "65534:65535"));
}
