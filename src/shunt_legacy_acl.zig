//! Read-only reconstruction of the 3.6.11 LAN ACL. Inputs are snapshots,
//! never a skipd connection. Do not learn a MAC, repair keys, or activate v2.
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

// ss_base.sh checks numeric components and permits /0 and non-unicast MACs.
// Keep legacy completeness separate from the stricter v2 eligibility check.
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
    // xtables parses numbers with base 0 (0100 would mean 64).
    if (!digits(raw) or raw[0] == '0') return error.InvalidPorts;
    return std.fmt.parseUnsigned(u16, raw, 10) catch error.InvalidPorts;
}

pub fn portsFor(mode: u8, raw: Text) !Text {
    if (mode == 0 or mode == 3 or eq(raw, "all")) return "all";
    if (raw.len == 0) return if (mode == 1) "80,443" else common_ports;
    // Unlike the v2 gate, xt_multiport uses ':' and requires end > start.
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

const Match = enum { ip, mac, ip_mac, auto, default };
const Origin = enum { none, stored, neighbor, unresolved };
const Reason = enum {
    incomplete,
    unknown_match,
    no_source,
    dynamic_mac,
    incompatible_mac,
    incompatible_ip,
    default_zero_ignored,
    cold_start_mode_change,
    observed_mode_change,
    mode_seven_fallback,
    port_fallthrough,
    black_before_white,
    home_gfw_order,
    home_tcp_tail,
    unrecognized_default,
    legacy_format_overwrite,
    cidr_mac_cleanup,
    ipv6_state_unknown,
    ipv6_state_changed,
};
const Finding = struct { index: Text, reason: Reason };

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
            .mac => legacyMac(self.mac) or (!cidr and legacyIp(self.ip)),
            .ip_mac => !cidr and legacyIp(self.ip),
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
    quic_forced: bool,
    match: Match = .default,
    ip: Text = "",
    mac: Text = "",
    mac_hint: Text = "",
    mac_origin: Origin = .none,
    source4: ?Text = null,
    source6: ?Text = null,
};

const Table = enum { nat, mangle, filter };
const Chain = enum { RETURN, GFW, CHN, GAM, GLO, HOM, SHU };
const Entry = struct {
    family: u8,
    table: Table,
    index: Text,
    ports: Text,
    action: Chain,
    jump: enum { jump, goto },
    hooked: ?bool,
};

const Selector = struct { set: Text, forward: bool };
const Policy = struct {
    chain: Chain,
    first_match: []const Selector,
    tcp_tail: bool,
    udp_tail: bool,

    fn init(comptime chain: Chain, comptime like: Chain) Policy {
        const white = Selector{ .set = "white_list", .forward = false };
        const black = Selector{ .set = "black_list", .forward = true };
        const rules: []const Selector = comptime switch (like) {
            .GFW => &.{ white, black, .{ .set = "gfwlist", .forward = true }, .{ .set = "router", .forward = true } },
            .CHN, .GAM => &.{ black, .{ .set = "chnroute", .forward = false }, white },
            .GLO => &.{white},
            .HOM => &.{ black, .{ .set = "gfwlist", .forward = false }, white },
            else => unreachable,
        };
        return .{ .chain = chain, .first_match = rules, .tcp_tail = like != .GFW and like != .HOM, .udp_tail = like != .GFW };
    }
};

pub const Report = struct {
    // Success means only that the old behavior was read.
    ok: bool = true,
    migration_verified: bool = false,
    stored_mode: u8,
    main_mode: u8,
    cold_start_mode: u8,
    shunt_ingress: u8,
    udp_capable: bool,
    ipv6_requested: ?bool,
    ipv6_active: ?bool,
    mangle: bool,
    legacy_follow: bool,
    default_port_key: enum { legacy_follow, ss_acl_default_ports, ss_acl_default_port, mode_default },
    default: Row,
    rows: []const Row,
    skipped: []const Text,
    neighbor_lookups: bool,
    entries: []const Entry,
    policies: [6]Policy,
    review: []const Finding,
};

const Builder = struct {
    arena: Allocator,
    main: u8,
    capable: bool,
    ipv6_active: ?bool,
    udp_all: bool,
    block_quic: bool,
    ingress: u8,
    neighbors: Value,
    rows: std.ArrayList(Row) = .empty,
    skipped: std.ArrayList(Text) = .empty,
    review: std.ArrayList(Finding) = .empty,
    entries: std.ArrayList(Entry) = .empty,
    looked_up: bool = false,
    mangle: bool = false,

    fn note(self: *Builder, idx: Text, reason: Reason) !void {
        try self.review.append(self.arena, .{ .index = idx, .reason = reason });
    }

    fn gate(self: *Builder, idx: Text, mode: u8, raw_ports: Text, raw_udp: Text, raw_quic: Text) !Row {
        const device = idx.len != 0;
        const requested_udp = try flag(raw_udp, device and self.udp_all);
        const udp = self.capable and (mode == 3 or requested_udp);
        const requested_quic = try flag(raw_quic, !device or self.block_quic);
        const force_quic = mode != 0 and !udp and !requested_quic;
        // fss_init_acl_context uses udpall even for the default, unlike
        // get_acl_udp_flag. The actual PREROUTING hook is a separate result.
        if (self.capable and mode != 0 and (mode == 3 or try flag(raw_udp, self.udp_all))) self.mangle = true;
        return .{
            .index = idx,
            .mode = mode,
            .action_mode = if (mode == 7) self.main else mode,
            .ports = try portsFor(mode, raw_ports),
            .udp = udp,
            .quic = requested_quic or force_quic,
            .quic_forced = force_quic,
        };
    }

    fn readDevice(self: *Builder, raw: SnapshotRow) !void {
        const kind = raw.matchType();
        const cidr = std.mem.indexOfScalar(u8, raw.ip, '/') != null;
        if (!raw.complete(kind, cidr)) {
            try self.skipped.append(self.arena, raw.index);
            return self.note(raw.index, .incomplete);
        }
        var row = try self.gate(raw.index, try modeNumber(raw.mode), raw.port, raw.udp, raw.quic);
        if (kind == .auto and raw.match.len > 0) try self.note(raw.index, .unknown_match);
        row.ip = raw.ip;
        // A later prepare can remove this saved MAC. After a fresh read this
        // same row may be incomplete, changing even the default policy.
        if (kind == .mac and cidr) try self.note(raw.index, .cidr_mac_cleanup);
        if (kind == .ip and !cidr and legacyMac(raw.mac)) {
            row.mac_hint = try std.ascii.allocLowerString(self.arena, raw.mac);
        }
        if (kind != .ip and !cidr) {
            var mac = raw.mac;
            if (legacyMac(mac)) {
                row.mac_origin = .stored;
            } else if (raw.ip.len != 0) {
                self.looked_up = true;
                mac = try get(self.neighbors, raw.ip);
                row.mac_origin = if (legacyMac(mac)) .neighbor else .unresolved;
                try self.note(raw.index, .dynamic_mac);
            }
            if (legacyMac(mac)) row.mac = try std.ascii.allocLowerString(self.arena, mac);
        }
        row.match = if (kind == .auto) (if (row.mac.len != 0) .mac else .ip) else kind;
        if (row.match != .mac) {
            var parts = std.mem.tokenizeAny(u8, raw.ip, "./");
            while (parts.next()) |part| {
                if (part.len > 1 and part[0] == '0') return error.AmbiguousAddress;
            }
            if (!fields.validSource(raw.ip, true)) try self.note(raw.index, .incompatible_ip);
        }
        if (row.mac.len != 0 and !fields.validMac(row.mac)) try self.note(raw.index, .incompatible_mac);
        if (row.match == .ip) {
            row.source4 = try std.mem.concat(self.arena, u8, &.{ "-s ", raw.ip });
        } else if (row.mac.len != 0) {
            const mac_test = try std.mem.concat(self.arena, u8, &.{ "-m mac --mac-source ", row.mac });
            if (row.match == .mac) {
                row.source4 = mac_test;
                row.source6 = mac_test;
            } else {
                row.source4 = try std.mem.concat(self.arena, u8, &.{ "-s ", raw.ip, " ", mac_test });
            }
        } else try self.note(raw.index, .no_source);
        try self.rows.append(self.arena, row);
    }

    fn entry(self: *Builder, family: u8, table: Table, row: Row, ports: Text, action: Chain) !void {
        try self.entries.append(self.arena, .{
            .family = family,
            .table = table,
            .index = row.index,
            .ports = ports,
            .action = action,
            // Keep both families visible even when a hook is absent.
            .hooked = if (table == .mangle and !self.mangle) false else if (family == 6) self.ipv6_active else true,
            .jump = if (action == .RETURN or (row.index.len == 0 and table == .nat)) .jump else .goto,
        });
    }

    fn emit(self: *Builder, row: Row) !void {
        const action: Chain = switch (row.action_mode) {
            0 => .RETURN,
            1 => .GFW,
            2 => .CHN,
            3 => .GAM,
            5 => .GLO,
            6 => .HOM,
            7 => .SHU,
            else => unreachable,
        };
        const device = row.index.len != 0;
        if (device and row.source4 == null and row.source6 == null) return;
        if (row.mode != row.action_mode) try self.note(row.index, .mode_seven_fallback);
        if (device and !eq(row.ports, "all")) try self.note(row.index, .port_fallthrough);
        if (action == .CHN or action == .GAM or (action == .SHU and self.ingress == 2))
            try self.note(row.index, .black_before_white);
        if (action == .HOM) {
            try self.note(row.index, .black_before_white);
            try self.note(row.index, .home_gfw_order);
            try self.note(row.index, .home_tcp_tail);
        }
        for ([_]u8{ 4, 6 }) |family| {
            if (device and (if (family == 4) row.source4 else row.source6) == null) continue;
            try self.entry(family, .nat, row, row.ports, action);
            if (row.mode != 0 and row.udp) {
                if (row.quic) try self.entry(family, .mangle, row, "443", .RETURN);
                try self.entry(family, .mangle, row, row.ports, action);
            } else try self.entry(family, .mangle, row, "all", .RETURN);
            try self.entry(family, .filter, row, "443", if (row.quic) action else .RETURN);
        }
    }
};

fn capability(input: Value, db: Value) !bool {
    const typ = try get(db, "ss_basic_type");
    const supplied = input.object.get("udp_capable");
    if (supplied) |v| if (v != .bool) return error.InvalidSnapshot;
    if (typ.len == 0) return if (supplied) |v| v.bool else error.MissingCapability;
    // proxy_core_supports_udp defaults to true even for unknown values.
    // Only accept node types actually dispatched by ssconfig.sh.
    if (!eq(typ, "10") and !(typ.len == 1 and std.mem.indexOfScalar(u8, "013456789", typ[0]) != null))
        return error.UnknownNodeType;
    const capable = !eq(typ, "6") and !(eq(typ, "0") and eq(try get(db, "ss_basic_ss_obfs"), "tls"));
    if (supplied) |v| if (v.bool != capable) return error.ConflictingCapability;
    return capable;
}

fn validateSnapshot(input: Value) !Value {
    if (input != .object) return error.InvalidSnapshot;
    for (input.object.keys()) |k| {
        if (!eq(k, "dbus") and !eq(k, "udp_capable") and !eq(k, "neighbors") and
            !eq(k, "runtime_mode") and !eq(k, "ipv6_active")) return error.InvalidSnapshot;
    }
    const db = input.object.get("dbus") orelse return error.InvalidSnapshot;
    if (db != .object) return error.InvalidSnapshot;
    for (db.object.keys(), db.object.values()) |k, v| {
        if (!std.mem.startsWith(u8, k, "ss_") or v != .string) return error.InvalidSnapshot;
    }
    return db;
}

/// Only accepts a projected snapshot. Missing runtime_mode means evaluate the
/// ACL functions using ss_basic_mode; the cold-start adjustment is separate.
pub fn inspect(arena: Allocator, input: Value) !Report {
    const db = try validateSnapshot(input);
    const neighbors = input.object.get("neighbors") orelse Value{ .object = std.json.ObjectMap.init(arena) };
    if (neighbors != .object) return error.InvalidSnapshot;
    for (neighbors.object.keys(), neighbors.object.values()) |ip, mac| {
        if (!legacyIp(ip) or std.mem.indexOfScalar(u8, ip, '/') != null or !legacyMac(try text(mac)))
            return error.InvalidSnapshot;
    }
    const capable = try capability(input, db);
    const stored = try modeNumber(try get(db, "ss_basic_mode"));
    const main = if (input.object.get("runtime_mode")) |v| blk: {
        const n = profile.number(v) orelse return error.InvalidMode;
        switch (n) {
            1, 2, 3, 5, 6, 7 => break :blk @as(u8, @intCast(n)),
            else => return error.InvalidMode,
        }
    } else stored;
    if (stored == 0) return error.InvalidMode;
    const ipv6_active: ?bool = if (input.object.get("ipv6_active")) |v|
        if (v == .bool) v.bool else return error.InvalidSnapshot
    else
        null;
    const raw_ipv6 = try get(db, "ss_basic_proxy_ipv6");
    const requested: ?bool = if (raw_ipv6.len != 0) try flag(raw_ipv6, false) else null;
    const cold: u8 = if (stored == 3 and !capable) 2 else stored;
    const ingress: u8 = if (eq(try get(db, "ss_basic_shunt_ingress_mode"), "5")) 5 else 2;
    var b = Builder{
        .arena = arena,
        .main = main,
        .capable = capable,
        .ipv6_active = ipv6_active,
        .ingress = ingress,
        .udp_all = try flag(try get(db, "ss_basic_udpall"), false),
        .block_quic = try flag(try get(db, "ss_basic_block_quic"), true),
        .neighbors = neighbors,
    };
    if (ipv6_active == null) {
        try b.note("", .ipv6_state_unknown);
    } else if (requested != null and requested != ipv6_active) {
        try b.note("", .ipv6_state_changed);
    }
    if (cold != stored) try b.note("", .cold_start_mode_change);
    if (stored != main) try b.note("", .observed_mode_change);
    for (try collectRows(arena, db)) |raw| try b.readDevice(raw);

    // A complete row without a usable source still counts for *both* default
    // modes. A stored zero on an empty list follows the main mode, but does
    // NOT acquire the legacy follow profile for ports or UDP.
    const raw_default = try get(db, "ss_acl_default_mode");
    const follow = !eq(raw_default, "0");
    if (follow and raw_default.len != 0 and !eq(raw_default, "follow") and
        !eq(raw_default, "1") and !eq(raw_default, "2") and !eq(raw_default, "3") and
        !eq(raw_default, "5") and !eq(raw_default, "6")) try b.note("", .unrecognized_default);
    if (!follow and b.rows.items.len == 0) try b.note("", .default_zero_ignored);
    const mode = if (follow or b.rows.items.len == 0) main else 0;
    const format = try get(db, "ss_acl_default_mode_format");
    const legacy = follow and !eq(format, "2");
    if (legacy and format.len == 0) try b.note("", .legacy_format_overwrite);
    const modern = try get(db, "ss_acl_default_ports");
    const single = try get(db, "ss_acl_default_port");
    const default = try b.gate(
        "",
        mode,
        if (legacy) common_ports else if (modern.len != 0) modern else single,
        if (legacy) "0" else try get(db, "ss_acl_default_udp"),
        try get(db, "ss_acl_default_quic"),
    );
    for (b.rows.items) |row| try b.emit(row);
    try b.emit(default);
    return .{
        .stored_mode = stored,
        .main_mode = main,
        .cold_start_mode = cold,
        .shunt_ingress = ingress,
        .udp_capable = capable,
        .ipv6_requested = requested,
        .ipv6_active = ipv6_active,
        .mangle = b.mangle,
        .legacy_follow = legacy,
        .default_port_key = if (legacy) .legacy_follow else if (modern.len != 0) .ss_acl_default_ports else if (single.len != 0) .ss_acl_default_port else .mode_default,
        .default = default,
        .rows = b.rows.items,
        .skipped = b.skipped.items,
        .neighbor_lookups = b.looked_up,
        .entries = b.entries.items,
        .policies = .{
            Policy.init(.GFW, .GFW), Policy.init(.CHN, .CHN), Policy.init(.GAM, .GAM),
            Policy.init(.GLO, .GLO), Policy.init(.HOM, .HOM), if (ingress == 5) Policy.init(.SHU, .GLO) else Policy.init(.SHU, .CHN),
        },
        .review = b.review.items,
    };
}

pub fn failure(err: anyerror) profile.Result {
    return switch (err) {
        error.OutOfMemory => profile.Result.failure(.@"error", "memory", "ACL 快照解析资源不足"),
        error.InvalidMode => profile.Result.failure(.corrupted, "invalid_mode", "缺少或无法识别旧版主模式或 ACL 模式"),
        error.AmbiguousAddress => profile.Result.failure(.corrupted, "ambiguous_address", "旧版 IP 或掩码有前导零，无法安全确定地址范围"),
        error.InvalidPorts => profile.Result.failure(.corrupted, "invalid_ports", "旧版端口列表无效或超过 multiport 容量"),
        error.InvalidFlag => profile.Result.failure(.corrupted, "invalid_flag", "旧版开关未使用 0 或 1"),
        error.UnknownNodeType => profile.Result.failure(.corrupted, "unknown_node_type", "旧版节点类型无法识别"),
        error.MissingCapability => profile.Result.failure(.corrupted, "missing_capability", "缺少运行节点 UDP 能力"),
        error.ConflictingCapability => profile.Result.failure(.corrupted, "conflicting_capability", "节点类型和 UDP 能力不一致"),
        else => profile.Result.failure(.corrupted, "invalid_snapshot", "旧版 ACL 只读快照格式无效"),
    };
}

fn fixture(arena: Allocator, bytes: Text) !Report {
    return inspect(arena, try std.json.parseFromSliceLeaky(Value, arena, bytes, .{}));
}

test "legacy ACL numeric order, sparse indexes and different source families" {
    var pool = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pool.deinit();
    const r = try fixture(pool.allocator(),
        \\{"dbus":{"ss_basic_mode":"7","ss_acl_default_mode":"0",
        \\ "ss_acl_mode_10":"5","ss_acl_port_10":"all","ss_acl_match_10":"mac","ss_acl_mac_10":"02:00:00:00:00:AB",
        \\ "ss_acl_mode_2":"2","ss_acl_port_2":"80,1000:1002","ss_acl_ip_2":"192.0.2.0/24","ss_acl_mac_2":"02:00:00:00:00:AB",
        \\ "ss_acl_mode_1":"3","ss_acl_ip_1":"192.0.2.1"},"udp_capable":true,"ipv6_active":true}
    );
    try std.testing.expectEqual(2, r.rows.len);
    try std.testing.expectEqualStrings("1", r.skipped[0]);
    try std.testing.expectEqualStrings("2", r.rows[0].index);
    try std.testing.expectEqualStrings("10", r.rows[1].index);
    try std.testing.expectEqualStrings("-s 192.0.2.0/24", r.rows[0].source4.?);
    try std.testing.expect(r.rows[0].source6 == null);
    try std.testing.expectEqualStrings("-m mac --mac-source 02:00:00:00:00:ab", r.rows[1].source6.?);
    try std.testing.expectEqual(0, r.default.mode);
    try std.testing.expect(!r.migration_verified);
}

test "legacy ACL stored zero on an empty list is different from legacy follow" {
    var pool = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pool.deinit();
    const a = pool.allocator();
    const zero = try fixture(a,
        \\{"dbus":{"ss_basic_mode":"5","ss_acl_default_mode":"0","ss_acl_default_port":"22","ss_acl_default_udp":"1"},"udp_capable":true}
    );
    const follow = try fixture(a,
        \\{"dbus":{"ss_basic_mode":"5","ss_acl_default_mode":"follow","ss_acl_default_ports":"all","ss_acl_default_udp":"1"},"udp_capable":true}
    );
    try std.testing.expectEqual(5, zero.default.mode);
    try std.testing.expectEqualStrings("22", zero.default.ports);
    try std.testing.expect(zero.default.udp and !zero.legacy_follow);
    try std.testing.expectEqualStrings(common_ports, follow.default.ports);
    try std.testing.expect(!follow.default.udp and follow.legacy_follow);
}

test "legacy ACL a missing neighbor counts for defaults but cannot widen a joint match" {
    var pool = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pool.deinit();
    const data =
        \\{"ss_basic_mode":"7","ss_acl_default_mode":"0","ss_acl_mode_1":"7","ss_acl_ip_1":"192.0.2.9",
        \\ "ss_acl_match_1":"ip_mac","ss_acl_port_1":"80","ss_acl_udp_1":"1"}
    ;
    const missing = try fixture(pool.allocator(), "{\"udp_capable\":true,\"dbus\":" ++ data ++ "}");
    try std.testing.expect(missing.neighbor_lookups and missing.mangle);
    try std.testing.expect(missing.rows[0].source4 == null and missing.rows[0].source6 == null);
    try std.testing.expectEqual(0, missing.default.mode);
    for (missing.entries) |entry| try std.testing.expect(entry.index.len == 0);
    const learned = try fixture(pool.allocator(), "{\"udp_capable\":true,\"neighbors\":{\"192.0.2.9\":\"02:00:00:00:00:09\"},\"dbus\":" ++ data ++ "}");
    try std.testing.expectEqual(Origin.neighbor, learned.rows[0].mac_origin);
    try std.testing.expectEqualStrings("-s 192.0.2.9 -m mac --mac-source 02:00:00:00:00:09", learned.rows[0].source4.?);
    try std.testing.expect(learned.rows[0].source6 == null);
}

test "legacy ACL game fallback changes the chain but not the row's gate" {
    var pool = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pool.deinit();
    const r = try fixture(pool.allocator(),
        \\{"dbus":{"ss_basic_mode":"3","ss_basic_type":"4","ss_acl_mode_1":"7","ss_acl_match_1":"ip",
        \\ "ss_acl_ip_1":"192.0.2.1","ss_acl_mac_1":"02:00:00:00:00:01","ss_acl_quic_1":"0","ss_acl_port_1":"80"}}
    );
    const first = r.rows[0];
    try std.testing.expectEqual(7, first.mode);
    try std.testing.expectEqual(3, first.action_mode);
    try std.testing.expectEqual(Chain.GAM, r.entries[0].action);
    try std.testing.expectEqualStrings("80", first.ports);
    try std.testing.expectEqualStrings("02:00:00:00:00:01", first.mac_hint);
    try std.testing.expect(first.source6 == null and !first.udp and first.quic_forced);
    try std.testing.expect(r.default.udp and eq(r.default.ports, "all"));
}

test "legacy ACL effective hooks are distinct from generated rules" {
    var pool = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pool.deinit();
    const r = try fixture(pool.allocator(),
        \\{"dbus":{"ss_basic_mode":"3","ss_basic_type":"0","ss_basic_ss_obfs":"tls","ss_basic_proxy_ipv6":"1"},
        \\ "runtime_mode":2,"ipv6_active":false}
    );
    try std.testing.expectEqual(2, r.cold_start_mode);
    try std.testing.expectEqual(2, r.main_mode);
    try std.testing.expect(!r.mangle and !r.udp_capable);
    for (r.entries) |e| try std.testing.expectEqual(e.family == 4 and e.table != .mangle, e.hooked.?);
    const alt = try fixture(pool.allocator(),
        \\{"dbus":{"ss_basic_mode":"2","ss_basic_type":"4","ss_basic_udpall":"1","ss_acl_default_mode_format":"2"}}
    );
    try std.testing.expect(alt.mangle and !alt.default.udp);
    for (alt.entries) |e| if (e.family == 6) {
        try std.testing.expect(e.hooked == null);
    };
}

test "legacy ACL never silently uses a damaged snapshot" {
    var pool = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pool.deinit();
    const a = pool.allocator();
    try std.testing.expectError(error.MissingCapability, fixture(a, "{\"dbus\":{\"ss_basic_mode\":\"2\"}}"));
    try std.testing.expectError(error.ConflictingCapability, fixture(a,
        \\{"dbus":{"ss_basic_mode":"2","ss_basic_type":"6"},"udp_capable":true}
    ));
    try std.testing.expectError(error.InvalidPorts, portsFor(2, "22,443:80"));
    try std.testing.expectError(error.InvalidPorts, portsFor(2, "80,0"));
    try std.testing.expectError(error.InvalidPorts, portsFor(2, "80-90"));
    try std.testing.expectError(error.InvalidPorts, portsFor(2, "80:80"));
    try std.testing.expectError(error.InvalidPorts, portsFor(2, "0100"));
    try std.testing.expectEqualStrings("65534:65535", try portsFor(2, "65534:65535"));
}
