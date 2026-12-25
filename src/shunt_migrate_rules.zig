//! Convert 3.6.11 DBus shunt fields to the v2 remaining_xray tree.
//! All values are arena-backed. Preserves custom presets and rule ordering.
const std = @import("std");
const fields = @import("shunt_fields.zig");
const profile = @import("shunt_profile.zig");
const Catalog = @import("shunt_presets.zig").Catalog;
const Allocator = std.mem.Allocator;
const Text = []const u8;
const Value = std.json.Value;

pub const Result = struct {
    tree: Value,
    custom_presets: Value,
};

fn eq(s: Text, other: Text) bool {
    return std.mem.eql(u8, s, other);
}

fn array(a: Allocator) Value {
    return .{ .array = std.json.Array.init(a) };
}

fn str(s: Text) Value {
    return .{ .string = s };
}

fn object(a: Allocator, values: anytype) !Value {
    var obj = std.json.ObjectMap.init(a);
    inline for (std.meta.fields(@TypeOf(values))) |f| try obj.put(f.name, @field(values, f.name));
    return .{ .object = obj };
}

fn read(obj: Value, key: Text) !Text {
    const v = obj.object.get(key) orelse return "";
    if (v != .string or !profile.singleLine(v.string)) return error.InvalidLegacyRules;
    return v.string;
}

fn readId(a: Allocator, obj: Value, key: Text) !Text {
    if (obj.object.get(key)) |v| {
        if (v == .integer) {
            const n = profile.number(v) orelse return error.InvalidLegacyRules;
            return std.fmt.allocPrint(a, "{d}", .{n});
        }
    }
    return read(obj, key);
}

fn token(s: Text) bool {
    for (s) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return false;
    return s.len != 0;
}

fn decode(a: Allocator, s: Text) !Text {
    const decoder = if (std.mem.endsWith(u8, s, "=")) std.base64.standard.Decoder else std.base64.standard_no_pad.Decoder;
    const size = decoder.calcSizeForSlice(s) catch return error.InvalidLegacyRules;
    const out = try a.alloc(u8, size);
    decoder.decode(out, s) catch return error.InvalidLegacyRules;
    if (!std.unicode.utf8ValidateSlice(out) or std.mem.indexOfScalar(u8, out, 0) != null) return error.InvalidLegacyRules;
    return out;
}

fn readArray(a: Allocator, db: Value, key: Text) !Value {
    const s = try read(db, key);
    if (s.len == 0) return array(a);
    const value = switch (try profile.readDocument(a, try decode(a, s))) {
        .failure => return error.InvalidLegacyRules,
        .value => |v| v,
    };
    if (value != .array) return error.InvalidLegacyRules;
    return value;
}

fn legacyPrefixWidth(ip: Text) bool {
    const slash = std.mem.indexOfScalar(u8, ip, '/') orelse return true;
    const digits = ip.len - slash - 1;
    return if (std.mem.indexOfScalar(u8, ip, ':') == null) digits <= 2 else digits <= 3;
}

fn parseInline(a: Allocator, encoded: Text, domains: *Value, ips: *Value) !void {
    var domain_lines = array(a);
    var ip_lines = array(a);
    var geo = std.StringArrayHashMap(void).init(a);
    var lines = std.mem.splitScalar(u8, try decode(a, encoded), '\n');
    const ws = " \t\x0b\x0c\r";
    while (lines.next()) |line| {
        const raw = std.mem.trim(u8, line[0 .. std.mem.indexOfScalar(u8, line, '#') orelse line.len], ws);
        if (raw.len == 0) continue;
        if (std.ascii.startsWithIgnoreCase(raw, "geoip:")) {
            const tag = std.mem.trimStart(u8, raw[6..], ws);
            if (!token(tag)) return error.InvalidLegacyRules;
            try geo.put(try std.ascii.allocLowerString(a, tag), {});
        } else if (std.ascii.startsWithIgnoreCase(raw, "ip-cidr:")) {
            const ip = std.mem.trimStart(u8, raw[8..], ws);
            if (!fields.validRuleIp(ip) or !legacyPrefixWidth(ip) or std.mem.startsWith(u8, ip, "geoip:")) return error.InvalidLegacyRules;
            try ip_lines.array.append(str(ip));
        } else {
            try domain_lines.array.append(str(raw));
        }
    }

    if (domain_lines.array.items.len != 0 or ip_lines.array.items.len != 0) {
        var items = array(a);
        try items.array.append(try object(a, .{ .id = str("inline"), .domains = domain_lines, .ips = ip_lines }));
        const catalog = Catalog.init(a, array(a), items) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidLegacyRules,
        };
        const item = catalog.resolve("inline");
        if (!eq(item.status, "exact")) return error.InvalidLegacyRules;
        for (item.domains) |d| {
            if (!fields.validDomain(d)) return error.InvalidLegacyRules;
            try domains.array.append(str(d));
        }
        for (item.ips) |ip| try ips.array.append(str(ip));
    }
    for (geo.keys()) |tag| try ips.array.append(str(try std.mem.concat(a, u8, &.{ "geoip:", tag })));
    if (domains.array.items.len == 0 and ips.array.items.len == 0) return error.InvalidLegacyRules;
}

const Builder = struct {
    a: Allocator,
    source: std.StringHashMapUnmanaged(Text) = .empty,
    ids: std.StringHashMapUnmanaged(void) = .empty,
    enabled_count: usize = 0,

    fn indexSource(self: *Builder, source_nodes: Value) !void {
        if (source_nodes == .null) return;
        if (source_nodes != .array) return error.InvalidSourceNodes;
        for (source_nodes.array.items) |node| {
            if (node != .object) return error.InvalidSourceNodes;
            const id = read(node, "id") catch return error.InvalidSourceNodes;
            const identity = read(node, "identity") catch return error.InvalidSourceNodes;
            if (!profile.positiveId(id) or (identity.len != 0 and fields.trimField(identity).len == 0))
                return error.InvalidSourceNodes;
            const entry = try self.source.getOrPut(self.a, id);
            if (entry.found_existing) return error.InvalidSourceNodes;
            entry.value_ptr.* = identity;
        }
    }

    fn presets(self: *Builder, db: Value) !Value {
        const items = try readArray(self.a, db, "ss_basic_shunt_custom_presets");
        const c = try Catalog.init(self.a, array(self.a), items);
        for (items.array.items) |p| {
            const id = try read(p, "id");
            const item = c.resolve(id);
            if ((!p.object.contains("domain_b64") and !p.object.contains("ip_b64")) or
                !eq(item.status, "exact")) return error.InvalidCustomPresets;
            for (item.ips) |ip| if (!legacyPrefixWidth(ip)) return error.InvalidCustomPresets;
        }
        return items;
    }

    fn target(self: *Builder, rid: Text, id: Text, saved: Text) !Value {
        const fallback = rid.len == 0;
        if (std.ascii.eqlIgnoreCase(id, "DIRECT") or std.ascii.eqlIgnoreCase(id, "REJECT")) {
            const reject = std.ascii.eqlIgnoreCase(id, "REJECT");
            if (fallback and reject) return error.UnsupportedDefault;
            if (fallback and self.enabled_count == 0) {
                return object(self.a, .{ .kind = str("main") });
            }
            return object(self.a, .{ .kind = str(if (reject) "block" else "direct") });
        }
        if (id.len == 0 and saved.len == 0) {
            if (!fallback) return error.InvalidLegacyRules;
            return object(self.a, .{ .kind = str("main") });
        }
        if ((id.len != 0 and !profile.positiveId(id)) or (saved.len != 0 and fields.trimField(saved).len == 0))
            return error.InvalidLegacyRules;
        const original = self.source.get(id) orelse "";
        const identity = if (saved.len > 0) saved else original;
        var t = try object(self.a, .{ .kind = str("node"), .identity = str(identity), .label_snapshot = str("") });
        if (id.len != 0) try t.object.put("node_id", str(id));
        return t;
    }

    fn rule(self: *Builder, raw: Value) !Value {
        if (raw != .object) return error.InvalidLegacyRules;
        const id = try readId(self.a, raw, "id");
        if (!token(id) or id.len > 64 or (try self.ids.getOrPut(self.a, id)).found_existing)
            return error.InvalidLegacyRules;
        const enabled_text = if (raw.object.contains("enabled")) try readId(self.a, raw, "enabled") else "1";
        if (!eq(enabled_text, "1") and !eq(enabled_text, "0")) return error.InvalidLegacyRules;
        const enabled = eq(enabled_text, "1");
        const src = if (raw.object.contains("source")) try read(raw, "source") else "builtin";
        const preset = try read(raw, "preset");
        const payload = try read(raw, "custom_b64");
        var domains = array(self.a);
        var ips = array(self.a);
        if (eq(src, "builtin")) {
            if (!token(preset) or payload.len != 0) return error.InvalidLegacyRules;
        } else if (eq(src, "custom")) {
            if (preset.len != 0 or payload.len == 0) return error.InvalidLegacyRules;
            try parseInline(self.a, payload, &domains, &ips);
        } else return error.InvalidLegacyRules;

        const target_id = try readId(self.a, raw, "target_node_id");
        const t = try self.target(id, target_id, try read(raw, "target_node_identity"));
        if (enabled) self.enabled_count += 1;
        return object(self.a, .{
            .id = str(id),
            .enabled = Value{ .bool = enabled },
            .name = str(try read(raw, "remark")),
            .match_type = str(if (eq(src, "builtin")) "preset" else "custom"),
            .preset_id = str(preset),
            .custom_domains = domains,
            .custom_ips = ips,
            .protocol = array(self.a),
            .network = str("tcp,udp"),
            .port = str(""),
            .target = t,
        });
    }
};

pub fn convert(arena: Allocator, db: Value, source_nodes: Value) !Result {
    if (db != .object) return error.InvalidLegacyRules;
    var b = Builder{ .a = arena };
    try b.indexSource(source_nodes);
    const custom = b.presets(db) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCustomPresets,
    };
    const items = try readArray(arena, db, "ss_basic_shunt_rules");
    var rules = array(arena);
    for (items.array.items) |raw| {
        const value = try b.rule(raw);
        try rules.array.append(value);
    }
    const fallback = try b.target("", try read(db, "ss_basic_shunt_default_node"), try read(db, "ss_basic_shunt_default_node_identity"));
    return .{
        .tree = try object(arena, .{
            .rules = rules,
            .default_target = fallback,
            .outbound_order = array(arena),
            .global_ack = Value{ .bool = false },
            .global_ack_digest = str(""),
        }),
        .custom_presets = custom,
    };
}

fn encode(a: Allocator, plain: Text) !Value {
    const encoder = std.base64.standard.Encoder;
    return str(encoder.encode(try a.alloc(u8, encoder.calcSize(plain.len)), plain));
}

fn rulesDb(a: Allocator, rules: Text) !Value {
    return object(a, .{ .ss_basic_shunt_rules = try encode(a, rules) });
}

test "legacy rules: DBus double base64, actual inline syntax and stable order" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const text = try encode(a, "# comment\r\nDOMAIN,TEST.EXAMPLE\n*.Two.example\nkeyword:hello\ngeoip:CN\nip-cidr: 192.0.2.1\nIP-CIDR:2001:db8::/32\nfull:test.example\n");
    const payload = try std.json.Stringify.valueAlloc(a, .{
        .{ .id = "r_17", .source = "custom", .custom_b64 = text, .enabled = "1", .target_node_id = "reJECT", .remark = "拦截" },
        .{ .id = 2, .source = "builtin", .preset = "custom_preset_7", .enabled = "0", .target_node_id = "DiReCt", .custom_b64 = "" },
        .{ .id = "r_3", .preset = "media", .target_node_id = 103 },
    }, .{});
    var db = try rulesDb(a, payload);
    try db.object.put("ss_basic_shunt_default_node", str("DIRECT"));
    try db.object.put("ss_basic_shunt_custom_presets", try encode(a,
        \\[{"id":"custom_preset_7","domain_b64":"dHdvLmV4YW1wbGU=","ip_b64":"","customPreset":true,"label":"自定义"}]
    ));
    const old = try std.json.parseFromSliceLeaky(Value, a,
        \\[{"id":"103","identity":"trusted"}]
    , .{});
    const result = try convert(a, db, old);
    try std.testing.expectEqual(@as(usize, 1), result.custom_presets.array.items.len);
    const rules = result.tree.object.get("rules").?.array.items;
    try std.testing.expectEqualStrings("r_17", try read(rules[0], "id"));
    try std.testing.expectEqualStrings("拦截", try read(rules[0], "name"));
    try std.testing.expectEqualStrings("block", try read(rules[0].object.get("target").?, "kind"));
    try std.testing.expectEqualStrings(
        \\["full:test.example","domain:two.example","keyword:hello"]
    , try std.json.Stringify.valueAlloc(a, rules[0].object.get("custom_domains").?, .{}));
    try std.testing.expectEqualStrings(
        \\["192.0.2.1","2001:db8::/32","geoip:cn"]
    , try std.json.Stringify.valueAlloc(a, rules[0].object.get("custom_ips").?, .{}));
    try std.testing.expectEqualStrings("2", try read(rules[1], "id"));
    try std.testing.expect(!rules[1].object.get("enabled").?.bool);
    try std.testing.expectEqualStrings("custom_preset_7", try read(rules[1], "preset_id"));
    try std.testing.expectEqualStrings("direct", try read(rules[1].object.get("target").?, "kind"));
    try std.testing.expectEqualStrings("trusted", try read(rules[2].object.get("target").?, "identity"));
    try std.testing.expectEqualStrings("direct", try read(result.tree.object.get("default_target").?, "kind"));
}

test "legacy rules: no enabled rule uses main and rejects corrupted payloads" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var db = try rulesDb(a,
        \\[{"id":"9","enabled":"0","preset":"ai","target_node_id":"8","target_node_identity":"old"}]
    );
    try db.object.put("ss_basic_shunt_default_node", str("DIRECT"));
    const result = try convert(a, db, .null);
    try std.testing.expectEqualStrings("main", try read(result.tree.object.get("default_target").?, "kind"));
    try db.object.put("ss_basic_shunt_default_node", str("reject"));
    try std.testing.expectError(error.UnsupportedDefault, convert(a, db, .null));
    for ([_]Text{
        \\[{"id":"r","preset":"ai","target_node_id":"1"},{"id":"r","preset":"ai","target_node_id":"2"}]
        ,
        \\[{"id":"r","source":"custom","target_node_id":"2","custom_b64":"//8="}]
        ,
        \\{"id":"r"}
    }) |raw| {
        try std.testing.expectError(error.InvalidLegacyRules, convert(a, try rulesDb(a, raw), .null));
    }
}
