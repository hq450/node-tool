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

fn readRaw(obj: Value, key: Text) !Text {
    const v = obj.object.get(key) orelse return "";
    if (v != .string) return error.InvalidLegacyRules;
    return v.string;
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

fn readEnabled(a: Allocator, obj: Value) !bool {
    const v = obj.object.get("enabled") orelse return true;
    switch (v) {
        .bool => |b| return b,
        .integer => |n| {
            if (n == 1) return true;
            if (n == 0) return false;
            return error.InvalidLegacyRules;
        },
        .string => |s| {
            const trimmed = fields.trimField(s);
            if (trimmed.len == 0 or eq(trimmed, "1") or std.ascii.eqlIgnoreCase(trimmed, "true")) return true;
            if (eq(trimmed, "0") or std.ascii.eqlIgnoreCase(trimmed, "false")) return false;
            return error.InvalidLegacyRules;
        },
        else => {
            _ = a;
            return error.InvalidLegacyRules;
        },
    }
}

fn truncateUtf8(s: Text, max_bytes: usize) Text {
    if (s.len <= max_bytes) return s;
    var end = max_bytes;
    while (end > 0 and (s[end] & 0xc0) == 0x80) : (end -= 1) {}
    return s[0..end];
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

fn isAsciiPrintable(s: Text) bool {
    for (s) |ch| if (!std.ascii.isPrint(ch)) return false;
    return true;
}

// Match 3.6.11 runtime tolerance: normalize common legacy/Clash syntaxes and
// skip unrecognized lines (e.g. non-existent geosite: tags, stray URLs) so a
// single non-standard line never aborts an entire 3.6.11 -> 3.7.x migration.
fn cleanLegacyDomainLine(a: Allocator, raw_line: Text) !?Text {
    const no_comment = raw_line[0 .. std.mem.indexOfScalar(u8, raw_line, '#') orelse raw_line.len];
    const line = fields.trimField(no_comment);
    if (line.len == 0 or !isAsciiPrintable(line)) return null;
    const lower = try std.ascii.allocLowerString(a, line);
    const ws = " \t\x0b\x0c\r";
    var prefix: Text = "domain:";
    var value: Text = lower;
    var clash_comma = false;
    for ([_]struct { pat: Text, out: Text, comma: bool }{
        .{ .pat = "domain-suffix,", .out = "domain:", .comma = true },
        .{ .pat = "domain-keyword,", .out = "keyword:", .comma = true },
        .{ .pat = "domain,", .out = "full:", .comma = true },
        .{ .pat = "domain:", .out = "domain:", .comma = false },
        .{ .pat = "full:", .out = "full:", .comma = false },
        .{ .pat = "keyword:", .out = "keyword:", .comma = false },
    }) |entry| {
        if (std.mem.startsWith(u8, lower, entry.pat)) {
            prefix = entry.out;
            value = lower[entry.pat.len..];
            clash_comma = entry.comma;
            break;
        }
    }
    value = std.mem.trim(u8, value, ws);
    if (clash_comma) {
        if (std.mem.indexOfScalar(u8, value, ',')) |comma| {
            value = std.mem.trim(u8, value[0..comma], ws);
        }
    }
    if (eq(prefix, "keyword:")) {
        if (value.len == 0) return null;
        for (value) |ch| {
            if (!std.ascii.isAlphanumeric(ch) and ch != '.' and ch != '_' and ch != '-') return null;
        }
        return try std.mem.concat(a, u8, &.{ prefix, value });
    }
    if (std.mem.indexOfScalar(u8, value, ':') != null) return null;
    value = std.mem.trimStart(u8, value, "*.");
    value = std.mem.trimEnd(u8, value, ".");
    if (value.len == 0 or !fields.validDomain(value)) return null;
    return try std.mem.concat(a, u8, &.{ prefix, value });
}

fn cleanLegacyIpLine(a: Allocator, raw_line: Text, allow_bare: bool) !?Text {
    const no_comment = raw_line[0 .. std.mem.indexOfScalar(u8, raw_line, '#') orelse raw_line.len];
    const line = fields.trimField(no_comment);
    if (line.len == 0 or !isAsciiPrintable(line)) return null;
    const lower = try std.ascii.allocLowerString(a, line);
    const ws = " \t\x0b\x0c\r";
    var value: Text = lower;
    var had_prefix = false;
    var clash_comma = false;
    for ([_]struct { pat: Text, comma: bool }{
        .{ .pat = "ip-cidr6:", .comma = false },
        .{ .pat = "ip-cidr6,", .comma = true },
        .{ .pat = "ip-cidr:", .comma = false },
        .{ .pat = "ip-cidr,", .comma = true },
    }) |entry| {
        if (std.mem.startsWith(u8, lower, entry.pat)) {
            value = lower[entry.pat.len..];
            had_prefix = true;
            clash_comma = entry.comma;
            break;
        }
    }
    if (!had_prefix and !allow_bare) return null;
    value = std.mem.trim(u8, value, ws);
    if (clash_comma) {
        if (std.mem.indexOfScalar(u8, value, ',')) |comma| {
            value = std.mem.trim(u8, value[0..comma], ws);
        }
    }
    if (value.len == 0 or std.mem.startsWith(u8, value, "geoip:")) return null;
    if (!fields.validRuleIp(value) or !legacyPrefixWidth(value)) return null;
    if (std.mem.indexOfScalar(u8, value, ':') != null and std.mem.indexOfScalar(u8, value, '/') == null) {
        return try std.mem.concat(a, u8, &.{ value, "/128" });
    }
    return value;
}

fn joinLines(a: Allocator, keys: []const Text) !Text {
    if (keys.len == 0) return "";
    var out: std.ArrayList(u8) = .empty;
    for (keys, 0..) |k, i| {
        if (i > 0) try out.append(a, '\n');
        try out.appendSlice(a, k);
    }
    return out.items;
}

fn parseInline(a: Allocator, encoded: Text, domains: *Value, ips: *Value) !bool {
    var domain_set = std.StringArrayHashMap(void).init(a);
    var ip_set = std.StringArrayHashMap(void).init(a);
    var geo = std.StringArrayHashMap(void).init(a);
    var lines = std.mem.splitScalar(u8, try decode(a, encoded), '\n');
    const ws = " \t\x0b\x0c\r";
    while (lines.next()) |line| {
        const raw = fields.trimField(line[0 .. std.mem.indexOfScalar(u8, line, '#') orelse line.len]);
        if (raw.len == 0) continue;
        if (std.ascii.startsWithIgnoreCase(raw, "geoip:")) {
            const tag = std.mem.trim(u8, raw[6..], ws);
            if (token(tag)) {
                try geo.put(try std.ascii.allocLowerString(a, tag), {});
            }
        } else if (try cleanLegacyIpLine(a, raw, true)) |ip| {
            try ip_set.put(ip, {});
        } else if (try cleanLegacyDomainLine(a, raw)) |dom| {
            try domain_set.put(dom, {});
        }
    }
    for (domain_set.keys()) |d| try domains.array.append(str(d));
    for (ip_set.keys()) |ip| try ips.array.append(str(ip));
    for (geo.keys()) |tag| try ips.array.append(str(try std.mem.concat(a, u8, &.{ "geoip:", tag })));
    return domains.array.items.len != 0 or ips.array.items.len != 0;
}

const Builder = struct {
    a: Allocator,
    source: std.StringHashMapUnmanaged(Text) = .empty,
    ids: std.StringHashMapUnmanaged(void) = .empty,
    dropped_presets: std.StringHashMapUnmanaged(void) = .empty,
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
        var cleaned = array(self.a);
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        for (items.array.items) |p| {
            if (p != .object) return error.InvalidCustomPresets;
            const id = try read(p, "id");
            if (!token(id) or id.len > 64) return error.InvalidCustomPresets;
            if ((try seen.getOrPut(self.a, id)).found_existing) continue;
            if (!p.object.contains("domain_b64") and !p.object.contains("ip_b64")) {
                try self.dropped_presets.put(self.a, id, {});
                continue;
            }
            var dom_set = std.StringArrayHashMap(void).init(self.a);
            var ip_set = std.StringArrayHashMap(void).init(self.a);
            const raw_dom_b64 = try read(p, "domain_b64");
            if (raw_dom_b64.len != 0) {
                const decoded_dom = try decode(self.a, raw_dom_b64);
                var lines = std.mem.splitScalar(u8, decoded_dom, '\n');
                while (lines.next()) |line| {
                    if (try cleanLegacyDomainLine(self.a, line)) |tok| {
                        try dom_set.put(tok, {});
                    }
                }
            }
            const raw_ip_b64 = try read(p, "ip_b64");
            if (raw_ip_b64.len != 0) {
                const decoded_ip = try decode(self.a, raw_ip_b64);
                var lines = std.mem.splitScalar(u8, decoded_ip, '\n');
                while (lines.next()) |line| {
                    if (try cleanLegacyIpLine(self.a, line, true)) |tok| {
                        try ip_set.put(tok, {});
                    }
                }
            }
            if (dom_set.count() == 0 and ip_set.count() == 0) {
                try self.dropped_presets.put(self.a, id, {});
                continue;
            }
            const raw_label = if (p.object.get("label")) |v| (if (v == .string) v.string else "") else "";
            const raw_name = if (p.object.get("name")) |v| (if (v == .string) v.string else "") else "";
            const clean_label_0 = fields.trimField(try profile.sanitizeSingleLine(self.a, if (raw_label.len > 0) raw_label else raw_name));
            const label = truncateUtf8(if (clean_label_0.len > 0) clean_label_0 else id, 128);
            const raw_desc = if (p.object.get("description")) |v| (if (v == .string) v.string else "") else "";
            const desc = truncateUtf8(fields.trimField(try profile.sanitizeSingleLine(self.a, raw_desc)), 1024);
            const raw_pol = if (p.object.get("policy")) |v| (if (v == .string) v.string else "") else "";
            const policy: Text = if (eq(raw_pol, "direct") or eq(raw_pol, "reject") or eq(raw_pol, "proxy")) raw_pol else "proxy";
            const clean_dom_b64 = if (dom_set.count() > 0) try encode(self.a, try joinLines(self.a, dom_set.keys())) else str("");
            const clean_ip_b64 = if (ip_set.count() > 0) try encode(self.a, try joinLines(self.a, ip_set.keys())) else str("");
            const site_count: i64 = @intCast(dom_set.count());
            const ip_count: i64 = @intCast(ip_set.count());
            try cleaned.array.append(try object(self.a, .{
                .id = str(id),
                .label = str(label),
                .description = str(desc),
                .policy = str(policy),
                .domain_b64 = clean_dom_b64,
                .ip_b64 = clean_ip_b64,
                .customPreset = Value{ .bool = true },
                .kind = str("定制规则"),
                .site_count = Value{ .integer = site_count },
                .ip_count = Value{ .integer = ip_count },
                .count = Value{ .integer = site_count + ip_count },
            }));
        }
        const c = try Catalog.init(self.a, array(self.a), cleaned);
        for (cleaned.array.items) |p| {
            const id = try read(p, "id");
            const item = c.resolve(id);
            if ((!p.object.contains("domain_b64") and !p.object.contains("ip_b64")) or
                !eq(item.status, "exact")) return error.InvalidCustomPresets;
            for (item.ips) |ip| if (!legacyPrefixWidth(ip)) return error.InvalidCustomPresets;
        }
        return cleaned;
    }

    fn target(self: *Builder, rid: Text, raw_id: Text, saved: Text) !Value {
        const fallback = rid.len == 0;
        const id = if (fallback and eq(raw_id, "0")) "" else raw_id;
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

    fn rule(self: *Builder, raw: Value) !?Value {
        if (raw != .object) return error.InvalidLegacyRules;
        const id = try readId(self.a, raw, "id");
        if (!token(id) or id.len > 64 or (try self.ids.getOrPut(self.a, id)).found_existing)
            return error.InvalidLegacyRules;
        var enabled = try readEnabled(self.a, raw);
        const src = if (raw.object.contains("source")) try read(raw, "source") else "builtin";
        var preset = try read(raw, "preset");
        const payload = try read(raw, "custom_b64");
        var domains = array(self.a);
        var ips = array(self.a);
        if (eq(src, "builtin")) {
            if (!token(preset)) return error.InvalidLegacyRules;
            if (self.dropped_presets.contains(preset)) return null;
        } else if (eq(src, "custom")) {
            preset = "";
            if (payload.len == 0) return null;
            if (!try parseInline(self.a, payload, &domains, &ips)) return null;
        } else return error.InvalidLegacyRules;

        const raw_target_id = try readId(self.a, raw, "target_node_id");
        const target_id = if (eq(raw_target_id, "0")) "" else raw_target_id;
        const target_ident = try read(raw, "target_node_identity");
        const t = if (target_id.len == 0 and target_ident.len == 0) blk: {
            enabled = false;
            break :blk try object(self.a, .{ .kind = str("main") });
        } else try self.target(id, target_id, target_ident);
        const clean_remark = try profile.sanitizeSingleLine(self.a, try readRaw(raw, "remark"));
        if (enabled) self.enabled_count += 1;
        return try object(self.a, .{
            .id = str(id),
            .enabled = Value{ .bool = enabled },
            .name = str(clean_remark),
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
        if (try b.rule(raw)) |value| {
            try rules.array.append(value);
        }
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

test "legacy rules: tolerate 3.6.11 custom preset geosite/Clash/dirty lines and dead/empty entries" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Real 3.6.11 user custom preset with unsupported geosite:anthropic + Clash comma/spaces + dirty lines
    const dom_b64 = try encode(a,
        "domain:statsig.com\n" ++
            "geosite:anthropic\n" ++
            "DOMAIN-SUFFIX, intercom.io, PROXY\n" ++
            "DOMAIN, api.stripe.com, DIRECT\n" ++
            "DOMAIN-KEYWORD, datadog, PROXY\n" ++
            "https://ignored.example/path\n" ++
            "*.sentry.io.\n" ++
            "bad_underscore.example\n" ++
            "keyword:sift\n",
    );
    const ip_b64 = try encode(a,
        "ip-cidr: 192.0.2.0/24\n" ++
            "IP-CIDR, 198.51.100.1/32, no-resolve\n" ++
            "2001:db8::1\n" ++
            "geoip:cn\n" ++
            "not-an-ip\n",
    );
    const only_bad_b64 = try encode(a, "geosite:nonexistent\n# just comment\n");
    const custom_presets_json = try std.json.Stringify.valueAlloc(a, .{
        .{ .id = "custom_preset_claude", .label = "", .description = "line1\nline2", .policy = "weird", .domain_b64 = dom_b64, .ip_b64 = ip_b64, .customPreset = true },
        .{ .id = "custom_preset_dead", .label = "Dead", .domain_b64 = only_bad_b64, .ip_b64 = "" },
    }, .{});

    const inline_mixed = try encode(a, "192.0.2.9\nIP-CIDR, 198.51.100.0/24, DIRECT\ngeosite:anthropic\nDOMAIN-SUFFIX, example.org, PROXY\n");
    const inline_dead = try encode(a, "geosite:anthropic\nhttp://bad\n");
    const rules_payload = try std.json.Stringify.valueAlloc(a, .{
        .{ .id = "r_ok", .enabled = true, .source = "builtin", .preset = "custom_preset_claude", .custom_b64 = "stale_ignored", .target_node_id = "486", .remark = "Claude\n外围" },
        .{ .id = "r_dead_preset", .enabled = "1", .source = "builtin", .preset = "custom_preset_dead", .target_node_id = "486" },
        .{ .id = "r_inline_ok", .enabled = "1", .source = "custom", .preset = "stale_preset", .custom_b64 = inline_mixed, .target_node_id = "486" },
        .{ .id = "r_inline_dead", .enabled = "1", .source = "custom", .custom_b64 = inline_dead, .target_node_id = "486" },
        .{ .id = "r_empty_target", .enabled = "1", .source = "builtin", .preset = "ai", .target_node_id = "0", .target_node_identity = "" },
    }, .{});

    var db = try rulesDb(a, rules_payload);
    try db.object.put("ss_basic_shunt_custom_presets", try encode(a, custom_presets_json));
    try db.object.put("ss_basic_shunt_default_node", str("0"));

    const result = try convert(a, db, .null);
    // Dead custom preset dropped; cleaned Claude preset kept with label fallback & sanitized description/policy
    try std.testing.expectEqual(@as(usize, 1), result.custom_presets.array.items.len);
    const cp = result.custom_presets.array.items[0];
    try std.testing.expectEqualStrings("custom_preset_claude", try read(cp, "id"));
    try std.testing.expectEqualStrings("custom_preset_claude", try read(cp, "label"));
    try std.testing.expectEqualStrings("line1 line2", try read(cp, "description"));
    try std.testing.expectEqualStrings("proxy", try read(cp, "policy"));
    try std.testing.expectEqualStrings(
        "domain:statsig.com\ndomain:intercom.io\nfull:api.stripe.com\nkeyword:datadog\ndomain:sentry.io\nkeyword:sift",
        try decode(a, try read(cp, "domain_b64")),
    );
    try std.testing.expectEqualStrings(
        "192.0.2.0/24\n198.51.100.1/32\n2001:db8::1/128",
        try decode(a, try read(cp, "ip_b64")),
    );

    // Dead preset rule & all-invalid inline rule skipped; 3 rules preserved
    const out_rules = result.tree.object.get("rules").?.array.items;
    try std.testing.expectEqual(@as(usize, 3), out_rules.len);
    try std.testing.expectEqualStrings("r_ok", try read(out_rules[0], "id"));
    try std.testing.expect(out_rules[0].object.get("enabled").?.bool);
    try std.testing.expectEqualStrings("Claude 外围", try read(out_rules[0], "name"));

    try std.testing.expectEqualStrings("r_inline_ok", try read(out_rules[1], "id"));
    try std.testing.expectEqualStrings("", try read(out_rules[1], "preset_id"));
    try std.testing.expectEqualStrings(
        \\["domain:example.org"]
    , try std.json.Stringify.valueAlloc(a, out_rules[1].object.get("custom_domains").?, .{}));
    try std.testing.expectEqualStrings(
        \\["192.0.2.9","198.51.100.0/24"]
    , try std.json.Stringify.valueAlloc(a, out_rules[1].object.get("custom_ips").?, .{}));

    // Empty/zero target preserved as disabled + main
    try std.testing.expectEqualStrings("r_empty_target", try read(out_rules[2], "id"));
    try std.testing.expect(!out_rules[2].object.get("enabled").?.bool);
    try std.testing.expectEqualStrings("main", try read(out_rules[2].object.get("target").?, "kind"));
    try std.testing.expectEqualStrings("main", try read(result.tree.object.get("default_target").?, "kind"));
}
