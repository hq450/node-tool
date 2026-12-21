//! Read-only preset expansion. The outer DBus JSON is already decoded.
//! Keep the two supported custom formats in sync with webs/src/shunt/presets.js.
const std = @import("std");
const fields = @import("shunt_fields.zig");
const mem = std.mem;
const Allocator = mem.Allocator;
const Text = []const u8;
const Value = std.json.Value;

pub const Result = struct {
    status: Text,
    domains: []const Text = &.{},
    ips: []const Text = &.{},
};

/// The caller owns the request arena. All keys and output strings live in
/// that arena, even when the JSON parse tree has a shorter lifetime.
pub const Catalog = struct {
    entries: std.StringHashMap(Result),

    pub fn init(allocator: Allocator, presets: Value, custom: Value) !Catalog {
        var self = Catalog{ .entries = std.StringHashMap(Result).init(allocator) };
        try self.add(allocator, presets, false);
        try self.add(allocator, custom, true);
        return self;
    }

    pub fn resolve(self: *const Catalog, id: Text) Result {
        return self.entries.get(id) orelse .{ .status = "missing" };
    }

    fn add(self: *Catalog, a: Allocator, items: Value, custom: bool) !void {
        if (items != .array) return error.InvalidCatalog;
        for (items.array.items) |item| {
            if (item != .object) return error.InvalidCatalog;
            const id = item.object.get("id") orelse return error.InvalidCatalog;
            if (id != .string or !validToken(id.string, "_-")) return error.InvalidCatalog;
            const slot = try self.entries.getOrPut(id.string);
            if (slot.found_existing) {
                slot.value_ptr.* = .{ .status = "ambiguous" };
                continue;
            }
            slot.key_ptr.* = try a.dupe(u8, id.string);
            slot.value_ptr.* = expand(a, item, custom) catch |err| switch (err) {
                error.InvalidItem => .{ .status = "unsupported" },
                else => return err,
            };
        }
    }
};

fn validToken(s: Text, extra: Text) bool {
    for (s) |ch| if (!std.ascii.isAlphanumeric(ch) and mem.indexOfScalar(u8, extra, ch) == null) return false;
    return s.len > 0;
}

const Format = enum { builtin, lines, encoded };

// Only the private catalog supplies digests. A user cannot supply an
// Xray asset path or a category expression in the digest.
pub fn validHash(text: Text) bool {
    if (text.len != 32) return false;
    for (text) |ch| if (!std.ascii.isDigit(ch) and !(ch >= 'a' and ch <= 'f')) return false;
    return true;
}

fn external(a: Allocator, item: Value, ip: bool) ![]const Text {
    if (item != .object) return error.InvalidItem;
    const hash = item.object.get(if (ip) "ip" else "site") orelse return error.InvalidItem;
    if (hash != .string) return error.InvalidItem;
    var result: std.ArrayList(Text) = .empty;
    if (hash.string.len != 0) {
        if (!validHash(hash.string)) return error.InvalidItem;
        try result.append(a, try std.mem.concat(a, u8, &.{
            if (ip) "ext:geoip_extra_" else "ext:geosite_extra_", hash.string[0..16], ".dat:FSS",
        }));
    }
    if (item.object.get(if (ip) "ipRefs" else "siteRefs")) |list| {
        if (list != .array) return error.InvalidItem;
        for (list.array.items) |v| {
            if (v != .string or !validToken(v.string, "._@-")) return error.InvalidItem;
            try result.append(a, try std.mem.concat(a, u8, &.{ if (ip) "geoip:" else "geosite:", v.string }));
        }
    }
    return result.items;
}

fn expand(a: Allocator, item: Value, separate: bool) !Result {
    const obj = item.object;
    if (obj.get("extra")) |extra| {
        if (!separate or obj.contains("domain_b64") or obj.contains("ip_b64") or obj.contains("domains") or obj.contains("ips")) return error.InvalidItem;
        const names = try external(a, extra, false);
        const nets = try external(a, extra, true);
        if (names.len + nets.len == 0) return error.InvalidItem;
        return .{ .status = "exact", .domains = names, .ips = nets };
    }
    const encoded = obj.contains("domain_b64") or obj.contains("ip_b64");
    var custom = separate or encoded;
    var marked_builtin = false;
    for ([_]Text{ "custom", "customPreset" }) |key| {
        if (obj.get(key)) |flag| {
            if (flag != .bool) return error.InvalidItem;
            custom = custom or flag.bool;
            marked_builtin = marked_builtin or !flag.bool;
        }
    }
    if (custom and marked_builtin) return error.InvalidItem;
    if (custom and (obj.contains("site") or obj.contains("ip"))) return error.InvalidItem;
    if ((!custom or encoded) and (obj.contains("domains") or obj.contains("ips"))) return error.InvalidItem;
    const format: Format = if (encoded) .encoded else if (custom) .lines else .builtin;
    const domains = try parseList(a, item, format, false);
    const ips = try parseList(a, item, format, true);
    if (domains.len == 0 and ips.len == 0) return error.InvalidItem;
    return .{ .status = "exact", .domains = domains, .ips = ips };
}

fn decode(a: Allocator, text: Text) !Text {
    const decoder = if (mem.endsWith(u8, text, "=")) std.base64.standard.Decoder else std.base64.standard_no_pad.Decoder;
    const length = decoder.calcSizeForSlice(text) catch return error.InvalidItem;
    const buf = try a.alloc(u8, length);
    decoder.decode(buf, text) catch return error.InvalidItem;
    if (!std.unicode.utf8ValidateSlice(buf)) return error.InvalidItem;
    return buf;
}

fn parseList(a: Allocator, item: Value, format: Format, ip: bool) ![]const Text {
    const key: Text = switch (format) {
        .builtin => if (ip) "ip" else "site",
        .lines => if (ip) "ips" else "domains",
        .encoded => if (ip) "ip_b64" else "domain_b64",
    };
    const value = item.object.get(key) orelse return &.{};
    var tokens = std.StringArrayHashMap(void).init(a);
    if (format == .encoded) {
        if (value != .string) return error.InvalidItem;
        var lines = mem.splitScalar(u8, try decode(a, value.string), '\n');
        while (lines.next()) |line| {
            if (try parseCustom(a, line, ip)) |token| try tokens.put(token, {});
        }
    } else {
        if (value != .array) return error.InvalidItem;
        for (value.array.items) |v| {
            if (v != .string) return error.InvalidItem;
            if (format == .builtin) {
                if (!validToken(v.string, if (ip) "_-" else "._@-")) return error.InvalidItem;
                try tokens.put(try mem.concat(a, u8, &.{ if (ip) "geoip:" else "geosite:", v.string }), {});
            } else if (try parseCustom(a, v.string, ip)) |token| {
                try tokens.put(token, {});
            }
        }
    }
    return tokens.keys();
}

// ss_node_shunt.sh:431-494. Retain source order, but fail an entire preset
// when an unrecognized non-comment line would otherwise be silently dropped.
fn parseCustom(a: Allocator, raw: Text, ip: bool) !?Text {
    if (mem.indexOfAny(u8, raw, "\x00\n") != null) return error.InvalidItem;
    const line = mem.trim(u8, raw[0 .. mem.indexOfScalar(u8, raw, '#') orelse raw.len], " \t\x0b\x0c\r");
    if (line.len == 0) return null;
    for (line) |ch| if (!std.ascii.isPrint(ch)) return error.InvalidItem;
    const lower = try std.ascii.allocLowerString(a, line);
    if (ip) {
        const addr = if (mem.startsWith(u8, lower, "ip-cidr:")) lower[8..] else lower;
        if (!validToken(addr, ".:/") or mem.startsWith(u8, addr, "geoip:")) return error.InvalidItem;
        if (mem.indexOfScalar(u8, addr, ':') != null and mem.indexOfScalar(u8, addr, '/') == null) return error.InvalidItem;
        if (!fields.validRuleIp(addr)) return error.InvalidItem;
        return addr;
    }
    var prefix: Text = "domain:";
    var value: Text = lower;
    for ([_][2]Text{
        .{ "domain,", "full:" }, .{ "domain-suffix,", "domain:" }, .{ "domain-keyword,", "keyword:" },
        .{ "full:", "full:" },   .{ "domain:", "domain:" },        .{ "keyword:", "keyword:" },
    }) |pair| {
        if (mem.startsWith(u8, lower, pair[0])) {
            prefix = pair[1];
            value = lower[pair[0].len..];
            break;
        }
    }
    value = mem.trimStart(u8, value, "*.");
    if (mem.eql(u8, prefix, "keyword:")) {
        if (!validToken(value, "._-")) return error.InvalidItem;
    } else {
        if (mem.indexOfScalar(u8, value, '.') == null) return error.InvalidItem;
        var parts = mem.splitScalar(u8, value, '.');
        while (parts.next()) |label| {
            if (!validToken(label, "_-") or label.len > 63 or label[0] == '-' or label[label.len - 1] == '-') return error.InvalidItem;
        }
    }
    return try mem.concat(a, u8, &.{ prefix, value });
}

fn json(a: Allocator, source: Text) !Value {
    return std.json.parseFromSliceLeaky(Value, a, source, .{});
}

test "shunt presets: use explicit site/ip assets, ignore display samples" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const items = try json(a,
        \\[{"id":"chnlist","site":["cn"],"ip":["cn","private","cn"],"sampleDomains":["not-an-asset.invalid"]},
        \\ {"id":"sample_only","sampleCidrs":["192.0.2.1"]},
        \\ {"id":"user","custom":true,"domains":["domain:EXAMPLE.org","example.org"],"ips":["192.0.2.1"]}]
    );
    const c = try Catalog.init(a, items, try json(a, "[]"));
    const result = try std.json.Stringify.valueAlloc(a, c.resolve("chnlist"), .{});
    try std.testing.expectEqualStrings(
        \\{"status":"exact","domains":["geosite:cn"],"ips":["geoip:cn","geoip:private"]}
    , result);
    try std.testing.expectEqualStrings("unsupported", c.resolve("sample_only").status);
    try std.testing.expectEqualStrings("missing", c.resolve("gone").status);
    try std.testing.expectEqualStrings("domain:example.org", c.resolve("user").domains[0]);
    try std.testing.expectEqual(@as(usize, 1), c.resolve("user").domains.len);
}

test "shunt presets: decoded DBus items contain two independently encoded lists" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const custom = try json(a,
        \\[{"id":"custom_preset_1","domain_b64":"RE9NQUlOLVNVRkZJWCwqLkV4YW1wbGUuY29tICMgZm9vCkRPTUFJTixBQi5leGFtcGxlLmNvbQpET01BSU4tS0VZV09SRCxURVNUCkZ1bGw6YS5leGFtcGxlLm5ldApFWEFNUExFLkNPTQ0K",
        \\ "ip_b64":"SVAtQ0lEUjoyMDAxOkRCODo6LzMyCjE5Mi4wLjIuMQoxOTIuMC4yLjEK"},
        \\ {"id":"only_ip","ip_b64":"MTk4LjUxLjEwMC4wLzI0"}]
    );
    const c = try Catalog.init(a, try json(a, "[]"), custom);
    const r = c.resolve("custom_preset_1");
    try std.testing.expectEqualStrings("exact", r.status);
    try std.testing.expectEqual(@as(usize, 4), r.domains.len);
    try std.testing.expectEqualStrings("domain:example.com", r.domains[0]);
    try std.testing.expectEqualStrings("full:ab.example.com", r.domains[1]);
    try std.testing.expectEqualStrings("keyword:test", r.domains[2]);
    try std.testing.expectEqualStrings("full:a.example.net", r.domains[3]);
    try std.testing.expectEqualStrings("2001:db8::/32", r.ips[0]);
    try std.testing.expectEqualStrings("192.0.2.1", r.ips[1]);
    try std.testing.expectEqualStrings("198.51.100.0/24", c.resolve("only_ip").ips[0]);
}

test "shunt presets: reject collisions, damaged lists and invalid catalog roots" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const items = try json(a,
        \\[{"id":"a","site":["ai"]},{"id":"b","ip":["cn"]},{"id":"b","ip":["cn"]},
        \\ {"id":"c","ip":["not:a:tag"]},{"id":"d","site":[1]},{"id":"e","site":[],"ip":[]}]
    );
    const custom = try json(a,
        \\[{"id":"a","domains":["example.com"]},{"id":"f","ip_b64":"!!!"},
        \\ {"id":"g","domain_b64":"Zm9vLmV4YW1wbGUKaW52YWxpZA==","ip_b64":"MTk4LjUxLjEwMC4wLzI0"},
        \\ {"id":"h","domains":["# comment"]},{"id":"i","ip_b64":"Z2VvaXA6Y24="},
        \\ {"id":"j","ips":["ip-cidr:1.2.3.4/33"]},{"id":"k","domain_b64":"/w=="}]
    );
    const c = try Catalog.init(a, items, custom);
    for ([_]Text{ "a", "b" }) |id| try std.testing.expectEqualStrings("ambiguous", c.resolve(id).status);
    for ([_]Text{ "c", "d", "e", "f", "g", "h", "i", "j", "k" }) |id| {
        const r = c.resolve(id);
        try std.testing.expectEqualStrings("unsupported", r.status);
        try std.testing.expect(r.domains.len == 0 and r.ips.len == 0);
    }
    try std.testing.expectError(error.InvalidCatalog, Catalog.init(a, try json(a, "{}"), custom));
    try std.testing.expectError(error.InvalidCatalog, Catalog.init(a, items, try json(a, "[{}]")));
}

test "shunt presets: allow omitted padding only for canonical input and reject mixed sources" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog = try Catalog.init(a, try json(a, "[]"), try json(a,
        \\[{"id":"padded","domain_b64":"b25lLnRlc3Q="},{"id":"raw","domain_b64":"b25lLnRlc3Q"},
        \\ {"id":"bits","domain_b64":"b25lLnRlc3R="},{"id":"pad","domain_b64":"b25lLnRlc3Q=="},
        \\ {"id":"flag","custom":false,"domain_b64":"b25lLnRlc3Q="},
        \\ {"id":"arrays","domains":["two.test"],"domain_b64":"b25lLnRlc3Q="},
        \\ {"id":"tags","site":["cn"],"domain_b64":"b25lLnRlc3Q="}]
    ));
    for ([_]Text{ "padded", "raw" }) |id| {
        const item = catalog.resolve(id);
        try std.testing.expectEqualStrings("exact", item.status);
        try std.testing.expectEqualStrings("domain:one.test", item.domains[0]);
    }
    for ([_]Text{ "bits", "pad", "flag", "arrays", "tags" }) |id| {
        try std.testing.expectEqualStrings("unsupported", catalog.resolve(id).status);
    }
}
