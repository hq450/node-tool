//! Field checks shared by device gates and shunt rules. No allocation, DNS,
//! filesystem or external regexp library is needed by these checks.
const std = @import("std");
const ip_address = @import("ip_address.zig");
const mem = std.mem;
const ascii = std.ascii;

// String.trim and /\s/ in the browser include non-ASCII space separators.
fn isSpace(cp: u21) bool {
    return switch (cp) {
        9...13, 32, 0xa0, 0x1680, 0x2000...0x200a, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff => true,
        else => false,
    };
}

/// Return a borrowed, trimmed field. Embedded NUL or line breaks are invalid.
pub fn trimField(s: []const u8) []const u8 {
    if (mem.indexOfAny(u8, s, "\x00\r\n") != null) return "";
    const text = mem.trim(u8, s, &ascii.whitespace);
    if (text.len == 0 or (ascii.isAscii(text[0]) and ascii.isAscii(text[text.len - 1]))) return text;
    const view = std.unicode.Utf8View.init(text) catch return "";
    var iter = view.iterator();
    var lo: usize = 0;
    var hi: usize = 0;
    while (iter.nextCodepoint()) |cp| {
        if (!isSpace(cp)) hi = iter.i else if (hi == 0) lo = iter.i;
    }
    return if (hi == 0) "" else text[lo..hi];
}

pub fn validMac(s: []const u8) bool {
    const mac = trimField(s);
    if (mac.len != 17 or mem.eql(u8, mac, "00:00:00:00:00:00")) return false;
    for (mac, 0..) |ch, i| {
        if (i % 3 == 2) {
            if (ch != ':') return false;
        } else if (!ascii.isHex(ch)) return false;
    }
    const first = std.fmt.charToDigit(mac[1], 16) catch return false;
    return first & 1 == 0; // also excludes the broadcast address
}

// Zig integer literals allow separators. Profile numbers are decimal digits only.
fn positiveDecimal(s: []const u8) ?u16 {
    for (s) |ch| if (!ascii.isDigit(ch)) return null;
    const n = std.fmt.parseUnsigned(u16, s, 10) catch return null;
    return if (n == 0) null else n;
}

fn validAddress(s: []const u8, allow_cidr: bool, ipv6: bool) bool {
    const slash = mem.indexOfScalar(u8, s, '/') orelse s.len;
    if (slash < s.len) {
        if (!allow_cidr) return false;
        const bits = positiveDecimal(s[slash + 1 ..]) orelse return false;
        if (bits > @as(u16, if (ipv6) 128 else 32)) return false;
    }
    const ip = s[0..slash];
    // Profile IPv6 literals omit scope IDs and dotted IPv4 tails, as in schema.js.
    if (ipv6) return mem.indexOfScalar(u8, ip, '.') == null and ip_address.isValidIpv6Strict(ip);
    for (ip) |ch| if (ch != '.' and !ascii.isDigit(ch)) return false;
    return ip_address.isValidIpv4Strict(ip);
}

pub fn validSource(s: []const u8, allow_cidr: bool) bool {
    return validAddress(trimField(s), allow_cidr, false);
}

fn validTag(tag: []const u8, site: bool) bool {
    for (tag) |ch| {
        if (ascii.isAlphanumeric(ch) or ch == '_' or ch == '-') continue;
        if (site and (ch == '.' or ch == '@')) continue;
        return false;
    }
    return tag.len != 0;
}

// B07 and B11 consume only Xray user-list selectors. Never treat a DNS
// projection, DAT alias or regular expression as a user-list hit.
pub fn validListItem(token: []const u8, domain: bool) bool {
    if (!mem.eql(u8, trimField(token), token)) return false;
    if (!domain) return validRuleIp(token) and !mem.startsWith(u8, token, "geoip:");
    return validDomain(token) and (mem.indexOfScalar(u8, token, ':') == null or
        mem.startsWith(u8, token, "domain:") or mem.startsWith(u8, token, "full:"));
}

pub fn validRuleIp(s: []const u8) bool {
    const ip = trimField(s);
    if (mem.startsWith(u8, ip, "geoip:")) return validTag(ip[6..], false);
    return validAddress(ip, true, mem.indexOfScalar(u8, ip, ':') != null);
}

pub fn validPorts(s: []const u8, gate: bool) bool {
    if (s.len == 0) return !gate;
    var slots: usize = 0;
    var items = mem.splitScalar(u8, s, ',');
    while (items.next()) |item| {
        const part = trimField(item);
        const dash = mem.indexOfScalar(u8, part, '-') orelse part.len;
        const from = positiveDecimal(part[0..dash]) orelse return false;
        slots += 1;
        if (dash < part.len) {
            const to = positiveDecimal(part[dash + 1 ..]) orelse return false;
            if (from > to) return false;
            slots += 1;
        }
        if (gate and slots > 15) return false;
    }
    return true;
}

// Structural preflight only. Xray must still compile the expression before
// switching rules. Commas and semicolons are part of the expression.
fn validPattern(p: []const u8) bool {
    var depth: usize = 0;
    var repeatable = false;
    var lazy = false;
    var i: usize = 0;
    while (i < p.len) : (i += 1) {
        const was_lazy = lazy;
        lazy = false;
        switch (p[i]) {
            '\\' => {
                i += 1;
                if (i == p.len) return false;
                repeatable = p[i] != 'b' and p[i] != 'B';
            },
            '[' => {
                i += 1;
                if (i < p.len and p[i] == '^') i += 1;
                var prev: ?u8 = null;
                while (i < p.len and p[i] != ']') : (i += 1) {
                    if (p[i] == '\\') {
                        i += 1;
                        if (i == p.len) return false;
                        prev = null;
                    } else if (p[i] == '-' and prev != null and i + 1 < p.len and p[i + 1] != ']' and p[i + 1] != '\\') {
                        i += 1;
                        if (ascii.isAscii(prev.?) and ascii.isAscii(p[i]) and prev.? > p[i]) return false;
                        prev = null;
                    } else prev = p[i];
                }
                if (i == p.len) return false;
                repeatable = true;
            },
            '(' => {
                depth += 1;
                if (i + 1 < p.len and p[i + 1] == '?') {
                    if (i + 2 >= p.len or mem.indexOfScalar(u8, ":=!<", p[i + 2]) == null) return false;
                    i += 2;
                }
                repeatable = false;
            },
            ')' => {
                if (depth == 0) return false;
                depth -= 1;
                repeatable = true;
            },
            '^', '$', '|' => repeatable = false,
            '*', '+', '?' => {
                if (p[i] == '?' and was_lazy) continue;
                if (!repeatable) return false;
                repeatable = false;
                lazy = true;
            },
            '{' => {
                var end = i + 1;
                while (end < p.len and ascii.isDigit(p[end])) end += 1;
                const lower = p[i + 1 .. end];
                const comma = end < p.len and p[end] == ',';
                if (comma) end += 1;
                const start = end;
                while (end < p.len and ascii.isDigit(p[end])) end += 1;
                if (lower.len == 0 or end == p.len or p[end] != '}') {
                    repeatable = true; // literal brace
                    continue;
                }
                if (!repeatable) return false;
                if (start < end) {
                    const lo = std.fmt.parseUnsigned(u32, lower, 10) catch return false;
                    const hi = std.fmt.parseUnsigned(u32, p[start..end], 10) catch return false;
                    if (lo > hi) return false;
                }
                i = end;
                repeatable = false;
                lazy = true;
            },
            else => repeatable = true,
        }
    }
    return p.len != 0 and depth == 0;
}

pub fn validDomain(s: []const u8) bool {
    const name = trimField(s);
    if (mem.startsWith(u8, name, "regexp:")) return validPattern(name[7..]);
    if (mem.startsWith(u8, name, "geosite:")) return validTag(name[8..], true);
    if (mem.startsWith(u8, name, "keyword:")) {
        const kw = name[8..];
        const view = std.unicode.Utf8View.init(kw) catch return false;
        var iter = view.iterator();
        while (iter.nextCodepoint()) |cp| if (isSpace(cp)) return false;
        return kw.len > 0;
    }
    const host = if (mem.startsWith(u8, name, "full:")) name[5..] else if (mem.startsWith(u8, name, "domain:")) name[7..] else name;
    if (mem.indexOfScalar(u8, host, '.') == null) return false;
    var labels = mem.splitScalar(u8, host, '.');
    while (labels.next()) |label| {
        if (label.len == 0 or label.len > 63 or label[0] == '-' or label[label.len - 1] == '-') return false;
        for (label) |ch| if (ch != '-' and !ascii.isAlphanumeric(ch)) return false;
    }
    return true;
}

test "shunt fields: unicast MAC and IPv4 source" {
    try std.testing.expect(validMac(" 02:aB:CD:01:ee:0f "));
    for ([_][]const u8{ "", "00:00:00:00:00:00", "FF:FF:FF:FF:FF:FF", "01:AB:CD:EF:FF:FF", "02-00-00-00-00-01", "02:00:00:00:00:0x" }) |bad|
        try std.testing.expect(!validMac(bad));
    try std.testing.expect(validSource("192.0.2.1", false));
    try std.testing.expect(validSource("192.0.2.0/24", true));
    try std.testing.expect(!validSource("192.0.2.1/32", false));
    try std.testing.expect(!validSource("2001:db8::1", true));
}

test "shunt fields: IP masks and geoip selectors" {
    for ([_][]const u8{ "192.0.2.1/1", "0.0.0.0/32", "::/1", "2001:DB8::1/128", "ffff:1:2:3:4:5:6:7", "geoip:private_net-A" }) |ok|
        try std.testing.expect(validRuleIp(ok));
    for ([_][]const u8{ "", "01.2.3.4", "1_2.3.4.5", "0.0.0.0/0", "256.0.0.0", "1.2.3.4/+1", "1.2.3.4/33", "::/0", "::/129", "::/64/1", "1::2::3", "fe80::1%lo", "::ffff:192.0.2.1", "geoip:", "geoip:cn@test" }) |bad|
        try std.testing.expect(!validRuleIp(bad));
}

test "shunt fields: multiport gate and unrestricted rule list" {
    const fifteen = "1-2,3-4,5-6,7-8,9-10,11-12,13-14,65535";
    const sixteen = fifteen ++ ",80";
    try std.testing.expect(validPorts(fifteen, true));
    try std.testing.expect(!validPorts(sixteen, true));
    try std.testing.expect(validPorts(sixteen, false));
    try std.testing.expect(validPorts("80, 443 , 50000-65535", true));
    try std.testing.expect(validPorts("", false));
    try std.testing.expect(!validPorts("", true));
    for ([_][]const u8{ " ", "0", "65536", "2-1", "1-2-3", "1 -2", "80,", ",22", "+80", "8_0", "443\n", "80\x00" }) |bad|
        try std.testing.expect(!validPorts(bad, false));
}

test "shunt fields: domains, tags and intact regexp lines" {
    try std.testing.expectEqualStrings("example.org", trimField(" \texample.org\u{3000}"));
    try std.testing.expectEqualStrings("", trimField("a\nb"));
    try std.testing.expect(validDomain("　keyword:中文　"));
    try std.testing.expect(!validDomain("keyword:中文　词"));
    try std.testing.expect(validDomain("a" ** 63 ++ ".example"));
    try std.testing.expect(!validDomain("a" ** 64 ++ ".example"));
    for ([_][]const u8{ "a.example", "domain:example.com", "full:api.Example-1.net", "geosite:cn@ads-test_1.2", "keyword:cloud", "regexp:^[a-z]{2,4}\\.example\\.com$", "regexp:(foo;bar|baz){1,3}\\.test$", "regexp:^(?:foo|[a-c]+?)\\[\\]$" }) |ok|
        try std.testing.expect(validDomain(ok));
    for ([_][]const u8{ "", "localhost", "*.example.org", "a..b", "-a.b", "a-.b", "a.b.", "example.org\n", "domain:", "https://a.b", "keyword:t t", "geosite:cn!", "regexp:", "regexp:[abc", "regexp:unclosed(", "regexp:extra)", "regexp:abc\\", "regexp:[z-a]", "regexp:x{3,1}", "regexp:+x", "regexp:x**" }) |bad|
        try std.testing.expect(!validDomain(bad));
}
