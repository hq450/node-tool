//! Pure chain checks shared by the old runtime and the offline planner.
const std = @import("std");

pub fn normalizeHostAlloc(allocator: std.mem.Allocator, raw: []const u8) ![]u8 {
    var s = std.mem.trim(u8, raw, " \t\r\n");
    if (s.len >= 2 and s[0] == '[' and s[s.len - 1] == ']') {
        s = s[1 .. s.len - 1];
    }
    while (s.len > 0 and s[s.len - 1] == '.') {
        s = s[0 .. s.len - 1];
    }
    const out = try allocator.alloc(u8, s.len);
    for (s, 0..) |ch, i| {
        out[i] = std.ascii.toLower(ch);
    }
    return out;
}

fn isNonEmptyAirportKey(val: []const u8) bool {
    const trimmed = std.mem.trim(u8, val, " \t\r\n");
    if (trimmed.len == 0) return false;
    if (std.ascii.eqlIgnoreCase(trimmed, "local")) return false;
    if (std.ascii.eqlIgnoreCase(trimmed, "sub")) return false;
    return true;
}

fn isSubscribeNodeRecord(node: anytype) bool {
    if (std.ascii.eqlIgnoreCase(node.source, "subscribe")) return true;
    if (std.mem.trim(u8, node.profile_id, " \t\r\n").len > 0) return true;
    if (isNonEmptyAirportKey(node.airport_identity)) return true;
    if (isNonEmptyAirportKey(node.source_scope)) return true;
    if (std.mem.trim(u8, node.source_url_hash, " \t\r\n").len > 0) return true;
    if (std.mem.trim(u8, node.group, " \t\r\n").len > 0) return true;
    return false;
}

fn sameNonEmptyIgnoreCase(a: []const u8, b: []const u8) bool {
    const ta = std.mem.trim(u8, a, " \t\r\n");
    const tb = std.mem.trim(u8, b, " \t\r\n");
    return ta.len > 0 and tb.len > 0 and std.ascii.eqlIgnoreCase(ta, tb);
}

pub fn sameAirportNodes(a: anytype, b: anytype) bool {
    if (!isSubscribeNodeRecord(a) or !isSubscribeNodeRecord(b)) return false;
    if (sameNonEmptyIgnoreCase(a.profile_id, b.profile_id)) return true;
    if (isNonEmptyAirportKey(a.airport_identity) and isNonEmptyAirportKey(b.airport_identity) and
        std.ascii.eqlIgnoreCase(std.mem.trim(u8, a.airport_identity, " \t\r\n"), std.mem.trim(u8, b.airport_identity, " \t\r\n")))
    {
        return true;
    }
    if (isNonEmptyAirportKey(a.source_scope) and isNonEmptyAirportKey(b.source_scope) and
        std.ascii.eqlIgnoreCase(std.mem.trim(u8, a.source_scope, " \t\r\n"), std.mem.trim(u8, b.source_scope, " \t\r\n")))
    {
        return true;
    }
    if (sameNonEmptyIgnoreCase(a.source_url_hash, b.source_url_hash)) return true;
    if (sameNonEmptyIgnoreCase(a.group, b.group)) return true;
    return false;
}
