//! Literal address parsing shared by the existing lists and the v2 profile validator.
const std = @import("std");

pub fn isValidIpv4Strict(ip: []const u8) bool {
    var parts: usize = 0;
    var it = std.mem.splitScalar(u8, ip, '.');
    while (it.next()) |seg| {
        if (seg.len == 0 or seg.len > 3) return false;
        if (seg.len > 1 and seg[0] == '0') return false;
        const v = std.fmt.parseUnsigned(u16, seg, 10) catch return false;
        if (v > 255) return false;
        parts += 1;
    }
    return parts == 4;
}

fn parseIpv6Side(side: []const u8, allow_v4_tail: bool) ?usize {
    if (side.len == 0) return 0;
    var count: usize = 0;
    var it = std.mem.splitScalar(u8, side, ':');
    while (it.next()) |seg| {
        if (seg.len == 0) return null;
        if (std.mem.indexOfScalar(u8, seg, '.') != null) {
            if (!allow_v4_tail or it.peek() != null) return null;
            if (!isValidIpv4Strict(seg)) return null;
            count += 2;
        } else {
            if (seg.len > 4) return null;
            for (seg) |c| {
                const is_hex = (c >= '0' and c <= '9') or (c >= 'a' and c <= 'f') or (c >= 'A' and c <= 'F');
                if (!is_hex) return null;
            }
            count += 1;
        }
    }
    return count;
}

pub fn isValidIpv6Strict(addr: []const u8) bool {
    if (addr.len < 2 or std.mem.indexOfScalar(u8, addr, ':') == null) return false;
    if (std.mem.indexOf(u8, addr, ":::") != null) return false;
    if (addr[0] == ':' and addr[1] != ':') return false;
    if (addr[addr.len - 1] == ':' and addr[addr.len - 2] != ':') return false;
    if (std.mem.indexOf(u8, addr, "::")) |dc| {
        const left = addr[0..dc];
        const right = addr[dc + 2 ..];
        if (std.mem.indexOf(u8, right, "::") != null) return false;
        const lc = parseIpv6Side(left, false) orelse return false;
        const rc = parseIpv6Side(right, true) orelse return false;
        return (lc + rc) <= 7;
    }
    const cnt = parseIpv6Side(addr, true) orelse return false;
    return cnt == 8;
}
