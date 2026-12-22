//! Linear-time POSIX ERE matcher backed by musl libc <regex.h> (TRE engine).
//! Translates common JS regex shorthands (\s, \d, \w) so frontend JS RegExp
//! preview and backend Zig dynamic node-group filtering match identically.
const std = @import("std");

extern fn fss_regex_compile(pattern: [*:0]const u8) ?*anyopaque;
extern fn fss_regex_match(handle: *const anyopaque, text: [*:0]const u8) c_int;
extern fn fss_regex_free(handle: *anyopaque) void;

pub const max_pattern_len: usize = 256;

pub const Error = error{
    PatternTooLong,
    InvalidRegex,
    OutOfMemory,
};

/// Translate \s, \d, \w outside already-escaped sequences into POSIX ERE classes.
fn toPosixAlloc(a: std.mem.Allocator, raw: []const u8) Error![:0]u8 {
    if (raw.len > max_pattern_len) return error.PatternTooLong;
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    var i: usize = 0;
    while (i < raw.len) {
        const ch = raw[i];
        if (ch == '\\' and i + 1 < raw.len) {
            const next = raw[i + 1];
            switch (next) {
                's' => {
                    try out.appendSlice(a, "[[:space:]]");
                    i += 2;
                    continue;
                },
                'd' => {
                    try out.appendSlice(a, "[0-9]");
                    i += 2;
                    continue;
                },
                'w' => {
                    try out.appendSlice(a, "[A-Za-z0-9_]");
                    i += 2;
                    continue;
                },
                '\\' => {
                    try out.appendSlice(a, "\\\\");
                    i += 2;
                    continue;
                },
                else => {
                    try out.append(a, ch);
                    try out.append(a, next);
                    i += 2;
                    continue;
                },
            }
        }
        try out.append(a, ch);
        i += 1;
    }
    return try out.toOwnedSliceSentinel(a, 0);
}

pub const Compiled = struct {
    handle: *anyopaque,

    pub fn init(a: std.mem.Allocator, pattern: []const u8) Error!Compiled {
        const posix = try toPosixAlloc(a, pattern);
        defer a.free(posix);
        const h = fss_regex_compile(posix.ptr) orelse return error.InvalidRegex;
        return .{ .handle = h };
    }

    pub fn deinit(self: *Compiled) void {
        fss_regex_free(self.handle);
    }

    pub fn matches(self: *const Compiled, a: std.mem.Allocator, text: []const u8) std.mem.Allocator.Error!bool {
        const z = try a.dupeZ(u8, text);
        defer a.free(z);
        return fss_regex_match(self.handle, z.ptr) != 0;
    }
};

pub fn validate(a: std.mem.Allocator, pattern: []const u8) Error!void {
    if (pattern.len == 0) return;
    var compiled = try Compiled.init(a, pattern);
    compiled.deinit();
}

pub fn matches(a: std.mem.Allocator, pattern: []const u8, text: []const u8) Error!bool {
    var compiled = try Compiled.init(a, pattern);
    defer compiled.deinit();
    return try compiled.matches(a, text);
}

test "regex matches UTF-8 Chinese, JS shorthands, and rejects invalid syntax" {
    const a = std.testing.allocator;
    try std.testing.expect(try matches(a, "(香港|HK|Hong\\s*Kong)", "🇭🇰 Hong Kong 01"));
    try std.testing.expect(try matches(a, "(香港|HK|Hong\\s*Kong)", "香港 BGP 02"));
    try std.testing.expect(!try matches(a, "(香港|HK|Hong\\s*Kong)", "🇯🇵 Japan Tokyo 01"));
    try std.testing.expect(try matches(a, "(剩余|过期|0\\.1x|倍率)", "剩余流量：120 GB"));
    try std.testing.expect(try matches(a, "(剩余|过期|0\\.1x|倍率)", "香港 0.1x 公益"));
    try std.testing.expect(try matches(a, "US\\s*\\d+", "us 02 los angeles"));
    try std.testing.expectError(error.InvalidRegex, validate(a, "([unclosed"));
}
