//! Keep node-tool's existing SHA-256 document and stream format.
//! Use the compact public-domain implementation bundled with musl.
const std = @import("std");

pub const Sha256 = extern struct {
    len: u64,
    state: [8]u32,
    block: [64]u8,

    extern fn fss_sha256_init(ctx: *Sha256) void;
    extern fn fss_sha256_update(ctx: *Sha256, bytes: [*]const u8, len: usize) void;
    extern fn fss_sha256_final(ctx: *Sha256, out: *[32]u8) void;

    pub fn init(_: struct {}) Sha256 {
        var ctx: Sha256 = undefined;
        fss_sha256_init(&ctx);
        return ctx;
    }

    pub fn update(self: *Sha256, input: []const u8) void {
        if (input.len != 0) fss_sha256_update(self, input.ptr, input.len);
    }

    pub fn finalResult(self: *Sha256) [32]u8 {
        var out: [32]u8 = undefined;
        fss_sha256_final(self, &out);
        return out;
    }

    pub fn hash(input: []const u8, out: *[32]u8) void {
        var ctx = init(.{});
        ctx.update(input);
        out.* = ctx.finalResult();
    }
};

test "archive and streaming identifiers match existing Zig SHA256" {
    const data = "routing 中文 0123456789 " ** 90;
    for ([_]usize{ 0, 1, 55, 56, 63, 64, 65, 127, 128, 129, 1023, 1024, 1025, data.len }) |n| {
        const buf = data[0..n];
        var reference: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(buf, &reference, .{});
        var one: [32]u8 = undefined;
        Sha256.hash(buf, &one);
        try std.testing.expectEqual(reference, one);
        var streaming = Sha256.init(.{});
        var i: usize = 0;
        while (i < n) : (i += 17) streaming.update(buf[i..@min(i + 17, n)]);
        try std.testing.expectEqual(reference, streaming.finalResult());
    }
}
