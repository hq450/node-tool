//! A migration is an offline export, never a write to the active profile.
//! Publish the receipt last. Identical replays only read the existing files.
const std = @import("std");
const Text = []const u8;
const Dir = std.fs.Dir;
const posix = std.posix;

pub const Artifact = struct { name: Text, bytes: Text };

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

fn identical(dir: Dir, files: []const Artifact) !bool {
    // Zig 0.15 File.stat uses statx directly on Linux. Older ARM kernels
    // can return ENOSYS, so use fstat on the already opened descriptors.
    if ((try posix.fstat(dir.fd)).mode & 0o777 != 0o700) return false;
    var iter = dir.iterate();
    var count: usize = 0;
    while (try iter.next()) |entry| {
        if (entry.kind != .file) return false;
        for (files) |wanted| {
            if (eq(entry.name, wanted.name)) break;
        } else return false;
        count += 1;
    }
    if (count != files.len) return false;
    var buf: [4096]u8 = undefined;
    for (files) |wanted| {
        const file = std.fs.File{ .handle = try posix.openat(dir.fd, wanted.name, .{
            .ACCMODE = .RDONLY,
            .CLOEXEC = true,
            .NOFOLLOW = true,
            .NONBLOCK = true,
        }, 0) };
        defer file.close();
        const info = try posix.fstat(file.handle);
        if (!posix.S.ISREG(info.mode) or info.nlink != 1 or info.mode & 0o777 != 0o600 or
            info.size != wanted.bytes.len) return false;
        var remaining = wanted.bytes;
        while (remaining.len > 0) {
            const n = try file.read(buf[0..@min(remaining.len, buf.len)]);
            if (n == 0 or !eq(remaining[0..n], buf[0..n])) return false;
            remaining = remaining[n..];
        }
    }
    return true;
}

fn validPart(part: Text) bool {
    return part.len != 0 and !eq(part, ".") and !eq(part, "..") and std.mem.indexOfAny(u8, part, "\x00\r\n") == null;
}

pub fn publish(path: Text, files: []const Artifact) !void {
    return exportFiles(path, files, false);
}

// Candidate outbounds may contain credentials. Require a private parent
// opened without following symlinks, including on older ARM kernels.
pub fn publishCandidate(path: Text, files: []const Artifact) !void {
    return exportFiles(path, files, true);
}

fn exportFiles(path: Text, files: []const Artifact, private: bool) !void {
    if (!std.mem.startsWith(u8, path, "/tmp/")) return error.UnsafeOutput;
    var parts = std.mem.splitScalar(u8, path[5..], '/');
    var part = parts.first();
    if (!validPart(part) or eq(part, "upload") or eq(part, "mnt")) return error.UnsafeOutput;
    var parent = try std.fs.openDirAbsolute("/tmp", .{ .no_follow = true });
    defer parent.close();
    while (parts.next()) |next| {
        if (!validPart(next)) return error.UnsafeOutput;
        const child = parent.openDir(part, .{ .no_follow = true }) catch return error.UnsafeOutput;
        parent.close();
        parent = child;
        part = next;
    }
    if (private) {
        const stat = try posix.fstat(parent.fd);
        if (stat.mode & 0o777 != 0o700 or stat.uid != std.os.linux.geteuid()) return error.UnsafeOutput;
    }
    for (files) |f| {
        if (!validPart(f.name) or std.mem.indexOfScalar(u8, f.name, '/') != null) return error.UnsafeOutput;
    }
    posix.mkdirat(parent.fd, part, 0o700) catch |err| switch (err) {
        error.PathAlreadyExists => {
            var existing = parent.openDir(part, .{ .iterate = true, .no_follow = true }) catch return error.OutputConflict;
            defer existing.close();
            if (!(identical(existing, files) catch false)) return error.OutputConflict;
            return;
        },
        else => return err,
    };
    errdefer parent.deleteDir(part) catch {};
    var destination = try parent.openDir(part, .{ .no_follow = true });
    defer destination.close();
    var created: usize = 0;
    errdefer for (files[0..created]) |f| destination.deleteFile(f.name) catch {};
    for (files) |f| {
        const out = try destination.createFile(f.name, .{ .exclusive = true, .mode = 0o600 });
        created += 1;
        defer out.close();
        try out.writeAll(f.bytes);
        try out.sync();
    }
}

test "migration rejects paths outside a private temporary export" {
    for ([_]Text{ "relative", "/tmp", "/tmp/", "/tmp/..", "/tmp/./foo", "/tmp/upload/invalid", "/tmp/mnt/invalid", "/koolshare/configs/fancyss" }) |p| {
        try std.testing.expectError(error.UnsafeOutput, publish(p, &.{}));
    }
}
