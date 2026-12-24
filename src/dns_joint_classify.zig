const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Engine = enum {
    china,
    smart,
};

pub const Options = struct {
    engine: Engine,
    out_dir: []const u8,
    protected_path: []const u8,
    gfw_path: []const u8,
    regular_tokens_path: []const u8,
    od_domains_path: []const u8,
    od_full_path: []const u8,
    chn_path: []const u8,
};

const StringSet = std.StringHashMapUnmanaged(void);

fn extractFirstTokenLowerTrimDot(line: []const u8, buf: []u8) ?[]const u8 {
    var i: usize = 0;
    while (i < line.len and (line[i] == ' ' or line[i] == '\t' or line[i] == '\r')) : (i += 1) {}
    if (i >= line.len) return null;
    const start = i;
    while (i < line.len and line[i] != ' ' and line[i] != '\t' and line[i] != '\r') : (i += 1) {}
    var tok = line[start..i];
    if (tok.len == 0) return null;
    if (tok[tok.len - 1] == '.') tok = tok[0 .. tok.len - 1];
    if (tok.len == 0 or tok[0] == '#') return null;
    if (tok.len > buf.len) return null;
    for (tok, 0..) |c, idx| {
        buf[idx] = if (c >= 'A' and c <= 'Z') c + 32 else c;
    }
    return buf[0..tok.len];
}

fn isValidDomain(d: []const u8) bool {
    if (d.len == 0 or d.len > 253) return false;
    var label_len: usize = 0;
    for (d) |c| {
        if (c == '.') {
            if (label_len == 0) return false;
            label_len = 0;
        } else if ((c >= 'a' and c <= 'z') or (c >= '0' and c <= '9') or c == '_' or c == '-') {
            label_len += 1;
        } else {
            return false;
        }
    }
    return label_len > 0;
}

fn countLabels(d: []const u8) usize {
    var count: usize = 1;
    for (d) |c| {
        if (c == '.') count += 1;
    }
    return count;
}

fn covered(d: []const u8, set: *const StringSet) bool {
    var cur = d;
    while (cur.len > 0) {
        if (set.contains(cur)) return true;
        const dot = std.mem.indexOfScalar(u8, cur, '.') orelse break;
        cur = cur[dot + 1 ..];
    }
    return false;
}

fn readWholeFile(allocator: Allocator, path: []const u8) ![]u8 {
    const file = try std.fs.cwd().openFile(path, .{});
    defer file.close();
    return try file.readToEndAlloc(allocator, 64 * 1024 * 1024);
}

fn lessThanBytes(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.lessThan(u8, a, b);
}

fn writeSortedUniqueFile(out_dir: std.fs.Dir, filename: []const u8, list: *std.ArrayListUnmanaged([]const u8)) !void {
    if (list.items.len == 0) return;
    std.mem.sort([]const u8, list.items, {}, lessThanBytes);
    const file = try out_dir.createFile(filename, .{ .truncate = true });
    defer file.close();
    var write_buf: [16384]u8 = undefined;
    var w = file.writer(&write_buf);
    var prev: ?[]const u8 = null;
    for (list.items) |item| {
        if (prev) |p| {
            if (std.mem.eql(u8, p, item)) continue;
        }
        try w.interface.writeAll(item);
        try w.interface.writeByte('\n');
        prev = item;
    }
    try w.interface.flush();
}

pub fn run(backing: Allocator, opts: Options) !void {
    var arena_state = std.heap.ArenaAllocator.init(backing);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var guard: StringSet = .empty;
    var proxy: StringSet = .empty;
    var od: StringSet = .empty;
    var pf: StringSet = .empty;
    var of: StringSet = .empty;
    var suffix: StringSet = .empty;
    var exact: StringSet = .empty;
    var any_p: StringSet = .empty;

    var tok_buf: [512]u8 = undefined;

    // 1. protected (guard)
    {
        const raw = try readWholeFile(a, opts.protected_path);
        var it = std.mem.splitScalar(u8, raw, '\n');
        while (it.next()) |line| {
            const d = extractFirstTokenLowerTrimDot(line, &tok_buf) orelse continue;
            if (!guard.contains(d)) {
                try guard.put(a, try a.dupe(u8, d), {});
            }
        }
    }

    // 2. gfw (suffix -> proxy, any_p)
    {
        const raw = try readWholeFile(a, opts.gfw_path);
        try proxy.ensureTotalCapacity(a, 8192);
        try suffix.ensureTotalCapacity(a, 8192);
        try any_p.ensureTotalCapacity(a, 8192);
        var it = std.mem.splitScalar(u8, raw, '\n');
        while (it.next()) |line| {
            const d = extractFirstTokenLowerTrimDot(line, &tok_buf) orelse continue;
            if (!isValidDomain(d)) return error.InvalidDomain;
            if (!suffix.contains(d)) {
                const owned = try a.dupe(u8, d);
                try suffix.put(a, owned, {});
                try any_p.put(a, owned, {});
                try proxy.put(a, owned, {});
            } else {
                const key = suffix.getKey(d).?;
                try any_p.put(a, key, {});
                try proxy.put(a, key, {});
            }
        }
    }

    // 3. regular.tokens (domain: / full: prefix)
    {
        const raw = try readWholeFile(a, opts.regular_tokens_path);
        var it = std.mem.splitScalar(u8, raw, '\n');
        while (it.next()) |line| {
            var d = extractFirstTokenLowerTrimDot(line, &tok_buf) orelse continue;
            var is_full = false;
            if (std.mem.startsWith(u8, d, "full:")) {
                is_full = true;
                d = d[5..];
            } else if (std.mem.startsWith(u8, d, "domain:")) {
                d = d[7..];
            }
            if (!isValidDomain(d)) return error.InvalidDomain;
            if (is_full) {
                if (!exact.contains(d)) {
                    const owned = try a.dupe(u8, d);
                    try exact.put(a, owned, {});
                    try pf.put(a, owned, {});
                } else {
                    try pf.put(a, exact.getKey(d).?, {});
                }
            } else {
                if (!suffix.contains(d)) {
                    const owned = try a.dupe(u8, d);
                    try suffix.put(a, owned, {});
                    try any_p.put(a, owned, {});
                    try proxy.put(a, owned, {});
                } else {
                    const key = suffix.getKey(d).?;
                    try any_p.put(a, key, {});
                    try proxy.put(a, key, {});
                }
            }
        }
    }

    // 4. od_domains (suffix -> od, any_p)
    {
        const raw = try readWholeFile(a, opts.od_domains_path);
        var it = std.mem.splitScalar(u8, raw, '\n');
        while (it.next()) |line| {
            const d = extractFirstTokenLowerTrimDot(line, &tok_buf) orelse continue;
            if (!isValidDomain(d)) return error.InvalidDomain;
            if (!suffix.contains(d)) {
                const owned = try a.dupe(u8, d);
                try suffix.put(a, owned, {});
                try any_p.put(a, owned, {});
                try od.put(a, owned, {});
            } else {
                const key = suffix.getKey(d).?;
                try any_p.put(a, key, {});
                try od.put(a, key, {});
            }
        }
    }

    // 5. od_full (exact -> of)
    {
        const raw = try readWholeFile(a, opts.od_full_path);
        var it = std.mem.splitScalar(u8, raw, '\n');
        while (it.next()) |line| {
            const d = extractFirstTokenLowerTrimDot(line, &tok_buf) orelse continue;
            if (!isValidDomain(d)) return error.InvalidDomain;
            if (!exact.contains(d)) {
                const owned = try a.dupe(u8, d);
                try exact.put(a, owned, {});
                try of.put(a, owned, {});
            } else {
                try of.put(a, exact.getKey(d).?, {});
            }
        }
    }

    // 6. chn -> skip.list (domestic child of any proxy/od suffix not covered by guard)
    var skip_list: std.ArrayListUnmanaged([]const u8) = .empty;
    {
        const raw = try readWholeFile(a, opts.chn_path);
        var it = std.mem.splitScalar(u8, raw, '\n');
        while (it.next()) |line| {
            const d = extractFirstTokenLowerTrimDot(line, &tok_buf) orelse continue;
            if (suffix.contains(d) or guard.contains(d)) continue;
            var cur = d;
            var hit_p = false;
            var hit_g = false;
            while (cur.len > 0) {
                if (guard.contains(cur)) {
                    hit_g = true;
                    break;
                }
                if (any_p.contains(cur)) hit_p = true;
                const dot = std.mem.indexOfScalar(u8, cur, '.') orelse break;
                cur = cur[dot + 1 ..];
            }
            if (hit_p and !hit_g) {
                try skip_list.append(a, try a.dupe(u8, d));
            }
        }
    }

    // Emit suffix & exact entries into buckets
    var regular_list: std.ArrayListUnmanaged([]const u8) = .empty;
    var regular_full: std.ArrayListUnmanaged([]const u8) = .empty;
    var joint_list: std.ArrayListUnmanaged([]const u8) = .empty;
    var joint_full: std.ArrayListUnmanaged([]const u8) = .empty;
    var ondemand_list: std.ArrayListUnmanaged([]const u8) = .empty;
    var ondemand_full: std.ArrayListUnmanaged([]const u8) = .empty;

    {
        var it = suffix.keyIterator();
        while (it.next()) |kp| {
            const d = kp.*;
            if (covered(d, &guard)) continue;
            const in_a = covered(d, &proxy);
            const in_b = covered(d, &od);
            if (opts.engine == .china and countLabels(d) > 8) {
                _ = std.fs.File.stderr().writeAll("ChinaDNS-NG 后缀超过八级，无法安全投射。\n") catch {};
                return error.SuffixTooDeep;
            }
            if (in_a and in_b) {
                try joint_list.append(a, d);
            } else if (in_a) {
                try regular_list.append(a, d);
            } else {
                try ondemand_list.append(a, d);
            }
        }
    }
    {
        var it = exact.keyIterator();
        while (it.next()) |kp| {
            const d = kp.*;
            if (covered(d, &guard)) continue;
            const in_a = covered(d, &proxy) or pf.contains(d);
            const in_b = covered(d, &od) or of.contains(d);
            if (opts.engine == .smart) {
                const entry = try std.mem.concat(a, u8, &.{ "-.", d });
                if (in_a and in_b) {
                    try joint_list.append(a, entry);
                } else if (in_a) {
                    try regular_list.append(a, entry);
                } else {
                    try ondemand_list.append(a, entry);
                }
            } else {
                if (in_a and in_b) {
                    try joint_full.append(a, d);
                } else if (in_a) {
                    try regular_full.append(a, d);
                } else {
                    try ondemand_full.append(a, d);
                }
            }
        }
    }

    var out_dir = try std.fs.cwd().openDir(opts.out_dir, .{});
    defer out_dir.close();
    try writeSortedUniqueFile(out_dir, "regular.list", &regular_list);
    try writeSortedUniqueFile(out_dir, "regular.full", &regular_full);
    try writeSortedUniqueFile(out_dir, "joint.list", &joint_list);
    try writeSortedUniqueFile(out_dir, "joint.full", &joint_full);
    try writeSortedUniqueFile(out_dir, "ondemand.list", &ondemand_list);
    try writeSortedUniqueFile(out_dir, "ondemand.full", &ondemand_full);
    try writeSortedUniqueFile(out_dir, "skip.list", &skip_list);
}

test "dns-joint-classify smart and china parity" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(.{ .sub_path = "protected", .data = "guard.test\n# comment\nnode.od.test.\n" });
    try tmp.dir.writeFile(.{ .sub_path = "gfw", .data = "Google.COM.\nshared.test\nsub.guard.test\n" });
    try tmp.dir.writeFile(.{ .sub_path = "regular.tokens", .data = "domain:extra.test\nfull:exact.reg.test\nfull:shared.test\n" });
    try tmp.dir.writeFile(.{ .sub_path = "od_domains", .data = "shared.test\nodonly.test\nnode.od.test\n" });
    try tmp.dir.writeFile(.{ .sub_path = "od_full", .data = "exact.od.test\nexact.reg.test\n" });
    try tmp.dir.writeFile(.{ .sub_path = "chn", .data = "cn.google.com\ncn.guard.test\ncn.odonly.test\nbaidu.com\n" });

    try tmp.dir.makeDir("out_smart");
    try tmp.dir.makeDir("out_china");

    const base = try tmp.dir.realpathAlloc(a, ".");
    defer a.free(base);
    const p_prot = try std.fs.path.join(a, &.{ base, "protected" });
    defer a.free(p_prot);
    const p_gfw = try std.fs.path.join(a, &.{ base, "gfw" });
    defer a.free(p_gfw);
    const p_reg = try std.fs.path.join(a, &.{ base, "regular.tokens" });
    defer a.free(p_reg);
    const p_odd = try std.fs.path.join(a, &.{ base, "od_domains" });
    defer a.free(p_odd);
    const p_odf = try std.fs.path.join(a, &.{ base, "od_full" });
    defer a.free(p_odf);
    const p_chn = try std.fs.path.join(a, &.{ base, "chn" });
    defer a.free(p_chn);
    const d_smart = try std.fs.path.join(a, &.{ base, "out_smart" });
    defer a.free(d_smart);
    const d_china = try std.fs.path.join(a, &.{ base, "out_china" });
    defer a.free(d_china);

    try run(a, .{
        .engine = .smart,
        .out_dir = d_smart,
        .protected_path = p_prot,
        .gfw_path = p_gfw,
        .regular_tokens_path = p_reg,
        .od_domains_path = p_odd,
        .od_full_path = p_odf,
        .chn_path = p_chn,
    });
    const s_reg = try tmp.dir.readFileAlloc(a, "out_smart/regular.list", 4096);
    defer a.free(s_reg);
    try std.testing.expectEqualStrings("extra.test\ngoogle.com\n", s_reg);
    const s_joint = try tmp.dir.readFileAlloc(a, "out_smart/joint.list", 4096);
    defer a.free(s_joint);
    try std.testing.expectEqualStrings("-.exact.reg.test\n-.shared.test\nshared.test\n", s_joint);
    const s_od = try tmp.dir.readFileAlloc(a, "out_smart/ondemand.list", 4096);
    defer a.free(s_od);
    try std.testing.expectEqualStrings("-.exact.od.test\nodonly.test\n", s_od);
    const s_skip = try tmp.dir.readFileAlloc(a, "out_smart/skip.list", 4096);
    defer a.free(s_skip);
    try std.testing.expectEqualStrings("cn.google.com\ncn.odonly.test\n", s_skip);

    try run(a, .{
        .engine = .china,
        .out_dir = d_china,
        .protected_path = p_prot,
        .gfw_path = p_gfw,
        .regular_tokens_path = p_reg,
        .od_domains_path = p_odd,
        .od_full_path = p_odf,
        .chn_path = p_chn,
    });
    const c_jf = try tmp.dir.readFileAlloc(a, "out_china/joint.full", 4096);
    defer a.free(c_jf);
    try std.testing.expectEqualStrings("exact.reg.test\nshared.test\n", c_jf);
    const c_jl = try tmp.dir.readFileAlloc(a, "out_china/joint.list", 4096);
    defer a.free(c_jl);
    try std.testing.expectEqualStrings("shared.test\n", c_jl);
    const c_of = try tmp.dir.readFileAlloc(a, "out_china/ondemand.full", 4096);
    defer a.free(c_of);
    try std.testing.expectEqualStrings("exact.od.test\n", c_of);
}

test "dns-joint-classify rejects >8 labels on china suffix" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(.{ .sub_path = "empty", .data = "" });
    try tmp.dir.writeFile(.{ .sub_path = "deep", .data = "a.b.c.d.e.f.g.h.i\n" });
    try tmp.dir.makeDir("out");
    const base = try tmp.dir.realpathAlloc(a, ".");
    defer a.free(base);
    const p_empty = try std.fs.path.join(a, &.{ base, "empty" });
    defer a.free(p_empty);
    const p_deep = try std.fs.path.join(a, &.{ base, "deep" });
    defer a.free(p_deep);
    const d_out = try std.fs.path.join(a, &.{ base, "out" });
    defer a.free(d_out);

    try std.testing.expectError(error.SuffixTooDeep, run(a, .{
        .engine = .china,
        .out_dir = d_out,
        .protected_path = p_empty,
        .gfw_path = p_deep,
        .regular_tokens_path = p_empty,
        .od_domains_path = p_empty,
        .od_full_path = p_empty,
        .chn_path = p_empty,
    }));
}
