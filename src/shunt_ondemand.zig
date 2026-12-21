//! B17. Expand the verified B06 projection into a new private generation.
//! No DBus, live ipset, v1 proxy file or resolver access. External tools
//! receive fixed arguments and validated asset names, never shell commands.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const routes = @import("shunt_plan_routes.zig");
const planner = @import("shunt_plan.zig");
const files = @import("shunt_migration_files.zig");
const fields = @import("shunt_fields.zig");
const migration = @import("shunt_migration.zig");
const profile = @import("shunt_profile.zig");
const Text = ctx.Text;
const Allocator = ctx.Allocator;
const Value = ctx.Value;
const eq = ctx.eq;
const starts = std.mem.startsWith;
const List = std.ArrayList(Text);
const fmt = std.fmt.allocPrint;

// The firmware's OpenSSL is substantially faster on large lists than the
// size-optimized ARM executable. Keep the format and built-in fallback.
fn firmwareDigest(data: Text) ![32]u8 {
    const exe = "/usr/sbin/openssl";
    try std.fs.accessAbsolute(exe, .{});
    var child = std.process.Child.init(&.{ exe, "dgst", "-sha256", "-binary" }, std.heap.c_allocator);
    child.stdin_behavior = .Pipe;
    child.stdout_behavior = .Pipe;
    child.stderr_behavior = .Ignore;
    try child.spawn();
    errdefer _ = child.kill() catch {};
    try child.stdin.?.writeAll(data);
    child.stdin.?.close();
    child.stdin = null;
    var output: [33]u8 = undefined;
    const len = try child.stdout.?.readAll(&output);
    const term = try child.wait();
    if (term != .Exited or term.Exited != 0 or len != 32) return error.DigestFailed;
    return output[0..32].*;
}

fn listDigest(a: Allocator, data: Text) !Text {
    if (data.len < 32 * 1024) return migration.digest(a, data);
    const hash = firmwareDigest(data) catch return migration.digest(a, data);
    return fmt(a, "sha256:{s}", .{std.fmt.bytesToHex(hash, .lower)});
}

fn lines(a: Allocator, list: *List) !Text {
    // geotool normally emits sorted data. Sort only a mixed list. Compact
    // equal entries in place instead of maintaining two large hash indexes.
    const less = struct {
        fn before(_: void, x: Text, y: Text) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.before;
    if (!std.sort.isSorted(Text, list.items, {}, less))
        std.mem.sortUnstable(Text, list.items, {}, less);
    var count: usize = 0;
    var size: usize = 0;
    for (list.items) |item| {
        if (count != 0 and eq(list.items[count - 1], item)) continue;
        list.items[count] = item;
        count += 1;
        size += item.len + 1;
    }
    list.items.len = count;
    const keys = list.items;
    if (size > profile.max_input) return error.TooLarge;
    const bytes = try a.alloc(u8, size);
    var pos: usize = 0;
    for (keys) |key| {
        @memcpy(bytes[pos..][0..key.len], key);
        pos += key.len;
        bytes[pos] = '\n';
        pos += 1;
    }
    return bytes;
}

fn network(a: Allocator, item: Text, six: bool) !Text {
    if (!fields.validRuleIp(item) or starts(u8, item, "geoip:")) return error.BadNetwork;
    const end = std.mem.indexOfScalar(u8, item, '/') orelse item.len;
    const mask: u8 = if (end < item.len) try std.fmt.parseInt(u8, item[end + 1 ..], 10) else if (six) 128 else 32;
    if (six) {
        var v = try std.net.Ip6Address.parse(item[0..end], 0);
        const bits = std.mem.readInt(u128, &v.sa.addr, .big);
        const keep = @as(u128, std.math.maxInt(u128)) << @as(u7, @intCast(128 - mask));
        std.mem.writeInt(u128, &v.sa.addr, bits & keep, .big);
        const address = try fmt(a, "{f}", .{v});
        if (!starts(u8, address, "[") or !std.mem.endsWith(u8, address, "]:0")) return error.BadNetwork;
        return fmt(a, "{s}/{d}", .{ address[1 .. address.len - 3], mask });
    }
    const ip = try std.net.Ip4Address.parse(item[0..end], 0);
    const bits = std.mem.bigToNative(u32, ip.sa.addr);
    const keep = @as(u32, std.math.maxInt(u32)) << @as(u5, @intCast(32 - mask));
    const net = bits & keep;
    return fmt(a, "{d}.{d}.{d}.{d}/{d}", .{ net >> 24, (net >> 16) & 255, (net >> 8) & 255, net & 255, mask });
}

const Builder = struct {
    a: Allocator,
    bins: Text,
    dat: Text,
    ordinary: List = .empty,
    suffix: List = .empty,
    full: List = .empty,
    v4: List = .empty,
    v6: List = .empty,
    cache: std.StringHashMapUnmanaged(Text) = .empty,
    total: usize = 0,
    ignored: usize = 0,

    fn expand(self: *Builder, selector: Text, site: bool) !Text {
        if (self.cache.get(selector)) |data| return data;
        const prefix: Text = if (site) "geosite:" else "geoip:";
        const ext = starts(u8, selector, "ext:");
        var filename: Text = if (site) "geosite.dat" else "geoip.dat";
        var tag = selector[prefix.len..];
        if (ext) {
            const marker: Text = if (site) "ext:geosite_extra_" else "ext:geoip_extra_";
            if (!starts(u8, selector, marker) or selector.len != marker.len + 16 + 8 or
                !std.mem.endsWith(u8, selector, ".dat:FSS")) return error.BadTag;
            for (selector[marker.len..][0..16]) |ch| if (!std.ascii.isHex(ch)) return error.BadTag;
            tag = "FSS";
            filename = selector[4 .. selector.len - 4];
        }
        if (tag.len == 0 or tag.len > 255) return error.BadTag;
        for (tag) |c| if (!std.ascii.isAlphanumeric(c) and std.mem.indexOfScalar(u8, "_.-@", c) == null) return error.BadTag;
        const program = try std.fs.path.join(self.a, &.{ self.bins, "geotool" });
        const path = try std.fs.path.join(self.a, &.{ self.dat, filename });
        const child = try std.process.Child.run(.{ .allocator = std.heap.c_allocator, .argv = &.{ program, if (site) @as(Text, "export") else "geoip-export", "-i", path, "-c", tag }, .max_output_bytes = profile.max_input - self.total });
        defer std.heap.c_allocator.free(child.stderr);
        defer std.heap.c_allocator.free(child.stdout);
        if (child.term != .Exited or child.term.Exited != 0) return error.ExportFailed;
        if (child.stdout.len > profile.max_input - self.total) return error.TooLarge;
        self.total += child.stdout.len;
        const bytes = try self.a.dupe(u8, child.stdout);
        try self.cache.put(self.a, selector, bytes);
        return bytes;
    }

    fn domain(self: *Builder, item: Text, od: bool) !void {
        if (starts(u8, item, "keyword:") or starts(u8, item, "regexp:")) {
            if (od) self.ignored += 1;
            return;
        }
        const exact = starts(u8, item, "full:");
        if (!exact and !starts(u8, item, "domain:")) return error.BadDomain;
        const host = item[if (exact) @as(usize, 5) else 7..];
        // DAT suffixes may be single labels (e.g. cn); custom presets
        // can also contain underscore labels. Do not broaden full: into a suffix.
        if (host.len == 0 or host.len > 253) return error.BadDomain;
        var labels = std.mem.splitScalar(u8, host, '.');
        while (labels.next()) |label| {
            if (label.len == 0 or label.len > 63 or label[0] == '-' or label[label.len - 1] == '-') return error.BadDomain;
            for (label) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return error.BadDomain;
        }
        const raw = if (od) host else item;
        const normalized = for (raw) |c| {
            if (std.ascii.isUpper(c)) break try std.ascii.allocLowerString(self.a, raw);
        } else raw;
        const output = if (!od) &self.ordinary else if (exact) &self.full else &self.suffix;
        try output.append(std.heap.c_allocator, normalized);
    }

    fn domains(self: *Builder, tokens: []const routes.Token, od: bool) !void {
        for (tokens) |t| {
            if (!starts(u8, t.token, "geosite:") and !starts(u8, t.token, "ext:")) {
                try self.domain(t.token, od);
                continue;
            }
            var iter = std.mem.tokenizeScalar(u8, try self.expand(t.token, true), '\n');
            while (iter.next()) |raw| {
                const end = std.mem.indexOfAny(u8, raw, " \t\r") orelse raw.len;
                try self.domain(raw[0..end], od);
            }
        }
    }

    fn networks(self: *Builder, tokens: []const routes.Token) !void {
        for (tokens) |t| {
            const raw = if (starts(u8, t.token, "geoip:") or starts(u8, t.token, "ext:")) try self.expand(t.token, false) else t.token;
            var iter = std.mem.tokenizeScalar(u8, raw, '\n');
            while (iter.next()) |entry| {
                const item = std.mem.trim(u8, entry, " \t\r");
                const six = std.mem.indexOfScalar(u8, item, ':') != null;
                if (if (six) !t.ipv6 else !t.ipv4) continue;
                const output = if (six) &self.v6 else &self.v4;
                try output.append(std.heap.c_allocator, try network(self.a, item, six));
            }
        }
    }
};

fn render(a: Allocator, input: Value, dir: Text, bins: Text, dat: Text, writer: *std.Io.Writer) !bool {
    const compiled = switch (try planner.build(a, input)) {
        .failure => |issue| {
            try issue.write(writer);
            return false;
        },
        .compiled => |c| c,
    };
    const p = &compiled.plan;
    if (!p.ok or !p.routingCompiled) {
        try std.json.Stringify.value(.{ .ok = false, .status = "blocked", .errors = p.errors }, .{}, writer);
        try writer.writeByte('\n');
        return false;
    }
    const plan = try std.json.Stringify.valueAlloc(a, p.*, .{});
    const digest = try migration.canonicalDigest(a, try std.json.parseFromSliceLeaky(Value, a, plan, .{}));
    const product = try renderPlan(a, p, digest, bins, dat);
    try files.publishCandidate(dir, &product);
    try writer.writeAll(product[7].bytes);
    try writer.writeByte('\n');
    return true;
}

pub fn renderPlan(a: Allocator, p: *const planner.Plan, digest: Text, bins: Text, dat: Text) ![8]files.Artifact {
    const dns = p.routing.dns;
    var b = Builder{ .a = a, .bins = bins, .dat = dat };
    defer for ([_]*List{ &b.ordinary, &b.suffix, &b.full, &b.v4, &b.v6 }) |items| items.deinit(std.heap.c_allocator);
    // The B17 ordinary audit includes every proxy source. Only promote a
    // token to the regular proxy list if a non-OD tree actually supplies it.
    var regular_tokens: List = .empty;
    defer regular_tokens.deinit(std.heap.c_allocator);
    var contributors: std.StringHashMapUnmanaged(void) = .empty;
    for (dns.contributors) |id| try contributors.put(a, id, {});
    for (dns.ordinary) |token| {
        const first = b.ordinary.items.len;
        try b.domains(&.{token}, false);
        for (token.sources) |source| {
            if (!contributors.contains(source.cardId)) {
                try regular_tokens.appendSlice(std.heap.c_allocator, b.ordinary.items[first..]);
                break;
            }
        }
    }
    const regular = try lines(a, &regular_tokens);
    try b.domains(dns.dynamic, true);
    try b.networks(dns.static);
    const ordinary = try lines(a, &b.ordinary);
    const suffix = try lines(a, &b.suffix);
    const full = try lines(a, &b.full);
    const v4 = try lines(a, &b.v4);
    const v6 = try lines(a, &b.v6);
    const receipt = try std.json.Stringify.valueAlloc(a, .{
        .ok = true,
        .applied = false,
        .planDigest = digest,
        .rulesetRev = p.rulesetRev,
        .sets = dns.sets,
        .contributors = dns.contributors,
        .filterOnDemandAAAA = dns.filterOnDemandAAAA,
        .counts = .{ .ordinary = b.ordinary.items.len, .suffix = b.suffix.items.len, .full = b.full.items.len, .ipv4 = b.v4.items.len, .ipv6 = b.v6.items.len, .unprojectable = dns.unprojectable.len, .excludedDatPatterns = b.ignored, .assets = b.cache.count() },
        .digests = .{ .regular = try listDigest(a, regular), .ordinary = try listDigest(a, ordinary), .suffix = try listDigest(a, suffix), .full = try listDigest(a, full), .ipv4 = try listDigest(a, v4), .ipv6 = try listDigest(a, v6) },
    }, .{});
    return .{
        .{ .name = "regular.tokens", .bytes = regular },
        .{ .name = "ordinary.tokens", .bytes = ordinary },
        .{ .name = "shunt_ondemand_domains.txt", .bytes = suffix },
        .{ .name = "shunt_ondemand_full.txt", .bytes = full },
        .{ .name = "shunt_od_static.txt", .bytes = v4 },
        .{ .name = "shunt_od_static6.txt", .bytes = v6 },
        .{ .name = "sources.json", .bytes = try std.json.Stringify.valueAlloc(a, dns, .{}) },
        .{ .name = "receipt.json", .bytes = receipt },
    };
}

pub fn run(a: Allocator, input: Value, dir: Text, bins: Text, dat: Text, writer: *std.Io.Writer) !bool {
    return render(a, input, dir, bins, dat, writer) catch |err| {
        const issue = switch (err) {
            error.OutputConflict => profile.Result.failure(.corrupted, "output_conflict", "候选目录已有不同内容，保留原文件。"),
            error.ExportFailed, error.BadTag, error.FileNotFound => profile.Result.failure(.corrupted, "asset_unavailable", "规则库分类或 geotool 不可用，未发布候选。"),
            error.TooLarge, error.StdoutStreamTooLong, error.OutOfMemory => profile.Result.failure(.corrupted, "too_large", "候选展开超出容量，未裁剪。"),
            else => profile.Result.failure(.corrupted, "invalid_ondemand", "候选内容或私有目录无效。"),
        };
        try issue.write(writer);
        return false;
    };
}

test "normalize implicit and explicit network masks" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqualStrings("10.2.0.0/16", try network(a, "10.2.1.7/16", false));
    try std.testing.expectEqualStrings("2001:db8::/64", try network(a, "2001:db8::3/64", true));
    try std.testing.expectEqualStrings("::1/128", try network(a, "::1", true));
}
