//! Project the ordered, validated v2 devices onto the two effective families.
//! Earlier pure IPv4 predicates form a prefix union. Combined predicates
//! contribute evidence, but can never complete a missing subnet by themselves.
const std = @import("std");
const profile = @import("shunt_profile.zig");
const fields = @import("shunt_fields.zig");
const Allocator = std.mem.Allocator;
const Text = []const u8;
const Value = std.json.Value;
const Indices = std.ArrayList(usize);
// Ordered by strength: a confirmed intersection outranks a lease hint.
const Coverage = enum { inactive, none, neighbor, partial, full };
const max_blockers = 65536;

pub const Blocker = struct {
    deviceId: Text,
    memberId: Text = "",
    ipv4: Coverage,
    ipv6: Coverage,
};

pub const Conflict = struct {
    deviceId: Text,
    memberId: Text = "",
    kind: Text,
    ipv4: Coverage,
    ipv6: Coverage,
    blockers: []const Blocker,
    canSafePauseUpstream: bool,
};

const Address = struct {
    ip: u32,
    bits: u8,

    fn parse(text: Text, cidr: bool) !Address {
        if (!fields.validSource(text, cidr)) return error.InvalidProfile;
        const end = std.mem.indexOfScalar(u8, text, '/') orelse text.len;
        const bits = if (end < text.len) try std.fmt.parseUnsigned(u8, text[end + 1 ..], 10) else 32;
        var split = std.mem.splitScalar(u8, text[0..end], '.');
        var ip: u32 = 0;
        while (split.next()) |part| ip = (ip << 8) | try std.fmt.parseUnsigned(u8, part, 10);
        return .{ .ip = ip, .bits = bits };
    }

    fn branch(self: Address, depth: u8) usize {
        return (self.ip >> @intCast(31 - depth)) & 1;
    }
};

const Scope = struct {
    id: Text,
    memberId: Text,
    name: Text,
    address: ?Address,
    mac: Text,
    v4: bool,
    v6: bool,

    fn readMember(arena: Allocator, card: Value, member: Value, v4mac: bool, v6mac: bool) !Scope {
        const mm = member.object.get("match_mode").?.string;
        const ip = fields.trimField(if (member.object.get("ip")) |v| v.string else "");
        const label = if (member.object.get("label")) |v| v.string else "";
        const card_name = if (card.object.get("name")) |v| v.string else "";
        const name = if (label.len != 0) label else if (card_name.len != 0) card_name else if (ip.len != 0) ip else "";
        const address = if (std.mem.eql(u8, mm, "mac")) null else try Address.parse(ip, std.mem.eql(u8, mm, "ip"));
        var mac: Text = "";
        if (!std.mem.eql(u8, mm, "ip")) {
            const actual = member.object.get("mac") orelse return error.InvalidProfile;
            if (actual != .string or !fields.validMac(actual.string)) return error.InvalidProfile;
            mac = try std.ascii.allocUpperString(arena, fields.trimField(actual.string));
        }
        return .{
            .id = card.object.get("id").?.string,
            .memberId = if (member.object.get("id")) |v| v.string else "",
            .name = if (name.len != 0) name else mac,
            .address = address,
            .mac = mac,
            .v4 = mac.len == 0 or v4mac,
            .v6 = v6mac and mac.len != 0 and std.mem.eql(u8, member.object.get("ipv6_mode").?.string, "mac"),
        };
    }

    fn subnet(self: Scope) bool {
        return self.address != null and self.address.?.bits < 32;
    }
};

// Scores are shared scratch storage. Reset only touched slots and order
// evidence by the original device position, independent of trie traversal.
const Scores = struct {
    arena: Allocator,
    slots: []Blocker,
    hits: Indices = .empty,
    total: usize = 0,
    covered: bool = false,

    fn add(self: *Scores, list: Indices, v4: Coverage, v6: Coverage) !void {
        for (list.items) |pos| {
            const b = &self.slots[pos];
            if (b.ipv4 == .none and b.ipv6 == .none) {
                if (self.total == max_blockers) return error.TooLarge;
                self.total += 1;
                try self.hits.append(self.arena, pos);
            }
            if (v4 != .none) b.ipv4 = v4;
            if (v6 != .none) b.ipv6 = v6;
        }
    }

    fn finish(self: *Scores, scopes: []const Scope, current: Scope) !?Conflict {
        const hits = self.hits.items;
        defer self.hits.clearRetainingCapacity();
        defer self.covered = false;
        if (hits.len == 0) return null;
        std.mem.sort(usize, hits, {}, std.sort.asc(usize));
        const blockers = try self.arena.alloc(Blocker, hits.len);
        var v4: Coverage = if (!current.v4) .inactive else if (self.covered) .full else .none;
        var v6: Coverage = if (current.v6) .none else .inactive;
        for (hits, blockers) |pos, *evidence| {
            const b = &self.slots[pos];
            evidence.* = b.*;
            if (@intFromEnum(b.ipv4) > @intFromEnum(v4) and current.v4) v4 = b.ipv4;
            if (b.ipv6 == .full) v6 = .full;
            b.ipv4 = .none;
            b.ipv6 = .none;
        }
        const full = (v4 == .full or !current.v4) and (v6 == .full or !current.v6);
        const kind: Text = if (full)
            "full_shadow"
        else if (v4 == .full)
            "v4_only_shadow"
        else if (v6 == .full)
            "v6_only_shadow"
        else if (v4 == .neighbor)
            "neighbor_dependent"
        else
            "partial_overlap";
        return .{
            .deviceId = current.id,
            .memberId = current.memberId,
            .kind = kind,
            .ipv4 = v4,
            .ipv6 = v6,
            .blockers = blockers,
            .canSafePauseUpstream = full and hits.len == 1 and !scopes[hits[0]].subnet(),
        };
    }
};

const Prefix = struct {
    children: [2]?*Prefix = .{ null, null },
    plain: Indices = .empty,
    joint: Indices = .empty,
    complete: bool = false,

    fn insert(self: *Prefix, a: Allocator, addr: Address, joint: bool, pos: usize, depth: u8) Allocator.Error!void {
        if (depth == addr.bits) {
            if (joint) return self.joint.append(a, pos);
            try self.plain.append(a, pos);
            self.complete = true;
            return;
        }
        const side = addr.branch(depth);
        const next = self.children[side] orelse blk: {
            const child = try a.create(Prefix);
            child.* = .{};
            self.children[side] = child;
            break :blk child;
        };
        try next.insert(a, addr, joint, pos, depth + 1);
        if (!self.complete) {
            for (self.children) |child| if (child == null or !child.?.complete) return;
            self.complete = true;
        }
    }

    fn collect(self: *const Prefix, addr: Address, joint: bool, scores: *Scores, depth: u8) !void {
        try scores.add(self.plain, if (depth <= addr.bits) .full else .partial, .none);
        if (depth < addr.bits) {
            if (self.children[addr.branch(depth)]) |next| try next.collect(addr, joint, scores, depth + 1);
            return;
        }
        // Two complete halves cover this network, even at 255.255.255.255.
        if (depth == addr.bits and self.complete) scores.covered = true;
        if (!joint) try scores.add(self.joint, .partial, .none);
        for (self.children) |child| if (child) |next| try next.collect(addr, joint, scores, depth + 1);
    }
};

fn bucket(map: anytype, arena: Allocator, key: anytype) !*Indices {
    const entry = try map.getOrPut(arena, key);
    if (!entry.found_existing) entry.value_ptr.* = .empty;
    return entry.value_ptr;
}

const Index = struct {
    const Map = std.StringHashMapUnmanaged(Indices);
    const Key = struct { ip: u32, mac: [17]u8 };
    const Joint = std.AutoHashMapUnmanaged(Key, Indices);

    root: Prefix = .{},
    mac4: Map = .empty,
    mac6: Map = .empty,
    joint_mac: Map = .empty,
    pair: Joint = .empty,
    ip_name: Map = .empty,
    mac_name: Map = .empty,

    fn probe(self: *Index, cur: Scope, scores: *Scores) !void {
        if (cur.v6) {
            if (self.mac6.get(cur.mac)) |list| try scores.add(list, .none, .full);
        }
        if (!cur.v4) return;
        if (cur.address) |addr| {
            const joint = cur.mac.len != 0;
            try self.root.collect(addr, joint, scores, 0);
            if (joint) {
                if (self.mac4.get(cur.mac)) |list| try scores.add(list, .full, .none);
                const key = Key{ .ip = addr.ip, .mac = cur.mac[0..17].* };
                if (self.pair.get(key)) |list| try scores.add(list, .full, .none);
            } else {
                if (self.mac_name.get(cur.name)) |list| try scores.add(list, .neighbor, .none);
            }
        } else {
            if (self.ip_name.get(cur.name)) |list| try scores.add(list, .neighbor, .none);
            if (self.joint_mac.get(cur.mac)) |list| try scores.add(list, .partial, .none);
            if (self.mac4.get(cur.mac)) |list| try scores.add(list, .full, .none);
        }
    }

    fn insert(self: *Index, cur: Scope, pos: usize, a: Allocator) !void {
        if (cur.v6) {
            try (try bucket(&self.mac6, a, cur.mac)).append(a, pos);
        }
        if (!cur.v4) return;
        if (cur.address) |addr| {
            const joint = cur.mac.len != 0;
            try self.root.insert(a, addr, joint, pos, 0);
            if (joint) {
                const key = Key{ .ip = addr.ip, .mac = cur.mac[0..17].* };
                try (try bucket(&self.pair, a, key)).append(a, pos);
                try (try bucket(&self.joint_mac, a, cur.mac)).append(a, pos);
            } else {
                try (try bucket(&self.ip_name, a, cur.name)).append(a, pos);
            }
        } else {
            try (try bucket(&self.mac4, a, cur.mac)).append(a, pos);
            try (try bucket(&self.mac_name, a, cur.name)).append(a, pos);
        }
    }
};

/// The caller validates the v2 shape and supplies actual family capability
/// flags, including any deferred IPv6 state. No DBus or neighbor lookup.
/// Members inside the same policy card share one chain and never conflict
/// with each other; cross-card probing runs per card before insertion.
pub fn analyze(arena: Allocator, profiles: Value, main_mode: u8, v4mac: bool, v6mac: bool) ![]const Conflict {
    const cards = profiles.object.get("devices").?.array.items;
    _ = main_mode;
    var total_members: usize = 0;
    for (cards) |card| {
        if (!card.object.get("enabled").?.bool) continue;
        total_members += card.object.get("members").?.array.items.len;
    }
    const scopes = try arena.alloc(Scope, total_members);
    var scores = Scores{ .arena = arena, .slots = try arena.alloc(Blocker, total_members) };
    var index = Index{};
    var result: std.ArrayList(Conflict) = .empty;
    var cursor: usize = 0;
    for (cards) |card| {
        if (!card.object.get("enabled").?.bool) continue;
        const start = cursor;
        for (card.object.get("members").?.array.items) |member| {
            if (!member.object.get("enabled").?.bool) continue;
            const scope = try Scope.readMember(arena, card, member, v4mac, v6mac);
            if (!scope.v4 and !scope.v6) continue;
            scopes[cursor] = scope;
            scores.slots[cursor] = .{ .deviceId = scope.id, .memberId = scope.memberId, .ipv4 = .none, .ipv6 = .none };
            try index.probe(scope, &scores);
            if (try scores.finish(scopes, scope)) |conflict| try result.append(arena, conflict);
            cursor += 1;
        }
        for (start..cursor) |pos| {
            try index.insert(scopes[pos], pos, arena);
        }
    }
    return result.items;
}

test "unsigned IPv4 union spans both halves and ignores paused and dormant prefixes" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    const raw =
        \\{"devices":[
        \\ {"id":"high","enabled":true,"mode":7,"members":[{"id":"m1","enabled":true,"match_mode":"ip","ip":"255.255.255.255/25","ipv6_mode":"skip"}]},
        \\ {"id":"low","enabled":true,"mode":0,"members":[{"id":"m1","enabled":true,"match_mode":"ip","ip":"255.255.255.0/25","ipv6_mode":"skip"}]},
        \\ {"id":"paused","enabled":false,"mode":0,"members":[{"id":"m1","enabled":true,"match_mode":"ip","ip":"255.255.255.0/24","ipv6_mode":"skip"}]},
        \\ {"id":"all","enabled":true,"mode":2,"members":[{"id":"m1","enabled":true,"match_mode":"ip","ip":"255.255.255.0/24","ipv6_mode":"skip"}]}]}
    ;
    const doc = try std.json.parseFromSliceLeaky(Value, a, raw, .{});
    const both = try analyze(a, doc, 7, true, true);
    try std.testing.expectEqual(1, both.len);
    try std.testing.expectEqualStrings("full_shadow", both[0].kind);
    try std.testing.expect(!both[0].canSafePauseUpstream);
    try std.testing.expectEqualStrings("high", both[0].blockers[0].deviceId);
    try std.testing.expectEqualStrings("low", both[0].blockers[1].deviceId);
    const one = try analyze(a, doc, 2, true, true);
    try std.testing.expectEqual(1, one.len);
    try std.testing.expectEqualStrings("full_shadow", one[0].kind);
}

test "real joint bindings and independent family capability" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    const raw =
        \\{"devices":[
        \\ {"id":"ip","enabled":true,"mode":0,"members":[{"id":"m1","enabled":true,"match_mode":"ip","ip":"192.0.2.10","mac_hint":"02:00:00:00:00:ab","ipv6_mode":"skip"}]},
        \\ {"id":"other","enabled":true,"mode":7,"members":[{"id":"m1","enabled":true,"match_mode":"ip_mac","ip":"192.0.2.11","mac":"02:00:00:00:00:ab","ipv6_mode":"mac"}]},
        \\ {"id":"both","enabled":true,"mode":7,"members":[{"id":"m1","enabled":true,"match_mode":"ip_mac","ip":"192.0.2.10","mac":"02:00:00:00:00:AB","ipv6_mode":"mac"}]}]}
    ;
    const doc = try std.json.parseFromSliceLeaky(Value, a, raw, .{});
    const both = try analyze(a, doc, 7, true, true);
    try std.testing.expectEqual(1, both.len);
    try std.testing.expectEqualStrings("full_shadow", both[0].kind);
    try std.testing.expectEqual(Coverage.full, both[0].blockers[0].ipv4);
    try std.testing.expectEqual(Coverage.none, both[0].blockers[0].ipv6);
    try std.testing.expectEqual(Coverage.full, both[0].blockers[1].ipv6);
    try std.testing.expect(!both[0].canSafePauseUpstream);
    const missing = try analyze(a, doc, 7, false, true);
    try std.testing.expectEqual(Coverage.inactive, missing[0].ipv4);
    try std.testing.expectEqualStrings("full_shadow", missing[0].kind);
    try std.testing.expectEqual(0, (try analyze(a, doc, 7, false, false)).len);
}

test "lease uncertainty is not positive MAC evidence or safe to pause" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    const raw =
        \\{"devices":[
        \\ {"id":"host","name":"tv","enabled":true,"mode":0,"members":[{"id":"m1","enabled":true,"match_mode":"ip","ip":"192.0.2.1","mac_hint":"02:00:00:00:00:09","ipv6_mode":"skip"}]},
        \\ {"id":"lease","name":"tv","enabled":true,"mode":2,"members":[{"id":"m1","enabled":true,"match_mode":"mac","mac":"02:00:00:00:00:09","ipv6_mode":"mac"}]},
        \\ {"id":"dual","enabled":true,"mode":2,"members":[{"id":"m1","enabled":true,"match_mode":"ip_mac","ip":"192.0.2.1","mac":"02:00:00:00:00:0A","ipv6_mode":"mac"}]},
        \\ {"id":"other","enabled":true,"mode":2,"members":[{"id":"m1","enabled":true,"match_mode":"ip_mac","ip":"192.0.2.2","mac":"02:00:00:00:00:0A","ipv6_mode":"mac"}]}]}
    ;
    const doc = try std.json.parseFromSliceLeaky(Value, a, raw, .{});
    const result = try analyze(a, doc, 7, true, true);
    try std.testing.expectEqual(3, result.len);
    try std.testing.expectEqualStrings("neighbor_dependent", result[0].kind);
    try std.testing.expectEqualStrings("v4_only_shadow", result[1].kind);
    try std.testing.expectEqualStrings("v6_only_shadow", result[2].kind);
    for (result) |item| try std.testing.expect(!item.canSafePauseUpstream);
}

test "same-card multi-member devices do not self-conflict" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    const raw =
        \\{"devices":[
        \\ {"id":"phone","name":"手机","enabled":true,"mode":7,"members":[
        \\   {"id":"home","label":"手机","enabled":true,"match_mode":"ip_mac","ip":"192.0.2.10","mac":"02:00:00:00:00:01","ipv6_mode":"mac"},
        \\   {"id":"ts","label":"手机","enabled":true,"match_mode":"ip","ip":"100.70.172.84","ipv6_mode":"skip"}
        \\ ]}]}
    ;
    const doc = try std.json.parseFromSliceLeaky(Value, a, raw, .{});
    try std.testing.expectEqual(0, (try analyze(a, doc, 7, true, true)).len);
}

test "reject excessive witness output rather than returning a partial plan" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    var docs = std.json.ObjectMap.init(a);
    var cards = std.json.Array.init(a);
    // 363 devices have 65,703 upstream references, just above the limit.
    for (0..363) |i| {
        var m = std.json.ObjectMap.init(a);
        try m.put("id", .{ .string = "m0" });
        try m.put("enabled", .{ .bool = true });
        try m.put("match_mode", .{ .string = "ip" });
        try m.put("ip", .{ .string = "192.0.2.1" });
        try m.put("ipv6_mode", .{ .string = "skip" });
        var members = std.json.Array.init(a);
        try members.append(.{ .object = m });
        var card = std.json.ObjectMap.init(a);
        try card.put("id", .{ .string = try std.fmt.allocPrint(a, "d{d}", .{i}) });
        try card.put("enabled", .{ .bool = true });
        try card.put("mode", .{ .integer = 0 });
        try card.put("members", .{ .array = members });
        try cards.append(.{ .object = card });
    }
    try docs.put("devices", .{ .array = cards });
    try std.testing.expectError(error.TooLarge, analyze(a, .{ .object = docs }, 7, true, true));
}
