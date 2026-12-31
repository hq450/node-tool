//! Offline resolution against one immutable set of node and rule snapshots.
//! All slices are arena-owned or borrow the input; no skipd or filesystem I/O.
const std = @import("std");
const profile = @import("shunt_profile.zig");
const trim = @import("shunt_fields.zig").trimField;
const Catalog = @import("shunt_presets.zig").Catalog;
const Text = []const u8;
const Value = std.json.Value;
const Allocator = std.mem.Allocator;

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

pub const Status = enum {
    exact,
    rebound,
    ambiguous,
    missing,
    unsupported,
    unknown,

    pub fn valid(self: Status) bool {
        return self == .exact or self == .rebound;
    }
};

// Both legacy sync-refs and v2 must honor a proven ID+identity pair before
// considering other candidates. A bare ID is never proof of identity.
pub fn fixedStatus(has_pair: bool, count: usize) Status {
    if (has_pair) return .exact;
    return switch (count) {
        0 => .missing,
        1 => .rebound,
        else => .ambiguous,
    };
}

pub const Reference = struct {
    cardId: Text,
    ruleId: Text,
    active: bool,
    kind: Text,
    status: Status = .unknown,
    nodeId: Text = "",
    identity: Text = "",
    outboundTag: Text = "",
    candidates: []const Text = &.{},
    groupId: Text = "",
    presetId: Text = "",
    presetStatus: Text = "",
};

pub const Preset = struct {
    id: Text,
    status: Text,
    domains: []const Text,
    ips: []const Text,
};

pub const Report = struct {
    ok: bool,
    rulesetRev: Text,
    mainStatus: Text,
    physicalTags: []const Text,
    references: []const Reference,
    presets: []const Preset,
};

pub const Result = union(enum) {
    validation: profile.Result,
    report: Report,

    pub fn write(self: Result, writer: *std.Io.Writer) !bool {
        switch (self) {
            .validation => |validation| {
                try validation.write(writer);
                return validation.status == .ok;
            },
            .report => |report| {
                try std.json.Stringify.value(report, .{}, writer);
                try writer.writeByte('\n');
                return report.ok;
            },
        }
    }
};

fn required(object: Value, key: Text) !Value {
    return object.object.get(key) orelse error.InvalidCatalog;
}

fn string(value: Value) !Text {
    if (value != .string or !profile.singleLine(value.string)) return error.InvalidCatalog;
    return value.string;
}

fn identityOf(row: Value) !Text {
    const ident = try string(row.object.get("identity") orelse return "");
    if (ident.len > 0 and trim(ident).len == 0) return error.InvalidCatalog;
    return ident;
}

const Node = struct {
    id: Text,
    identity: Text,
    tag: Text,
    primary_ok: bool,

    fn init(arena: Allocator, row: Value, id: Text) !Node {
        const typ = profile.number(try required(row, "type")) orelse return error.InvalidCatalog;
        const flag = row.object.get("shuntSupported") orelse Value{ .bool = true };
        if (flag != .bool) return error.InvalidCatalog;
        const retired_val = row.object.get("retired") orelse Value{ .bool = false };
        if (retired_val != .bool) return error.InvalidCatalog;
        const cfg = try string(row.object.get("cfgErr") orelse Value{ .string = "" });
        // Standalone non-Xray primary allows all valid node types (including NaïveProxy type=6
        // and SS with TLS obfs where shuntSupported=false), subject to planner capability checks.
        const primary_ok = switch (typ) {
            0, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11 => cfg.len == 0 and !retired_val.bool,
            else => false,
        };
        // Host-dependent checks (retired nodes, sidecars, chain endpoints,
        // obfs and static errors) belong to the snapshot producer.
        const supported = switch (typ) {
            0, 1, 3, 4, 5, 7, 8, 9, 10, 11 => primary_ok and flag.bool,
            else => false,
        };
        return .{
            .id = id,
            .identity = try identityOf(row),
            .tag = if (supported) try std.mem.concat(arena, u8, &.{ "proxy", id }) else "",
            .primary_ok = primary_ok,
        };
    }

    fn bind(self: Node, ref: *Reference, status: Status) void {
        ref.nodeId = self.id;
        ref.identity = self.identity;
        ref.status = if (self.tag.len == 0) .unsupported else status;
        ref.outboundTag = self.tag;
    }

    fn bindPrimary(self: Node, ref: *Reference, status: Status) void {
        ref.nodeId = self.id;
        ref.identity = self.identity;
        ref.status = if (!self.primary_ok) .unsupported else status;
        ref.outboundTag = self.tag;
    }
};

fn readId(row: Value) !Text {
    if (row != .object) return error.InvalidCatalog;
    const id = try string(try required(row, "id"));
    if (!profile.positiveId(id)) return error.InvalidCatalog;
    return id;
}

pub const Directory = struct {
    nodes: std.StringHashMapUnmanaged(Node) = .empty,
    identities: std.StringHashMapUnmanaged(std.ArrayList(Text)) = .empty,
    source: std.StringHashMapUnmanaged(Text) = .empty,
    main: ?Node = null,

    pub fn init(arena: Allocator, input: Value) !Directory {
        var dir = Directory{};
        const list = try required(input, "nodes");
        if (list != .array) return error.InvalidCatalog;
        for (list.array.items) |row| {
            const id = try readId(row);
            const node = try Node.init(arena, row, id);
            if (dir.nodes.contains(id)) return error.InvalidCatalog;
            try dir.nodes.put(arena, id, node);
            if (node.identity.len != 0) {
                const entry = try dir.identities.getOrPut(arena, node.identity);
                if (!entry.found_existing) entry.value_ptr.* = .empty;
                try entry.value_ptr.append(arena, id);
            }
        }
        if (input.object.get("sourceNodes")) |source| {
            if (source != .array) return error.InvalidCatalog;
            for (source.array.items) |row| {
                const id = try readId(row);
                if (dir.source.contains(id)) return error.InvalidCatalog;
                try dir.source.put(arena, id, try identityOf(row));
            }
        }
        const main_id = try string(try required(input, "mainId"));
        if (main_id.len != 0 and !profile.positiveId(main_id)) return error.InvalidCatalog;
        dir.main = dir.nodes.get(main_id);
        return dir;
    }

    pub fn resolve(self: *const Directory, ref: *Reference, id: Text, identity: Text) void {
        if (eq(ref.kind, "main")) {
            if (self.main) |node| node.bind(ref, .exact) else ref.status = .missing;
        } else if (eq(ref.kind, "direct") or eq(ref.kind, "block")) {
            ref.status = .exact;
            ref.outboundTag = if (eq(ref.kind, "block")) "reject" else "direct";
        } else if (eq(ref.kind, "node")) {
            ref.identity = if (identity.len != 0) identity else self.source.get(id) orelse "";
            const matches = self.identities.get(ref.identity) orelse {
                ref.status = .missing;
                return;
            };
            const same_id = self.nodes.get(id);
            ref.status = fixedStatus(same_id != null and eq(same_id.?.identity, ref.identity), matches.items.len);
            switch (ref.status) {
                .exact => same_id.?.bind(ref, .exact),
                .rebound => self.nodes.get(matches.items[0]).?.bind(ref, .rebound),
                .ambiguous => ref.candidates = matches.items,
                else => unreachable,
            }
        }
    }

    pub fn resolvePrimary(self: *const Directory, ref: *Reference, id: Text, identity: Text, require_shunt: bool) void {
        if (require_shunt) {
            self.resolve(ref, id, identity);
            return;
        }
        ref.identity = if (identity.len != 0) identity else self.source.get(id) orelse "";
        const matches = self.identities.get(ref.identity) orelse {
            ref.status = .missing;
            return;
        };
        const same_id = self.nodes.get(id);
        ref.status = fixedStatus(same_id != null and eq(same_id.?.identity, ref.identity), matches.items.len);
        switch (ref.status) {
            .exact => same_id.?.bindPrimary(ref, .exact),
            .rebound => self.nodes.get(matches.items[0]).?.bindPrimary(ref, .rebound),
            .ambiguous => ref.candidates = matches.items,
            else => unreachable,
        }
    }
};

const Scan = struct {
    arena: Allocator,
    directory: Directory,
    catalog: Catalog,
    groups: std.StringHashMapUnmanaged(void) = .empty,
    main_group_id: Text = "",
    references: std.ArrayList(Reference) = .empty,
    tags: std.StringArrayHashMapUnmanaged(void) = .empty,
    presets: std.StringArrayHashMapUnmanaged(Preset) = .empty,
    ok: bool = true,
    candidates_left: usize = 65536,
    bytes_left: usize = profile.max_input,

    fn lookup(self: *Scan, id: Text) !Text {
        const item = try self.presets.getOrPut(self.arena, id);
        if (!item.found_existing) {
            const found = self.catalog.resolve(id);
            item.value_ptr.* = .{ .id = id, .status = found.status, .domains = found.domains, .ips = found.ips };
            try self.account(item.value_ptr.*);
        }
        return item.value_ptr.status;
    }

    fn account(self: *Scan, value: anytype) !void {
        var buf: [1024]u8 = undefined;
        var counter = std.Io.Writer.Discarding.init(&buf);
        try std.json.Stringify.value(value, .{}, &counter.writer);
        const length = counter.fullCount();
        if (length > self.bytes_left) return error.TooLarge;
        self.bytes_left -= @intCast(length);
    }

    fn add(self: *Scan, card: Text, rule: Text, active: bool, t: Value, preset: Text) !void {
        var ref = Reference{
            .cardId = card,
            .ruleId = rule,
            .active = active,
            .kind = t.object.get("kind").?.string,
            .presetId = preset,
        };
        if (eq(ref.kind, "group")) {
            const gid = if (t.object.get("group_id")) |v| (if (v == .string) v.string else "") else "";
            ref.groupId = gid;
            if (self.groups.contains(gid)) {
                ref.status = .exact;
                ref.outboundTag = try std.mem.concat(self.arena, u8, &.{ "bal_", gid });
            } else {
                ref.status = .missing;
            }
        } else if (eq(ref.kind, "main") and self.main_group_id.len > 0) {
            ref.groupId = self.main_group_id;
            if (self.groups.contains(self.main_group_id)) {
                ref.status = .exact;
                ref.outboundTag = try std.mem.concat(self.arena, u8, &.{ "bal_", self.main_group_id });
            } else {
                ref.status = .missing;
            }
        } else {
            self.directory.resolve(
                &ref,
                if (t.object.get("node_id")) |v| v.string else "",
                if (t.object.get("identity")) |v| v.string else "",
            );
        }
        // Many rules can refer to the same long string or duplicate identity.
        // Bound output amplification before writing any part of the report.
        if (ref.candidates.len > self.candidates_left) return error.TooLarge;
        self.candidates_left -= ref.candidates.len;
        if (preset.len != 0) ref.presetStatus = try self.lookup(preset);
        try self.account(ref);
        if (active) {
            if (!ref.status.valid() or (preset.len != 0 and !eq(ref.presetStatus, "exact"))) self.ok = false;
            if (ref.status.valid() and ref.nodeId.len > 0) try self.tags.put(self.arena, ref.outboundTag, {});
        }
        try self.references.append(self.arena, ref);
    }

    fn tree(self: *Scan, card: Text, obj: Value, gate: Value, active: bool) !void {
        for (obj.object.get("rules").?.array.items) |r| {
            const preset = eq(r.object.get("match_type").?.string, "preset");
            try self.add(
                card,
                r.object.get("id").?.string,
                active and r.object.get("enabled").?.bool,
                r.object.get("target").?,
                if (preset) r.object.get("preset_id").?.string else "",
            );
        }
        const on_demand = eq(gate.object.get("ingress_mode").?.string, "on_demand");
        try self.add(card, "__default__", active and !on_demand, obj.object.get("default_target").?, "");
    }
};

pub fn scanDocument(arena: Allocator, input: Value, doc: Value) !Report {
    return scanIndexed(arena, input, doc, try Directory.init(arena, input));
}

/// The planner reuses this immutable index to check chain dependencies.
pub fn scanIndexed(arena: Allocator, input: Value, doc: Value, directory: Directory) !Report {
    const mode = profile.number(try required(input, "mainMode")) orelse return error.InvalidCatalog;
    switch (mode) {
        0, 1, 2, 3, 5, 6, 7 => {},
        else => return error.InvalidCatalog,
    }
    const rev = try string(try required(input, "rulesetRev"));
    if (trim(rev).len == 0) return error.InvalidCatalog;
    const custom = input.object.get("customPresets") orelse Value{ .array = std.json.Array.init(arena) };
    var scan = Scan{
        .arena = arena,
        .directory = directory,
        .catalog = try Catalog.init(arena, try required(input, "presets"), custom),
    };
    if (doc.object.get("node_groups")) |gv| {
        if (gv == .array) {
            for (gv.array.items) |g| {
                if (g == .object) {
                    if (g.object.get("id")) |idv| {
                        if (idv == .string) try scan.groups.put(arena, idv.string, {});
                    }
                }
            }
        }
    }
    if (doc.object.get("main_target")) |mt| {
        if (mt == .object) {
            if (mt.object.get("kind")) |kv| {
                if (kv == .string and eq(kv.string, "group")) {
                    if (mt.object.get("group_id")) |gidv| {
                        if (gidv == .string) scan.main_group_id = gidv.string;
                    }
                }
            }
        }
    }
    // System probes, SOCKS and active Xray device cards depend on main even
    // when mainMode != 7.
    var has_xray_device = false;
    for (doc.object.get("devices").?.array.items) |card| {
        if (card.object.get("enabled").?.bool and profile.number(card.object.get("mode").?) == 7) {
            has_xray_device = true;
            break;
        }
    }
    var main_status: Text = "inactive";
    if (scan.main_group_id.len > 0) {
        if (scan.groups.contains(scan.main_group_id)) {
            main_status = "exact";
            try scan.tags.put(arena, try std.mem.concat(arena, u8, &.{ "bal_", scan.main_group_id }), {});
        } else {
            main_status = "missing";
            scan.ok = false;
        }
    } else if (mode == 7 or has_xray_device) {
        var main = Reference{ .cardId = "", .ruleId = "", .kind = "main", .active = true };
        scan.directory.resolve(&main, "", "");
        main_status = @tagName(main.status);
        if (main.status.valid()) try scan.tags.put(arena, main.outboundTag, {}) else scan.ok = false;
    }
    // Remaining Xray rules apply only when mainMode == 7 and default_acl_mode == "follow".
    // When unlisted hosts default to direct (0), remaining_xray stays dormant.
    const shared = doc.object.get("default_acl_mode").? == .string;
    for (doc.object.get("devices").?.array.items) |card| {
        const enabled = card.object.get("enabled").?.bool;
        const device_mode = profile.number(card.object.get("mode").?).?;
        try scan.tree(card.object.get("id").?.string, card, card.object.get("gate").?, enabled and device_mode == 7);
    }
    try scan.tree("remaining_xray", doc.object.get("remaining_xray").?, doc.object.get("default_gate").?, mode == 7 and shared);
    return .{
        .ok = scan.ok,
        .rulesetRev = rev,
        .mainStatus = main_status,
        .physicalTags = scan.tags.keys(),
        .references = scan.references.items,
        .presets = scan.presets.values(),
    };
}

pub fn resolve(arena: Allocator, input: Value) !Result {
    if (input != .object) return error.InvalidCatalog;
    const keys = [_]Text{ "profiles", "nodes", "sourceNodes", "mainId", "mainMode", "presets", "customPresets", "rulesetRev" };
    for (input.object.keys()) |key| {
        for (keys) |k| {
            if (eq(k, key)) break;
        } else return error.InvalidCatalog;
    }
    const checked = try profile.validateValue(arena, try required(input, "profiles"));
    const doc = checked.profiles orelse return .{ .validation = checked };
    return .{ .report = try scanDocument(arena, input, doc) };
}

test "lookups bind stable pairs, prove old IDs, and preserve ambiguous intent" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raw =
        \\{"nodes":[{"id":"3","type":4,"identity":"other"},{"id":"6","type":4,"identity":"pair"},
        \\{"id":"8","type":5,"identity":"pair"},{"id":"7","type":4,"identity":"moved"},
        \\{"id":"9","type":6,"identity":"naive"}],"mainId":"3","sourceNodes":[{"id":"3","identity":"moved"}]}
    ;
    const dir = try Directory.init(a, try std.json.parseFromSliceLeaky(Value, a, raw, .{}));
    const check = std.testing.expectEqualStrings;
    const Cases = struct { kind: Text, id: Text, identity: Text, expected: Status, tag: Text };
    for ([_]Cases{
        .{ .kind = "main", .id = "", .identity = "", .expected = .exact, .tag = "proxy3" },
        .{ .kind = "node", .id = "3", .identity = "gone", .expected = .missing, .tag = "" },
        .{ .kind = "node", .id = "3", .identity = "", .expected = .rebound, .tag = "proxy7" },
        .{ .kind = "node", .id = "7", .identity = "", .expected = .missing, .tag = "" },
        .{ .kind = "node", .id = "8", .identity = "pair", .expected = .exact, .tag = "proxy8" },
        .{ .kind = "node", .id = "3", .identity = "pair", .expected = .ambiguous, .tag = "" },
        .{ .kind = "node", .id = "", .identity = "naive", .expected = .unsupported, .tag = "" },
        .{ .kind = "block", .id = "", .identity = "", .expected = .exact, .tag = "reject" },
        .{ .kind = "direct", .id = "", .identity = "", .expected = .exact, .tag = "direct" },
        .{ .kind = "future", .id = "", .identity = "", .expected = .unknown, .tag = "" },
    }) |case| {
        var ref = Reference{ .kind = case.kind, .cardId = "tv", .ruleId = "demo", .active = true };
        dir.resolve(&ref, case.id, case.identity);
        try std.testing.expectEqual(case.expected, ref.status);
        try check(case.tag, ref.outboundTag);
        if (case.expected == .ambiguous) {
            try std.testing.expectEqual(2, ref.candidates.len);
            try check("6", ref.candidates[0]);
            try check("8", ref.candidates[1]);
        }
    }
}

test "reject duplicate IDs in both node catalogs and reject wrong types" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]Text{
        \\{"mainId":"1","nodes":[{"id":"1","type":4},{"id":"1","type":3}]}
        ,
        \\{"mainId":"1","nodes":[],"sourceNodes":[{"id":"1"},{"id":"1"}]}
        ,
        \\{"mainId":"1","nodes":[{"id":"1","type":"4"}]}
        ,
        \\{"mainId":"1","nodes":[{"id":"1","identity":"   ","type":4}]}
        ,
        \\{"mainId":"01","nodes":[]}
        ,
    }) |raw| {
        try std.testing.expectError(error.InvalidCatalog, Directory.init(a, try std.json.parseFromSliceLeaky(Value, a, raw, .{})));
    }
}

test "resolvePrimary allows standalone naive and ss tls-obfs when shunt is not required" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raw =
        \\{"nodes":[
        \\{"id":"1","type":6,"identity":"naive_id","shuntSupported":false},
        \\{"id":"2","type":0,"identity":"ss_tls","shuntSupported":false},
        \\{"id":"3","type":6,"identity":"naive_err","cfgErr":"bad"},
        \\{"id":"4","type":6,"identity":"naive_ret","retired":true}
        \\],"mainId":"1"}
    ;
    const dir = try Directory.init(a, try std.json.parseFromSliceLeaky(Value, a, raw, .{}));

    var r1 = Reference{ .kind = "node", .cardId = "__main__", .ruleId = "", .active = true };
    dir.resolvePrimary(&r1, "1", "naive_id", false);
    try std.testing.expectEqual(Status.exact, r1.status);
    try std.testing.expectEqualStrings("1", r1.nodeId);

    var r1_shunt = Reference{ .kind = "node", .cardId = "__main__", .ruleId = "", .active = true };
    dir.resolvePrimary(&r1_shunt, "1", "naive_id", true);
    try std.testing.expectEqual(Status.unsupported, r1_shunt.status);

    var r2 = Reference{ .kind = "node", .cardId = "__main__", .ruleId = "", .active = true };
    dir.resolvePrimary(&r2, "2", "ss_tls", false);
    try std.testing.expectEqual(Status.exact, r2.status);

    var r3 = Reference{ .kind = "node", .cardId = "__main__", .ruleId = "", .active = true };
    dir.resolvePrimary(&r3, "3", "naive_err", false);
    try std.testing.expectEqual(Status.unsupported, r3.status);

    var r4 = Reference{ .kind = "node", .cardId = "__main__", .ruleId = "", .active = true };
    dir.resolvePrimary(&r4, "4", "naive_ret", false);
    try std.testing.expectEqual(Status.unsupported, r4.status);
}
