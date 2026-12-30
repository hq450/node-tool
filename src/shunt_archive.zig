//! Profile archive under the caller-owned configs/fancyss/shunt-ledger directory.
//! The B24 head is authoritative for attached snapshots.
const std = @import("std");
const j = @import("shunt_journal.zig");
const ctx = @import("shunt_plan_context.zig");
const profile = @import("shunt_profile.zig");
const migration = @import("shunt_migration.zig");
const Store = j.Store;
const Text = ctx.Text;
const Value = ctx.Value;
const eq = ctx.eq;
const required = ctx.required;
const digest = migration.canonicalDigest;
const Allocator = std.mem.Allocator;
const Writer = std.Io.Writer;
const index = "archive.json";

const Archive = struct {
    version: u8 = 1,
    profiles: Value,
    appliedProfiles: ?Value = null,
    customPresets: Value,
    appliedCustomPresets: ?Value = null,
    slots: Value,
    origin: Text,
    sourceKey: Text,
    acceptedKey: Text,
    baseline: ?Text = null,
    savedKey: ?Text = null,
    appliedKey: ?Text = null,
    sealed: bool = false,
};

fn json(a: Allocator, v: anytype) !Text {
    return std.json.Stringify.valueAlloc(a, v, .{});
}
fn parsed(a: Allocator, raw: Text) !Value {
    return switch (try profile.readDocument(a, raw)) {
        .value => |v| v,
        else => error.CorruptArchive,
    };
}
fn value(a: Allocator, v: anytype) !Value {
    return parsed(a, try json(a, v));
}
fn revision(doc: Value) !i64 {
    return profile.number(try required(doc, "rev")) orelse error.InvalidRevision;
}
fn valid(a: Allocator, doc: Value) !void {
    const res = try profile.validateValue(a, doc);
    switch (res.status) {
        .future_schema => return error.FutureSchema,
        .ok => {},
        else => return error.CorruptArchive,
    }
}
fn same(a: Allocator, x: Value, y: Value) !bool {
    return eq(try digest(a, x), try digest(a, y));
}
fn pair(a: Allocator, r: Archive) !void {
    if (r.version != 1) return error.FutureSchema;
    try valid(a, r.profiles);
    if (r.appliedProfiles) |live| {
        try valid(a, live);
        const x = try revision(r.profiles);
        const y = try revision(live);
        if (x < y or (x == y and (!try same(a, live, r.profiles) or !try same(a, r.customPresets, r.appliedCustomPresets orelse .null)))) return error.RevisionConflict;
    }
    try validateSlots(r.slots);
}
fn validateSlots(slots: Value) !void {
    const ports = try required(slots, "slots");
    const retired = try required(slots, "retired");
    if (slots.object.count() != 3 or profile.number(try required(slots, "version")) != 1 or ports != .object or retired != .array) return error.InvalidSlots;
    var used = std.StaticBitSet(59).initEmpty();
    for (ports.object.keys()) |id| {
        if (id.len == 0 or id.len > 64) return error.InvalidSlots;
        for (id) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_') return error.InvalidSlots;
    }
    for ([_][]const Value{ ports.object.values(), retired.array.items }) |group| {
        for (group) |v| {
            const port = profile.number(v) orelse return error.InvalidSlots;
            if (port < 3341 or port > 3399 or used.isSet(@intCast(port - 3341))) return error.InvalidSlots;
            used.set(@intCast(port - 3341));
        }
    }
}
fn slotsFor(a: Allocator, rows: ?Value, old: ?Value) !Value {
    var ports: Value = .{ .object = std.json.ObjectMap.init(a) };
    if (rows) |items| {
        if (items != .array) return error.InvalidSlots;
        for (items.array.items) |row| {
            const id = try ctx.read(row, "deviceId", try ctx.read(row, "id", ""));
            const port = row.object.get("port") orelse row.object.get("port_slot") orelse continue;
            if (port != .null) try ports.object.put(id, port);
        }
    }
    const result = try value(a, .{ .version = 1, .slots = ports, .retired = if (old) |v| try required(v, "retired") else Value{ .array = std.json.Array.init(a) } });
    try validateSlots(result);
    return migration.sortedCopy(a, result);
}
fn matches(x: ?Text, y: ?Text) bool {
    if (x == null or y == null) return x == null and y == null;
    return eq(x.?, y.?);
}
fn save(s: Store, r: Archive) !void {
    try pair(s.a, r);
    try s.write(index, r);
}
fn backup(s: Store, prefix: Text, data: Value) !Text {
    const key = (try digest(s.a, data))[7..];
    const name = try s.path(prefix, key);
    if (try s.read(Value, name)) |old| {
        if (!try same(s.a, old, data)) return error.CorruptArchive;
    } else try s.write(name, data);
    _ = try readBackup(s, prefix, key);
    return key;
}
fn readBackup(s: Store, prefix: Text, key: Text) !Value {
    const data = (try s.read(Value, try s.path(prefix, key))) orelse return error.MissingBackup;
    if (!eq((try digest(s.a, data))[7..], key)) return error.CorruptArchive;
    return data;
}
fn load(s: Store) !?Archive {
    const r = (try s.read(Archive, index)) orelse return null;
    try pair(s.a, r);
    _ = try readBackup(s, "source", r.sourceKey);
    if (!eq(r.acceptedKey, r.sourceKey)) _ = try readBackup(s, "source", r.acceptedKey);
    return r;
}
fn project(s: Store, r: *Archive, h: j.Head) !void {
    const saved = try s.validate(h.saved);
    const applied = if (eq(h.applied.key, h.saved.key)) saved else try s.validate(h.applied);
    if (matches(r.savedKey, h.saved.key) and matches(r.appliedKey, h.applied.key)) return;
    const sdoc = try required(saved, "snapshot");
    const adoc = try required(applied, "snapshot");
    r.profiles = try required(sdoc, "profiles");
    r.appliedProfiles = try required(adoc, "profiles");
    r.customPresets = sdoc.object.get("customPresets") orelse .{ .array = std.json.Array.init(s.a) };
    r.appliedCustomPresets = adoc.object.get("customPresets") orelse .{ .array = std.json.Array.init(s.a) };
    r.slots = try slotsFor(s.a, try required(applied, "slots"), r.slots);
    r.savedKey = h.saved.key;
    r.appliedKey = h.applied.key;
    try save(s, r.*);
}
pub fn reflect(s: Store, h: j.Head) !void {
    var r = (try load(s)) orelse return error.Uninitialized;
    try project(s, &r, h);
}
pub fn guard(s: Store, state: ?j.Head, op: Text, in: Value) !void {
    var r = (try load(s)) orelse return error.Uninitialized;
    if (state) |h| try project(s, &r, h);
    if (eq(op, "init")) {
        if (r.savedKey != null) return error.RevisionConflict;
        const snap = try required(in, "snapshot");
        const supplied = try required(snap, "profiles");
        if (!try same(s.a, supplied, r.appliedProfiles orelse r.profiles)) return error.RevisionConflict;
        if ((eq(r.origin, "native") or r.customPresets.array.items.len != 0) and !try same(s.a, try required(snap, "customPresets"), r.appliedCustomPresets orelse r.customPresets)) return error.RevisionConflict;
    }
}

// Imported archives may already contain a newer unconfirmed draft.
// Bind it to the runtime's real context without promoting it.
pub fn attach(s: Store, first: j.Ref) !j.Ref {
    const r = (try s.read(Archive, index)) orelse return error.Uninitialized;
    if (try revision(r.profiles) == first.rev) return first;
    const gen = try s.validate(first);
    var draft = try required(gen, "snapshot");
    try draft.object.put("profiles", r.profiles);
    try draft.object.put("customPresets", r.customPresets);
    return s.generation(try value(s.a, .{ .snapshot = draft, .options = try required(gen, "options") }));
}
fn emptyProfile(a: Allocator) !Value {
    return parsed(a,
        \\{"version":2,"rev":1,"updated_at":0,"devices":[],"default_acl_mode":"follow",
        \\"default_gate":{"ports":"common","custom_ports":"","ingress_mode":"chnroute","udp":false,"quic_block":true},
        \\"remaining_xray":{"rules":[],"outbound_order":[],"default_target":{"kind":"main"},"global_ack":false,"global_ack_digest":""}}
    );
}
fn dbDigest(a: Allocator, source: Value) !?Text {
    if (source != .object) return error.InvalidSource;
    const db = source.object.get("dbus") orelse return null;
    if (db != .object) return error.InvalidSource;
    return try digest(a, db);
}
fn initial(s: Store, source: Value) !Archive {
    const a = s.a;
    if (source != .object) return error.InvalidSource;
    const original = try value(a, .{ .source = source });
    const ref = try backup(s, "source", original);
    const kind = try ctx.read(source, "source", "");
    var r = Archive{ .profiles = .null, .origin = kind, .slots = .null, .customPresets = .{ .array = std.json.Array.init(a) }, .baseline = try dbDigest(a, source), .sourceKey = ref, .acceptedKey = ref };
    if (eq(kind, "new")) {
        if (source.object.count() != 1) return error.InvalidSource;
        r.profiles = try emptyProfile(a);
    } else if (eq(kind, "dbus")) {
        const imported = try migration.forArchive(a, source);
        r.profiles = imported.saved;
        r.customPresets = imported.custom;
    } else return error.InvalidSource;
    r.slots = try slotsFor(a, null, null);
    try pair(a, r);
    return r;
}
fn advance(s: Store, r: *Archive, h: ?j.Head, doc: Value, discard: bool, catalog_overlay: ?Value) !void {
    const base = try revision(r.profiles);
    if (base >= 9007199254740991) return error.InvalidRevision;
    try valid(s.a, doc);
    if (try revision(doc) != base + 1) return error.RevisionConflict;
    if (h) |head| {
        // Profile-only edits inherit the pending context, including cron and
        // DNS options. Only discard explicitly reverts to the live context.
        const prev = try s.validate(if (discard) head.applied else head.saved);
        var snap = try required(prev, "snapshot");
        if (!discard) if (catalog_overlay) |cat| {
            if (cat != .object) return error.InvalidCatalog;
            for (cat.object.keys(), cat.object.values()) |key, v| {
                if (!ctx.includes(&.{ "nodes", "presets", "rulesetRev", "catalogRev", "mainId", "mainMode", "proxyIpv6", "capabilities", "xrayLists" }, key)) return error.InvalidCatalog;
                if (eq(key, "nodes")) {
                    const clean = try @import("shunt_catalog.zig").businessNodes(s.a, v);
                    try snap.object.put(key, clean);
                    if (!cat.object.contains("catalogRev")) _ = snap.object.orderedRemove("catalogRev");
                } else try snap.object.put(key, v);
            }
        };
        try snap.object.put("profiles", doc);
        if (!discard) try snap.object.put("customPresets", r.customPresets);
        const ref = try s.generation(try value(s.a, .{ .snapshot = snap, .options = try required(prev, "options") }));
        var next = head;
        next.saved = ref;
        if (discard) next.applied = ref;
        try s.write("state.json", next);
        try project(s, r, next);
        try j.gc(s, next);
    } else {
        r.profiles = doc;
        if (discard) {
            r.appliedProfiles = doc;
            r.customPresets = r.appliedCustomPresets.?;
        }
        try save(s, r.*);
    }
}
fn respond(w: *Writer, r: Archive, status: Text, show: bool) !void {
    const saved = try revision(r.profiles);
    const live = if (r.appliedProfiles) |v| try revision(v) else null;
    return j.reply(w, .{ .ok = true, .status = status, .savedRev = saved, .appliedRev = live, .origin = r.origin, .runtimeState = @as(Text, if (live == null) "unapplied" else if (saved == live) "stored" else "draft_pending"), .legacySourceDigest = r.baseline, .sourceKey = r.sourceKey, .migration = Value.null, .profiles = if (show) r.profiles else null, .appliedProfiles = if (show) r.appliedProfiles else null, .customPresets = if (show) r.customPresets else null, .appliedCustomPresets = if (show) r.appliedCustomPresets else null, .slots = if (show) r.slots else null });
}
fn checkBase(in: Value, r: Archive) !void {
    const n = profile.number(try required(in, "baseRev")) orelse return error.RevisionConflict;
    if (n != try revision(r.profiles)) return error.RevisionConflict;
}
fn portableContext(s: Store, ref: j.Ref) !Value {
    const gen = try s.validate(ref);
    const snap = try required(gen, "snapshot");
    const main = try ctx.read(snap, "mainId", "");
    var identity: Text = "";
    for ((try required(snap, "nodes")).array.items) |n| {
        if (eq(try ctx.read(n, "id", ""), main)) identity = try ctx.read(n, "identity", "");
    }
    if (identity.len == 0) return error.InvalidCandidate;
    const rp_val: ?Value = if (snap.object.get("capabilities")) |c|
        if (c == .object) c.object.get("routerProxy") else null
    else
        null;
    const dh_val: ?Value = if (snap.object.get("capabilities")) |c|
        if (c == .object) c.object.get("dnsHijack") else null
    else
        null;
    const so_val: ?Value = if (snap.object.get("capabilities")) |c|
        if (c == .object) c.object.get("sniffOverride") else null
    else
        null;
    const se_val: ?Value = if (snap.object.get("capabilities")) |c|
        if (c == .object) c.object.get("sniffExclude") else null
    else
        null;
    return value(s.a, .{
        .mainId = main,
        .identity = identity,
        .mainMode = try required(snap, "mainMode"),
        .proxyIpv6 = try required(snap, "proxyIpv6"),
        .routerProxy = rp_val,
        .dnsHijack = dh_val,
        .sniffOverride = so_val,
        .sniffExclude = se_val,
        .xrayLists = snap.object.get("xrayLists"),
        .options = try required(gen, "options"),
    });
}
fn restoreGeneration(s: Store, host: Value, context: Value, doc: Value, custom: Value, local: ?Value) !j.Ref {
    if (context != .object or host != .object or custom != .array) return error.InvalidCandidate;
    var snap = try value(s.a, host);
    const id = try ctx.read(context, "mainId", "");
    const identity = try ctx.read(context, "identity", "");
    if (id.len == 0 or identity.len == 0) return error.InvalidCandidate;
    const nodes = try required(host, "nodes");
    if (nodes != .array) return error.InvalidCandidate;
    var found = false;
    for (nodes.array.items) |n| {
        if (n != .object) return error.InvalidCandidate;
        if (eq(try ctx.read(n, "id", ""), id) and eq(try ctx.read(n, "identity", ""), identity)) found = true;
    }
    if (!found) return error.InvalidCandidate;
    for ([_]Text{ "mainMode", "mainId", "proxyIpv6" }) |key| try snap.object.put(key, try required(context, key));
    if (context.object.get("routerProxy")) |v| if (v != .null) {
        if (v != .bool) return error.InvalidCandidate;
        if (snap.object.getPtr("capabilities")) |caps_ptr| {
            if (caps_ptr.* == .object) try caps_ptr.object.put("routerProxy", v);
        }
    };
    if (context.object.get("dnsHijack")) |v| if (v != .null) {
        const mode = profile.number(v) orelse return error.InvalidCandidate;
        if (mode > 2) return error.InvalidCandidate;
        if (snap.object.getPtr("capabilities")) |caps_ptr| {
            if (caps_ptr.* == .object) try caps_ptr.object.put("dnsHijack", .{ .integer = @intCast(mode) });
        }
    };
    if (context.object.get("sniffOverride")) |v| if (v != .null) {
        if (v != .bool) return error.InvalidCandidate;
        if (snap.object.getPtr("capabilities")) |caps_ptr| {
            if (caps_ptr.* == .object) try caps_ptr.object.put("sniffOverride", v);
        }
    };
    if (context.object.get("sniffExclude")) |v| if (v != .null) {
        if (v != .array or v.array.items.len > 1024) return error.InvalidCandidate;
        for (v.array.items) |item| {
            if (item != .string or !profile.singleLine(item.string) or item.string.len == 0 or item.string.len > 512) return error.InvalidCandidate;
        }
        if (snap.object.getPtr("capabilities")) |caps_ptr| {
            if (caps_ptr.* == .object) try caps_ptr.object.put("sniffExclude", v);
        }
    };
    if (context.object.get("xrayLists")) |v| if (v != .null) {
        try snap.object.put("xrayLists", v);
    };
    if (local) |slots| try snap.object.put("slots", try required(slots, "slots"));
    const doc_copy = try value(s.a, doc);
    try snap.object.put("profiles", doc_copy);
    try snap.object.put("customPresets", custom);
    try @import("shunt_confirmation.zig").carryGlobalAcks(s.a, null, &snap);
    const options = try required(context, "options");
    if (options != .object) return error.InvalidOptions;
    for (options.object.keys(), options.object.values()) |k, v| {
        if (eq(k, "dns") or eq(k, "cron")) {
            _ = try ctx.count(v);
        } else if (eq(k, "hot")) {
            if (v != .bool) return error.InvalidOptions;
        } else if (eq(k, "operation")) {
            if (v != .string or !ctx.includes(&.{ "apply", "restart", "cold", "start", "cold_restart", "force" }, v.string)) return error.InvalidOptions;
        } else return error.InvalidOptions;
    }
    return s.generation(try value(s.a, .{ .snapshot = snap, .options = options }));
}
fn restoreArchive(s: Store, in: Value, w: *Writer) !void {
    const a = s.a;
    const data = try required(in, "backup");
    if (data != .object or profile.number(try required(data, "version")) != 1) return error.FutureSchema;
    const source = try required(in, "source");
    const host = try required(in, "host");
    const applied = try required(data, "appliedProfiles");
    const custom = try required(data, "appliedCustomPresets");
    const ref = try backup(s, "source", try value(a, .{ .source = source }));
    var r = Archive{
        .profiles = try required(data, "profiles"),
        .customPresets = try required(data, "customPresets"),
        .appliedProfiles = if (applied == .null) null else applied,
        .appliedCustomPresets = if (custom == .null) null else custom,
        .slots = try slotsFor(a, null, null),
        .origin = "private",
        .sourceKey = ref,
        .acceptedKey = ref,
        .baseline = try dbDigest(a, source),
        .sealed = true,
    };
    if ((applied == .null) != (custom == .null) or r.customPresets != .array or (custom != .null and custom != .array)) return error.InvalidCandidate;
    const presets = @import("shunt_presets.zig");
    for ([_]Value{ r.customPresets, custom }) |list| {
        if (list == .null) continue;
        const keys = try presets.Catalog.init(a, try required(host, "presets"), list);
        for (list.array.items) |entry| if (!eq(keys.resolve(try ctx.read(entry, "id", "")).status, "exact")) return error.InvalidCustomPresets;
    }
    try pair(a, r);
    const live = try required(data, "running");
    const saved = try required(data, "saved");
    if ((live == .null) != (saved == .null)) return error.IncompleteArchive;
    if (live != .null) {
        if (applied == .null) return error.IncompleteArchive;
        const running = try restoreGeneration(s, host, live, applied, custom, null);
        const gen = try s.validate(running);
        r.appliedProfiles = try required(try required(gen, "snapshot"), "profiles");
        r.slots = try slotsFor(a, try required(gen, "slots"), null);
        const draft = if (try revision(r.profiles) == running.rev) blk: {
            if (!try same(a, live, saved)) return error.RevisionConflict;
            r.profiles = r.appliedProfiles.?;
            break :blk running;
        } else blk: {
            const dref = try restoreGeneration(s, host, saved, r.profiles, r.customPresets, r.slots);
            const dgen = try s.validate(dref);
            r.profiles = try required(try required(dgen, "snapshot"), "profiles");
            break :blk dref;
        };
        r.savedKey = draft.key;
        r.appliedKey = running.key;
        try s.write("state.json", j.Head{ .applied = running, .saved = draft });
    } else {
        // A migration candidate that was never attached must stay unattached.
        if (applied != .null) r.slots = try slotsFor(a, try required(applied, "devices"), null);
    }
    try save(s, r);
    return respond(w, r, "restored", false);
}

// One-way conversion under the installer lock. Rebind saved and applied
// independently, keeping the existing node snapshots and service intent.
fn rematerialize(s: Store, prior: j.Ref, doc: Value, entries: Value) !j.Ref {
    const prev = try s.validate(prior);
    var snap = try required(prev, "snapshot");
    try snap.object.put("profiles", doc);
    try snap.object.put("customPresets", entries);
    return s.generation(try value(s.a, .{ .snapshot = snap, .options = try required(prev, "options") }));
}

fn updateManualGroupSelection(a: Allocator, doc: Value, gid: Text, sel: Value) !?Value {
    var cloned = try value(a, doc);
    const groups = cloned.object.getPtr("node_groups") orelse return null;
    if (groups.* != .array) return null;
    for (groups.array.items) |*g| {
        if (g.* != .object) continue;
        if (!eq(try ctx.read(g.*, "id", ""), gid)) continue;
        if (!eq(try ctx.read(g.*, "strategy", ""), "manual")) return null;
        try g.object.put("selected_member", sel);
        return cloned;
    }
    return null;
}

fn manualSelect(s: Store, in: Value, original: Archive, head: ?j.Head, w: *Writer) !void {
    const a = s.a;
    const prior = head orelse return error.Uninitialized;
    const gid = try ctx.read(in, "groupId", "");
    const nid = try ctx.read(in, "nodeId", "");
    if (gid.len == 0 or !profile.positiveId(nid)) return error.InvalidCandidate;

    const applied_gen = try s.validate(prior.applied);
    const applied_snap = try required(applied_gen, "snapshot");
    const nodes_val = try required(applied_snap, "nodes");
    if (nodes_val != .array) return error.InvalidCandidate;
    var ident: Text = "";
    var label: Text = "";
    var found_node = false;
    for (nodes_val.array.items) |n| {
        if (n != .object) continue;
        if (eq(try ctx.read(n, "id", ""), nid)) {
            ident = try ctx.read(n, "identity", "");
            label = try profile.sanitizeSingleLine(a, try ctx.read(n, "name", ""));
            found_node = true;
            break;
        }
    }
    if (!found_node) return error.InvalidCandidate;
    const sel = try value(a, .{ .node_id = nid, .identity = ident, .label_snapshot = label });

    const orig_applied = original.appliedProfiles orelse return error.NoAppliedProfile;
    const new_applied = (try updateManualGroupSelection(a, orig_applied, gid, sel)) orelse return error.InvalidCandidate;

    // Validate via full plan compilation that nid is an eligible resolved member
    // of this active balancer-backed manual group (works for manual & dynamic regex groups).
    var check_snap = try value(a, applied_snap);
    try check_snap.object.put("profiles", new_applied);
    const compiled = switch (try @import("shunt_plan.zig").build(a, check_snap)) {
        .failure => return error.InvalidCandidate,
        .compiled => |c| c,
    };
    if (!compiled.plan.ok or !compiled.plan.routingCompiled) return error.InvalidCandidate;
    var member_ok = false;
    for (compiled.plan.nodeGroups) |g| {
        if (eq(g.id, gid)) {
            if (g.active and g.usesBalancer and eq(g.strategy, "manual") and eq(g.selectedNodeId, nid)) {
                member_ok = true;
            }
            break;
        }
    }
    if (!member_ok) return error.InvalidCandidate;

    var r = original;
    var next = prior;
    next.applied = try rematerialize(s, prior.applied, new_applied, r.appliedCustomPresets.?);
    r.appliedProfiles = new_applied;
    if (eq(prior.applied.key, prior.saved.key)) {
        next.saved = next.applied;
        r.profiles = new_applied;
    } else if (try updateManualGroupSelection(a, original.profiles, gid, sel)) |new_saved| {
        next.saved = try rematerialize(s, prior.saved, new_saved, r.customPresets);
        r.profiles = new_saved;
    }
    r.appliedKey = next.applied.key;
    r.savedKey = next.saved.key;
    try s.write("state.json", next);
    try save(s, r);
    try j.gc(s, next);
    return j.reply(w, .{
        .ok = true,
        .status = "updated",
        .groupId = gid,
        .nodeId = nid,
        .selectedMember = sel,
        .savedRev = try revision(r.profiles),
        .appliedRev = try revision(r.appliedProfiles.?),
    });
}

fn normalize(s: Store, in: Value, original: Archive, head: ?j.Head, w: *Writer) !void {
    var r = original;
    try checkBase(in, r);
    const a = s.a;
    r.profiles = try required(in, "profiles");
    r.appliedProfiles = try required(in, "appliedProfiles");
    r.customPresets = try required(in, "customPresets");
    r.appliedCustomPresets = try required(in, "appliedCustomPresets");
    if (try revision(r.profiles) != try revision(original.profiles) or try revision(r.appliedProfiles.?) != try revision(original.appliedProfiles orelse original.profiles)) return error.RevisionConflict;
    try pair(a, r);
    for ([_]Value{ r.customPresets, r.appliedCustomPresets.? }) |list| {
        const catalog = try @import("shunt_presets.zig").Catalog.init(a, try parsed(a, "[]"), list);
        for (list.array.items) |item| if (!eq(catalog.resolve(try ctx.read(item, "id", "")).status, "exact")) return error.InvalidCustomPresets;
    }
    const ref = try backup(s, "source", try value(a, .{ .source = .{ .source = "new" } }));
    r.origin = "native";
    r.sourceKey = ref;
    r.acceptedKey = ref;
    r.baseline = null;
    r.sealed = true;
    if (head) |prior| {
        var next = prior;
        next.applied = try rematerialize(s, prior.applied, r.appliedProfiles.?, r.appliedCustomPresets.?);
        next.saved = if (eq(prior.applied.key, prior.saved.key)) next.applied else try rematerialize(s, prior.saved, r.profiles, r.customPresets);
        next.previous = null;
        r.appliedKey = next.applied.key;
        r.savedKey = next.saved.key;
        try s.write("state.json", next);
        try save(s, r);
        try j.gc(s, next);
    } else try save(s, r);
    // Old installation backups can contain the complete legacy plaintext.
    var it = s.dir.iterate();
    while (try it.next()) |entry| {
        if (entry.kind != .file) continue;
        for ([_]Text{ "source", "incoming" }) |prefix| {
            if (entry.name.len != prefix.len + 70 or !std.mem.startsWith(u8, entry.name, prefix) or entry.name[prefix.len] != '-' or !std.mem.endsWith(u8, entry.name, ".json")) continue;
            const key = entry.name[prefix.len + 1 ..][0..64];
            if (eq(key, ref)) continue;
            for (key) |ch| {
                if (!std.ascii.isHex(ch)) break;
            } else try s.dir.deleteFile(entry.name);
        }
    }
    return respond(w, r, "normalized", false);
}

fn execute(s: Store, in: Value, op: Text, w: *Writer) !void {
    const a = s.a;
    const head = try s.read(j.Head, "state.json");
    if ((try s.bytesFor("txn.json")) != null) return error.RecoveryRequired;
    const existing = try load(s);
    if (existing == null) {
        if (head != null) return error.IncompleteArchive;
        if (eq(op, "restore")) return restoreArchive(s, in, w);
        if (!eq(op, "install")) return j.reply(w, .{ .ok = false, .status = "missing" });
        const source = try required(in, "source");
        const r = try initial(s, source);
        try save(s, r);
        return respond(w, r, if (eq(r.origin, "new")) "initialized" else "migrated", false);
    }
    var r = existing.?;
    if (head) |h| try project(s, &r, h) else if (r.appliedKey != null) return error.IncompleteArchive;
    if (eq(op, "export")) {
        return j.reply(w, .{ .version = @as(u8, 1), .profiles = r.profiles, .appliedProfiles = r.appliedProfiles, .customPresets = r.customPresets, .appliedCustomPresets = r.appliedCustomPresets, .migration = Value.null, .saved = if (head) |h| try portableContext(s, h.saved) else null, .running = if (head) |h| try portableContext(s, h.applied) else null });
    }
    if (eq(op, "info") or eq(op, "load")) return respond(w, r, "ready", eq(op, "load"));
    if (eq(op, "boot")) {
        if (!try ctx.flag(in, "enabled", false)) return j.reply(w, .{ .ok = true, .status = "disabled" });
        const running = r.appliedProfiles orelse return j.reply(w, .{ .ok = true, .status = "unapplied" });
        return j.reply(w, .{ .ok = true, .status = "ready", .profiles = running, .appliedRev = try revision(running), .slots = r.slots, .customPresets = r.appliedCustomPresets, .appliedKey = r.appliedKey });
    }
    if (eq(op, "save") or eq(op, "discard")) {
        try checkBase(in, r);
        if (eq(op, "discard")) {
            var prev = r.appliedProfiles orelse return error.NoAppliedProfile;
            if (try revision(prev) == try revision(r.profiles)) return respond(w, r, "noop", false);
            const next = try revision(r.profiles) + 1;
            try prev.object.put("rev", .{ .integer = next });
            try advance(s, &r, head, prev, true, null);
        } else {
            if (in.object.get("customPresets")) |items| {
                const empty = try parsed(a, "[]");
                const catalog = try @import("shunt_presets.zig").Catalog.init(a, empty, items);
                for (items.array.items) |item| if (!eq(catalog.resolve(try ctx.read(item, "id", "")).status, "exact")) return error.InvalidCustomPresets;
                r.customPresets = items;
            }
            const cat = if (in.object.get("catalog")) |c| if (c == .null) null else c else null;
            try advance(s, &r, head, try required(in, "profiles"), false, cat);
        }
        return respond(w, r, if (eq(op, "save")) "saved" else "discarded", false);
    }
    if (eq(op, "normalize")) return normalize(s, in, r, head, w);
    if (eq(op, "manual-select")) return manualSelect(s, in, r, head, w);
    if (eq(op, "install")) return respond(w, r, "existing", false);
    return error.InvalidOperation;
}
pub fn run(s: Store, in: Value, op: Text, w: *Writer) !void {
    execute(s, in, op, w) catch |err| {
        const status: Text = switch (err) {
            error.FutureSchema => "future_schema",
            error.CorruptArchive, error.CorruptRecord, error.IncompleteArchive, error.MissingBackup, error.InvalidSlots, error.SyntaxError, error.DuplicateField, error.UnexpectedEndOfInput, error.BadRecord => "corrupted",
            error.RevisionConflict => "conflict",
            error.RecoveryRequired => "recovery_required",
            error.InvalidMode, error.MissingCapability, error.ConflictingCapability, error.UnknownNodeType, error.InvalidCandidate, error.InvalidLegacyRules, error.InvalidCustomPresets, error.InvalidSnapshot => "review",
            error.AccessDenied, error.SymLinkLoop => "unsafe",
            else => "error",
        };
        return j.reply(w, .{ .ok = false, .status = status, .code = @errorName(err), .readOnly = true });
    };
}
