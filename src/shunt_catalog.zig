//! B29. Rebase both stored snapshots independently against an immutable
//! catalog. The runtime receives ONLY the projected applied snapshot.
const std = @import("std");
const app = @import("main.zig");
const ctx = @import("shunt_plan_context.zig");
const profile = @import("shunt_profile.zig");
const refs = @import("shunt_resolver.zig");
const migration = @import("shunt_migration.zig");
const planner = @import("shunt_plan.zig");
const journal = @import("shunt_journal.zig");
const archive = @import("shunt_archive.zig");
const Value = ctx.Value;
const Text = ctx.Text;
const eq = ctx.eq;
const get = ctx.get;
const read = ctx.read;
const required = ctx.required;
const Store = journal.Store;
const Allocator = std.mem.Allocator;
const reply = journal.reply;
const digest = migration.canonicalDigest;
const pending = "catalog.pending";
const Job = struct { prior: journal.Head, next: journal.Head, ticket: Text };
const Hit = struct {
    side: Text,
    cardId: Text,
    ruleId: Text,
    active: bool,
    field: Text,
    status: Text,
};
const Audit = struct {
    a: Allocator,
    hits: std.ArrayList(Hit) = .empty,
    blocked: bool = false,
    moved: usize = 0,
    unresolved: usize = 0,
    fn note(self: *Audit, side: Text, ref: refs.Reference, field: Text, status: Text) !void {
        if (self.hits.items.len >= 8192) return error.TooLarge;
        try self.hits.append(self.a, .{ .side = side, .cardId = ref.cardId, .ruleId = ref.ruleId, .active = ref.active, .field = field, .status = status });
        if (eq(status, "rebound")) self.moved += 1 else if (!eq(status, "exact")) {
            self.unresolved += 1;
            if (ref.active) self.blocked = true;
        }
    }
};
fn pack(a: Allocator, object: anytype) !Value {
    return std.json.parseFromSliceLeaky(Value, a, try std.json.Stringify.valueAlloc(a, object, .{}), .{});
}
fn unchanged(a: Allocator, x: Value, y: Value) !bool {
    return eq(try digest(a, x), try digest(a, y));
}
fn find(nodes: Value, id: Text) ?Value {
    for (nodes.array.items) |n| if (eq(get(n, "id"), id)) return n;
    return null;
}
fn businessNodes(a: Allocator, rows: Value) !Value {
    if (rows != .array) return error.InvalidCatalog;
    var list = try std.json.Array.initCapacity(a, rows.array.items.len);
    for (rows.array.items) |row| {
        var business = try migration.nodeConfiguration(a, row);
        _ = business.object.orderedRemove("_rev");
        try list.append(business);
    }
    return .{ .array = list };
}
fn evidence(snap: Value, id: Text) !Text {
    if (snap.object.get("sourceNodes")) |rows| if (find(rows, id)) |r| return read(r, "identity", "");
    if (find(try required(snap, "nodes"), id)) |r| return read(r, "identity", "");
    return "";
}
fn tree(doc: *Value, card: Text) !*Value {
    if (eq(card, "remaining_xray")) return doc.object.getPtr("remaining_xray").?;
    for (doc.object.getPtr("devices").?.array.items) |*row| if (eq(get(row.*, "id"), card)) return row;
    return error.InvalidReference;
}
fn target(t: *Value, id: Text) !*Value {
    if (eq(id, "__default__")) return t.object.getPtr("default_target").?;
    for (t.object.getPtr("rules").?.array.items) |*row| if (eq(get(row.*, "id"), id)) return row.object.getPtr("target").?;
    return error.InvalidReference;
}
fn matches(id: Text, identity: Text, query: Value) !bool {
    if (query == .null) return true;
    if (!eq(try read(query, "kind", ""), "node")) return false;
    const wanted = try read(query, "identity", "");
    if (identity.len != 0 and wanted.len != 0) return eq(wanted, identity);
    return id.len != 0 and eq(id, try read(query, "id", ""));
}
fn fixOrder(a: Allocator, t: *Value, old: Value, dir: refs.Directory) !void {
    var order = std.json.Array.init(a);
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    for (t.object.get("outbound_order").?.array.items) |v| {
        var key = v.string;
        if (std.mem.startsWith(u8, key, "node:")) {
            const pair = key[5..];
            const k = std.mem.indexOfScalar(u8, pair, '@') orelse pair.len;
            const id = pair[0..k];
            const identity = if (k < pair.len) pair[k + 1 ..] else try evidence(old, id);
            var r = refs.Reference{ .cardId = "", .ruleId = "", .kind = "node", .active = false };
            dir.resolve(&r, id, identity);
            if (identity.len != 0) key = try std.fmt.allocPrint(a, "node:{s}@{s}", .{ if (r.status.valid()) r.nodeId else id, identity });
        }
        if (!(try seen.getOrPut(a, key)).found_existing) try order.append(.{ .string = key });
    }
    try t.object.put("outbound_order", .{ .array = order });
}
const Projection = struct { input: Value, changed: bool };
// A subscription transport edit can rotate the secondary identity.
// Never authorize an ID/name-only match. Compare the original two records
// including credentials and account scope after removing only SNI and
// derived bookkeeping. No endpoint or credential is emitted.
pub fn sniOnly(a: Allocator, old: Value, new: Value) !bool {
    if (old != .object or new != .object) return false;
    const src = try read(old, "_source", "");
    const ep = app.effectiveEndpointValue(a, old);
    if (!eq(src, "subscribe") or (try read(old, "_profile_id", "")).len == 0 or
        ep.server.len == 0 or ep.port.len == 0) return false;
    var before = try migration.nodeConfiguration(a, old);
    var after = try migration.nodeConfiguration(a, new);
    var changed = false;
    for ([_]Text{ "xray_network_security_sni", "xray_sni", "trojan_sni", "anytls_sni", "hy2_sni" }) |field| {
        if (!eq(try read(old, field, ""), try read(new, field, ""))) changed = true;
        _ = before.object.orderedRemove(field);
        _ = after.object.orderedRemove(field);
    }
    if (!changed) return false;
    for ([_]Text{ "identity", "_identity", "_identity_secondary", "_rev", "configDigest" }) |field| {
        _ = before.object.orderedRemove(field);
        _ = after.object.orderedRemove(field);
    }
    return unchanged(a, before, after);
}
fn rotateTarget(t: *Value, id: Text, was: Text, now: Text) !void {
    if (eq(get(t.*, "kind"), "node") and eq(try read(t.*, "node_id", ""), id) and eq(try read(t.*, "identity", ""), was))
        try t.object.put("identity", .{ .string = now });
}
fn rotateTree(a: Allocator, t: *Value, id: Text, was: Text, now: Text) !void {
    for (t.object.getPtr("rules").?.array.items) |*rule| try rotateTarget(rule.object.getPtr("target").?, id, was, now);
    try rotateTarget(t.object.getPtr("default_target").?, id, was, now);
    const previous = try std.fmt.allocPrint(a, "node:{s}@{s}", .{ id, was });
    for (t.object.getPtr("outbound_order").?.array.items) |*v| if (eq(v.string, previous)) {
        v.* = .{ .string = try std.fmt.allocPrint(a, "node:{s}@{s}", .{ id, now }) };
    };
}
fn rotate(a: Allocator, doc: *Value, snap: *Value, old: Value, dir: refs.Directory, main: Text, ident: *Text) !void {
    const prior = try refs.Directory.init(a, old);
    for ((try required(old, "nodes")).array.items) |row| {
        const id = get(row, "id");
        const before = try read(row, "identity", "");
        if (before.len == 0 or dir.identities.contains(before) or prior.identities.get(before).?.items.len != 1) continue;
        const n = find(try required(snap.*, "nodes"), id) orelse continue;
        const after = try read(n, "identity", "");
        if (after.len == 0 or prior.identities.contains(after) or dir.identities.get(after).?.items.len != 1 or !try sniOnly(a, row, n)) continue;
        if (eq(main, id)) ident.* = after;
        for (doc.object.getPtr("devices").?.array.items) |*card| try rotateTree(a, card, id, before, after);
        try rotateTree(a, doc.object.getPtr("remaining_xray").?, id, before, after);
        for (snap.object.getPtr("nodes").?.array.items) |*dep| {
            if (profile.number(try required(dep.*, "type")) != 10) continue;
            inline for (.{ "relay", "landing" }) |role| {
                if (eq(try read(dep.*, "chain_" ++ role ++ "_id", ""), id) and eq(try read(dep.*, "chain_" ++ role ++ "_identity", ""), before))
                    try dep.object.put("chain_" ++ role ++ "_identity", .{ .string = after });
            }
        }
    }
}
fn project(audit: *Audit, gen: Value, side: Text, in: Value, query: Value) !Projection {
    const a = audit.a;
    const old = try required(gen, "snapshot");
    var snap = try pack(a, old);
    if (query == .null) {
        const catalog = try required(in, "catalog");
        if (catalog != .object) return error.InvalidCatalog;
        for (catalog.object.keys(), catalog.object.values()) |key, v| {
            if (!ctx.includes(&.{ "nodes", "presets", "customPresets", "rulesetRev", "catalogRev", "mainMode", "proxyIpv6", "capabilities", "xrayLists" }, key)) return error.InvalidCatalog;
            if (eq(key, "nodes")) {
                const nodes = try businessNodes(a, v);
                const original = try businessNodes(a, try required(old, "nodes"));
                if (!try unchanged(a, nodes, original)) {
                    try snap.object.put(key, nodes);
                    if (!catalog.object.contains("catalogRev")) _ = snap.object.orderedRemove("catalogRev");
                }
            } else try snap.object.put(key, v);
        }
    }
    var doc = try required(snap, "profiles");
    if ((try profile.validateValue(a, doc)).status != .ok) return error.InvalidCandidate;
    var dir = try refs.Directory.init(a, snap);
    const main = get(old, "mainId");
    var ident = try read(find(try required(old, "nodes"), main) orelse return error.InvalidCatalog, "identity", "");
    if (ident.len == 0) return error.InvalidCatalog;
    if (query == .null) try rotate(a, &doc, &snap, old, dir, main, &ident);
    var primary = refs.Reference{ .kind = "node", .cardId = "__main__", .ruleId = "", .active = true };
    dir.resolve(&primary, main, ident);
    if (query != .null and try matches(main, ident, query)) try audit.note(side, primary, "main", "exact");
    if (query == .null) {
        if (!primary.status.valid()) {
            try audit.note(side, primary, "main", @tagName(primary.status));
        } else {
            if (primary.status == .rebound) try audit.note(side, primary, "main", "rebound");
            if (in.object.get("switchMain")) |sw| {
                if (sw != .object or !eq(try read(sw, "fromId", ""), main) or !eq(try read(sw, "fromIdentity", ""), ident)) return error.RevisionConflict;
                const to = try read(sw, "toId", "");
                const identity = try read(sw, "toIdentity", "");
                var proposed = primary;
                dir.resolve(&proposed, to, identity);
                if (proposed.status != .exact or identity.len == 0 or eq(identity, ident)) return error.InvalidSwitch;
                primary = proposed;
            }
            try snap.object.put("mainId", .{ .string = primary.nodeId });
            dir = try refs.Directory.init(a, snap);
        }
    }
    // An ID-only historical reference needs evidence from the old
    // snapshot, never from the new owner of that number.
    if (query == .null) {
        for ((try required(old, "nodes")).array.items) |n| {
            const id = get(n, "id");
            if (!dir.source.contains(id)) try dir.source.put(a, id, try read(n, "identity", ""));
        }
    }
    const rows = try refs.scanIndexed(a, snap, doc, dir);
    const nodes = try required(snap, "nodes");
    for (rows.references) |r| {
        const card = try tree(&doc, r.cardId);
        const t = try target(card, r.ruleId);
        const prior_id = try read(t.*, "node_id", "");
        if (r.presetId.len != 0) {
            if (query != .null) {
                if (eq(try read(query, "kind", ""), "preset") and eq(r.presetId, try read(query, "id", ""))) try audit.note(side, r, "preset", r.presetStatus);
            } else if (!eq(r.presetStatus, "exact")) try audit.note(side, r, "preset", r.presetStatus);
        }
        if (eq(r.kind, "node")) {
            if (query != .null) {
                if (try matches(prior_id, r.identity, query)) try audit.note(side, r, "fixed", @tagName(r.status));
            } else {
                if (r.status != .exact) try audit.note(side, r, "fixed", @tagName(r.status));
                if (r.status.valid()) try t.object.put("node_id", .{ .string = r.nodeId });
                if (r.identity.len != 0) try t.object.put("identity", .{ .string = r.identity });
            }
        } else if (eq(r.kind, "main") and query != .null and try matches(r.nodeId, r.identity, query)) {
            try audit.note(side, r, "follow", @tagName(r.status));
        }
        if (!r.status.valid() or r.nodeId.len == 0) continue;
        const node = find(nodes, r.nodeId) orelse continue;
        if (profile.number(try required(node, "type")) != 10) continue;
        // Chain dependencies count even when the referencing card sleeps.
        for ([_]Text{ "chain_relay_id", "chain_landing_id" }, [_]Text{ "chain_relay_identity", "chain_landing_identity" }) |field, key| {
            const id = try read(node, field, "");
            const identity = try read(node, key, "");
            var end = refs.Reference{ .cardId = r.cardId, .ruleId = r.ruleId, .active = r.active, .kind = "node" };
            dir.resolve(&end, id, identity);
            if (query != .null) {
                if (try matches(id, identity, query)) try audit.note(side, r, field, @tagName(end.status));
            } else if (!end.status.valid()) try audit.note(side, r, field, @tagName(end.status));
        }
    }
    if (query != .null) return .{ .input = gen, .changed = false };
    for (doc.object.getPtr("devices").?.array.items) |*card| try fixOrder(a, card, old, dir);
    try fixOrder(a, doc.object.getPtr("remaining_xray").?, old, dir);
    try snap.object.put("profiles", doc);
    for (nodes.array.items) |*n| {
        if (profile.number(try required(n.*, "type")) != 10) continue;
        for ([_]Text{ "chain_relay_id", "chain_landing_id" }, [_]Text{ "chain_relay_identity", "chain_landing_identity" }) |field, key| {
            var end = refs.Reference{ .cardId = "", .ruleId = "", .active = false, .kind = "node" };
            dir.resolve(&end, try read(n.*, field, ""), try read(n.*, key, ""));
            if (end.status.valid()) {
                try n.object.put(field, .{ .string = end.nodeId });
                try n.object.put(key, .{ .string = end.identity });
            }
        }
    }
    try snap.object.put("nodes", nodes);
    const changed = !try unchanged(a, snap, old);
    return .{ .input = try pack(a, .{ .snapshot = snap, .options = try required(gen, "options") }), .changed = changed };
}

fn generation(s: Store, row: Projection, rev: i64) !journal.Ref {
    var body = row.input;
    try body.object.getPtr("snapshot").?.object.getPtr("profiles").?.object.put("rev", .{ .integer = rev });
    return s.generation(body);
}
fn clear(s: Store, h: journal.Head) !void {
    try s.dir.deleteFile(pending);
    try journal.syncFd(s.dir.fd);
    try journal.gc(s, h);
}
fn sameHead(a: Allocator, l: journal.Head, r: journal.Head) !bool {
    return eq(try @import("shunt_confirmation.zig").hash(a, l), try @import("shunt_confirmation.zig").hash(a, r));
}
pub fn run(s: Store, in: Value, op: Text, w: *std.Io.Writer) !void {
    const a = s.a;
    var audit = Audit{ .a = a };
    const h = (try s.read(journal.Head, "state.json")) orelse return error.Uninitialized;
    if (h.version != 1 or h.saved.rev < h.applied.rev or (h.saved.rev == h.applied.rev and !eq(h.saved.key, h.applied.key))) return error.InvalidState;
    if (try s.bytesFor("txn.json") != null) return error.RecoveryRequired;
    const job = try s.read(Job, pending);
    if (eq(op, "status")) {
        if (job) |x| return reply(w, .{ .pending = true, .ticket = x.ticket, .key = x.next.applied.key, .committed = try sameHead(a, h, x.next) });
        return reply(w, .{ .pending = false });
    }
    if (eq(op, "candidate") or eq(op, "commit") or eq(op, "abort")) {
        const x = job orelse return error.NotPending;
        if (!eq(try read(in, "ticket", ""), x.ticket)) return error.RevisionConflict;
        const committed = try sameHead(a, h, x.next);
        if (!committed and !try sameHead(a, h, x.prior)) return error.RevisionConflict;
        if (eq(op, "candidate")) return reply(w, try s.validate(x.next.applied));
        if (eq(op, "abort")) {
            if (committed) return error.AlreadyCommitted;
            try journal.proof(in, h.applied);
            try clear(s, h);
            return reply(w, .{ .ok = true, .status = "rolled_back", .savedRev = h.saved.rev, .appliedRev = h.applied.rev });
        }
        try journal.proof(in, x.next.applied);
        _ = try s.validate(x.next.applied);
        _ = try s.validate(x.next.saved);
        if (!committed) {
            try archive.guard(s, h, "catalog", in);
            try s.write("state.json", x.next);
        }
        try archive.reflect(s, x.next);
        try clear(s, x.next);
        return reply(w, .{ .ok = true, .status = "applied", .savedRev = x.next.saved.rev, .appliedRev = x.next.applied.rev });
    }
    if (job != null) return error.RecoveryRequired;
    if (!ctx.includes(&.{ "usage", "check", "stage" }, op)) return error.InvalidOperation;
    try archive.guard(s, h, "catalog", in);
    const usage = eq(op, "usage");
    if (!usage and (try required(in, "catalog")) != .object) return error.InvalidCatalog;
    const query = if (usage) try required(in, "query") else Value.null;
    if (usage and (query != .object or !ctx.includes(&.{ "node", "preset" }, try read(query, "kind", "")) or (try read(query, "id", "")).len == 0)) return error.InvalidQuery;
    const running = try s.validate(h.applied);
    const live = try project(&audit, running, "applied", in, query);
    const separate = !eq(h.saved.key, h.applied.key);
    var draft = live;
    if (separate) {
        const saved = try s.validate(h.saved);
        var draft_in = in;
        if (!usage) {
            // A pending edit to the custom library is private to the draft.
            const before = (try required(running, "snapshot")).object.get("customPresets") orelse Value.null;
            const edits = (try required(saved, "snapshot")).object.get("customPresets") orelse Value.null;
            if (!try unchanged(a, before, edits)) {
                draft_in = try pack(a, in);
                _ = draft_in.object.getPtr("catalog").?.object.orderedRemove("customPresets");
            }
        }
        draft = try project(&audit, saved, "saved", draft_in, query);
    }
    const changed = live.changed or draft.changed;
    if (!usage and !audit.blocked and changed) {
        for ([_]Projection{ live, draft }, 0..) |row, i| {
            if (i == 1 and !separate) break;
            const built = try planner.build(a, try required(row.input, "snapshot"));
            if (built != .compiled or !built.compiled.plan.ok or !built.compiled.plan.routingCompiled) audit.blocked = true;
        }
    }
    const report = .{ .moved = audit.moved, .unresolved = audit.unresolved, .separate = separate, .hits = audit.hits.items };
    if (usage) return reply(w, .{ .ok = true, .inUse = audit.hits.items.len > 0, .report = report });
    const ticket = (try @import("shunt_confirmation.zig").hash(a, .{ .before = h, .live = try digest(a, live.input), .saved = try digest(a, draft.input) }))[7..];
    if (!changed or audit.blocked or eq(op, "check")) {
        const status: Text = if (audit.blocked) "blocked" else if (changed) "changed" else "noop";
        return reply(w, .{ .ok = !audit.blocked, .status = status, .ticket = ticket, .report = report, .savedRev = h.saved.rev, .appliedRev = h.applied.rev });
    }
    if (!eq(ticket, try read(in, "ticket", "")) or h.saved.rev > 9007199254740989) return error.RevisionConflict;
    const nextLive = try generation(s, live, h.saved.rev + 1);
    const nextDraft = if (separate) try generation(s, draft, h.saved.rev + 2) else nextLive;
    const next = journal.Head{ .applied = nextLive, .saved = nextDraft, .previous = h.applied, .commitId = ticket };
    try s.write(pending, Job{ .prior = h, .next = next, .ticket = ticket });
    return reply(w, .{ .ok = true, .status = "staged", .ticket = ticket, .key = nextLive.key, .report = report });
}
