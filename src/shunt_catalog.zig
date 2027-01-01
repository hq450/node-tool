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
pub fn businessNodes(a: Allocator, rows: Value) !Value {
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
fn subScopeOf(row: Value) !Text {
    if (row != .object) return "";
    if (!eq(try read(row, "_source", ""), "subscribe")) return "";
    const pid = try read(row, "_profile_id", "");
    if (pid.len != 0) return pid;
    return try read(row, "_source_scope", "");
}

fn subPrimaryOf(row: Value) !Text {
    if (row != .object) return "";
    const p = try read(row, "_identity_primary", "");
    if (p.len != 0) return p;
    const ident = try read(row, "identity", "");
    const sep = std.mem.indexOfScalar(u8, ident, '_') orelse return "";
    if (sep != 8) return "";
    for (ident[0..8]) |ch| if (!std.ascii.isHex(ch)) return "";
    return ident[0..8];
}

pub fn subIdentityRotated(a: Allocator, old: Value, new: Value) !bool {
    if (old != .object or new != .object) return false;
    const old_scope = try subScopeOf(old);
    const new_scope = try subScopeOf(new);
    if (old_scope.len == 0 or !eq(old_scope, new_scope)) return false;
    const old_name = try read(old, "name", "");
    const new_name = try read(new, "name", "");
    if (old_name.len == 0 or !eq(old_name, new_name)) return false;
    const old_prim = try subPrimaryOf(old);
    const new_prim = try subPrimaryOf(new);
    if (old_prim.len == 0 or !eq(old_prim, new_prim)) return false;
    const ep = app.effectiveEndpointValue(a, new);
    if (ep.server.len == 0 or ep.port.len == 0) return false;
    return true;
}

fn isManualLocal(row: Value) !bool {
    if (row != .object) return false;
    const src = try read(row, "_source", "");
    if (src.len == 0 or eq(src, "subscribe")) return false;
    if ((try read(row, "_profile_id", "")).len != 0) return false;
    const scope = try read(row, "_source_scope", "");
    if (scope.len != 0 and !eq(scope, "local")) return false;
    return true;
}

/// Allow in-place edits of a local/manual (non-subscribe) node with the same numeric ID
/// to rotate its identity smoothly across strategy rules, virtual nodes, chains, and main.
pub fn manualIdentityRotated(a: Allocator, old: Value, new: Value) !bool {
    if (!try isManualLocal(old) or !try isManualLocal(new)) return false;
    const old_id = get(old, "id");
    const new_id = get(new, "id");
    if (old_id.len == 0 or !eq(old_id, new_id)) return false;
    const k = profile.number(new.object.get("type") orelse Value.null);
    if (k == 10) {
        return (try read(new, "chain_relay_id", "")).len != 0 and
            (try read(new, "chain_landing_id", "")).len != 0;
    }
    const ep = app.effectiveEndpointValue(a, new);
    return ep.server.len != 0 and ep.port.len != 0;
}

fn rotateTarget(t: *Value, id: Text, new_id: Text, was: Text, now: Text) !void {
    if (eq(get(t.*, "kind"), "node") and eq(try read(t.*, "identity", ""), was)) {
        const cur_id = try read(t.*, "node_id", "");
        if (cur_id.len == 0 or eq(cur_id, id)) {
            try t.object.put("identity", .{ .string = now });
            if (new_id.len != 0) try t.object.put("node_id", .{ .string = new_id });
        }
    }
}
fn rotateMember(m: *Value, id: Text, new_id: Text, was: Text, now: Text) !void {
    if (m.* != .object) return;
    if (eq(try read(m.*, "identity", ""), was)) {
        const cur_id = try read(m.*, "node_id", "");
        if (cur_id.len == 0 or eq(cur_id, id)) {
            try m.object.put("identity", .{ .string = now });
            if (new_id.len != 0) try m.object.put("node_id", .{ .string = new_id });
        }
    }
}
fn rotateGroups(doc: *Value, id: Text, new_id: Text, was: Text, now: Text) !void {
    const gv = doc.object.getPtr("node_groups") orelse return;
    if (gv.* != .array) return;
    for (gv.array.items) |*g| {
        if (g.* != .object) continue;
        if (g.object.getPtr("members")) |mv| if (mv.* == .array) {
            for (mv.array.items) |*m| try rotateMember(m, id, new_id, was, now);
        };
        if (g.object.getPtr("selected_member")) |sm| if (sm.* == .object) {
            try rotateMember(sm, id, new_id, was, now);
        };
        if (g.object.getPtr("fallback_target")) |ft| if (ft.* == .object) {
            try rotateTarget(ft, id, new_id, was, now);
        };
    }
}
fn rebindMember(a: Allocator, m: *Value, dir: refs.Directory, nodes: Value) !void {
    if (m.* != .object) return;
    var ref = refs.Reference{ .kind = "node", .cardId = "__group__", .ruleId = "", .active = true };
    dir.resolve(&ref, try read(m.*, "node_id", ""), try read(m.*, "identity", ""));
    if (!ref.status.valid() or ref.nodeId.len == 0) return;
    try m.object.put("node_id", .{ .string = ref.nodeId });
    if (ref.identity.len != 0) try m.object.put("identity", .{ .string = ref.identity });
    if (find(nodes, ref.nodeId)) |live_node| {
        const nm = try profile.sanitizeSingleLine(a, try read(live_node, "name", ""));
        if (nm.len != 0) try m.object.put("label_snapshot", .{ .string = nm });
    }
}
fn rebindGroups(a: Allocator, doc: *Value, dir: refs.Directory, nodes: Value) !void {
    const gv = doc.object.getPtr("node_groups") orelse return;
    if (gv.* != .array) return;
    for (gv.array.items) |*g| {
        if (g.* != .object) continue;
        if (g.object.getPtr("members")) |mv| if (mv.* == .array) {
            for (mv.array.items) |*m| try rebindMember(a, m, dir, nodes);
        };
        if (g.object.getPtr("selected_member")) |sm| if (sm.* == .object) {
            try rebindMember(a, sm, dir, nodes);
        };
        if (g.object.getPtr("fallback_target")) |ft| if (ft.* == .object and eq(try read(ft.*, "kind", ""), "node")) {
            try rebindMember(a, ft, dir, nodes);
        };
    }
}
fn rotateTree(a: Allocator, t: *Value, id: Text, new_id: Text, was: Text, now: Text) !void {
    for (t.object.getPtr("rules").?.array.items) |*rule| try rotateTarget(rule.object.getPtr("target").?, id, new_id, was, now);
    try rotateTarget(t.object.getPtr("default_target").?, id, new_id, was, now);
    const previous = try std.fmt.allocPrint(a, "node:{s}@{s}", .{ id, was });
    for (t.object.getPtr("outbound_order").?.array.items) |*v| if (eq(v.string, previous)) {
        v.* = .{ .string = try std.fmt.allocPrint(a, "node:{s}@{s}", .{ new_id, now }) };
    };
}
fn rotate(a: Allocator, doc: *Value, snap: *Value, old: Value, dir: refs.Directory, main: Text, ident: *Text) !void {
    const prior = try refs.Directory.init(a, old);
    const old_nodes = (try required(old, "nodes")).array.items;
    const new_nodes = (try required(snap.*, "nodes")).array.items;
    var old_prim_counts: std.StringHashMapUnmanaged(usize) = .empty;
    var new_prim_counts: std.StringHashMapUnmanaged(usize) = .empty;
    var new_by_prim: std.StringHashMapUnmanaged(Value) = .empty;
    for (old_nodes) |r| {
        const sc = try subScopeOf(r);
        const pr = try subPrimaryOf(r);
        if (sc.len == 0 or pr.len == 0) continue;
        const k = try std.fmt.allocPrint(a, "{s}\x1f{s}", .{ sc, pr });
        const gop = try old_prim_counts.getOrPut(a, k);
        gop.value_ptr.* = if (gop.found_existing) gop.value_ptr.* + 1 else 1;
    }
    for (new_nodes) |r| {
        const sc = try subScopeOf(r);
        const pr = try subPrimaryOf(r);
        if (sc.len == 0 or pr.len == 0) continue;
        const k = try std.fmt.allocPrint(a, "{s}\x1f{s}", .{ sc, pr });
        const gop = try new_prim_counts.getOrPut(a, k);
        gop.value_ptr.* = if (gop.found_existing) gop.value_ptr.* + 1 else 1;
        if (!gop.found_existing) try new_by_prim.put(a, k, r);
    }
    for (old_nodes) |row| {
        const id = get(row, "id");
        const before = try read(row, "identity", "");
        if (before.len == 0 or dir.identities.contains(before) or prior.identities.get(before).?.items.len != 1) continue;
        const sc = try subScopeOf(row);
        const pr = try subPrimaryOf(row);
        const pkey = if (sc.len != 0 and pr.len != 0) try std.fmt.allocPrint(a, "{s}\x1f{s}", .{ sc, pr }) else "";
        const unique_prim = pkey.len != 0 and (old_prim_counts.get(pkey) orelse 0) == 1 and (new_prim_counts.get(pkey) orelse 0) == 1;
        var matched: ?Value = null;
        if (find(try required(snap.*, "nodes"), id)) |same_id| {
            if (try sniOnly(a, row, same_id) or
                (unique_prim and try subIdentityRotated(a, row, same_id)) or
                try manualIdentityRotated(a, row, same_id))
            {
                matched = same_id;
            }
        }
        if (matched == null and unique_prim) {
            if (new_by_prim.get(pkey)) |cand| {
                if (try subIdentityRotated(a, row, cand)) matched = cand;
            }
        }
        const n = matched orelse continue;
        const new_id = get(n, "id");
        const after = try read(n, "identity", "");
        if (after.len == 0 or prior.identities.contains(after) or dir.identities.get(after).?.items.len != 1) continue;
        if (eq(main, id)) ident.* = after;
        for (doc.object.getPtr("devices").?.array.items) |*card| try rotateTree(a, card, id, new_id, before, after);
        try rotateTree(a, doc.object.getPtr("remaining_xray").?, id, new_id, before, after);
        try rotateGroups(doc, id, new_id, before, after);
        for (snap.object.getPtr("nodes").?.array.items) |*dep| {
            if (profile.number(try required(dep.*, "type")) != 10) continue;
            inline for (.{ "relay", "landing" }) |role| {
                if (eq(try read(dep.*, "chain_" ++ role ++ "_id", ""), id) and eq(try read(dep.*, "chain_" ++ role ++ "_identity", ""), before)) {
                    try dep.object.put("chain_" ++ role ++ "_identity", .{ .string = after });
                    try dep.object.put("chain_" ++ role ++ "_id", .{ .string = new_id });
                }
            }
        }
    }
}
fn mainRequiresShunt(snap: Value, doc: Value) bool {
    if (doc.object.get("main_target")) |mt| {
        if (mt == .object) {
            if (mt.object.get("kind")) |kv| {
                if (kv == .string and eq(kv.string, "group")) return false;
            }
        }
    }
    if (profile.number(snap.object.get("mainMode") orelse Value.null) == 7) return true;
    if (doc.object.get("devices")) |devs| {
        if (devs == .array) {
            for (devs.array.items) |card| {
                if (card == .object) {
                    const en = card.object.get("enabled") orelse Value{ .bool = false };
                    if (en == .bool and en.bool and profile.number(card.object.get("mode") orelse Value.null) == 7) {
                        return true;
                    }
                }
            }
        }
    }
    return false;
}
fn project(audit: *Audit, gen: Value, side: Text, in: Value, query: Value, fallback_main_id: ?Text) !Projection {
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
    const orig_ident = try read(find(try required(old, "nodes"), main) orelse return error.InvalidCatalog, "identity", "");
    var ident = orig_ident;
    if (ident.len == 0) return error.InvalidCatalog;
    if (query == .null) try rotate(a, &doc, &snap, old, dir, main, &ident);
    const req_shunt = mainRequiresShunt(snap, doc);
    var primary = refs.Reference{ .kind = "node", .cardId = "__main__", .ruleId = "", .active = true };
    dir.resolvePrimary(&primary, main, ident, req_shunt);
    if (query != .null and try matches(main, ident, query)) try audit.note(side, primary, "main", "exact");
    if (query == .null) {
        if (in.object.get("switchMain")) |sw| {
            if (sw != .object) return error.RevisionConflict;
            const from_id = try read(sw, "fromId", "");
            const from_ident = try read(sw, "fromIdentity", "");
            const to = try read(sw, "toId", "");
            const to_ident = try read(sw, "toIdentity", "");
            // On applied, verify fromId/fromIdentity against the prior main (accepting either
            // pre-rotation or post-rotation identity so subscription rotation + switchMain works).
            // On a separate saved draft, mainId/identity may already differ from applied (e.g.
            // via archive-save catalog overlay or already targeting toId), so re-anchor cleanly.
            const matches_from = eq(from_id, main) and (eq(from_ident, orig_ident) or eq(from_ident, ident));
            if (eq(side, "applied") and !matches_from) return error.RevisionConflict;
            var proposed = refs.Reference{ .kind = "node", .cardId = "__main__", .ruleId = "", .active = true };
            dir.resolvePrimary(&proposed, to, to_ident, req_shunt);
            if (proposed.status != .exact or to_ident.len == 0) return error.InvalidSwitch;
            if (eq(side, "applied") and primary.status.valid() and eq(proposed.nodeId, main) and eq(to_ident, orig_ident)) return error.InvalidSwitch;
            primary = proposed;
            try snap.object.put("mainId", .{ .string = primary.nodeId });
            dir = try refs.Directory.init(a, snap);
        } else if (!primary.status.valid()) {
            // If a separate saved draft still holds an obsolete deleted mainId while applied's
            // mainId resolved cleanly in the new catalog, align saved to applied's live mainId.
            var aligned = false;
            if (eq(side, "saved") and fallback_main_id != null) {
                if (find(try required(snap, "nodes"), fallback_main_id.?)) |live_node| {
                    const live_ident = try read(live_node, "identity", "");
                    var proposed = refs.Reference{ .kind = "node", .cardId = "__main__", .ruleId = "", .active = true };
                    dir.resolvePrimary(&proposed, fallback_main_id.?, live_ident, req_shunt);
                    if (proposed.status == .exact and live_ident.len != 0) {
                        primary = proposed;
                        try snap.object.put("mainId", .{ .string = primary.nodeId });
                        dir = try refs.Directory.init(a, snap);
                        aligned = true;
                    }
                }
            }
            if (!aligned) try audit.note(side, primary, "main", @tagName(primary.status));
        } else {
            if (primary.status == .rebound) try audit.note(side, primary, "main", "rebound");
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
    try rebindGroups(a, &doc, dir, nodes);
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
    try @import("shunt_confirmation.zig").carryGlobalAcks(a, old, &snap);
    const changed = !try unchanged(a, snap, old);
    return .{ .input = try pack(a, .{ .snapshot = snap, .options = try required(gen, "options") }), .changed = changed };
}

fn generation(s: Store, row: Projection, rev: i64, allow_partial: bool) !journal.Ref {
    var body = row.input;
    try body.object.getPtr("snapshot").?.object.getPtr("profiles").?.object.put("rev", .{ .integer = rev });
    return if (allow_partial) s.draftGeneration(body) else s.generation(body);
}

fn isExistingPartialDraft(a: Allocator, gen: Value) !bool {
    const built = try planner.build(a, try required(gen, "snapshot"));
    if (built != .compiled) return false;
    if (built.compiled.plan.ok and built.compiled.plan.routingCompiled) return false;
    if (built.compiled.plan.errors.len == 0) return false;
    for (built.compiled.plan.errors) |e| {
        if (!journal.isRecoverableDraftError(e.code)) return false;
    }
    return true;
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
    if (!ctx.includes(&.{ "usage", "check", "stage", "prepare", "rebase-offline" }, op)) return error.InvalidOperation;
    try archive.guard(s, h, "catalog", in);
    const usage = eq(op, "usage");
    const preparing = eq(op, "prepare");
    const rebase_offline = eq(op, "rebase-offline");
    const query = if (usage) try required(in, "query") else Value.null;
    if (usage and (query != .object or !ctx.includes(&.{ "node", "preset" }, try read(query, "kind", "")) or (try read(query, "id", "")).len == 0)) return error.InvalidQuery;
    const running = try s.validate(h.applied);
    var eff_in = in;
    if (preparing and (in.object.get("catalog") == null or in.object.get("catalog").? == .null)) {
        const sw = in.object.get("switchMain") orelse return error.InvalidCatalog;
        if (sw != .object) return error.InvalidCatalog;
        const to_id = try read(sw, "toId", "");
        const to_ident = try read(sw, "toIdentity", "");
        if (to_id.len == 0) return error.InvalidCatalog;
        const rsnap = try required(running, "snapshot");
        const rnodes = try required(rsnap, "nodes");
        if (rnodes != .array) return error.InvalidCatalog;
        const cur_main = try read(rsnap, "mainId", "");
        var found_to: ?Value = null;
        var cur_ident: Text = "";
        for (rnodes.array.items) |n| {
            if (n != .object) continue;
            const nid = try read(n, "id", "");
            if (eq(nid, cur_main)) cur_ident = try read(n, "identity", "");
            if (eq(nid, to_id)) found_to = n;
        }
        const tn = found_to orelse {
            try w.writeAll("{\"ok\":false,\"status\":\"need_full_catalog\"}\n");
            return;
        };
        const tn_ident = try read(tn, "identity", "");
        if (to_ident.len > 0 and !eq(tn_ident, to_ident)) {
            try w.writeAll("{\"ok\":false,\"status\":\"need_full_catalog\"}\n");
            return;
        }
        var cat_obj = std.json.ObjectMap.init(a);
        for ([_]Text{ "mainMode", "proxyIpv6", "capabilities", "xrayLists", "presets", "rulesetRev", "nodes" }) |k| {
            if (rsnap.object.get(k)) |v| try cat_obj.put(k, v);
        }
        var req_obj = std.json.ObjectMap.init(a);
        try req_obj.put("op", .{ .string = "catalog-prepare" });
        try req_obj.put("catalog", .{ .object = cat_obj });
        if (!eq(cur_main, to_id)) {
            var sw_obj = std.json.ObjectMap.init(a);
            try sw_obj.put("fromId", .{ .string = cur_main });
            try sw_obj.put("fromIdentity", .{ .string = cur_ident });
            try sw_obj.put("toId", .{ .string = to_id });
            try sw_obj.put("toIdentity", .{ .string = tn_ident });
            try req_obj.put("switchMain", .{ .object = sw_obj });
        }
        eff_in = .{ .object = req_obj };
    } else if (!usage and (try required(eff_in, "catalog")) != .object) {
        return error.InvalidCatalog;
    }
    const live = try project(&audit, running, "applied", eff_in, query, null);
    const separate = !eq(h.saved.key, h.applied.key);
    var draft = live;
    var draft_partial = false;
    if (separate) {
        const saved = try s.validate(h.saved);
        var draft_in = eff_in;
        if (!usage) {
            // A pending edit to the custom library is private to the draft.
            const before = (try required(running, "snapshot")).object.get("customPresets") orelse Value.null;
            const edits = (try required(saved, "snapshot")).object.get("customPresets") orelse Value.null;
            if (!try unchanged(a, before, edits)) {
                draft_in = try pack(a, eff_in);
                _ = draft_in.object.getPtr("catalog").?.object.orderedRemove("customPresets");
            }
            draft_partial = try isExistingPartialDraft(a, saved);
        }
        const live_main_id: ?Text = if (query == .null and !audit.blocked) get(try required(live.input, "snapshot"), "mainId") else null;
        if (draft_partial and !usage) {
            // A pre-existing partial draft (user mid-repair across tabs) must not block
            // catalog projection or restart of a healthy applied generation.
            var draft_audit = Audit{ .a = a };
            draft = try project(&draft_audit, saved, "saved", draft_in, query, live_main_id);
        } else {
            draft = try project(&audit, saved, "saved", draft_in, query, live_main_id);
        }
    }
    const changed = live.changed or draft.changed;
    if (!usage and !audit.blocked and changed) {
        const live_built = try planner.build(a, try required(live.input, "snapshot"));
        if (live_built != .compiled or !live_built.compiled.plan.ok or !live_built.compiled.plan.routingCompiled) {
            audit.blocked = true;
        }
        if (separate and !audit.blocked) {
            const draft_built = try planner.build(a, try required(draft.input, "snapshot"));
            if (draft_built != .compiled) {
                audit.blocked = true;
            } else if (!draft_built.compiled.plan.ok or !draft_built.compiled.plan.routingCompiled) {
                if (!draft_partial or draft_built.compiled.plan.errors.len == 0) {
                    audit.blocked = true;
                } else {
                    for (draft_built.compiled.plan.errors) |e| {
                        if (!journal.isRecoverableDraftError(e.code)) {
                            audit.blocked = true;
                            break;
                        }
                    }
                }
            }
        }
    }
    const report = .{ .moved = audit.moved, .unresolved = audit.unresolved, .separate = separate, .hits = audit.hits.items };
    if (usage) return reply(w, .{ .ok = true, .inUse = audit.hits.items.len > 0, .report = report });
    const ticket = (try @import("shunt_confirmation.zig").hash(a, .{ .before = h, .live = try digest(a, live.input), .saved = try digest(a, draft.input) }))[7..];
    if (!changed or audit.blocked or eq(op, "check")) {
        const status: Text = if (audit.blocked) "blocked" else if (changed) "changed" else "noop";
        return reply(w, .{ .ok = !audit.blocked, .status = status, .ticket = ticket, .report = report, .savedRev = h.saved.rev, .appliedRev = h.applied.rev });
    }
    if (h.saved.rev > 9007199254740989) return error.RevisionConflict;
    if (rebase_offline) {
        const nextLive = try generation(s, live, h.saved.rev + 1, false);
        const nextDraft = if (separate) try generation(s, draft, h.saved.rev + 2, draft_partial) else nextLive;
        const next = journal.Head{ .applied = nextLive, .saved = nextDraft, .previous = h.applied, .commitId = ticket };
        try s.write("state.json", next);
        try archive.reflect(s, next);
        try journal.gc(s, next);
        return reply(w, .{ .ok = true, .status = "rebased", .savedRev = next.saved.rev, .appliedRev = next.applied.rev, .report = report });
    }
    if (!preparing and !eq(ticket, try read(in, "ticket", ""))) return error.RevisionConflict;
    const nextLive = try generation(s, live, h.saved.rev + 1, false);
    const nextDraft = if (separate) try generation(s, draft, h.saved.rev + 2, draft_partial) else nextLive;
    const next = journal.Head{ .applied = nextLive, .saved = nextDraft, .previous = h.applied, .commitId = ticket };
    try s.write(pending, Job{ .prior = h, .next = next, .ticket = ticket });
    if (preparing) {
        const preview_val = try @import("shunt_preview.zig").compileValue(a, try required(running, "snapshot"), try required(live.input, "snapshot"), nextLive.rev);
        var out_obj = std.json.ObjectMap.init(a);
        try out_obj.put("ok", .{ .bool = true });
        try out_obj.put("status", .{ .string = "staged" });
        try out_obj.put("ticket", .{ .string = ticket });
        try out_obj.put("key", .{ .string = nextLive.key });
        try out_obj.put("oldKey", .{ .string = h.applied.key });
        try out_obj.put("report", try pack(a, report));
        try out_obj.put("savedRev", .{ .integer = h.saved.rev });
        try out_obj.put("appliedRev", .{ .integer = h.applied.rev });
        try out_obj.put("preview", preview_val);
        try out_obj.put("oldOptions", try required(running, "options"));
        try out_obj.put("nextOptions", try required(live.input, "options"));
        try out_obj.put("candidate", live.input);
        return reply(w, Value{ .object = out_obj });
    }
    return reply(w, .{ .ok = true, .status = "staged", .ticket = ticket, .key = nextLive.key, .report = report });
}

test "subIdentityRotated allows same subscription profile+name+primary server change and rejects others" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const old_sub = try std.json.parseFromSliceLeaky(Value, a,
        \\{"id":"1072","type":0,"name":"JP 05","_source":"subscribe","_profile_id":"prof1","server":"old.example.com","port":"443","identity":"e9286868_cafce5bc","_identity_primary":"e9286868"}
    , .{});
    const new_sub = try std.json.parseFromSliceLeaky(Value, a,
        \\{"id":"1072","type":0,"name":"JP 05","_source":"subscribe","_profile_id":"prof1","server":"new.example.com","port":"8443","identity":"e9286868_0d4b4f7f","_identity_primary":"e9286868"}
    , .{});
    const diff_prof = try std.json.parseFromSliceLeaky(Value, a,
        \\{"id":"1072","type":0,"name":"JP 05","_source":"subscribe","_profile_id":"prof2","server":"new.example.com","port":"8443","identity":"e9286868_0d4b4f7f","_identity_primary":"e9286868"}
    , .{});
    const manual_row = try std.json.parseFromSliceLeaky(Value, a,
        \\{"id":"1072","type":0,"name":"JP 05","_source":"manual","server":"new.example.com","port":"8443","identity":"e9286868_0d4b4f7f","_identity_primary":"e9286868"}
    , .{});
    try std.testing.expect(try subIdentityRotated(a, old_sub, new_sub));
    try std.testing.expect(!try subIdentityRotated(a, old_sub, diff_prof));
    try std.testing.expect(!try subIdentityRotated(a, old_sub, manual_row));
}

test "manualIdentityRotated rotates in-place manual node edits across devices, remaining_xray, node_groups, and chains" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const old_manual = try std.json.parseFromSliceLeaky(Value, a,
        \\{"id":"5","type":4,"name":"SelfUS-Old","_source":"manual","_source_scope":"local","server":"1.2.3.4","port":"443","identity":"aaaa1111_bbbb2222"}
    , .{});
    const new_manual = try std.json.parseFromSliceLeaky(Value, a,
        \\{"id":"5","type":4,"name":"SelfUS-New","_source":"manual","_source_scope":"local","server":"5.6.7.8","port":"8443","identity":"cccc3333_dddd4444"}
    , .{});
    const diff_id_manual = try std.json.parseFromSliceLeaky(Value, a,
        \\{"id":"6","type":4,"name":"SelfUS-New","_source":"manual","_source_scope":"local","server":"5.6.7.8","port":"8443","identity":"cccc3333_dddd4444"}
    , .{});
    const sub_same_id = try std.json.parseFromSliceLeaky(Value, a,
        \\{"id":"5","type":4,"name":"SubUS","_source":"subscribe","_profile_id":"p1","server":"5.6.7.8","port":"8443","identity":"cccc3333_dddd4444"}
    , .{});

    try std.testing.expect(try manualIdentityRotated(a, old_manual, new_manual));
    try std.testing.expect(!try manualIdentityRotated(a, old_manual, diff_id_manual));
    try std.testing.expect(!try manualIdentityRotated(a, old_manual, sub_same_id));
    try std.testing.expect(!try manualIdentityRotated(a, sub_same_id, new_manual));

    // Full projection: manual node #5 edited in place (name + server + port + identity changed)
    // rotates references in remaining_xray rules, devices, node_groups (members/selected/fallback), and main.
    const old_gen = try std.json.parseFromSliceLeaky(Value, a,
        \\{"snapshot":{"mainMode":7,"mainId":"5","rulesetRev":"r1","proxyIpv6":false,
        \\"capabilities":{"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":20,"supportedSidecars":[],"unsupportedProtocols":[]},
        \\"presets":[],"nodes":[
        \\  {"id":"5","type":4,"name":"SelfUS-Old","_source":"manual","_source_scope":"local","server":"1.2.3.4","port":"443","identity":"aaaa1111_bbbb2222"},
        \\  {"id":"9","type":4,"name":"BackupJP","_source":"manual","_source_scope":"local","server":"9.9.9.9","port":"443","identity":"eeee5555_ffff6666"}
        \\],
        \\"profiles":{"version":2,"rev":1,"updated_at":1,"default_acl_mode":"follow",
        \\"default_gate":{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":false,"quic_block":true},
        \\"node_groups":[{"id":"grp_self","name":"SelfPool","strategy":"manual","members":[{"node_id":"5","identity":"aaaa1111_bbbb2222","label_snapshot":"SelfUS-Old"}],"selected_member":{"node_id":"5","identity":"aaaa1111_bbbb2222","label_snapshot":"SelfUS-Old"},"fallback_mode":"node","fallback_target":{"kind":"node","node_id":"5","identity":"aaaa1111_bbbb2222","label_snapshot":"SelfUS-Old"}}],
        \\"devices":[],"remaining_xray":{"rules":[{"id":"r1","name":"Custom","enabled":true,"match_type":"custom","network":"tcp,udp","port":"","custom_domains":["example.com"],"custom_ips":[],"target":{"kind":"node","node_id":"5","identity":"aaaa1111_bbbb2222"}}],"default_target":{"kind":"main"},"outbound_order":["main","node:5@aaaa1111_bbbb2222"],"global_ack":false,"global_ack_digest":""}}},
        \\"options":{"operation":"apply","hot":true,"cron":0,"dns":0}}
    , .{});
    const req = try std.json.parseFromSliceLeaky(Value, a,
        \\{"catalog":{"nodes":[
        \\  {"id":"5","type":4,"name":"SelfUS-New","_source":"manual","_source_scope":"local","server":"5.6.7.8","port":"8443","identity":"cccc3333_dddd4444"},
        \\  {"id":"9","type":4,"name":"BackupJP","_source":"manual","_source_scope":"local","server":"9.9.9.9","port":"443","identity":"eeee5555_ffff6666"}
        \\]}}
    , .{});
    var audit = Audit{ .a = a };
    const res = try project(&audit, old_gen, "applied", req, Value.null, null);
    try std.testing.expect(!audit.blocked);
    try std.testing.expect(res.changed);
    const snap = try required(res.input, "snapshot");
    const doc = try required(snap, "profiles");
    const rule_target = doc.object.get("remaining_xray").?.object.get("rules").?.array.items[0].object.get("target").?;
    try std.testing.expectEqualStrings("cccc3333_dddd4444", try read(rule_target, "identity", ""));
    const grp = doc.object.get("node_groups").?.array.items[0];
    const mem = grp.object.get("members").?.array.items[0];
    try std.testing.expectEqualStrings("cccc3333_dddd4444", try read(mem, "identity", ""));
    try std.testing.expectEqualStrings("SelfUS-New", try read(mem, "label_snapshot", ""));
    try std.testing.expectEqualStrings("cccc3333_dddd4444", try read(grp.object.get("selected_member").?, "identity", ""));
    try std.testing.expectEqualStrings("cccc3333_dddd4444", try read(grp.object.get("fallback_target").?, "identity", ""));
    const order = doc.object.get("remaining_xray").?.object.get("outbound_order").?.array.items;
    try std.testing.expectEqualStrings("node:5@cccc3333_dddd4444", order[1].string);
}

test "project switchMain handles deleted/replaced main, post-rotation identity, and separate saved draft" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const make_gen = struct {
        fn call(alloc: Allocator, main_id: Text, nodes_json: Text, rev: u32) !Value {
            const raw = try std.fmt.allocPrint(alloc,
                \\{{"snapshot":{{"mainMode":7,"mainId":"{s}","rulesetRev":"r1","proxyIpv6":false,
                \\"capabilities":{{"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":20,"supportedSidecars":[],"unsupportedProtocols":[]}},
                \\"presets":[],"nodes":{s},
                \\"profiles":{{"version":2,"rev":{d},"updated_at":1,"default_acl_mode":"follow",
                \\"default_gate":{{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":false,"quic_block":true}},
                \\"devices":[],"remaining_xray":{{"rules":[],"default_target":{{"kind":"main"}},"outbound_order":["main"],"global_ack":false,"global_ack_digest":""}}}}}},
                \\"options":{{"operation":"apply","hot":true,"cron":0,"dns":0}}}}
            , .{ main_id, nodes_json, rev });
            return std.json.parseFromSliceLeaky(Value, alloc, raw, .{});
        }
    }.call;

    // 1. Deleted old main node ("1") -> switchMain to valid new node ("2") must succeed (no deadlock).
    {
        const old_gen = try make_gen(a, "1",
            \\[{"id":"1","type":4,"name":"Old","identity":"id_old"},{"id":"2","type":4,"name":"New","identity":"id_new"}]
        , 1);
        const req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"nodes":[{"id":"2","type":4,"name":"New","identity":"id_new"}]},"switchMain":{"fromId":"1","fromIdentity":"id_old","toId":"2","toIdentity":"id_new"}}
        , .{});
        var audit = Audit{ .a = a };
        const res = try project(&audit, old_gen, "applied", req, Value.null, null);
        try std.testing.expect(!audit.blocked);
        try std.testing.expectEqualStrings("2", get(try required(res.input, "snapshot"), "mainId"));
    }

    // 2. Replaced same numeric ID ("1" id_old -> "1" id_new) -> switchMain must succeed.
    {
        const old_gen = try make_gen(a, "1",
            \\[{"id":"1","type":4,"name":"Old","identity":"id_old"}]
        , 1);
        const req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"nodes":[{"id":"1","type":4,"name":"Replaced","identity":"id_new"}]},"switchMain":{"fromId":"1","fromIdentity":"id_old","toId":"1","toIdentity":"id_new"}}
        , .{});
        var audit = Audit{ .a = a };
        const res = try project(&audit, old_gen, "applied", req, Value.null, null);
        try std.testing.expect(!audit.blocked);
        try std.testing.expectEqualStrings("1", get(try required(res.input, "snapshot"), "mainId"));
    }

    // 3. Subscription identity rotation on old main + switchMain with pre-rotation fromIdentity must not throw RevisionConflict.
    {
        const old_gen = try make_gen(a, "1",
            \\[{"id":"1","type":0,"name":"JP 05","_source":"subscribe","_profile_id":"p1","server":"old.example.com","port":"443","identity":"e9286868_cafce5bc","_identity_primary":"e9286868"},{"id":"2","type":4,"name":"HK","identity":"id_hk"}]
        , 1);
        const req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"nodes":[{"id":"1","type":0,"name":"JP 05","_source":"subscribe","_profile_id":"p1","server":"new.example.com","port":"8443","identity":"e9286868_0d4b4f7f","_identity_primary":"e9286868"},{"id":"2","type":4,"name":"HK","identity":"id_hk"}]},"switchMain":{"fromId":"1","fromIdentity":"e9286868_cafce5bc","toId":"2","toIdentity":"id_hk"}}
        , .{});
        var audit = Audit{ .a = a };
        const res = try project(&audit, old_gen, "applied", req, Value.null, null);
        try std.testing.expect(!audit.blocked);
        try std.testing.expectEqualStrings("2", get(try required(res.input, "snapshot"), "mainId"));
    }

    // 4. Separate saved draft with different mainId (already at target "2" or stale deleted "3") must not throw RevisionConflict/InvalidSwitch.
    {
        const saved_at_target = try make_gen(a, "2",
            \\[{"id":"1","type":4,"name":"Old","identity":"id_old"},{"id":"2","type":4,"name":"New","identity":"id_new"}]
        , 2);
        const saved_stale = try make_gen(a, "3",
            \\[{"id":"3","type":4,"name":"Gone","identity":"id_gone"},{"id":"2","type":4,"name":"New","identity":"id_new"}]
        , 2);
        const req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"nodes":[{"id":"2","type":4,"name":"New","identity":"id_new"}]},"switchMain":{"fromId":"1","fromIdentity":"id_old","toId":"2","toIdentity":"id_new"}}
        , .{});
        for ([_]Value{ saved_at_target, saved_stale }) |draft_gen| {
            var audit = Audit{ .a = a };
            const res = try project(&audit, draft_gen, "saved", req, Value.null, "2");
            try std.testing.expect(!audit.blocked);
            try std.testing.expectEqualStrings("2", get(try required(res.input, "snapshot"), "mainId"));
        }
    }

    // 5. Separate saved draft without switchMain whose stale mainId was deleted aligns to live_main_id ("2").
    {
        const saved_stale = try make_gen(a, "3",
            \\[{"id":"3","type":4,"name":"Gone","identity":"id_gone"},{"id":"2","type":4,"name":"New","identity":"id_new"}]
        , 2);
        const req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"nodes":[{"id":"2","type":4,"name":"New","identity":"id_new"}]}}
        , .{});
        var audit = Audit{ .a = a };
        const res = try project(&audit, saved_stale, "saved", req, Value.null, "2");
        try std.testing.expect(!audit.blocked);
        try std.testing.expectEqualStrings("2", get(try required(res.input, "snapshot"), "mainId"));
    }

    // 6. Applied still enforces RevisionConflict on wrong fromId/fromIdentity and InvalidSwitch on no-op switch.
    {
        const old_gen = try make_gen(a, "1",
            \\[{"id":"1","type":4,"name":"A","identity":"id_a"},{"id":"2","type":4,"name":"B","identity":"id_b"}]
        , 1);
        const bad_from = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"nodes":[{"id":"1","type":4,"name":"A","identity":"id_a"},{"id":"2","type":4,"name":"B","identity":"id_b"}]},"switchMain":{"fromId":"9","fromIdentity":"id_x","toId":"2","toIdentity":"id_b"}}
        , .{});
        var audit1 = Audit{ .a = a };
        try std.testing.expectError(error.RevisionConflict, project(&audit1, old_gen, "applied", bad_from, Value.null, null));

        const noop_sw = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"nodes":[{"id":"1","type":4,"name":"A","identity":"id_a"},{"id":"2","type":4,"name":"B","identity":"id_b"}]},"switchMain":{"fromId":"1","fromIdentity":"id_a","toId":"1","toIdentity":"id_a"}}
        , .{});
        var audit2 = Audit{ .a = a };
        try std.testing.expectError(error.InvalidSwitch, project(&audit2, old_gen, "applied", noop_sw, Value.null, null));
    }
}

test "project allows standalone NaiveProxy and SS tls-obfs primary in non-Xray modes while still blocking Xray modes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const make_mode_gen = struct {
        fn call(alloc: Allocator, main_mode: u8, main_id: Text, nodes_json: Text, devices_json: Text) !Value {
            const raw = try std.fmt.allocPrint(alloc,
                \\{{"snapshot":{{"mainMode":{d},"mainId":"{s}","rulesetRev":"r1","proxyIpv6":false,
                \\"capabilities":{{"arch":"armv7l","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":20,"supportedSidecars":[],"unsupportedProtocols":[]}},
                \\"presets":[],"nodes":{s},
                \\"profiles":{{"version":2,"rev":1,"updated_at":1,"default_acl_mode":"follow",
                \\"default_gate":{{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":false,"quic_block":true}},
                \\"devices":{s},"remaining_xray":{{"rules":[],"default_target":{{"kind":"main"}},"outbound_order":["main"],"global_ack":false,"global_ack_digest":""}}}}}},
                \\"options":{{"operation":"apply","hot":true,"cron":0,"dns":0}}}}
            , .{ main_mode, main_id, nodes_json, devices_json });
            return std.json.parseFromSliceLeaky(Value, alloc, raw, .{});
        }
    }.call;

    const naive_nodes =
        \\[{"id":"1","type":6,"name":"NaiveMain","identity":"id_naive","shuntSupported":false,"naive_prot":"https","naive_server":"1.2.3.4","naive_port":"443","naive_user":"u","naive_pass":"p"},
        \\ {"id":"2","type":4,"name":"Vless","identity":"id_vless"},
        \\ {"id":"3","type":0,"name":"SsTls","identity":"id_sstls","shuntSupported":false,"ss_obfs":"tls"}]
    ;

    // 1. Catalog refresh/upgrade with NaiveProxy primary in mainMode=2 (chnroute) must NOT block.
    {
        const old_gen = try make_mode_gen(a, 2, "1", naive_nodes, "[]");
        const req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"rulesetRev":"r2","nodes":[{"id":"1","type":6,"name":"NaiveMain","identity":"id_naive","shuntSupported":false,"naive_prot":"https","naive_server":"1.2.3.4","naive_port":"443","naive_user":"u","naive_pass":"p"},{"id":"2","type":4,"name":"Vless","identity":"id_vless"},{"id":"3","type":0,"name":"SsTls","identity":"id_sstls","shuntSupported":false,"ss_obfs":"tls"}]}}
        , .{});
        var audit = Audit{ .a = a };
        const res = try project(&audit, old_gen, "applied", req, Value.null, null);
        try std.testing.expect(!audit.blocked);
        try std.testing.expectEqualStrings("1", get(try required(res.input, "snapshot"), "mainId"));
    }

    // 2. SS + TLS obfs primary in mainMode=1 (gfwlist) must NOT block.
    {
        const old_gen = try make_mode_gen(a, 1, "3", naive_nodes, "[]");
        const req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"rulesetRev":"r2","nodes":[{"id":"3","type":0,"name":"SsTls","identity":"id_sstls","shuntSupported":false,"ss_obfs":"tls"}]}}
        , .{});
        var audit = Audit{ .a = a };
        _ = try project(&audit, old_gen, "applied", req, Value.null, null);
        try std.testing.expect(!audit.blocked);
    }

    // 3. switchMain from VLESS -> NaiveProxy in mainMode=2 must succeed; switching 7 -> 2 + NaiveProxy must also succeed.
    {
        const old_gen = try make_mode_gen(a, 2, "2", naive_nodes, "[]");
        const sw_req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"nodes":[{"id":"1","type":6,"name":"NaiveMain","identity":"id_naive","shuntSupported":false},{"id":"2","type":4,"name":"Vless","identity":"id_vless"}]},"switchMain":{"fromId":"2","fromIdentity":"id_vless","toId":"1","toIdentity":"id_naive"}}
        , .{});
        var audit = Audit{ .a = a };
        const res = try project(&audit, old_gen, "applied", sw_req, Value.null, null);
        try std.testing.expect(!audit.blocked);
        try std.testing.expectEqualStrings("1", get(try required(res.input, "snapshot"), "mainId"));

        const from_shunt = try make_mode_gen(a, 7, "2", naive_nodes, "[]");
        const sw_mode_req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"mainMode":2,"nodes":[{"id":"1","type":6,"name":"NaiveMain","identity":"id_naive","shuntSupported":false},{"id":"2","type":4,"name":"Vless","identity":"id_vless"}]},"switchMain":{"fromId":"2","fromIdentity":"id_vless","toId":"1","toIdentity":"id_naive"}}
        , .{});
        var audit2 = Audit{ .a = a };
        const res2 = try project(&audit2, from_shunt, "applied", sw_mode_req, Value.null, null);
        try std.testing.expect(!audit2.blocked);
        try std.testing.expectEqualStrings("1", get(try required(res2.input, "snapshot"), "mainId"));
    }

    // 4. NaiveProxy primary MUST still be rejected when mainMode=7 or when an active mode=7 Xray device card exists.
    {
        const old_gen = try make_mode_gen(a, 7, "1", naive_nodes, "[]");
        const req = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"rulesetRev":"r2","nodes":[{"id":"1","type":6,"name":"NaiveMain","identity":"id_naive","shuntSupported":false}]}}
        , .{});
        var audit = Audit{ .a = a };
        _ = try project(&audit, old_gen, "applied", req, Value.null, null);
        try std.testing.expect(audit.blocked);

        const sw_bad = try std.json.parseFromSliceLeaky(Value, a,
            \\{"catalog":{"nodes":[{"id":"1","type":6,"name":"NaiveMain","identity":"id_naive","shuntSupported":false},{"id":"2","type":4,"name":"Vless","identity":"id_vless"}]},"switchMain":{"fromId":"2","fromIdentity":"id_vless","toId":"1","toIdentity":"id_naive"}}
        , .{});
        const old_vless_7 = try make_mode_gen(a, 7, "2", naive_nodes, "[]");
        var audit2 = Audit{ .a = a };
        try std.testing.expectError(error.InvalidSwitch, project(&audit2, old_vless_7, "applied", sw_bad, Value.null, null));

        const active_xray_dev =
            \\[{"id":"dev1","name":"PC","enabled":true,"mode":7,"port_slot":3341,"members":[{"id":"m1","label":"PC","enabled":true,"match_mode":"ip","ip":"192.0.2.10","ipv6_mode":"skip"}],"gate":{"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":false,"quic_block":true},"rules":[],"default_target":{"kind":"main"},"outbound_order":["main"],"global_ack":false,"global_ack_digest":""}]
        ;
        const with_xray_dev = try make_mode_gen(a, 2, "1", naive_nodes, active_xray_dev);
        var audit3 = Audit{ .a = a };
        _ = try project(&audit3, with_xray_dev, "applied", req, Value.null, null);
        try std.testing.expect(audit3.blocked);
    }
}
