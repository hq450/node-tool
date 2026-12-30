//! Canonical preview inputs. Digests identify offline snapshots. The host
//! still owns authentication, the revision lock and any eventual write.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const profile = @import("shunt_profile.zig");
const migration = @import("shunt_migration.zig");
const plan = @import("shunt_plan.zig");
const Value = ctx.Value;
const Text = ctx.Text;
const Allocator = ctx.Allocator;
const eq = ctx.eq;
const get = ctx.get;
const canonical = migration.canonicalDigest;

pub fn hash(a: Allocator, item: anytype) !Text {
    // Stream the serialization directly into SHA-256. Avoid a second
    // in-memory document and PageAllocator's atomic dependency on ARMv5.
    var buf: [1024]u8 = undefined;
    var sink = std.Io.Writer.Hashing(@import("shunt_sha256.zig").Sha256).init(&buf);
    try std.json.Stringify.value(item, .{}, &sink.writer);
    try sink.writer.flush();
    const bytes = sink.hasher.finalResult();
    return std.fmt.allocPrint(a, "sha256:{s}", .{std.fmt.bytesToHex(bytes, .lower)});
}

fn without(a: Allocator, obj: Value, omit: []const Text) !Value {
    if (obj != .object) return error.InvalidContext;
    var out = std.json.ObjectMap.init(a);
    for (obj.object.keys(), obj.object.values()) |k, v| {
        if (!ctx.includes(omit, k)) try out.put(k, v);
    }
    return .{ .object = out };
}

pub fn snapshot(a: Allocator, raw: Value) !Value {
    // These are host UI/telemetry envelopes, never configuration fields.
    return without(a, raw, &.{ "stats", "trafficStats", "telemetry", "ui", "pagePreferences", "skin", "statsRev" });
}

pub const Stamp = struct {
    document: Text,
    context: Text,
    binding: Text,
    catalogRev: Text,
    nodes: std.StringHashMapUnmanaged(Text),
};

/// Build hashes for all catalog entries even if the node ID was reused or
/// configDigest was accidentally left unchanged. Never emit endpoint secrets.
pub fn stamp(a: Allocator, input: Value, compiled: *const plan.Compiled) !Stamp {
    const p = &compiled.plan;
    var nodes: std.StringHashMapUnmanaged(Text) = .empty;
    var catalog = std.json.ObjectMap.init(a);
    for (input.object.get("nodes").?.array.items) |row| {
        const id = get(row, "id");
        // Strip derived materialization/bookkeeping fields so shunt-preview,
        // shunt-bundle (which writes configDigest onto nodes), and businessNodes
        // (which strips _rev) always compute identical context & global-risk digests.
        const config = try without(a, try migration.nodeConfiguration(a, row), &.{ "configDigest", "_rev" });
        const digest = try canonical(a, config);
        try catalog.put(id, .{ .string = digest });
        try nodes.put(a, id, try canonical(a, try without(a, config, &.{ "name", "typeName", "icon" })));
    }
    var sources = std.json.ObjectMap.init(a);
    if (input.object.get("sourceNodes")) |list| {
        for (list.array.items) |row| try sources.put(get(row, "id"), .{ .string = try ctx.read(row, "identity", "") });
    }
    const catalog_hash = try canonical(a, .{ .object = catalog });
    const catalog_rev = if (p.catalogRev.len == 0) catalog_hash else p.catalogRev;
    const contents = try canonical(a, try without(a, compiled.document, &.{ "updated_at", "rev" }));
    const base_context = try hash(a, .{
        .version = p.planVersion,
        .main = p.mainId,
        .mode = p.mainMode,
        .ipv6 = p.proxyIpv6,
        .routerProxy = p.routerProxy,
        .dnsHijack = p.dnsHijack,
        .capabilities = p.capabilities,
        .limits = p.resources.limits,
        .catalogRev = catalog_rev,
        .catalog = catalog_hash,
        .sourceNodes = try canonical(a, .{ .object = sources }),
        .rulesetRev = p.rulesetRev,
        .presets = try canonical(a, input.object.get("presets").?),
        .customPresets = try canonical(a, input.object.get("customPresets") orelse Value{ .array = std.json.Array.init(a) }),
        .slots = p.slots,
        .occupied = try canonical(a, input.object.get("occupiedPorts") orelse Value{ .array = std.json.Array.init(a) }),
    });
    const context = if (p.xrayListsDigest.len == 0) base_context else try hash(a, .{ base_context, p.xrayListsDigest });
    return .{
        .document = contents,
        .context = context,
        .nodes = nodes,
        .catalogRev = catalog_rev,
        .binding = try hash(a, .{ .rev = p.profileRev, .profile = contents, .context = context }),
    };
}

pub const Confirmation = struct {
    baseRev: i64,
    appliedRev: i64,
    editGeneration: i64,
    planId: Text,
    candidateDigest: Text,
    runningDigest: Text,
    catalogRev: Text,
    rulesetRev: Text,

    pub fn create(a: Allocator, base: i64, generation: i64, previous: *const plan.Plan, next: *const plan.Plan, old: Stamp, current: Stamp) !Confirmation {
        const id = try hash(a, .{ .purpose = "fancyss/shunt-preview/1", .base = base, .generation = generation, .running = old.binding, .candidate = current.binding });
        return .{ .baseRev = base, .appliedRev = previous.profileRev, .editGeneration = generation, .planId = id, .candidateDigest = current.binding, .runningDigest = old.binding, .catalogRev = current.catalogRev, .rulesetRev = next.rulesetRev };
    }

    pub fn matches(self: Confirmation, provided: Value) bool {
        if (provided != .object or provided.object.count() != std.meta.fields(Confirmation).len) return false;
        inline for (std.meta.fields(Confirmation)) |field| {
            const value = provided.object.get(field.name) orelse return false;
            if (comptime field.type == i64) {
                if (profile.number(value) != @field(self, field.name)) return false;
            } else if (value != .string or !eq(value.string, @field(self, field.name))) return false;
        }
        return true;
    }
};

pub const Risk = struct {
    deviceId: Text,
    cnAvailable: bool,
    protected: bool,
    acknowledged: bool,
    digest: Text,
    reason: Text,
};

fn cnAvailable(a: Allocator, input: Value) !bool {
    const custom = input.object.get("customPresets") orelse Value{ .array = std.json.Array.init(a) };
    const presets = input.object.get("presets").?;
    const catalog = try @import("shunt_presets.zig").Catalog.init(a, presets, custom);
    const item = catalog.resolve("chnlist");
    // A label, a user-defined set, or one side of an OR expansion cannot
    // stand in for the complete built-in CN/private selectors.
    return eq(item.status, "exact") and ctx.includes(item.domains, "geosite:cn") and
        ctx.includes(item.ips, "geoip:cn") and ctx.includes(item.ips, "geoip:private");
}

fn protection(card: Value, available: bool) Text {
    if (!available) return "chnlist_unavailable";
    for (card.object.get("rules").?.array.items) |r| {
        if (!r.object.get("enabled").?.bool) continue;
        // Without real DAT intersection evidence even a narrow earlier
        // proxy or reject may intercept part of the protected traffic.
        if (!eq(get(r.object.get("target").?, "kind"), "direct")) return "possible_shadow";
        if (eq(get(r, "match_type"), "preset") and eq(get(r, "preset_id"), "chnlist") and
            eq(get(r, "network"), "tcp,udp") and get(r, "port").len == 0) return "complete";
    }
    return "no_full_chnlist";
}

pub fn risks(a: Allocator, compiled: *const plan.Compiled, input: Value, current: Stamp, log: *ctx.Log) ![]const Risk {
    const doc = compiled.document;
    const p = &compiled.plan;
    const available = try cnAvailable(a, input);
    var output: std.ArrayList(Risk) = .empty;
    // No acknowledgement, clock, display order or human labels in the
    // challenge itself. Include order, identities, conditions and context.
    // A change to a preceding subnet may expose more clients to a later
    // global tree even when that tree has not changed at all.
    var priority: Text = "";
    const cards = doc.object.get("devices").?.array.items;
    for (0..cards.len + 1) |i| {
        const fallback = i == cards.len;
        if (fallback) {
            if (p.mainMode != 7 or p.defaultAclMode != .string) continue;
        } else {
            const d = p.devices[i];
            if (d.state != .active) continue;
            const row = cards[i];
            var member_sig: Text = "";
            for (row.object.get("members").?.array.items) |m| {
                if (!m.object.get("enabled").?.bool) continue;
                const match = get(m, "match_mode");
                member_sig = try hash(a, .{
                    member_sig,
                    match,
                    if (!eq(match, "mac")) get(m, "ip") else "",
                    if (!eq(match, "ip")) get(m, "mac") else "",
                    get(m, "ipv6_mode"),
                });
            }
            priority = try hash(a, .{ priority, d.deviceId, d.mode, d.ipv4, d.ipv6, member_sig });
            if (d.mode != 7) continue;
        }
        const card = if (fallback) doc.object.get("remaining_xray").? else cards[i];
        const gate = if (fallback) doc.object.get("default_gate").? else card.object.get("gate").?;
        if (!eq(get(gate, "ingress_mode"), "all")) continue;
        const target = card.object.get("default_target").?;
        if (eq(get(target, "kind"), "direct")) continue;
        const id = if (fallback) "remaining_xray" else get(card, "id");
        const reason = protection(card, available);
        const protected = eq(reason, "complete");
        var ordered = std.json.Array.init(a);
        for (card.object.get("rules").?.array.items) |r| {
            if (!r.object.get("enabled").?.bool) continue;
            var row = try without(a, r, &.{"name"});
            try row.object.put("target", try without(a, r.object.get("target").?, &.{"label_snapshot"}));
            try ordered.append(row);
        }
        const key = try hash(a, .{
            .scope = "global-risk/1",
            .context = current.context,
            .device = id,
            .priority = priority,
            .defaultMode = p.defaultAclMode,
            .gate = try canonical(a, gate),
            .target = try canonical(a, try without(a, target, &.{"label_snapshot"})),
            .rules = try canonical(a, .{ .array = ordered }),
        });
        const accepted = card.object.get("global_ack").?.bool and eq(get(card, "global_ack_digest"), key);
        if (!protected and !accepted) try log.fail(.{ .code = "global_risk", .deviceId = id, .field = reason, .message = if (!available) "规则库没有可核验的完整 chnlist，不能声称已添加保护。请核实全局引流风险。" else "未确认全局引流风险，请把覆盖 TCP、UDP 全部端口的 chnlist 直连置于可能遮蔽它的规则之前，或确认本次风险摘要。" });
        try output.append(a, .{ .deviceId = id, .cnAvailable = available, .protected = protected, .reason = reason, .digest = key, .acknowledged = accepted and !protected });
    }
    return output.items;
}

pub fn hasGlobalAck(doc: Value) bool {
    if (doc != .object) return false;
    if (doc.object.get("remaining_xray")) |rem| {
        if (rem == .object) if (rem.object.get("global_ack")) |v| if (v == .bool and v.bool) return true;
    }
    if (doc.object.get("devices")) |devs| {
        if (devs == .array) {
            for (devs.array.items) |d| {
                if (d == .object) if (d.object.get("global_ack")) |v| if (v == .bool and v.bool) return true;
            }
        }
    }
    return false;
}

fn isSha256Digest(s: Text) bool {
    if (s.len != 7 + 64 or !std.mem.startsWith(u8, s, "sha256:")) return false;
    for (s[7..]) |c| {
        if (!((c >= '0' and c <= '9') or (c >= 'a' and c <= 'f'))) return false;
    }
    return true;
}

fn findRiskCard(doc: *Value, id: Text) ?*Value {
    if (doc.* != .object) return null;
    if (eq(id, "remaining_xray")) return doc.object.getPtr("remaining_xray");
    const devs = doc.object.getPtr("devices") orelse return null;
    if (devs.* != .array) return null;
    for (devs.array.items) |*d| {
        if (d.* == .object and eq(get(d.*, "id"), id)) return d;
    }
    return null;
}

/// Carry forward valid user global-ingress acknowledgements across host/catalog
/// rebases (`old_snap != null`) or verified backup restores (`old_snap == null`).
/// Never upgrades unacknowledged, newly-exposed, or chnlist-degraded cards.
pub fn carryGlobalAcks(a: Allocator, old_snap: ?Value, new_snap: *Value) !void {
    if (new_snap.* != .object) return;
    const doc_ptr = new_snap.object.getPtr("profiles") orelse return;
    if (!hasGlobalAck(doc_ptr.*)) return;
    const new_built = try plan.build(a, new_snap.*);
    const new_compiled = switch (new_built) {
        .compiled => |c| c,
        .failure => return,
    };
    if (!new_compiled.plan.ok or !new_compiled.plan.routingCompiled) return;
    const new_stamp = try stamp(a, new_snap.*, &new_compiled);
    var new_log = ctx.Log{ .arena = a };
    const new_risks = try risks(a, &new_compiled, new_snap.*, new_stamp, &new_log);
    if (new_risks.len == 0) return;

    if (old_snap) |prior| {
        const old_built = try plan.build(a, prior);
        const old_compiled = switch (old_built) {
            .compiled => |c| c,
            .failure => return,
        };
        if (!old_compiled.plan.ok or !old_compiled.plan.routingCompiled) return;
        const old_stamp = try stamp(a, prior, &old_compiled);
        var old_log = ctx.Log{ .arena = a };
        const old_risks = try risks(a, &old_compiled, prior, old_stamp, &old_log);
        for (new_risks) |nr| {
            if (nr.protected or nr.acknowledged) continue;
            var matched: ?Risk = null;
            for (old_risks) |or_| {
                if (eq(or_.deviceId, nr.deviceId)) {
                    matched = or_;
                    break;
                }
            }
            const prev = matched orelse continue;
            if (!prev.acknowledged) continue;
            if (prev.cnAvailable and !nr.cnAvailable) continue;
            if (findRiskCard(doc_ptr, nr.deviceId)) |card| {
                if (card.* == .object) try card.object.put("global_ack_digest", .{ .string = nr.digest });
            }
        }
    } else {
        for (new_risks) |nr| {
            if (nr.protected or nr.acknowledged or !nr.cnAvailable) continue;
            if (findRiskCard(doc_ptr, nr.deviceId)) |card| {
                if (card.* == .object) {
                    const ack = card.object.get("global_ack") orelse continue;
                    if (ack == .bool and ack.bool and isSha256Digest(get(card.*, "global_ack_digest"))) {
                        try card.object.put("global_ack_digest", .{ .string = nr.digest });
                    }
                }
            }
        }
    }
}

test "confirmation covers explicit revisions and both snapshot digests" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const receipt = Confirmation{
        .baseRev = 9,
        .appliedRev = 7,
        .editGeneration = 11,
        .planId = "id",
        .candidateDigest = "a",
        .runningDigest = "b",
        .catalogRev = "c",
        .rulesetRev = "r",
    };
    var value = try std.json.parseFromSliceLeaky(Value, a, try std.json.Stringify.valueAlloc(a, receipt, .{}), .{});
    try std.testing.expect(receipt.matches(value));
    try value.object.put("runningDigest", .{ .string = "new" });
    try std.testing.expect(!receipt.matches(value));
    try value.object.put("runningDigest", .{ .string = "b" });
    try value.object.put("baseRev", .{ .string = "9" });
    try std.testing.expect(!receipt.matches(value));
}

test "global-risk digest ignores derived configDigest and _rev and carries valid acks across catalog updates" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const base_json =
        \\{
        \\  "mainId": "1",
        \\  "mainMode": 7,
        \\  "proxyIpv6": false,
        \\  "rulesetRev": "2026-12-29",
        \\  "presets": [
        \\    {"id":"chnlist","site":["geosite:cn"],"ip":["geoip:cn","geoip:private"]}
        \\  ],
        \\  "nodes": [
        \\    {"id":"1","name":"HK1","type":0,"server":"1.2.3.4","port":"443","method":"aes-128-gcm","password":"secret","identity":"ident_hk1"},
        \\    {"id":"2","name":"JP2","type":0,"server":"5.6.7.8","port":"443","method":"aes-128-gcm","password":"secret2","identity":"ident_jp2"}
        \\  ],
        \\  "capabilities": {"arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"policyRoutingV6":false,"ip6tables":false,"redirectV6":false,"ipsetV6":false,"tproxyV6":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":64,"supportedSidecars":["anytls","ssr","tuic"],"unsupportedProtocols":[]},
        \\  "profiles": {
        \\    "version": 2,
        \\    "rev": 1,
        \\    "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {"ingress_mode":"all","ports":"all","custom_ports":"","udp":false,"quic_block":true},
        \\    "devices": [],
        \\    "remaining_xray": {"rules":[],"default_target":{"kind":"main"},"outbound_order":["main"],"global_ack":true,"global_ack_digest":""}
        \\  }
        \\}
    ;

    var snap1 = try std.json.parseFromSliceLeaky(Value, a, base_json, .{});
    const c1 = (try plan.build(a, snap1)).compiled;
    const s1 = try stamp(a, snap1, &c1);
    var log1 = ctx.Log{ .arena = a };
    const r1 = try risks(a, &c1, snap1, s1, &log1);
    try std.testing.expectEqual(@as(usize, 1), r1.len);
    try std.testing.expect(!r1[0].acknowledged);
    const d1 = r1[0].digest;
    try std.testing.expect(isSha256Digest(d1));

    // Adopting d1 must pass both cleanly AND after shunt-bundle mutates configDigest/_rev onto nodes.
    try snap1.object.getPtr("profiles").?.object.getPtr("remaining_xray").?.object.put("global_ack_digest", .{ .string = d1 });
    var snap_bundle = try std.json.parseFromSliceLeaky(Value, a, try std.json.Stringify.valueAlloc(a, snap1, .{}), .{});
    try snap_bundle.object.getPtr("nodes").?.array.items[0].object.put("configDigest", .{ .string = "sha256:deadbeef" });
    try snap_bundle.object.getPtr("nodes").?.array.items[0].object.put("_rev", .{ .integer = 42 });
    const c_bundle = (try plan.build(a, snap_bundle)).compiled;
    const s_bundle = try stamp(a, snap_bundle, &c_bundle);
    try std.testing.expectEqualStrings(s1.context, s_bundle.context);
    var log_bundle = ctx.Log{ .arena = a };
    const r_bundle = try risks(a, &c_bundle, snap_bundle, s_bundle, &log_bundle);
    try std.testing.expectEqual(@as(usize, 0), log_bundle.errors.items.len);
    try std.testing.expect(r_bundle[0].acknowledged);
    try std.testing.expectEqualStrings(d1, r_bundle[0].digest);

    // When catalog-prepare changes rulesetRev + mainId, carryGlobalAcks re-stamps valid prior ack.
    var snap_next = try std.json.parseFromSliceLeaky(Value, a, try std.json.Stringify.valueAlloc(a, snap1, .{}), .{});
    try snap_next.object.put("rulesetRev", .{ .string = "2026-12-30" });
    try snap_next.object.put("mainId", .{ .string = "2" });
    try carryGlobalAcks(a, snap1, &snap_next);
    const c_next = (try plan.build(a, snap_next)).compiled;
    const s_next = try stamp(a, snap_next, &c_next);
    var log_next = ctx.Log{ .arena = a };
    const r_next = try risks(a, &c_next, snap_next, s_next, &log_next);
    try std.testing.expectEqual(@as(usize, 0), log_next.errors.items.len);
    try std.testing.expect(r_next[0].acknowledged);
    try std.testing.expect(!eq(d1, r_next[0].digest));

    // Unacknowledged / forged digest in old must NEVER be auto-approved by carryGlobalAcks.
    var snap_forged_old = try std.json.parseFromSliceLeaky(Value, a, base_json, .{});
    try snap_forged_old.object.getPtr("profiles").?.object.getPtr("remaining_xray").?.object.put("global_ack_digest", .{ .string = "sha256:0000000000000000000000000000000000000000000000000000000000000000" });
    var snap_forged_next = try std.json.parseFromSliceLeaky(Value, a, try std.json.Stringify.valueAlloc(a, snap_forged_old, .{}), .{});
    try snap_forged_next.object.put("rulesetRev", .{ .string = "2026-12-30" });
    try carryGlobalAcks(a, snap_forged_old, &snap_forged_next);
    const c_forged = (try plan.build(a, snap_forged_next)).compiled;
    const s_forged = try stamp(a, snap_forged_next, &c_forged);
    var log_forged = ctx.Log{ .arena = a };
    _ = try risks(a, &c_forged, snap_forged_next, s_forged, &log_forged);
    try std.testing.expectEqual(@as(usize, 1), log_forged.errors.items.len);
    try std.testing.expectEqualStrings("global_risk", log_forged.errors.items[0].code);
}
