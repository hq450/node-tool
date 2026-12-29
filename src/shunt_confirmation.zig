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
    // Also strip legacy top-level routerProxy and fold it into capabilities so
    // persisted snapshots remain compatible with 3.7.0's strict top-level allowlist.
    var out = try without(a, raw, &.{ "stats", "trafficStats", "telemetry", "ui", "pagePreferences", "skin", "statsRev", "routerProxy" });
    if (raw == .object) {
        if (raw.object.get("routerProxy")) |rp| {
            if (rp != .bool) return error.InvalidContext;
            if (out.object.getPtr("capabilities")) |caps_ptr| {
                if (caps_ptr.* == .object and !caps_ptr.object.contains("routerProxy")) {
                    var caps_copy = std.json.ObjectMap.init(a);
                    for (caps_ptr.object.keys(), caps_ptr.object.values()) |ck, cv| {
                        try caps_copy.put(ck, cv);
                    }
                    try caps_copy.put("routerProxy", rp);
                    caps_ptr.* = .{ .object = caps_copy };
                }
            }
        }
    }
    return out;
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
        const config = try migration.nodeConfiguration(a, row);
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
