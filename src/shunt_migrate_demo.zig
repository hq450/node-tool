//! Convert one Demo v1 snapshot. These cards are not the 3.6.11 DBus ACL.
//! Only the old shape and its exceptions are handled here. The common v2
//! validator checks all unchanged fields and fills the same optional text,
//! arrays and target metadata as schema.js. No ID, clock or slot allocation.
const std = @import("std");
const profile = @import("shunt_profile.zig");
const Value = std.json.Value;
const Allocator = std.mem.Allocator;
const Text = []const u8;
const invalid = error.InvalidDemoProfile;

fn is(v: Value, s: Text) bool {
    return v == .string and std.mem.eql(u8, v.string, s);
}

fn get(obj: Value, key: Text) !Value {
    if (obj != .object) return invalid;
    return obj.object.get(key) orelse invalid;
}

fn fill(obj: *Value, key: Text, value: Value) !void {
    if (!obj.object.contains(key)) try obj.object.put(key, value);
}

fn gate(g: *Value) !void {
    if (g.* != .object) return invalid;
    try fill(g, "custom_ports", .{ .string = "" });
    try fill(g, "legacy_udp_port_coupling", .{ .bool = false });
}

fn target(t: *Value) !void {
    if (!is(try get(t.*, "kind"), "node")) return;
    // Only v1 permits node_id:"" beside a stable identity. B02 rejects
    // an identity-only target when the identity is blank or absent.
    if (t.object.get("node_id")) |id| {
        if (is(id, "")) _ = t.object.orderedRemove("node_id");
    }
}

const tree_keys = [_]Text{ "rules", "default_target", "outbound_order", "global_ack", "global_ack_digest" };

fn tree(arena: Allocator, card: *Value, kernel: bool) !void {
    if (card.* != .object) return invalid;
    if (kernel) {
        for (tree_keys) |key| if (card.object.contains(key)) return invalid;
        var main = std.json.ObjectMap.init(arena);
        try main.put("kind", .{ .string = "main" });
        try card.object.put("default_target", .{ .object = main });
        try card.object.put("rules", .{ .array = std.json.Array.init(arena) });
    }
    try target(card.object.getPtr("default_target") orelse return invalid);
    const rules = try get(card.*, "rules");
    if (rules != .array) return invalid;
    for (rules.array.items) |*r| {
        if (r.* != .object) return invalid;
        try target(r.object.getPtr("target") orelse return invalid);
        try fill(r, "port", .{ .string = "" });
    }
    if (!card.object.contains("outbound_order")) {
        var order = try std.json.Array.initCapacity(arena, 3);
        for ([_]Text{ "direct", "block", "main" }) |key| order.appendAssumeCapacity(.{ .string = key });
        try card.object.put("outbound_order", .{ .array = order });
    }
    try fill(card, "global_ack", .{ .bool = false });
    try fill(card, "global_ack_digest", .{ .string = "" });
}

fn device(arena: Allocator, card: *Value, kernel: bool) !void {
    if (card.* != .object) return invalid;
    if (kernel) {
        if (card.object.contains("gate") or card.object.contains("port_slot")) return invalid;
        const mode = profile.number(try get(card.*, "mode")) orelse return invalid;
        const policy = try get(card.*, "outbound_policy");
        if (!is(policy, "pin_main") and !is(policy, "follow_shunt")) return invalid;
        if (mode == 7) try card.object.put("mode", .{ .integer = 2 });
        if (mode == 0) try card.object.put("outbound_policy", .{ .string = "pin_main" });
        var g = std.json.ObjectMap.init(arena);
        try g.put("ingress_mode", .{ .string = "chnroute" });
        for ([_]Text{ "ports", "custom_ports", "udp", "quic_block", "legacy_udp_port_coupling" }) |key| {
            if (card.object.fetchOrderedRemove(key)) |entry| try g.put(key, entry.value);
        }
        try card.object.put("gate", .{ .object = g });
    } else {
        if (card.object.contains("mode") or card.object.contains("outbound_policy")) return invalid;
        try card.object.put("mode", .{ .integer = 7 });
        try card.object.put("outbound_policy", .{ .string = "pin_main" });
    }
    try gate(card.object.getPtr("gate") orelse return invalid);
    try fill(card, "port_slot", .null);
    var m = std.json.ObjectMap.init(arena);
    try m.put("id", .{ .string = "m0" });
    try m.put("label", .{ .string = "" });
    try m.put("enabled", .{ .bool = true });
    for ([_]Text{ "match_mode", "ip", "mac", "mac_hint", "ipv6_mode" }) |key| {
        if (card.object.fetchOrderedRemove(key)) |entry| try m.put(key, entry.value);
    }
    var members = try std.json.Array.initCapacity(arena, 1);
    members.appendAssumeCapacity(.{ .object = m });
    try card.object.put("members", .{ .array = members });
    try tree(arena, card, kernel);
}

// A retired top-level hint never overrides a required nested ingress.
// Recognize only the known spellings, not arbitrary objects or new modes.
fn knownIngress(hint: Value) bool {
    if (profile.number(hint)) |n| return n == 1 or n == 2 or n == 5;
    for ([_]Text{ "chnroute", "on_demand", "ondemand", "gfwlist", "all", "global", "1", "2", "5" }) |s| {
        if (is(hint, s)) return true;
    }
    return false;
}

pub fn convert(arena: Allocator, raw: Value) !Value {
    if (profile.number(try get(raw, "version")) != 1 or raw.object.contains("devices")) return invalid;
    const fallback = try get(raw, "default_acl_mode");
    const direct = profile.number(fallback) == 0 or is(fallback, "0");
    if (!direct and !is(fallback, "follow")) return invalid;
    var root = try profile.cloneValue(arena, raw);
    if (root.object.fetchOrderedRemove("ingress_mode")) |hint| {
        if (!knownIngress(hint.value)) return invalid;
    }
    const kernels = (root.object.fetchOrderedRemove("kernel_cards") orelse return invalid).value;
    const xrays = (root.object.fetchOrderedRemove("xray_cards") orelse return invalid).value;
    if (kernels != .array or xrays != .array) return invalid;
    var devices = try std.json.Array.initCapacity(arena, kernels.array.items.len + xrays.array.items.len);
    var any_enabled = false;
    for (kernels.array.items) |*card| {
        try device(arena, card, true);
        const enabled = try get(card.*, "enabled");
        if (enabled != .bool) return invalid;
        any_enabled = any_enabled or enabled.bool;
        devices.appendAssumeCapacity(card.*);
    }
    for (xrays.array.items) |*card| {
        try device(arena, card, false);
        devices.appendAssumeCapacity(card.*);
    }
    try root.object.put("devices", .{ .array = devices });
    try root.object.put("version", .{ .integer = profile.version });
    try root.object.put("default_acl_mode", if (direct and any_enabled) .{ .integer = 0 } else .{ .string = "follow" });
    try fill(&root, "rev", .{ .integer = 1 });
    try fill(&root, "updated_at", .{ .integer = 0 });
    try gate(root.object.getPtr("default_gate") orelse return invalid);
    try tree(arena, root.object.getPtr("remaining_xray") orelse return invalid, false);
    const checked = try profile.validateValue(arena, root);
    return checked.profiles orelse invalid;
}

const sample =
    \\{"version":1,"default_acl_mode":"0","blacklist_policy":"after_user_rules",
    \\ "default_gate":{"ports":"common","ingress_mode":"all","udp":true,"quic_block":false},
    \\ "kernel_cards":[
    \\  {"id":"old","enabled":true,"mode":7,"outbound_policy":"follow_shunt","ip":"192.0.2.9",
    \\   "match_mode":"ip_mac","mac":"02:00:00:00:00:ab","mac_hint":"memo","ipv6_mode":"skip",
    \\   "ports":"443","udp":true,"quic_block":false,"legacy_udp_port_coupling":true},
    \\  {"id":"off","enabled":false,"mode":0,"outbound_policy":"follow_shunt","ip":"192.0.2.0/24",
    \\   "match_mode":"ip","ipv6_mode":"skip","ports":"all","udp":false,"quic_block":false}],
    \\ "xray_cards":[{"id":"tv","enabled":true,"mac":"02:00:00:00:00:0b","match_mode":"mac","ipv6_mode":"mac",
    \\   "gate":{"ports":"all","ingress_mode":"on_demand","udp":true,"quic_block":true},"port_slot":3348,
    \\   "rules":[{"id":"test","enabled":false,"match_type":"any","network":"tcp",
    \\             "target":{"kind":"node","node_id":"","identity":"keep"}}],"default_target":{"kind":"direct"}}],
    \\ "remaining_xray":{"rules":[],"default_target":{"kind":"main"}}}
;

test "demo snapshot is deterministic, ordered and detached from the source" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    const raw = try std.json.parseFromSliceLeaky(Value, a, sample, .{});
    const original = try std.json.Stringify.valueAlloc(a, raw, .{});
    const got = try convert(a, raw);
    try std.testing.expectEqualStrings(original, try std.json.Stringify.valueAlloc(a, raw, .{}));
    try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, got, .{}), try std.json.Stringify.valueAlloc(a, try convert(a, raw), .{}));
    try std.testing.expectEqual(1, (try get(got, "rev")).integer);
    try std.testing.expectEqual(0, (try get(got, "updated_at")).integer);
    try std.testing.expectEqual(0, (try get(got, "default_acl_mode")).integer);
    const devices = (try get(got, "devices")).array.items;
    try std.testing.expectEqual(3, devices.len);
    try std.testing.expectEqual(2, (try get(devices[0], "mode")).integer);
    try std.testing.expect(is(try get(devices[0], "outbound_policy"), "follow_shunt"));
    const m0 = (try get(devices[0], "members")).array.items[0];
    try std.testing.expect(is(try get(m0, "mac"), "02:00:00:00:00:AB"));
    try std.testing.expect(is(try get(m0, "mac_hint"), "memo"));
    try std.testing.expect(is(try get(m0, "ipv6_mode"), "skip"));
    try std.testing.expect((try get(try get(devices[0], "gate"), "legacy_udp_port_coupling")).bool);
    try std.testing.expect(is(try get(devices[1], "outbound_policy"), "pin_main"));
    try std.testing.expectEqual(7, (try get(devices[2], "mode")).integer);
    try std.testing.expectEqual(3348, (try get(devices[2], "port_slot")).integer);
    const r = (try get(devices[2], "rules")).array.items[0];
    try std.testing.expect(!(try get(r, "enabled")).bool);
    try std.testing.expect(is(try get(r, "port"), ""));
    const t = try get(r, "target");
    try std.testing.expect(is(try get(t, "identity"), "keep") and !t.object.contains("node_id"));

    const old = &(try get(raw, "kernel_cards")).array.items[0];
    try old.object.put("enabled", .{ .bool = false });
    try std.testing.expect(is(try get(try convert(a, raw), "default_acl_mode"), "follow"));
    try std.testing.expect((try get(devices[0], "enabled")).bool);
    try std.testing.expectError(invalid, convert(a, got));
}

test "v1 refuses mixed fields and malformed values before they can be discarded" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    const raw = try std.json.parseFromSliceLeaky(Value, a, sample, .{});
    const old = (try get(raw, "kernel_cards")).array.items;
    const xray = &(try get(raw, "xray_cards")).array.items[0];
    for ([_]Text{ "port_slot", "gate", "rules", "default_target", "outbound_order", "global_ack", "global_ack_digest" }) |key| {
        try old[0].object.put(key, .null);
        try std.testing.expectError(invalid, convert(a, raw));
        _ = old[0].object.orderedRemove(key);
    }
    try xray.object.put("mode", .{ .integer = 7 });
    try std.testing.expectError(invalid, convert(a, raw));
    _ = xray.object.orderedRemove("mode");
    try old[1].object.put("outbound_policy", .{ .string = "future" });
    try std.testing.expectError(invalid, convert(a, raw));
    try old[1].object.put("outbound_policy", .{ .string = "pin_main" });
    _ = old[0].object.orderedRemove("mac");
    try old[0].object.put("mac_hint", .{ .string = "02:00:00:00:00:ab" });
    try std.testing.expectError(invalid, convert(a, raw));
}

test "nested ingress is authoritative and malformed legacy hints are not silently discarded" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    var raw = try std.json.parseFromSliceLeaky(Value, a, sample, .{});
    try raw.object.put("ingress_mode", .{ .integer = 2 });
    try raw.object.put("rev", .{ .integer = 0 });
    const got = try convert(a, raw);
    try std.testing.expectEqual(0, (try get(got, "rev")).integer);
    try std.testing.expect(!got.object.contains("ingress_mode"));
    try std.testing.expect(is(try get(try get(got, "default_gate"), "ingress_mode"), "all"));
    try raw.object.put("ingress_mode", .{ .string = "unknown" });
    try std.testing.expectError(invalid, convert(a, raw));
    _ = raw.object.orderedRemove("ingress_mode");
    _ = raw.object.getPtr("default_gate").?.object.orderedRemove("ingress_mode");
    try std.testing.expectError(invalid, convert(a, raw));
}
