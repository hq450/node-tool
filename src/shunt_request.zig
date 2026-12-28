//! B27. Parse the original frame body before jq can coalesce duplicate keys.
//! Only identity/size metadata is returned. Never echo uploaded data here.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const profile = @import("shunt_profile.zig");
const migration = @import("shunt_migration.zig");
const eq = ctx.eq;

fn idOk(t: ctx.Text) bool {
    if (t.len == 0 or t.len > 64) return false;
    for (t) |b| if (!std.ascii.isAlphanumeric(b) and b != '-' and b != '_') return false;
    return true;
}

pub fn check(a: ctx.Allocator, bytes: ctx.Text, in: ctx.Value, out: *std.Io.Writer) !void {
    if (bytes.len > 1024 * 1024 or in != .object) return error.InvalidRequest;
    const method = try ctx.read(in, "method", "");
    const id = try ctx.read(in, "requestId", "");
    if (!idOk(id)) return error.InvalidRequest;
    const preset = eq(method, "readPreset") or eq(method, "savePreset") or eq(method, "deletePreset");
    const load = eq(method, "loadProfiles");
    const status = eq(method, "getApplyStatus");
    const probe_groups = eq(method, "probeGroups");
    const override_group = eq(method, "overrideGroup");
    const commit = eq(method, "saveProfiles") or eq(method, "applyChanges");
    const doc = commit or eq(method, "planChanges");
    if (!preset and !doc and !load and !status and !probe_groups and !override_group and !eq(method, "discardDraft")) return error.InvalidRequest;
    const has_main_node_id = in.object.contains("mainNodeId");
    const base_expected: usize = if (preset or override_group) 4 else if (load or status or probe_groups) 2 else if (commit) 6 else if (doc) 4 else 3;
    const expected_count: usize = base_expected + if (doc and has_main_node_id) @as(usize, 1) else @as(usize, 0);
    if (in.object.count() != expected_count) return error.InvalidRequest;
    if (override_group) {
        const gid = try ctx.read(in, "groupId", "");
        const tgt = try ctx.read(in, "targetTag", "");
        if (!idOk(gid)) return error.InvalidRequest;
        if (tgt.len > 0) {
            if (!std.mem.startsWith(u8, tgt, "proxy") or !profile.positiveId(tgt[5..])) return error.InvalidRequest;
        }
    } else if (!load and !status and !probe_groups) {
        const base = profile.number(try ctx.required(in, "baseRev")) orelse return error.InvalidRevision;
        if (preset) {
            const row = try ctx.required(in, "preset");
            if (row != .object or !idOk(try ctx.read(row, "id", ""))) return error.InvalidRequest;
            if (!eq(method, "savePreset") and row.object.count() != 1) return error.InvalidRequest;
        }
        if (doc) {
            if (has_main_node_id) {
                const mid = try ctx.read(in, "mainNodeId", "");
                if (!profile.positiveId(mid)) return error.InvalidRequest;
            }
            const body = try ctx.required(in, "profiles");
            if ((try profile.validateValue(a, body)).status != .ok or profile.number(try ctx.required(body, "rev")) != base)
                return error.InvalidRequest;
        }
        if (commit) {
            for ([_]ctx.Text{ "planId", "candidateDigest" }) |name| {
                const hash = try ctx.read(in, name, "");
                if (hash.len != 71 or !std.mem.startsWith(u8, hash, "sha256:")) return error.InvalidRequest;
                for (hash[7..]) |c| if (!std.ascii.isHex(c)) return error.InvalidRequest;
            }
        }
    }
    try std.json.Stringify.value(.{ .method = method, .requestId = id, .size = bytes.len, .digest = (try migration.digest(a, bytes))[7..], .intent = (try migration.canonicalDigest(a, in))[7..] }, .{}, out);
    try out.writeByte('\n');
}
