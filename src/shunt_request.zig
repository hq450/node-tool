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
    const activate = eq(method, "confirmMigration");
    const load = eq(method, "loadProfiles");
    const status = eq(method, "getApplyStatus");
    const commit = eq(method, "saveProfiles") or eq(method, "applyChanges");
    const doc = commit or eq(method, "planChanges");
    if (!activate and !doc and !load and !status and !eq(method, "discardDraft")) return error.InvalidRequest;
    if (in.object.count() != @as(usize, if (activate) 5 else if (load or status) 2 else if (commit) 6 else if (doc) 4 else 3)) return error.InvalidRequest;
    if (!load and !status) {
        const base = profile.number(try ctx.required(in, "baseRev")) orelse return error.InvalidRevision;
        if (activate) {
            const bridge = try ctx.read(in, "bridge", "");
            if (!@import("shunt_dual.zig").validBridge(bridge)) return error.InvalidScope;
            const hash = try ctx.read(in, "planId", "");
            if (hash.len != 71 or !std.mem.startsWith(u8, hash, "sha256:")) return error.InvalidRequest;
            for (hash[7..]) |c| if (!std.ascii.isHex(c)) return error.InvalidRequest;
        }
        if (doc) {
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
