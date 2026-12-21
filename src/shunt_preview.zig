//! Compile both sides independently. These operations never save a draft,
//! issue a service command, or trust a precomputed plan from the client.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const planner = @import("shunt_plan.zig");
const token = @import("shunt_confirmation.zig");
const tracer = @import("shunt_trace.zig");
const profile = @import("shunt_profile.zig");
const Allocator = ctx.Allocator;
const Value = ctx.Value;
const Text = ctx.Text;
const eq = ctx.eq;
pub const Operation = enum { preview, confirm, trace };

fn fields(input: Value, keys: []const Text) !void {
    if (input != .object) return error.InvalidContext;
    for (input.object.keys()) |k| {
        for (keys) |allowed| {
            if (eq(allowed, k)) break;
        } else return error.InvalidContext;
    }
}

fn queries(input: Value) ![]const Value {
    const list = input.object.get("queries") orelse return &.{};
    if (list != .array or list.array.items.len > 256) return error.InvalidQuery;
    return list.array.items;
}

fn traceable(p: *const planner.Plan) bool {
    if (!p.routingCompiled) return false;
    for (p.errors) |e| {
        if (eq(e.code, "migration_missing") or eq(e.code, "migration_mismatch") or
            eq(e.code, "main_unavailable") or eq(e.code, "invalid_chain") or
            eq(e.code, "chain_endpoint") or eq(e.code, "slot_exhausted") or
            eq(e.code, "chain_same_server") or eq(e.code, "chain_same_source") or eq(e.code, "unsupported_node") or
            eq(e.code, "sidecar_unavailable")) return false;
    }
    return true;
}

fn send(value: anytype, out: *std.Io.Writer) !bool {
    var buf: [2048]u8 = undefined;
    var size = std.Io.Writer.Discarding.init(&buf);
    try std.json.Stringify.value(value, .{}, &size.writer);
    if (size.fullCount() > profile.max_input) return error.TooLarge;
    try std.json.Stringify.value(value, .{}, out);
    try out.writeByte('\n');
    return value.ok;
}

fn packet(a: Allocator, built: *const planner.Compiled, raw: Value) !tracer.Result {
    if (built.xray_lists) |lists| {
        if (raw != .object or raw.object.contains("xrayLists")) return error.InvalidQuery;
        var q = try raw.object.cloneWithAllocator(a);
        try q.put("xrayLists", lists);
        return tracer.trace(a, &built.plan, .{ .object = q });
    }
    return tracer.trace(a, &built.plan, raw);
}

fn traceOnly(a: Allocator, input: Value, out: *std.Io.Writer) !bool {
    try fields(input, &.{ "snapshot", "queries" });
    const items = try queries(input);
    if (items.len == 0) return error.InvalidQuery;
    const built = try planner.build(a, try token.snapshot(a, try ctx.required(input, "snapshot")));
    const p = switch (built) {
        .failure => |issue| {
            try issue.write(out);
            return false;
        },
        .compiled => |compiled| compiled.plan,
    };
    var results: std.ArrayList(tracer.Result) = .empty;
    if (traceable(&p)) {
        for (items) |q| try results.append(a, try packet(a, &built.compiled, q));
    }
    return send(.{ .ok = p.ok, .traces = results.items, .errors = p.errors, .warnings = p.warnings }, out);
}

fn fail(err: anyerror, out: *std.Io.Writer) !bool {
    const issue = switch (err) {
        error.InvalidQuery => profile.Result.failure(.corrupted, "invalid_query", "试算请求字段无效或超过 256 条。"),
        error.InvalidCatalog => profile.Result.failure(.corrupted, "invalid_catalog", "无法核实节点和规则库目录。"),
        error.InvalidSlots => profile.Result.failure(.corrupted, "invalid_slots", "无法核实监听槽位。"),
        error.InvalidRevision => profile.Result.failure(.corrupted, "invalid_revision", "无法核实基础修订或编辑代次。"),
        error.InvalidRunning => profile.Result.failure(.corrupted, "invalid_running", "缺少有效运行快照，不能以候选代替。"),
        error.OutOfMemory, error.TooLarge => profile.Result.failure(.@"error", "too_large", "预览或试算超出资源保护上限。"),
        else => profile.Result.failure(.corrupted, "invalid_context", "快照字段、主模式或能力信息无效。"),
    };
    try issue.write(out);
    return false;
}

const diff = @import("shunt_plan_diff.zig");
const TracePair = struct { running: ?tracer.Result, candidate: tracer.Result };
const labels = [_]Text{
    "Tier 0 · 无需重载服务",
    "Tier 1 · 仅更新 Xray 路由",
    "Tier 2 · 局部调整防火墙、静态集合或出站",
    "Tier 3 · 更新 DNS 或域名投射及相关服务",
    "Tier 4 · 需受控重启代理核心",
};

fn integer(doc: Value, key: Text) !i64 {
    return profile.number(try ctx.required(doc, key)) orelse error.InvalidRevision;
}

fn preview(a: Allocator, input: Value, output: *std.Io.Writer, confirming: bool) !bool {
    try fields(input, &.{ "baseRev", "appliedRev", "savedRev", "editGeneration", "running", "candidate", "legacyRunning", "queries", "confirmation", "stats", "trafficStats", "telemetry", "ui", "pagePreferences", "skin" });
    const base = try integer(input, "baseRev");
    const generation = if (input.object.contains("editGeneration")) try integer(input, "editGeneration") else 0;
    const legacy = try ctx.flag(input, "legacyRunning", false);
    if (legacy == input.object.contains("running")) return error.InvalidRunning;
    const candidate = try token.snapshot(a, try ctx.required(input, "candidate"));
    const next = switch (try planner.build(a, candidate)) {
        .compiled => |c| c,
        .failure => |issue| {
            try issue.write(output);
            return false;
        },
    };
    const current = try token.stamp(a, candidate, &next);
    const live = if (!legacy) try token.snapshot(a, try ctx.required(input, "running")) else Value.null;
    const previous: ?planner.Compiled = if (legacy) null else switch (try planner.build(a, live)) {
        .compiled => |c| c,
        .failure => return error.InvalidRunning,
    };
    var log = ctx.Log{ .arena = a };
    try log.errors.appendSlice(a, next.plan.errors);
    try log.warnings.appendSlice(a, next.plan.warnings);
    const risks = try token.risks(a, &next, candidate, current, &log);
    var proposed: ?token.Confirmation = null;
    var changes: ?diff.Change = null;
    var conflict = false;
    if (previous) |*running| {
        if (!running.plan.ok or !running.plan.routingCompiled) try log.fail(.{
            .code = "running_blocked",
            .message = "运行版计划未通过核验，不以缺失产物推断更新等级。",
        });
        if (next.plan.profileRev != base or running.plan.profileRev > base or
            (input.object.contains("savedRev") and try integer(input, "savedRev") != base) or
            (input.object.contains("appliedRev") and try integer(input, "appliedRev") != running.plan.profileRev))
        {
            conflict = true;
            try log.fail(.{ .code = "revision_conflict", .message = "修订号与运行版或草稿基础不一致，请重新读取并预览。" });
        }
        if (running.plan.ok and next.plan.ok and running.plan.routingCompiled and next.plan.routingCompiled) {
            const before = try token.stamp(a, live, running);
            changes = try diff.compare(a, running, &next, before, current);
            if (log.errors.items.len == 0) proposed = try token.Confirmation.create(a, base, generation, &running.plan, &next.plan, before, current);
        }
    } else try log.fail(.{ .code = "legacy_running_unverified", .message = "只有旧版快照，没有可核验的运行版 v2。仅供诊断，不发放确认凭据。" });

    const verify = confirming or input.object.contains("confirmation");
    if (verify) {
        const supplied = input.object.get("confirmation") orelse Value.null;
        if (proposed == null or !proposed.?.matches(supplied)) {
            conflict = true;
            proposed = null;
            try log.fail(.{ .code = "stale_confirmation", .message = "原确认不存在、已失效或与当前上下文不一致，请重新预览。" });
        }
    }

    const items = try queries(input);
    var traces: std.ArrayList(TracePair) = .empty;
    if (traceable(&next.plan) and (previous == null or traceable(&previous.?.plan))) {
        for (items) |q| {
            const split = q == .object and (q.object.contains("running") or q.object.contains("candidate"));
            if (split) try fields(q, &.{ "running", "candidate" });
            const result = try packet(a, &next, if (split) try ctx.required(q, "candidate") else q);
            const prior = if (previous) |*old| try packet(a, old, if (split) try ctx.required(q, "running") else q) else null;
            try traces.append(a, .{ .running = prior, .candidate = result });
        }
    }
    const tier: ?u8 = if (changes) |c| c.tier else null;
    const ok = proposed != null;
    const status: Text = if (conflict) "conflict" else if (!ok) "blocked" else if (verify) "confirmed" else "preview";
    return send(.{
        .ok = ok,
        .status = status,
        .offline = true,
        .conflict = conflict,
        .confirmed = verify and ok,
        .baseRev = base,
        .editGeneration = generation,
        .candidateDigest = current.binding,
        .catalogRev = current.catalogRev,
        .rulesetRev = next.plan.rulesetRev,
        .planId = if (proposed) |proof| proof.planId else null,
        .confirmation = proposed,
        .tier = tier,
        .tierLabel = if (tier) |t| labels[t] else "运行证据不足或计划无效，不能判定重载等级",
        .needsRestart = tier == 4,
        .mayInterruptConnections = tier == null or tier.? != 0,
        .hotReloadVerified = false,
        .executionNote = if (tier == 0) @as(Text, "无需重载服务。") else "等级仅供预估，尚未验证热更新能力，实际应用可能需要重启。",
        .hasAnyDiff = if (changes) |c| c.hasAnyDiff else null,
        .actions = if (changes) |c| c.actions else null,
        .changedServices = if (changes) |c| c.changedServices else &.{},
        .affectedDevices = if (changes) |c| c.affectedDevices else &.{},
        .changedRuleCount = if (changes) |c| c.changedRuleCount else null,
        .errors = log.errors.items,
        .warnings = log.warnings.items,
        .risks = risks,
        .quota = next.plan.resources,
        .traces = traces.items,
        .runningPlan = if (previous) |*old| &old.plan else null,
        .candidatePlan = &next.plan,
    }, output);
}

pub fn run(a: Allocator, input: Value, out: *std.Io.Writer, op: Operation) !bool {
    const result = if (op == .trace) traceOnly(a, input, out) else preview(a, input, out, op == .confirm);
    return result catch |err| switch (err) {
        error.WriteFailed => error.WriteFailed,
        else => fail(err, out),
    };
}

test {
    _ = tracer;
    _ = token;
    _ = diff;
}
