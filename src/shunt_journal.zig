//! B24. The host holds the apply lock across service calls. A separate
//! directory lock serializes individual journal operations. Only a single
//! head rename publishes the applied generation, revision and slot table.
const std = @import("std");
const archive = @import("shunt_archive.zig");
const ctx = @import("shunt_plan_context.zig");
const plan = @import("shunt_plan.zig");
const auth = @import("shunt_confirmation.zig");
const profile = @import("shunt_profile.zig");
const posix = std.posix;
const Text = ctx.Text;
const Value = ctx.Value;
const Allocator = ctx.Allocator;
const eq = ctx.eq;
const required = ctx.required;
const Dir = std.fs.Dir;

pub const Ref = struct {
    rev: i64,
    key: Text,
    binding: Text,
};
pub const Head = struct {
    version: u8 = 1,
    saved: Ref,
    applied: Ref,
    previous: ?Ref = null,
    commitId: Text = "",
};
const Binding = struct {
    requestId: Text,
    baseRev: i64,
    planId: Text,
    candidateDigest: Text,
    intent: Text,
};
const Txn = struct {
    request: Binding,
    last_good: Ref,
    candidate: Ref,
    previousCommit: Text,
    tier: u8,
    steps: []const Text,
    completed: usize = 0,
    phase: Text = "prepared",
    failure: ?Text = null,
};
const Receipt = struct {
    requestId: Text,
    baseRev: i64,
    planId: Text,
    candidateDigest: Text,
    intent: Text,
    status: Text,
    tier: u8,
    savedRev: i64,
    appliedRev: i64,
    affectedServices: []const Text,
    recovery: ?Text = null,
    message: Text,
    ok: bool,
    done: bool = true,
};
const max_bytes = 2 * profile.max_input;

fn safeDir(path: Text) !Dir {
    // The production host resolves /koolshare's physical location first.
    if (!(std.mem.startsWith(u8, path, "/tmp/") or std.mem.startsWith(u8, path, "/jffs/") or
        std.mem.startsWith(u8, path, "/data/")) or !std.mem.endsWith(u8, path, "/shunt-ledger")) return error.UnsafePath;
    var parent = try std.fs.openDirAbsolute("/", .{ .iterate = true });
    errdefer parent.close();
    var parts = std.mem.splitScalar(u8, path[1..], '/');
    while (parts.next()) |part| {
        if (part.len == 0 or eq(part, ".") or eq(part, "..") or std.mem.indexOfAny(u8, part, "\x00\r\n") != null or
            eq(part, "upload") or eq(part, "mnt")) return error.UnsafePath;
        const sub = try parent.openDir(part, .{ .iterate = true, .no_follow = true });
        parent.close();
        parent = sub;
    }
    const st = try posix.fstat(parent.fd);
    if ((st.mode & 0o777) != 0o700 or st.uid != std.os.linux.geteuid()) return error.UnsafePath;
    try posix.flock(parent.fd, posix.LOCK.EX | posix.LOCK.NB);
    return parent;
}

fn isId(t: Text) bool {
    if (t.len == 0 or t.len > 64) return false;
    for (t) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_') return false;
    return true;
}

pub fn syncFd(fd: posix.fd_t) !void {
    // Some embedded filesystems reject directory fsync. Never assert or
    // report a durable commit when that happens.
    while (true) switch (posix.errno(std.os.linux.fsync(fd))) {
        .SUCCESS => return,
        .INTR => continue,
        else => return error.SyncFailed,
    };
}

pub const Store = struct {
    a: Allocator,
    dir: Dir,

    pub fn path(s: Store, prefix: Text, id: Text) !Text {
        if (!isId(id)) return error.InvalidKey;
        return std.fmt.allocPrint(s.a, "{s}-{s}.json", .{ prefix, id });
    }

    pub fn read(s: Store, comptime T: type, file: Text) !?T {
        return s.readChecked(T, file, null);
    }

    fn readChecked(s: Store, comptime T: type, file: Text, key: ?Text) !?T {
        const bytes = (try s.bytesFor(file)) orelse return null;
        const record = try std.json.parseFromSliceLeaky(struct { digest: Text, data: T }, s.a, bytes, .{});
        // Check both the envelope and the caller's generation reference
        // against the same freshly serialized data. Never trust either alone.
        const actual = try auth.hash(s.a, record.data);
        if (!eq(record.digest, actual)) return error.CorruptRecord;
        if (key) |expected| {
            if (!eq(actual["sha256:".len..], expected)) return error.MismatchedGeneration;
        }
        return record.data;
    }

    pub fn bytesFor(s: Store, file: Text) !?Text {
        const fd = posix.openat(s.dir.fd, file, .{ .ACCMODE = .RDONLY, .CLOEXEC = true, .NOFOLLOW = true, .NONBLOCK = true }, 0) catch |e| switch (e) {
            error.FileNotFound => return null,
            else => return e,
        };
        const f = std.fs.File{ .handle = fd };
        defer f.close();
        const st = try posix.fstat(fd);
        if (!posix.S.ISREG(st.mode) or st.nlink != 1 or (st.mode & 0o777) != 0o600 or st.uid != std.os.linux.geteuid() or
            st.size <= 0 or st.size > max_bytes) return error.BadRecord;
        const bytes = try s.a.alloc(u8, @intCast(st.size));
        if (try f.readAll(bytes) != bytes.len) return error.BadRecord;
        return bytes;
    }

    pub fn write(s: Store, file: Text, data: anytype) !void {
        const bytes = try std.json.Stringify.valueAlloc(s.a, .{ .digest = try auth.hash(s.a, data), .data = data }, .{});
        return s.replace(s.dir, file, bytes);
    }

    pub fn replace(s: Store, dest: Dir, file: Text, bytes: Text) !void {
        if (bytes.len > max_bytes) return error.TooLarge;
        // This name is private to the locked directory. Never open a stale
        // temporary with truncation or follow a link.
        s.dir.deleteFile(".publishing") catch |e| if (e != error.FileNotFound) return e;
        const f = try s.dir.createFile(".publishing", .{ .read = true, .exclusive = true, .mode = 0o600 });
        defer f.close();
        errdefer s.dir.deleteFile(".publishing") catch {};
        try f.writeAll(bytes);
        try syncFd(f.handle);
        try f.seekTo(0);
        var buf: [4096]u8 = undefined;
        var tail: Text = bytes;
        while (tail.len > 0) {
            const n = try f.read(buf[0..@min(tail.len, buf.len)]);
            if (n == 0 or !eq(buf[0..n], tail[0..n])) return error.ReadbackFailed;
            tail = tail[n..];
        }
        try posix.renameat(s.dir.fd, ".publishing", dest.fd, file);
        try syncFd(dest.fd);
        if (dest.fd != s.dir.fd) try syncFd(s.dir.fd);
    }

    pub fn validate(s: Store, ref: Ref) !Value {
        const gen = (try s.readChecked(Value, try s.path("generation", ref.key), ref.key)) orelse return error.MissingGeneration;
        const snapshot = try required(gen, "snapshot");
        const rev = profile.number(try required(try required(snapshot, "profiles"), "rev")) orelse return error.MismatchedGeneration;
        if (rev != ref.rev or !eq(try ctx.read(gen, "binding", ""), ref.binding)) return error.MismatchedGeneration;
        return gen;
    }

    pub fn generation(s: Store, in: Value) !Ref {
        return s.materializeGeneration(in, false);
    }

    pub fn draftGeneration(s: Store, in: Value) !Ref {
        return s.materializeGeneration(in, true);
    }

    fn materializeGeneration(s: Store, in: Value, allow_partial: bool) !Ref {
        const snap = try auth.snapshot(s.a, try required(in, "snapshot"));
        const options = try required(in, "options");
        if (options != .object) return error.InvalidOptions;
        const compiled = switch (try plan.build(s.a, snap)) {
            .failure => return error.InvalidCandidate,
            .compiled => |c| c,
        };
        if (!compiled.plan.ok or !compiled.plan.routingCompiled) {
            if (!allow_partial or compiled.plan.errors.len == 0) return error.InvalidCandidate;
            for (compiled.plan.errors) |e| {
                if (!isRecoverableDraftError(e.code)) return error.InvalidCandidate;
            }
        }
        const stamp = try auth.stamp(s.a, snap, &compiled);
        const payload = .{ .snapshot = snap, .options = options, .slots = compiled.plan.slots, .binding = stamp.binding, .rulesetRev = compiled.plan.rulesetRev };
        // Store JSON values in their decoded form so a readback hashes the
        // exact representation that was written, including optional fields.
        const obj = try std.json.parseFromSliceLeaky(Value, s.a, try std.json.Stringify.valueAlloc(s.a, payload, .{}), .{});
        const ref = Ref{ .rev = compiled.plan.profileRev, .key = (try auth.hash(s.a, obj))[7..], .binding = stamp.binding };
        const file = try s.path("generation", ref.key);
        if (try s.read(Value, file) == null) try s.write(file, obj);
        _ = try s.validate(ref);
        return ref;
    }
};

pub fn isRecoverableDraftError(code: Text) bool {
    return ctx.includes(&.{
        "missing",
        "group_empty",
        "group_fallback_missing",
        "main_group_missing",
        "main_unavailable",
        "chain_endpoint",
        "unsupported_node",
        "unresolved_preset",
        "routing_unresolved",
    }, code);
}

pub fn reply(w: *std.Io.Writer, value: anytype) !void {
    try std.json.Stringify.value(value, .{}, w);
    try w.writeByte('\n');
}
pub fn proof(in: Value, ref: Ref) !void {
    const checks = try required(in, "verified");
    if (checks != .object or !eq(try ctx.read(checks, "key", ""), ref.key)) return error.Unverified;
    for ([_]Text{ "pid", "listeners", "rules", "sets", "dns", "exit", "slots", "files" }) |name|
        if (!try ctx.flag(checks, name, false)) return error.Unverified;
}
fn done(h: Head, t: Txn, status: Text, msg: Text) Receipt {
    const b = t.request;
    const bad = eq(status, "failed_rollback_error");
    return .{ .requestId = b.requestId, .baseRev = b.baseRev, .planId = b.planId, .candidateDigest = b.candidateDigest, .intent = b.intent, .status = status, .ok = eq(status, "applied") or eq(status, "noop"), .savedRev = h.saved.rev, .appliedRev = h.applied.rev, .tier = t.tier, .affectedServices = t.steps, .message = msg, .recovery = if (bad) "recover" else null };
}
fn checkBinding(a: Binding, b: Binding) bool {
    return eq(a.requestId, b.requestId) and a.baseRev == b.baseRev and eq(a.planId, b.planId) and eq(a.candidateDigest, b.candidateDigest) and eq(a.intent, b.intent);
}
fn committed(h: Head, t: Txn) bool {
    return eq(h.commitId, t.request.requestId) and eq(h.applied.key, t.candidate.key);
}
fn liveBinding(a: Allocator, gen: Value, cached: Text, expected: Text) !Text {
    if (eq(expected, cached)) return cached;
    const snap = try auth.snapshot(a, try required(gen, "snapshot"));
    const compiled = switch (try plan.build(a, snap)) {
        .compiled => |c| c,
        .failure => return cached,
    };
    if (!compiled.plan.ok or !compiled.plan.routingCompiled) return cached;
    const st = try auth.stamp(a, snap, &compiled);
    return st.binding;
}

fn conflict(w: *std.Io.Writer) !void {
    return reply(w, .{ .ok = false, .status = "conflict", .message = "请求编号、修订号或候选内容不匹配，请重新预览。" });
}

pub fn gc(s: Store, h: Head) !void {
    // No input path is ever accepted from a journal. A generation is
    // removable only after commit/rollback and receipt publication.
    var it = s.dir.iterate();
    while (try it.next()) |item| {
        if (item.kind != .file or item.name.len != 80 or !std.mem.startsWith(u8, item.name, "generation-") or !std.mem.endsWith(u8, item.name, ".json")) continue;
        const key = item.name[11..75];
        if (eq(key, h.saved.key) or eq(key, h.applied.key) or (h.previous != null and eq(key, h.previous.?.key))) continue;
        for (key) |c| {
            if (!std.ascii.isHex(c)) break;
        } else try s.dir.deleteFile(item.name);
    }
}

pub fn run(a: Allocator, in: Value, dir: Text, w: *std.Io.Writer) !void {
    if (in != .object) return error.InvalidRequest;
    const op = try ctx.read(in, "op", "");
    var s = Store{ .a = a, .dir = try safeDir(dir) };
    defer s.dir.close();
    const managed = std.mem.endsWith(u8, dir, "/configs/fancyss/shunt-ledger");
    if (managed and std.mem.startsWith(u8, op, "catalog-")) return @import("shunt_catalog.zig").run(s, in, op[8..], w);
    if (managed and !eq(op, "state") and !eq(op, "load") and !eq(op, "status") and !eq(op, "pending") and
        (try s.bytesFor("catalog.pending")) != null) return error.RecoveryRequired;
    if (std.mem.startsWith(u8, op, "archive-")) {
        if (!managed) return error.UnsafePath;
        return archive.run(s, in, op[8..], w);
    }
    const state = try s.read(Head, "state.json");
    const pending = try s.read(Txn, "txn.json");
    if (managed and (eq(op, "init") or eq(op, "begin") or eq(op, "commit") or eq(op, "ack") or eq(op, "finalize"))) {
        try archive.guard(s, state, op, in);
    }
    if (eq(op, "seed")) {
        if (state != null or pending != null) return conflict(w);
        return reply(w, try s.generation(in));
    }
    if (eq(op, "init")) {
        if (state != null or pending != null) return conflict(w);
        const first = try s.generation(in);
        try proof(in, first);
        const h = Head{ .saved = if (managed) try archive.attach(s, first) else first, .applied = first };
        try s.write("state.json", h);
        if (managed) try archive.reflect(s, h);
        return reply(w, h);
    }
    var h = state orelse return error.Uninitialized;
    if (h.version != 1 or h.applied.rev > h.saved.rev or (h.saved.rev == h.applied.rev and !eq(h.saved.key, h.applied.key))) return error.InvalidState;
    if (eq(op, "state")) return reply(w, h);
    if (eq(op, "pending")) return reply(w, .{ .pending = pending, .committed = if (pending) |tx| committed(h, tx) else false });
    if (eq(op, "load")) {
        const side = try ctx.read(in, "side", "");
        const ref = if (eq(side, "applied")) h.applied else if (eq(side, "saved")) h.saved else if (eq(side, "last_good") and pending != null) pending.?.last_good else if (eq(side, "candidate") and pending != null) pending.?.candidate else return error.InvalidSide;
        return reply(w, try s.validate(ref));
    }
    if (eq(op, "load-pair")) {
        const applied_doc = try s.validate(h.applied);
        const same_key = eq(h.applied.key, h.saved.key);
        var out_obj = std.json.ObjectMap.init(a);
        try out_obj.put("ok", .{ .bool = true });
        try out_obj.put("sameKey", .{ .bool = same_key });
        try out_obj.put("appliedKey", .{ .string = h.applied.key });
        try out_obj.put("savedKey", .{ .string = h.saved.key });
        try out_obj.put("applied", applied_doc);
        try out_obj.put("saved", if (same_key) Value.null else try s.validate(h.saved));
        return reply(w, Value{ .object = out_obj });
    }
    const id = try ctx.read(in, "requestId", "");
    const file = try s.path("receipt", id);
    const prior = try s.read(Receipt, file);
    if (eq(op, "status")) {
        if (prior) |r| return reply(w, r);
        if (pending) |t| if (eq(id, t.request.requestId)) {
            if (t.failure) |msg| return reply(w, done(h, t, "failed_rollback_error", msg));
            return reply(w, .{ .done = false, .requestId = id, .stage = t.phase, .appliedRev = h.applied.rev, .savedRev = h.saved.rev });
        };
        return reply(w, .{ .done = false, .requestId = id, .stage = "unknown" });
    }
    if (eq(op, "begin")) {
        const c = try std.json.parseFromValueLeaky(auth.Confirmation, a, try required(in, "confirmation"), .{});
        // A request ID is idempotent only for exactly this dispatch, including
        // resolver changes and restart intent outside the profile digest.
        const intent = try @import("shunt_migration.zig").canonicalDigest(a, in);
        const b = Binding{ .intent = intent, .requestId = id, .baseRev = c.baseRev, .planId = c.planId, .candidateDigest = c.candidateDigest };
        if (prior) |r| {
            if (!eq(r.intent, intent) or !eq(id, r.requestId) or r.baseRev != b.baseRev or !eq(r.planId, b.planId) or !eq(r.candidateDigest, b.candidateDigest)) return conflict(w);
            return reply(w, r);
        }
        if (pending != null) return conflict(w);
        if (c.baseRev != h.saved.rev or c.appliedRev != h.applied.rev) return conflict(w);
        const applied_gen = try s.validate(h.applied);
        const candidate = try s.validate(h.saved);
        const applied_binding = try liveBinding(a, applied_gen, h.applied.binding, c.runningDigest);
        const saved_binding = try liveBinding(a, candidate, h.saved.binding, c.candidateDigest);
        const pid = try auth.hash(a, .{ .purpose = "fancyss/shunt-preview/1", .base = c.baseRev, .generation = c.editGeneration, .running = applied_binding, .candidate = saved_binding });
        if (!eq(pid, b.planId) or !eq(c.candidateDigest, saved_binding) or !eq(c.runningDigest, applied_binding)) return conflict(w);
        const opts = try required(in, "policy");
        if (!eq(try @import("shunt_migration.zig").canonicalDigest(a, opts), try @import("shunt_migration.zig").canonicalDigest(a, try required(candidate, "options")))) return conflict(w);
        const tier = try ctx.count(try required(in, "tier"));
        if (tier > 4) return error.InvalidTier;
        const steps = try std.json.parseFromValueLeaky([]const Text, a, try required(in, "steps"), .{});
        var rank: usize = 0;
        const names = [_]Text{ "cron", "static", "firewall", "dns", "routing", "restart" };
        for (steps) |step| {
            const n = for (names, 1..) |name, k| {
                if (eq(step, name)) break k;
            } else return error.InvalidStep;
            if ((tier == 0 and n != 1) or (tier == 1 and n != 1 and n != 5) or (tier == 2 and n == 4)) return error.InvalidStep;
            if (n <= rank or (tier == 4 and n != 1 and n != 6) or (tier < 4 and n == 6)) return error.InvalidStep;
            rank = n;
        }
        if ((tier == 4 and rank != 6) or (tier > 0 and rank <= 1)) return error.InvalidStep;
        const t = Txn{ .request = b, .last_good = h.applied, .candidate = h.saved, .previousCommit = h.commitId, .tier = @intCast(tier), .steps = steps };
        if (steps.len == 0 and eq(h.saved.key, h.applied.key)) {
            const r = done(h, t, "noop", "运行配置没有变化。");
            try s.write(file, r);
            return reply(w, r);
        }
        try s.write("txn.json", t);
        return reply(w, .{ .ok = true, .stage = t.phase, .requestId = id });
    }
    var t = pending orelse return error.NotPending;
    if (!eq(id, t.request.requestId) or !eq(t.candidate.key, h.saved.key) or
        (!committed(h, t) and (!eq(h.commitId, t.previousCommit) or !eq(t.last_good.key, h.applied.key)))) return conflict(w);
    if (eq(op, "clear")) {
        const r = prior orelse return error.MissingReceipt;
        if (!checkBinding(t.request, .{ .requestId = r.requestId, .baseRev = r.baseRev, .planId = r.planId, .candidateDigest = r.candidateDigest, .intent = r.intent }) or
            r.appliedRev != h.applied.rev or r.ok != committed(h, t)) return error.WrongReceipt;
        try s.dir.deleteFile("txn.json");
        try syncFd(s.dir.fd);
        try gc(s, h);
        return reply(w, r);
    }
    if (prior != null) return error.AlreadyFinished;
    if (eq(op, "error")) {
        t.failure = "恢复核验失败。请检查所列服务并从上次可用快照重试恢复。";
        try s.write("txn.json", t);
        return reply(w, done(h, t, "failed_rollback_error", t.failure.?));
    }
    if (eq(op, "rollback")) {
        if (committed(h, t)) return error.AlreadyCommitted;
        _ = try s.validate(t.last_good);
        try proof(in, t.last_good);
        const r = done(h, t, "failed_rolled_back", "已恢复并核验上次可用配置，未应用的草稿已保留。");
        try s.write(file, r);
        return reply(w, r);
    }
    if (eq(op, "ack")) {
        if (!committed(h, t)) return error.NotCommitted;
        _ = try s.validate(h.applied);
        try proof(in, h.applied);
        const r = done(h, t, "applied", "运行核验通过，应用成功。");
        try s.write(file, r);
        return reply(w, r);
    }
    if (committed(h, t) or t.failure != null) return error.AlreadyCommitted;
    if (eq(op, "finalize")) {
        if (!eq(t.phase, "published") and !eq(t.phase, "verified")) return error.NotVerified;
        try proof(in, t.candidate);
        _ = try s.validate(t.candidate);
        _ = try s.validate(t.last_good);
        h.previous = t.last_good;
        h.applied = t.candidate;
        h.commitId = id;
        try s.write("state.json", h);
        if (managed) try archive.reflect(s, h);
        const r = done(h, t, "applied", "运行核验通过，应用成功。");
        try s.write(file, r);
        try s.dir.deleteFile("txn.json");
        try syncFd(s.dir.fd);
        try gc(s, h);
        return reply(w, r);
    }
    if (eq(op, "commit")) {
        if (!eq(t.phase, "verified")) return error.NotVerified;
        try proof(in, t.candidate);
        _ = try s.validate(t.candidate);
        _ = try s.validate(t.last_good);
        h.previous = t.last_good;
        h.applied = t.candidate;
        h.commitId = id;
        try s.write("state.json", h);
        if (managed) try archive.reflect(s, h);
        return reply(w, h);
    }
    if (!eq(op, "mark")) return error.InvalidOperation;
    const stage = try ctx.read(in, "phase", "");
    if (eq(t.phase, "verified")) return error.AlreadyVerified;
    if (eq(t.phase, "published")) {
        if (!eq(stage, "verified")) return error.InvalidStep;
        try proof(in, t.candidate);
    } else if (t.completed < t.steps.len) {
        if (!eq(t.steps[t.completed], stage)) return error.InvalidStep;
        t.completed += 1;
    } else if (!eq(stage, "published")) return error.InvalidStep;
    t.phase = stage;
    try s.write("txn.json", t);
    return reply(w, .{ .ok = true, .stage = stage });
}
