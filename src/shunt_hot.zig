//! Native hot-reload planner replacing 15+ jq invocations in ss_shunt_managed.sh,
//! ss_shunt_hot_reload.sh and ss_shunt_live.sh (host_route_checks).
//! Produces next.json, final.json, add.json, rep.add.json, retire, next.owned,
//! pre/post TestRoute witnesses and meta.env in a single pass.
//! Uses tiny linear slice helpers + insertion sort (typical configs have <=50
//! outbounds and <=64 witnesses) to avoid HashMap / pdqsort code bloat.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Value = std.json.Value;
const Text = []const u8;

const TagVal = struct {
    tag: Text,
    val: Value,
};

const ProbePair = struct {
    inbound: Text,
    name: Text,
};

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

fn starts(a: Text, prefix: Text) bool {
    return std.mem.startsWith(u8, a, prefix);
}

fn isManagedRuleTag(tag: Text) bool {
    return starts(tag, "fss_m_") or
        eq(tag, "fss_internal_204") or
        eq(tag, "fss_internal_direct_site") or
        eq(tag, "fss_internal_direct_cidr");
}

fn strField(obj: std.json.ObjectMap, key: Text) ?Text {
    const v = obj.get(key) orelse return null;
    return if (v == .string and v.string.len > 0) v.string else null;
}

fn strFieldOrEmpty(obj: std.json.ObjectMap, key: Text) Text {
    const v = obj.get(key) orelse return "";
    return if (v == .string) v.string else "";
}

fn hasText(list: []const Text, needle: Text) bool {
    for (list) |item| {
        if (eq(item, needle)) return true;
    }
    return false;
}

fn addUniqueText(a: Allocator, list: *std.ArrayList(Text), item: Text) !bool {
    if (hasText(list.items, item)) return false;
    try list.append(a, item);
    return true;
}

fn findTagVal(list: []const TagVal, tag: Text) ?Value {
    for (list) |entry| {
        if (eq(entry.tag, tag)) return entry.val;
    }
    return null;
}

fn putTagVal(a: Allocator, list: *std.ArrayList(TagVal), tag: Text, val: Value) !void {
    for (list.items) |*entry| {
        if (eq(entry.tag, tag)) {
            entry.val = val;
            return;
        }
    }
    try list.append(a, .{ .tag = tag, .val = val });
}

fn sortTexts(items: []Text) void {
    var i: usize = 1;
    while (i < items.len) : (i += 1) {
        const key = items[i];
        var j: usize = i;
        while (j > 0 and std.mem.order(u8, key, items[j - 1]) == .lt) : (j -= 1) {
            items[j] = items[j - 1];
        }
        items[j] = key;
    }
}

fn probePairLt(a: ProbePair, b: ProbePair) bool {
    const c1 = std.mem.order(u8, a.inbound, b.inbound);
    if (c1 != .eq) return c1 == .lt;
    return std.mem.order(u8, a.name, b.name) == .lt;
}

fn sortProbePairs(items: []ProbePair) void {
    var i: usize = 1;
    while (i < items.len) : (i += 1) {
        const key = items[i];
        var j: usize = i;
        while (j > 0 and probePairLt(key, items[j - 1])) : (j -= 1) {
            items[j] = items[j - 1];
        }
        items[j] = key;
    }
}

fn cloneObject(a: Allocator, src: std.json.ObjectMap) !std.json.ObjectMap {
    var out = std.json.ObjectMap.init(a);
    try out.ensureTotalCapacity(src.count());
    var it = src.iterator();
    while (it.next()) |e| {
        out.putAssumeCapacity(e.key_ptr.*, e.value_ptr.*);
    }
    return out;
}

fn isProxyTag(tag: Text) bool {
    if (tag.len < 6 or !starts(tag, "proxy")) return false;
    if (tag[5] < '1' or tag[5] > '9') return false;
    for (tag[6..]) |c| {
        if (c < '0' or c > '9') return false;
    }
    return true;
}

fn isBalancerTag(tag: Text) bool {
    if (tag.len < 5 or !starts(tag, "bal_")) return false;
    for (tag[4..]) |c| {
        const ok = (c >= 'a' and c <= 'z') or (c >= 'A' and c <= 'Z') or (c >= '0' and c <= '9') or c == '_' or c == '-';
        if (!ok) return false;
    }
    return true;
}

fn isOrdinaryDomain(text: Text) bool {
    var body: Text = undefined;
    if (starts(text, "domain:")) {
        body = text[7..];
    } else if (starts(text, "full:")) {
        body = text[5..];
    } else {
        return false;
    }
    if (body.len == 0) return false;
    for (body) |c| {
        const ok = (c >= 'a' and c <= 'z') or (c >= 'A' and c <= 'Z') or (c >= '0' and c <= '9') or c == '_' or c == '.' or c == '-';
        if (!ok) return false;
    }
    return true;
}

fn ordinaryDomainName(text: Text) Text {
    if (starts(text, "domain:")) return text[7..];
    if (starts(text, "full:")) return text[5..];
    return text;
}

fn domainSelects(pattern: Text, name: Text) bool {
    if (starts(pattern, "full:")) return eq(pattern[5..], name);
    if (starts(pattern, "domain:")) {
        const s = pattern[7..];
        if (eq(s, name)) return true;
        if (name.len > s.len and name[name.len - s.len - 1] == '.' and std.mem.endsWith(u8, name, s)) return true;
    }
    return false;
}

fn jsonEqual(a: Value, b: Value) bool {
    return switch (a) {
        .null => b == .null,
        .bool => |av| b == .bool and av == b.bool,
        .integer => |av| switch (b) {
            .integer => |bv| av == bv,
            .float => |bv| @as(f64, @floatFromInt(av)) == bv,
            else => false,
        },
        .float => |av| switch (b) {
            .float => |bv| av == bv,
            .integer => |bv| av == @as(f64, @floatFromInt(bv)),
            else => false,
        },
        .number_string => |av| b == .number_string and eq(av, b.number_string),
        .string => |av| b == .string and eq(av, b.string),
        .array => |aa| blk: {
            if (b != .array or aa.items.len != b.array.items.len) break :blk false;
            for (aa.items, b.array.items) |ai, bi| {
                if (!jsonEqual(ai, bi)) break :blk false;
            }
            break :blk true;
        },
        .object => |ao| blk: {
            if (b != .object or ao.count() != b.object.count()) break :blk false;
            var it = ao.iterator();
            while (it.next()) |entry| {
                const bv = b.object.get(entry.key_ptr.*) orelse break :blk false;
                if (!jsonEqual(entry.value_ptr.*, bv)) break :blk false;
            }
            break :blk true;
        },
    };
}

fn objEqualIgnoring(a: std.json.ObjectMap, b: std.json.ObjectMap, skip: []const Text) bool {
    var ait = a.iterator();
    while (ait.next()) |entry| {
        const k = entry.key_ptr.*;
        if (hasText(skip, k)) continue;
        const bv = b.get(k) orelse return false;
        if (!jsonEqual(entry.value_ptr.*, bv)) return false;
    }
    var bit = b.iterator();
    while (bit.next()) |entry| {
        const k = entry.key_ptr.*;
        if (hasText(skip, k)) continue;
        if (!a.contains(k)) return false;
    }
    return true;
}

fn fixedEqual(old_obj: std.json.ObjectMap, cand_obj: std.json.ObjectMap) bool {
    if (!objEqualIgnoring(old_obj, cand_obj, &.{ "outbounds", "routing", "burstObservatory" })) return false;
    const old_r = old_obj.get("routing");
    const cand_r = cand_obj.get("routing");
    if (old_r == null and cand_r == null) return true;
    if (old_r == null or cand_r == null) return false;
    if (old_r.? != .object or cand_r.? != .object) return false;
    return objEqualIgnoring(old_r.?.object, cand_r.?.object, &.{ "rules", "balancers" });
}

fn outboundEdges(ob: std.json.ObjectMap, buf: *[2]Text) []Text {
    var n: usize = 0;
    if (ob.get("proxySettings")) |ps| {
        if (ps == .object) {
            if (strField(ps.object, "tag")) |t| {
                buf[n] = t;
                n += 1;
            }
        }
    }
    if (ob.get("streamSettings")) |ss| {
        if (ss == .object) {
            if (ss.object.get("sockopt")) |so| {
                if (so == .object) {
                    if (strField(so.object, "dialerProxy")) |t| {
                        buf[n] = t;
                        n += 1;
                    }
                }
            }
        }
    }
    return buf[0..n];
}

fn dfsOrder(
    a: Allocator,
    tag: Text,
    all_map: []const TagVal,
    stack: *std.ArrayList(Text),
    done: *std.ArrayList(Text),
    order: *std.ArrayList(Text),
) !void {
    if (hasText(done.items, tag)) return;
    if (hasText(stack.items, tag)) return error.CyclicOrMissing;
    const ob = findTagVal(all_map, tag) orelse return error.CyclicOrMissing;
    if (ob != .object) return error.CyclicOrMissing;
    try stack.append(a, tag);
    var ebuf: [2]Text = undefined;
    for (outboundEdges(ob.object, &ebuf)) |dep| {
        try dfsOrder(a, dep, all_map, stack, done, order);
    }
    _ = stack.pop();
    try done.append(a, tag);
    try order.append(a, tag);
}

fn stripEqPrefix(s: Text) Text {
    return if (starts(s, "=")) s[1..] else s;
}

fn findBalancer(balancers: []const Value, tag: Text) ?std.json.ObjectMap {
    for (balancers) |item| {
        if (item == .object) {
            if (strField(item.object, "tag")) |bt| {
                if (eq(bt, tag)) return item.object;
            }
        }
    }
    return null;
}

fn targetSpecAlloc(a: Allocator, rule_obj: std.json.ObjectMap, balancers: []const Value) !?Text {
    if (strField(rule_obj, "outboundTag")) |ot| return ot;
    if (strField(rule_obj, "balancerTag")) |bt| {
        const bal = findBalancer(balancers, bt) orelse return null;
        var members = std.ArrayList(Text){};
        if (bal.get("selector")) |sel| {
            if (sel == .array) {
                for (sel.array.items) |item| {
                    if (item == .string) {
                        const t = stripEqPrefix(item.string);
                        if (t.len > 0) _ = try addUniqueText(a, &members, t);
                    }
                }
            }
        }
        if (strField(bal, "fallbackTag")) |fb| {
            _ = try addUniqueText(a, &members, fb);
        }
        sortTexts(members.items);
        var buf = std.ArrayList(u8){};
        try buf.append(a, '@');
        try buf.appendSlice(a, bt);
        try buf.append(a, ':');
        for (members.items, 0..) |m, idx| {
            if (idx > 0) try buf.append(a, ',');
            try buf.appendSlice(a, m);
        }
        return try buf.toOwnedSlice(a);
    }
    return null;
}

fn ruleMatchesTcp(rule_obj: std.json.ObjectMap) bool {
    const net_val = rule_obj.get("network") orelse return true;
    if (net_val == .null) return true;
    if (net_val != .string) return false;
    var it = std.mem.splitScalar(u8, net_val.string, ',');
    while (it.next()) |part| {
        if (eq(part, "tcp")) return true;
    }
    return false;
}

fn ruleHasInbound(rule_obj: std.json.ObjectMap, inbound: Text) bool {
    const iv = rule_obj.get("inboundTag") orelse return false;
    if (iv != .array) return false;
    for (iv.array.items) |item| {
        if (item == .string and eq(item.string, inbound)) return true;
    }
    return false;
}

fn renderRouteChecksAlloc(a: Allocator, doc: Value) !Text {
    if (doc != .object) return error.InvalidConfig;
    const routing = doc.object.get("routing") orelse return error.InvalidConfig;
    if (routing != .object) return error.InvalidConfig;
    const rules_val = routing.object.get("rules") orelse return error.InvalidConfig;
    if (rules_val != .array) return error.InvalidConfig;
    const rules = rules_val.array.items;

    var balancers: []const Value = &.{};
    if (routing.object.get("balancers")) |bv| {
        if (bv == .array) balancers = bv.array.items;
    }

    var out = std.ArrayList(u8){};
    const w = out.writer(a);

    // 1. fss_socks_in & fss_local_socks_in
    for (rules) |r| {
        if (r != .object) continue;
        if (eq(strFieldOrEmpty(r.object, "ruleTag"), "fss_socks_in")) {
            if (try targetSpecAlloc(a, r.object, balancers)) |t| {
                try w.print("socks-in|tcp|80||||{s}\n", .{t});
            }
        }
    }
    for (rules) |r| {
        if (r != .object) continue;
        if (eq(strFieldOrEmpty(r.object, "ruleTag"), "fss_local_socks_in")) {
            if (try targetSpecAlloc(a, r.object, balancers)) |t| {
                try w.print("local-socks-in|tcp|80||||{s}\n", .{t});
            }
        }
    }
    // 2. fss_current_main
    for (rules) |r| {
        if (r != .object) continue;
        if (eq(strFieldOrEmpty(r.object, "ruleTag"), "fss_current_main")) {
            if (try targetSpecAlloc(a, r.object, balancers)) |t| {
                try w.print("redir-in|tcp|443||||{s}\n", .{t});
            }
        }
    }

    // 3. Unique (inbound, domain) probe pairs from fss_m_* and fss_internal_direct_site rules (up to 32)
    var pairs = std.ArrayList(ProbePair){};
    for (rules) |r| {
        if (r != .object) continue;
        const rtag = strFieldOrEmpty(r.object, "ruleTag");
        if (!starts(rtag, "fss_m_") and !eq(rtag, "fss_internal_direct_site")) continue;
        const iv = r.object.get("inboundTag") orelse continue;
        if (iv != .array) continue;
        var first_ord: ?Text = null;
        if (r.object.get("domain")) |dv| {
            if (dv == .array and dv.array.items.len > 0 and dv.array.items[0] == .string) {
                const d0 = dv.array.items[0].string;
                if (isOrdinaryDomain(d0)) first_ord = ordinaryDomainName(d0);
            }
        }
        for (iv.array.items) |item| {
            if (item != .string) continue;
            try pairs.append(a, .{ .inbound = item.string, .name = "probe.fss.invalid" });
            if (first_ord) |name| {
                try pairs.append(a, .{ .inbound = item.string, .name = name });
            }
        }
    }
    sortProbePairs(pairs.items);

    var emitted: usize = 0;
    var prev_pair: ?ProbePair = null;
    for (pairs.items) |pair| {
        if (prev_pair) |pp| {
            if (eq(pp.inbound, pair.inbound) and eq(pp.name, pair.name)) continue;
        }
        prev_pair = pair;
        if (emitted >= 32) break;
        emitted += 1;

        for (rules) |r| {
            if (r != .object) continue;
            if (!ruleHasInbound(r.object, pair.inbound)) continue;
            if (!ruleMatchesTcp(r.object)) continue;
            if (r.object.get("ip")) |v| if (v != .null) continue;
            if (r.object.get("protocol")) |v| if (v != .null) continue;
            const dom_val = r.object.get("domain");
            if (dom_val != null and dom_val.? != .null) {
                if (dom_val.? != .array) continue;
                var any_match = false;
                for (dom_val.?.array.items) |di| {
                    if (di != .string) {
                        any_match = true;
                        break;
                    }
                    if (!isOrdinaryDomain(di.string) or domainSelects(di.string, pair.name)) {
                        any_match = true;
                        break;
                    }
                }
                if (!any_match) continue;
            }
            if (r.object.get("port")) |v| if (v != .null) break;
            if (dom_val != null and dom_val.? != .null) {
                var all_ord = true;
                for (dom_val.?.array.items) |di| {
                    if (di != .string or !isOrdinaryDomain(di.string)) {
                        all_ord = false;
                        break;
                    }
                }
                if (!all_ord) break;
            }
            if (try targetSpecAlloc(a, r.object, balancers)) |t| {
                try w.print("{s}|tcp|443|{s}|||{s}\n", .{ pair.inbound, pair.name, t });
            }
            break;
        }
    }
    return out.toOwnedSlice(a);
}

fn readFileAlloc(a: Allocator, path: Text, max_bytes: usize) ![]u8 {
    const file = try std.fs.cwd().openFile(path, .{});
    defer file.close();
    var out = std.ArrayList(u8){};
    errdefer out.deinit(a);
    var buf: [16384]u8 = undefined;
    while (true) {
        const n = try file.read(&buf);
        if (n == 0) break;
        if (out.items.len + n > max_bytes) return error.FileTooBig;
        try out.appendSlice(a, buf[0..n]);
    }
    return out.toOwnedSlice(a);
}

fn writeFile(dir: std.fs.Dir, name: Text, data: Text) !void {
    const file = try dir.createFile(name, .{ .truncate = true });
    defer file.close();
    try file.writeAll(data);
}

fn writeJsonFile(a: Allocator, dir: std.fs.Dir, name: Text, val: Value) !void {
    const s = try std.json.Stringify.valueAlloc(a, val, .{});
    const file = try dir.createFile(name, .{ .truncate = true });
    defer file.close();
    try file.writeAll(s);
    try file.writeAll("\n");
}

fn writeLines(a: Allocator, dir: std.fs.Dir, name: Text, items: []const Text) !void {
    var buf = std.ArrayList(u8){};
    for (items) |item| {
        try buf.appendSlice(a, item);
        try buf.append(a, '\n');
    }
    try writeFile(dir, name, buf.items);
}

pub const Options = struct {
    old_path: Text,
    candidate_path: Text,
    live_tags_path: Text,
    managed_core: Text,
    out_dir: Text,
};

pub fn run(allocator: Allocator, opts: Options) !void {
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const old_raw = try readFileAlloc(a, opts.old_path, 32 * 1024 * 1024);
    const cand_raw = try readFileAlloc(a, opts.candidate_path, 32 * 1024 * 1024);
    const live_raw = try readFileAlloc(a, opts.live_tags_path, 4 * 1024 * 1024);

    const old_doc = try std.json.parseFromSliceLeaky(Value, a, old_raw, .{});
    const cand_doc = try std.json.parseFromSliceLeaky(Value, a, cand_raw, .{});
    if (old_doc != .object or cand_doc != .object) return error.ColdRequired;

    // 1. fixed == old.fixed (no listener/policy/observatory changes)
    if (!fixedEqual(old_doc.object, cand_doc.object)) return error.ColdRequired;

    const old_routing = old_doc.object.get("routing") orelse return error.ColdRequired;
    const cand_routing = cand_doc.object.get("routing") orelse return error.ColdRequired;
    if (old_routing != .object or cand_routing != .object) return error.ColdRequired;
    const old_rules_val = old_routing.object.get("rules") orelse return error.ColdRequired;
    const cand_rules_val = cand_routing.object.get("rules") orelse return error.ColdRequired;
    if (old_rules_val != .array or cand_rules_val != .array) return error.ColdRequired;
    const old_rules = old_rules_val.array.items;
    const cand_rules = cand_rules_val.array.items;

    // 2. hot_render_rules invariants on candidate
    var managed_rules = std.ArrayList(Value){};
    var managed_tags = std.ArrayList(Text){};
    var has_valid_main = false;
    var main_rules = std.ArrayList(TagVal){};
    for (cand_rules) |r| {
        if (r != .object) return error.ColdRequired;
        const rtag = strFieldOrEmpty(r.object, "ruleTag");
        const otag = strField(r.object, "outboundTag");
        const btag = strField(r.object, "balancerTag");
        const has_target = (otag != null or btag != null);
        if (eq(rtag, "fss_current_main") and has_target) has_valid_main = true;
        if (eq(rtag, "fss_socks_in") or eq(rtag, "fss_local_socks_in") or eq(rtag, "fss_current_main")) {
            try putTagVal(a, &main_rules, rtag, r);
        }
        if (isManagedRuleTag(rtag)) {
            const iv = r.object.get("inboundTag") orelse return error.ColdRequired;
            if (iv != .array or iv.array.items.len == 0) return error.ColdRequired;
            for (iv.array.items) |item| {
                if (item != .string or item.string.len == 0) return error.ColdRequired;
            }
            if (!has_target) return error.ColdRequired;
            if (!try addUniqueText(a, &managed_tags, rtag)) return error.ColdRequired;
            try managed_rules.append(a, r);
        }
    }
    if (managed_rules.items.len == 0 and !has_valid_main) return error.ColdRequired;

    // 3. Every candidate rule is managed (fss_internal_* / fss_m_*), unchanged from old, or main_rule_match
    for (cand_rules) |r| {
        const rtag = strFieldOrEmpty(r.object, "ruleTag");
        if (isManagedRuleTag(rtag)) continue;
        var matched_old = false;
        for (old_rules) |o| {
            if (jsonEqual(o, r)) {
                matched_old = true;
                break;
            }
        }
        if (matched_old) continue;
        if (eq(rtag, "fss_socks_in") or eq(rtag, "fss_local_socks_in") or eq(rtag, "fss_current_main")) {
            const otag = strFieldOrEmpty(r.object, "outboundTag");
            const btag = strFieldOrEmpty(r.object, "balancerTag");
            const target_ok = isProxyTag(otag) or isBalancerTag(btag) or (eq(rtag, "fss_local_socks_in") and eq(otag, "direct"));
            if (!target_ok) return error.ColdRequired;
            var main_ok = false;
            for (old_rules) |o| {
                if (o == .object and eq(strFieldOrEmpty(o.object, "ruleTag"), rtag) and
                    objEqualIgnoring(o.object, r.object, &.{ "outboundTag", "balancerTag" }))
                {
                    main_ok = true;
                    break;
                }
            }
            if (main_ok) continue;
        }
        return error.ColdRequired;
    }

    // 4. Outbound maps & live tags validation
    const old_obs_val = old_doc.object.get("outbounds") orelse return error.ColdRequired;
    const cand_obs_val = cand_doc.object.get("outbounds") orelse return error.ColdRequired;
    if (old_obs_val != .array or cand_obs_val != .array) return error.ColdRequired;

    var prev_map = std.ArrayList(TagVal){};
    for (old_obs_val.array.items) |ob| {
        if (ob != .object) return error.ColdRequired;
        const tag = strField(ob.object, "tag") orelse return error.ColdRequired;
        if (findTagVal(prev_map.items, tag) != null) return error.ColdRequired;
        try prev_map.append(a, .{ .tag = tag, .val = ob });
    }

    var new_map = std.ArrayList(TagVal){};
    for (cand_obs_val.array.items) |ob| {
        if (ob != .object) return error.ColdRequired;
        const tag = strField(ob.object, "tag") orelse return error.ColdRequired;
        if (findTagVal(new_map.items, tag) != null) return error.ColdRequired;
        try new_map.append(a, .{ .tag = tag, .val = ob });
    }

    var api_tag: Text = "api";
    if (old_doc.object.get("api")) |api_val| {
        if (api_val == .object) {
            if (strField(api_val.object, "tag")) |t| api_tag = t;
        }
    }

    var live_tags = std.ArrayList(Text){};
    var live_it = std.mem.splitScalar(u8, live_raw, '\n');
    while (live_it.next()) |line_raw| {
        const tag = std.mem.trimRight(u8, line_raw, "\r");
        if (tag.len == 0) continue;
        if (!try addUniqueText(a, &live_tags, tag)) return error.ColdRequired;
        if (findTagVal(prev_map.items, tag) == null and !eq(tag, api_tag)) return error.ColdRequired;
    }
    for (prev_map.items) |entry| {
        if (!hasText(live_tags.items, entry.tag)) return error.ColdRequired;
    }

    for (new_map.items) |entry| {
        if (findTagVal(prev_map.items, entry.tag)) |pob| {
            if (!jsonEqual(pob, entry.val)) {
                if (!isProxyTag(entry.tag) or entry.val.object.contains("proxySettings")) return error.ColdRequired;
            }
        } else {
            if (!isProxyTag(entry.tag) or hasText(live_tags.items, entry.tag) or entry.val.object.contains("proxySettings")) return error.ColdRequired;
        }
    }

    // 5. Dependency-first DFS to compute missing & replaced outbounds
    var all_map = std.ArrayList(TagVal){};
    for (prev_map.items) |e| try all_map.append(a, e);
    for (new_map.items) |e| try putTagVal(a, &all_map, e.tag, e.val);

    var dfs_stack = std.ArrayList(Text){};
    var dfs_done = std.ArrayList(Text){};
    var sorted_order = std.ArrayList(Text){};
    for (cand_obs_val.array.items) |ob| {
        const tag = strField(ob.object, "tag").?;
        dfsOrder(a, tag, all_map.items, &dfs_stack, &dfs_done, &sorted_order) catch return error.ColdRequired;
    }

    var replaced_obs = std.ArrayList(Value){};
    var replaced_tags = std.ArrayList(Text){};
    var missing_obs = std.ArrayList(Value){};
    var missing_tags = std.ArrayList(Text){};
    var missing_ids = std.ArrayList(Text){};

    for (sorted_order.items) |t| {
        const pob = findTagVal(prev_map.items, t);
        const nob = findTagVal(new_map.items, t);
        if (pob != null and nob != null) {
            var dep_rep = false;
            var ebuf: [2]Text = undefined;
            for (outboundEdges(nob.?.object, &ebuf)) |d| {
                if (hasText(replaced_tags.items, d)) {
                    dep_rep = true;
                    break;
                }
            }
            if (!jsonEqual(pob.?, nob.?) or dep_rep) {
                try replaced_obs.append(a, nob.?);
                try replaced_tags.append(a, t);
            }
        } else if (pob == null) {
            const ob = findTagVal(all_map.items, t).?;
            try missing_obs.append(a, ob);
            try missing_tags.append(a, t);
            try missing_ids.append(a, t[5..]);
        }
    }

    // 6. Construct next.json
    var next_rules = std.ArrayList(Value){};
    if (managed_rules.items.len > 0) {
        var first_idx: ?usize = null;
        var last_idx: usize = 0;
        var mcount: usize = 0;
        for (old_rules, 0..) |r, idx| {
            if (r == .object and isManagedRuleTag(strFieldOrEmpty(r.object, "ruleTag"))) {
                if (first_idx == null) first_idx = idx;
                last_idx = idx;
                mcount += 1;
            }
        }
        if (mcount > 0 and (last_idx - first_idx.? + 1) != mcount) return error.ColdRequired;
        const at = first_idx orelse old_rules.len;
        for (old_rules[0..at]) |r| try next_rules.append(a, r);
        for (managed_rules.items) |r| try next_rules.append(a, r);
        for (old_rules[at + mcount ..]) |r| try next_rules.append(a, r);

        var seen_rtags = std.ArrayList(Text){};
        for (next_rules.items) |r| {
            if (r == .object) {
                if (strField(r.object, "ruleTag")) |rt| {
                    if (!try addUniqueText(a, &seen_rtags, rt)) return error.ColdRequired;
                }
            }
        }
        for (next_rules.items) |*r| {
            if (r.* == .object) {
                const rt = strFieldOrEmpty(r.object, "ruleTag");
                if (findTagVal(main_rules.items, rt)) |mr| r.* = mr;
            }
        }
    } else {
        const old_bal = old_routing.object.get("balancers") orelse Value.null;
        const cand_bal = cand_routing.object.get("balancers") orelse Value.null;
        const old_bo_chk = old_doc.object.get("burstObservatory") orelse Value.null;
        const cand_bo_chk = cand_doc.object.get("burstObservatory") orelse Value.null;
        if (main_rules.items.len == 0 and jsonEqual(cand_bal, old_bal) and jsonEqual(cand_bo_chk, old_bo_chk)) return error.ColdRequired;
        for (old_rules) |r| {
            if (r == .object) {
                const rt = strFieldOrEmpty(r.object, "ruleTag");
                if (findTagVal(main_rules.items, rt)) |mr| {
                    try next_rules.append(a, mr);
                    continue;
                }
            }
            try next_rules.append(a, r);
        }
    }

    var next_obs = std.ArrayList(Value){};
    var next_obs_map = std.ArrayList(TagVal){};
    for (old_obs_val.array.items) |ob| {
        const t = strField(ob.object, "tag").?;
        const chosen = if (hasText(replaced_tags.items, t)) findTagVal(new_map.items, t).? else ob;
        if (findTagVal(next_obs_map.items, t) != null) return error.ColdRequired;
        try next_obs.append(a, chosen);
        try next_obs_map.append(a, .{ .tag = t, .val = chosen });
    }
    for (missing_obs.items) |ob| {
        const t = strField(ob.object, "tag").?;
        if (findTagVal(next_obs_map.items, t) != null) return error.ColdRequired;
        try next_obs.append(a, ob);
        try next_obs_map.append(a, .{ .tag = t, .val = ob });
    }

    var next_routing_obj = try cloneObject(a, old_routing.object);
    try next_routing_obj.put("rules", .{ .array = std.json.Array{ .items = next_rules.items, .capacity = next_rules.capacity, .allocator = a } });
    if (cand_routing.object.get("balancers")) |bal| {
        try next_routing_obj.put("balancers", bal);
    } else {
        _ = next_routing_obj.orderedRemove("balancers");
    }

    var next_doc_obj = try cloneObject(a, old_doc.object);
    try next_doc_obj.put("routing", .{ .object = next_routing_obj });
    try next_doc_obj.put("outbounds", .{ .array = std.json.Array{ .items = next_obs.items, .capacity = next_obs.capacity, .allocator = a } });
    if (cand_doc.object.get("burstObservatory")) |cand_bo| {
        try next_doc_obj.put("burstObservatory", cand_bo);
    } else {
        _ = next_doc_obj.orderedRemove("burstObservatory");
    }
    const next_doc = Value{ .object = next_doc_obj };

    // 7. Retirement planning on next.json
    var targets_list = std.ArrayList(Text){};
    for (next_rules.items) |r| {
        if (r == .object) {
            if (strField(r.object, "outboundTag")) |t| {
                if (!eq(t, api_tag)) _ = try addUniqueText(a, &targets_list, t);
            }
        }
    }
    if (next_routing_obj.get("balancers")) |bv| {
        if (bv == .array) {
            for (bv.array.items) |b| {
                if (b != .object) continue;
                if (strField(b.object, "fallbackTag")) |t| {
                    if (!eq(t, api_tag)) _ = try addUniqueText(a, &targets_list, t);
                }
                if (b.object.get("selector")) |sv| {
                    if (sv == .array) {
                        for (sv.array.items) |si| {
                            if (si == .string) {
                                const t = stripEqPrefix(si.string);
                                if (t.len > 0 and !eq(t, api_tag)) _ = try addUniqueText(a, &targets_list, t);
                            }
                        }
                    }
                }
            }
        }
    }
    if (next_doc_obj.get("burstObservatory")) |bo| {
        if (bo == .object) {
            if (bo.object.get("subjectSelector")) |sv| {
                if (sv == .array) {
                    for (sv.array.items) |si| {
                        if (si == .string) {
                            const t = stripEqPrefix(si.string);
                            if (t.len > 0 and !eq(t, api_tag)) _ = try addUniqueText(a, &targets_list, t);
                        }
                    }
                }
            }
        }
    }

    for (missing_tags.items) |mt| {
        if (hasText(targets_list.items, mt)) continue;
        var used_as_dep = false;
        for (next_obs.items) |ob| {
            var ebuf: [2]Text = undefined;
            for (outboundEdges(ob.object, &ebuf)) |d| {
                if (eq(d, mt)) {
                    used_as_dep = true;
                    break;
                }
            }
            if (used_as_dep) break;
        }
        if (!used_as_dep) return error.ColdRequired;
    }

    var live_stack = std.ArrayList(Text){};
    var live_seen = std.ArrayList(Text){};
    var live_order = std.ArrayList(Text){};

    for (next_obs.items) |ob| {
        const t = strField(ob.object, "tag").?;
        if (!isProxyTag(t)) dfsOrder(a, t, next_obs_map.items, &live_stack, &live_seen, &live_order) catch return error.ColdRequired;
    }
    for (targets_list.items) |t| {
        dfsOrder(a, t, next_obs_map.items, &live_stack, &live_seen, &live_order) catch return error.ColdRequired;
    }
    for (cand_obs_val.array.items) |ob| {
        const t = strField(ob.object, "tag").?;
        dfsOrder(a, t, next_obs_map.items, &live_stack, &live_seen, &live_order) catch return error.ColdRequired;
    }

    const keep_count = live_order.items.len;
    const keep_slice = live_order.items[0..keep_count];

    for (next_obs.items) |ob| {
        const t = strField(ob.object, "tag").?;
        dfsOrder(a, t, next_obs_map.items, &live_stack, &live_seen, &live_order) catch return error.ColdRequired;
    }

    // Re-slice keep after appends (live_order buffer might have grown)
    const keep_tags = live_order.items[0..keep_count];
    _ = keep_slice;

    var retire_tags = std.ArrayList(Text){};
    var idx_r: usize = live_order.items.len;
    while (idx_r > keep_count) {
        idx_r -= 1;
        const t = live_order.items[idx_r];
        if (!hasText(keep_tags, t)) try retire_tags.append(a, t);
    }

    var owned_lines = std.ArrayList(Text){};
    try owned_lines.append(a, opts.managed_core);
    for (next_obs.items) |ob| {
        const t = strField(ob.object, "tag").?;
        if (isProxyTag(t) and hasText(keep_tags, t)) try owned_lines.append(a, t);
    }

    var final_obs = std.ArrayList(Value){};
    for (next_obs.items) |ob| {
        const t = strField(ob.object, "tag").?;
        if (hasText(keep_tags, t)) try final_obs.append(a, ob);
    }
    var final_doc_obj = try cloneObject(a, next_doc_obj);
    try final_doc_obj.put("outbounds", .{ .array = std.json.Array{ .items = final_obs.items, .capacity = final_obs.capacity, .allocator = a } });
    const final_doc = Value{ .object = final_doc_obj };

    // 8. Route witnesses (pre & post)
    const pre_checks = try renderRouteChecksAlloc(a, old_doc);
    const post_checks = try renderRouteChecksAlloc(a, final_doc);
    if (pre_checks.len == 0 or post_checks.len == 0) return error.ColdRequired;

    // 9. Extract socks_port, main_tag, observatory diff and probe_tags.
    // Only probe a newly-added direct single main outbound (never rule-only
    // outbounds or virtual node members, which burstObservatory probes asynchronously).
    var socks_port: i64 = 0;
    var socks_count: usize = 0;
    if (old_doc.object.get("inbounds")) |iv| {
        if (iv == .array) {
            for (iv.array.items) |inb| {
                if (inb != .object) continue;
                if (eq(strFieldOrEmpty(inb.object, "tag"), "socks-in") and eq(strFieldOrEmpty(inb.object, "protocol"), "socks")) {
                    if (inb.object.get("port")) |pv| {
                        if (pv == .integer and pv.integer > 0 and pv.integer <= 65535) {
                            socks_port = pv.integer;
                            socks_count += 1;
                        }
                    }
                }
            }
        }
    }
    if (socks_count != 1) socks_port = 0;

    var main_tag: Text = "";
    for (next_rules.items) |r| {
        if (r != .object) continue;
        const rt = strFieldOrEmpty(r.object, "ruleTag");
        if (eq(rt, "fss_socks_in") or eq(rt, "fss_current_main")) {
            if (strField(r.object, "outboundTag")) |ot| {
                main_tag = ot;
                break;
            }
        }
    }

    var probe_tags = std.ArrayList(Text){};
    var skip_tags = std.ArrayList(Text){};
    for (missing_tags.items) |t| {
        if (main_tag.len > 0 and eq(t, main_tag)) {
            try probe_tags.append(a, t);
        } else {
            var dep_by_added = false;
            for (next_obs.items) |ob| {
                const ct = strField(ob.object, "tag").?;
                if (!hasText(missing_tags.items, ct)) continue;
                var ebuf: [2]Text = undefined;
                for (outboundEdges(ob.object, &ebuf)) |d| {
                    if (eq(d, t)) {
                        dep_by_added = true;
                        break;
                    }
                }
                if (dep_by_added) break;
            }
            if (dep_by_added) try skip_tags.append(a, t);
        }
    }

    const old_bo_val = old_doc.object.get("burstObservatory") orelse Value.null;
    const cand_bo_val = cand_doc.object.get("burstObservatory") orelse Value.null;
    const obs_changed = !jsonEqual(old_bo_val, cand_bo_val);
    var obs_active = false;
    if (cand_bo_val == .object) {
        if (cand_bo_val.object.get("subjectSelector")) |sv| {
            if (sv == .array and sv.array.items.len > 0) obs_active = true;
        }
    }

    var replace_rev = std.ArrayList(Text){};
    var ri: usize = replaced_tags.items.len;
    while (ri > 0) {
        ri -= 1;
        try replace_rev.append(a, replaced_tags.items[ri]);
    }

    // 11. Write all artifacts into out_dir
    var out_dir = try std.fs.cwd().openDir(opts.out_dir, .{});
    defer out_dir.close();

    try writeJsonFile(a, out_dir, "next.json", next_doc);
    try writeJsonFile(a, out_dir, "final.json", final_doc);
    try writeFile(out_dir, "pre", pre_checks);
    try writeFile(out_dir, "post", post_checks);
    try writeLines(a, out_dir, "next.owned", owned_lines.items);
    try writeLines(a, out_dir, "add.batch.tags", missing_tags.items);
    try writeLines(a, out_dir, "missing", missing_ids.items);
    try writeLines(a, out_dir, "probe.tags", probe_tags.items);
    try writeLines(a, out_dir, "skip.tags", skip_tags.items);
    try writeLines(a, out_dir, "replace.tags", replaced_tags.items);
    try writeLines(a, out_dir, "replace.rev", replace_rev.items);
    try writeLines(a, out_dir, "retire", retire_tags.items);

    if (missing_obs.items.len > 0) {
        var add_obj = std.json.ObjectMap.init(a);
        try add_obj.put("outbounds", .{ .array = std.json.Array{ .items = missing_obs.items, .capacity = missing_obs.capacity, .allocator = a } });
        try writeJsonFile(a, out_dir, "add.json", .{ .object = add_obj });
    }
    if (replaced_obs.items.len > 0) {
        var rep_obj = std.json.ObjectMap.init(a);
        try rep_obj.put("outbounds", .{ .array = std.json.Array{ .items = replaced_obs.items, .capacity = replaced_obs.capacity, .allocator = a } });
        try writeJsonFile(a, out_dir, "rep.add.json", .{ .object = rep_obj });
    }

    const meta = try std.fmt.allocPrint(a, "hot_socks_port={d}\nhot_main_tag={s}\nhot_added_count={d}\nhot_replaced_count={d}\nhot_retire_count={d}\nhot_obs_changed={d}\nhot_obs_active={d}\n", .{
        socks_port,
        main_tag,
        missing_tags.items.len,
        replaced_tags.items.len,
        retire_tags.items.len,
        @as(u8, if (obs_changed) 1 else 0),
        @as(u8, if (obs_active) 1 else 0),
    });
    try writeFile(out_dir, "meta.env", meta);
}

test "shunt_hot plans Tier 2 main switch, chain skip_tags, replacement cascade and balancer witnesses" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realpathAlloc(a, ".");

    const old_json =
        \\{"inbounds":[{"tag":"socks-in","protocol":"socks","port":23456}],
        \\ "outbounds":[
        \\   {"tag":"direct","protocol":"freedom"},
        \\   {"tag":"proxy1","protocol":"vless","settings":{"address":"1.1.1.1"}}
        \\ ],
        \\ "routing":{"rules":[
        \\   {"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"outboundTag":"proxy1"},
        \\   {"type":"field","ruleTag":"fss_m_1","inboundTag":["redir-in"],"domain":["domain:example.com"],"outboundTag":"proxy1"},
        \\   {"type":"field","ruleTag":"fss_current_main","inboundTag":["redir-in"],"outboundTag":"proxy1"}
        \\ ]}}
    ;
    const cand_json =
        \\{"inbounds":[{"tag":"socks-in","protocol":"socks","port":23456}],
        \\ "outbounds":[
        \\   {"tag":"direct","protocol":"freedom"},
        \\   {"tag":"proxy2","protocol":"vless","settings":{"address":"2.2.2.2"}},
        \\   {"tag":"proxy3","protocol":"vless","settings":{"address":"3.3.3.3"},"streamSettings":{"sockopt":{"dialerProxy":"proxy2"}}}
        \\ ],
        \\ "routing":{"rules":[
        \\   {"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"outboundTag":"proxy3"},
        \\   {"type":"field","ruleTag":"fss_m_1","inboundTag":["redir-in"],"domain":["domain:example.com"],"outboundTag":"proxy3"},
        \\   {"type":"field","ruleTag":"fss_current_main","inboundTag":["redir-in"],"outboundTag":"proxy3"}
        \\ ]}}
    ;
    try writeFile(tmp.dir, "old.json", old_json);
    try writeFile(tmp.dir, "cand.json", cand_json);
    try writeFile(tmp.dir, "live.tags", "direct\nproxy1\napi\n");
    try tmp.dir.makeDir("out");

    const old_p = try std.fs.path.join(a, &.{ dir_path, "old.json" });
    const cand_p = try std.fs.path.join(a, &.{ dir_path, "cand.json" });
    const live_p = try std.fs.path.join(a, &.{ dir_path, "live.tags" });
    const out_p = try std.fs.path.join(a, &.{ dir_path, "out" });

    try run(a, .{
        .old_path = old_p,
        .candidate_path = cand_p,
        .live_tags_path = live_p,
        .managed_core = "100:200",
        .out_dir = out_p,
    });

    const add_tags = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_p, "add.batch.tags" }), 4096);
    try std.testing.expectEqualStrings("proxy2\nproxy3\n", add_tags);

    const probe_tags = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_p, "probe.tags" }), 4096);
    try std.testing.expectEqualStrings("proxy3\n", probe_tags);

    const retire = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_p, "retire" }), 4096);
    try std.testing.expectEqualStrings("proxy1\n", retire);

    const post = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_p, "post" }), 4096);
    try std.testing.expect(std.mem.indexOf(u8, post, "socks-in|tcp|80||||proxy3\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, post, "redir-in|tcp|443|example.com|||proxy3\n") != null);
}

test "shunt_hot supports node to vnode observatory hot-update and skips blocking curl on rule/vnode outbounds" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realpathAlloc(a, ".");

    const old_json =
        \\{"api":{"tag":"api","services":["StatsService","HandlerService","RoutingService","ObservatoryService"]},
        \\ "burstObservatory":{"subjectSelector":[],"pingConfig":{"destination":"https://www.gstatic.com/generate_204","interval":"60s","sampling":3,"timeout":"3000ms","httpMethod":"HEAD"}},
        \\ "inbounds":[{"tag":"socks-in","protocol":"socks","port":23456}],
        \\ "outbounds":[
        \\   {"tag":"direct","protocol":"freedom"},
        \\   {"tag":"proxy1","protocol":"vless","settings":{"address":"1.1.1.1"}}
        \\ ],
        \\ "routing":{"rules":[
        \\   {"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"outboundTag":"proxy1"},
        \\   {"type":"field","ruleTag":"fss_current_main","inboundTag":["redir-in"],"outboundTag":"proxy1"}
        \\ ]}}
    ;
    const cand_json =
        \\{"api":{"tag":"api","services":["StatsService","HandlerService","RoutingService","ObservatoryService"]},
        \\ "burstObservatory":{"subjectSelector":["=proxy2","=proxy3"],"pingConfig":{"destination":"https://www.gstatic.com/generate_204","interval":"60s","sampling":3,"timeout":"3000ms","httpMethod":"HEAD"}},
        \\ "inbounds":[{"tag":"socks-in","protocol":"socks","port":23456}],
        \\ "outbounds":[
        \\   {"tag":"direct","protocol":"freedom"},
        \\   {"tag":"proxy2","protocol":"vless","settings":{"address":"2.2.2.2"}},
        \\   {"tag":"proxy3","protocol":"vless","settings":{"address":"3.3.3.3"}}
        \\ ],
        \\ "routing":{"balancers":[{"tag":"bal_grp1","selector":["=proxy2","=proxy3"],"fallbackTag":"proxy2","strategy":{"type":"leastLoad"}}],
        \\ "rules":[
        \\   {"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"balancerTag":"bal_grp1"},
        \\   {"type":"field","ruleTag":"fss_current_main","inboundTag":["redir-in"],"balancerTag":"bal_grp1"}
        \\ ]}}
    ;
    try writeFile(tmp.dir, "old.json", old_json);
    try writeFile(tmp.dir, "cand.json", cand_json);
    try writeFile(tmp.dir, "live.tags", "direct\nproxy1\napi\n");
    try tmp.dir.makeDir("out");

    const out_p = try std.fs.path.join(a, &.{ dir_path, "out" });
    try run(a, .{
        .old_path = try std.fs.path.join(a, &.{ dir_path, "old.json" }),
        .candidate_path = try std.fs.path.join(a, &.{ dir_path, "cand.json" }),
        .live_tags_path = try std.fs.path.join(a, &.{ dir_path, "live.tags" }),
        .managed_core = "100:200",
        .out_dir = out_p,
    });

    const probe_tags = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_p, "probe.tags" }), 4096);
    try std.testing.expectEqualStrings("", probe_tags);

    const retire = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_p, "retire" }), 4096);
    try std.testing.expectEqualStrings("proxy1\n", retire);

    const meta = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_p, "meta.env" }), 4096);
    try std.testing.expect(std.mem.indexOf(u8, meta, "hot_obs_changed=1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, meta, "hot_obs_active=1\n") != null);

    const final_json = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_p, "final.json" }), 8192);
    try std.testing.expect(std.mem.indexOf(u8, final_json, "\"=proxy2\"") != null);
}

test "shunt_hot supports adding, updating, and removing fss_internal_direct_site and fss_internal_direct_cidr (#34017)" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realpathAlloc(a, ".");

    const no_wl_json =
        \\{"inbounds":[{"tag":"socks-in","protocol":"socks","port":23456}],
        \\ "outbounds":[
        \\   {"tag":"direct","protocol":"freedom"},
        \\   {"tag":"proxy1","protocol":"vless","settings":{"address":"1.1.1.1"}}
        \\ ],
        \\ "routing":{"rules":[
        \\   {"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"outboundTag":"proxy1"},
        \\   {"type":"field","ruleTag":"fss_api_in","inboundTag":["api-in"],"outboundTag":"api"},
        \\   {"type":"field","ruleTag":"fss_internal_204","inboundTag":["in_m7"],"domain":["full:www.google.com"],"outboundTag":"direct"},
        \\   {"type":"field","ruleTag":"fss_m_default","inboundTag":["in_m7"],"outboundTag":"proxy1"}
        \\ ]}}
    ;
    const with_wl_json =
        \\{"inbounds":[{"tag":"socks-in","protocol":"socks","port":23456}],
        \\ "outbounds":[
        \\   {"tag":"direct","protocol":"freedom"},
        \\   {"tag":"proxy1","protocol":"vless","settings":{"address":"1.1.1.1"}}
        \\ ],
        \\ "routing":{"rules":[
        \\   {"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"outboundTag":"proxy1"},
        \\   {"type":"field","ruleTag":"fss_api_in","inboundTag":["api-in"],"outboundTag":"api"},
        \\   {"type":"field","ruleTag":"fss_internal_204","inboundTag":["in_m7"],"domain":["full:www.google.com"],"outboundTag":"direct"},
        \\   {"type":"field","ruleTag":"fss_internal_direct_site","inboundTag":["in_m7"],"domain":["domain:csrcqsf.com"],"outboundTag":"direct"},
        \\   {"type":"field","ruleTag":"fss_internal_direct_cidr","inboundTag":["in_m7"],"ip":["1.2.3.4/32"],"outboundTag":"direct"},
        \\   {"type":"field","ruleTag":"fss_m_default","inboundTag":["in_m7"],"outboundTag":"proxy1"}
        \\ ]}}
    ;
    try writeFile(tmp.dir, "no_wl.json", no_wl_json);
    try writeFile(tmp.dir, "with_wl.json", with_wl_json);
    try writeFile(tmp.dir, "live.tags", "direct\nproxy1\napi\n");
    try tmp.dir.makeDir("out_add");
    try tmp.dir.makeDir("out_rm");

    const no_wl_p = try std.fs.path.join(a, &.{ dir_path, "no_wl.json" });
    const with_wl_p = try std.fs.path.join(a, &.{ dir_path, "with_wl.json" });
    const live_p = try std.fs.path.join(a, &.{ dir_path, "live.tags" });

    // Adding first whitelist domain + CIDR must succeed in-place (not ColdRequired).
    const out_add = try std.fs.path.join(a, &.{ dir_path, "out_add" });
    try run(a, .{ .old_path = no_wl_p, .candidate_path = with_wl_p, .live_tags_path = live_p, .managed_core = "100:200", .out_dir = out_add });
    const added_final = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_add, "final.json" }), 8192);
    try std.testing.expect(std.mem.indexOf(u8, added_final, "\"fss_internal_direct_site\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, added_final, "\"domain:csrcqsf.com\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, added_final, "\"fss_internal_direct_cidr\"") != null);
    const added_post = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_add, "post" }), 4096);
    try std.testing.expect(std.mem.indexOf(u8, added_post, "in_m7|tcp|443|csrcqsf.com|||direct\n") != null);

    // Clearing all whitelist domains + CIDRs must remove both rules cleanly (no stale copy).
    const out_rm = try std.fs.path.join(a, &.{ dir_path, "out_rm" });
    try run(a, .{ .old_path = with_wl_p, .candidate_path = no_wl_p, .live_tags_path = live_p, .managed_core = "100:200", .out_dir = out_rm });
    const removed_final = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_rm, "final.json" }), 8192);
    try std.testing.expect(std.mem.indexOf(u8, removed_final, "\"fss_internal_direct_site\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, removed_final, "\"fss_internal_direct_cidr\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, removed_final, "\"fss_internal_204\"") != null);
}

test "shunt_hot allows hot-switching fss_local_socks_in between proxy and direct while requiring cold on port change" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realpathAlloc(a, ".");

    const proxy_json =
        \\{"inbounds":[{"tag":"socks-in","protocol":"socks","port":23456},{"tag":"local-socks-in","protocol":"socks","port":10808}],
        \\ "outbounds":[
        \\   {"tag":"direct","protocol":"freedom"},
        \\   {"tag":"proxy1","protocol":"vless","settings":{"address":"1.1.1.1"}}
        \\ ],
        \\ "routing":{"rules":[
        \\   {"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"outboundTag":"proxy1"},
        \\   {"type":"field","ruleTag":"fss_local_socks_in","inboundTag":["local-socks-in"],"outboundTag":"proxy1"},
        \\   {"type":"field","ruleTag":"fss_current_main","inboundTag":["redir-in"],"outboundTag":"proxy1"}
        \\ ]}}
    ;
    const direct_json =
        \\{"inbounds":[{"tag":"socks-in","protocol":"socks","port":23456},{"tag":"local-socks-in","protocol":"socks","port":10808}],
        \\ "outbounds":[
        \\   {"tag":"direct","protocol":"freedom"},
        \\   {"tag":"proxy1","protocol":"vless","settings":{"address":"1.1.1.1"}}
        \\ ],
        \\ "routing":{"rules":[
        \\   {"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"outboundTag":"proxy1"},
        \\   {"type":"field","ruleTag":"fss_local_socks_in","inboundTag":["local-socks-in"],"outboundTag":"direct"},
        \\   {"type":"field","ruleTag":"fss_current_main","inboundTag":["redir-in"],"outboundTag":"proxy1"}
        \\ ]}}
    ;
    const port_changed_json =
        \\{"inbounds":[{"tag":"socks-in","protocol":"socks","port":23456},{"tag":"local-socks-in","protocol":"socks","port":10809}],
        \\ "outbounds":[
        \\   {"tag":"direct","protocol":"freedom"},
        \\   {"tag":"proxy1","protocol":"vless","settings":{"address":"1.1.1.1"}}
        \\ ],
        \\ "routing":{"rules":[
        \\   {"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"outboundTag":"proxy1"},
        \\   {"type":"field","ruleTag":"fss_local_socks_in","inboundTag":["local-socks-in"],"outboundTag":"direct"},
        \\   {"type":"field","ruleTag":"fss_current_main","inboundTag":["redir-in"],"outboundTag":"proxy1"}
        \\ ]}}
    ;
    try writeFile(tmp.dir, "p.json", proxy_json);
    try writeFile(tmp.dir, "d.json", direct_json);
    try writeFile(tmp.dir, "c.json", port_changed_json);
    try writeFile(tmp.dir, "live.tags", "direct\nproxy1\n");
    try tmp.dir.makeDir("out_hot");
    try tmp.dir.makeDir("out_cold");

    const pp = try std.fs.path.join(a, &.{ dir_path, "p.json" });
    const dp = try std.fs.path.join(a, &.{ dir_path, "d.json" });
    const cp = try std.fs.path.join(a, &.{ dir_path, "c.json" });
    const lp = try std.fs.path.join(a, &.{ dir_path, "live.tags" });

    const out_hot = try std.fs.path.join(a, &.{ dir_path, "out_hot" });
    try run(a, .{ .old_path = pp, .candidate_path = dp, .live_tags_path = lp, .managed_core = "100:200", .out_dir = out_hot });
    const post = try readFileAlloc(a, try std.fs.path.join(a, &.{ out_hot, "post" }), 4096);
    try std.testing.expect(std.mem.indexOf(u8, post, "local-socks-in|tcp|80||||direct\n") != null);

    const out_cold = try std.fs.path.join(a, &.{ dir_path, "out_cold" });
    try std.testing.expectError(error.ColdRequired, run(a, .{ .old_path = pp, .candidate_path = cp, .live_tags_path = lp, .managed_core = "100:200", .out_dir = out_cold }));
}
