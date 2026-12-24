//! Offline B06 route and DNS projection. The caller has already validated the
//! profile and resolved the same effective devices against a single catalog.
//! API, connectivity checks and whitelist protection precede these trees.
//! Nothing here starts Xray, expands DAT files or writes resolver configuration.
const std = @import("std");
const resolver = @import("shunt_resolver.zig");
const profile = @import("shunt_profile.zig");
const groups_mod = @import("shunt_groups.zig");
const trim = @import("shunt_fields.zig").trimField;
const Allocator = std.mem.Allocator;
const Text = []const u8;
const Value = std.json.Value;
const remaining = "remaining_xray";

pub const Kind = enum { domain, ip, protocol, any, blacklist, default, implicit_direct, pin_main };

pub fn blacklistTag(a: Allocator, base: Text, domain: bool) !Text {
    // Neither suffix can be the final Kind of an ordinary rule tag.
    return std.mem.concat(a, u8, &.{ base, if (domain) "_d" else "_i" });
}

/// A blacklist entry denotes a condition on the external blacklist, never
/// an unconditional field rule. The compiler emits only nonempty branches.
pub const Entry = struct {
    cardId: Text = "",
    inboundTag: Text = "",
    ruleId: Text,
    ruleTag: Text = "",
    kind: Kind,
    network: Text = "tcp,udp",
    port: Text = "",
    domain: []const Text = &.{},
    ip: []const Text = &.{},
    protocol: []const Text = &.{},
    outboundTag: Text,
};

pub const Tree = struct {
    cardId: Text,
    inboundTag: Text,
    owners: []const Text,
    ipv4: bool,
    ipv6: bool,
    ondemand: bool,
    exposesGate: bool,
    logicalRules: usize = 0,
    physicalRules: usize = 0,
    entries: []const Entry = &.{},
};

pub const Source = struct { cardId: Text, ruleId: Text, ipv6: bool };
pub const Token = struct {
    token: Text,
    ipv4: bool,
    ipv6: bool,
    sources: []const Source,
};
pub const Unprojectable = struct { cardId: Text, ruleId: Text, reason: Text, token: Text };
pub const Set = struct { name: Text, family: u8, dynamic: bool, timeoutSec: u32 };

pub const Dns = struct {
    ordinary: []const Token = &.{},
    dynamic: []const Token = &.{},
    static: []const Token = &.{},
    unprojectable: []const Unprojectable = &.{},
    // Includes active on-demand entrances with no finite rule of their own:
    // they can still receive a candidate supplied by another entrance.
    contributors: []const Text = &.{},
    sets: []const Set = &.{},
    // Scoped to the on-demand group, independent of globally available IPv6.
    filterOnDemandAAAA: bool = false,
    // Extra ChinaDNS-NG ondemand group only, before resolver-specific groups
    // for intersections. A static-only pool needs no DNS writes.
    additionalGroups: usize = 0,
};

pub const Result = struct {
    trees: []const Tree = &.{},
    dns: Dns = .{},
    logicalRules: usize = 0,
    physicalRules: usize = 0, // user rules after the domain / IP split
    totalEntries: usize = 0, // includes blacklist markers, defaults and pin
};

pub const Demand = struct {
    logicalRules: usize = 0,
    physicalRules: usize = 0,
    additionalGroups: usize = 0,
};

fn projectable(domain: Text) bool {
    return !std.mem.startsWith(u8, domain, "keyword:") and !std.mem.startsWith(u8, domain, "regexp:");
}

const Estimate = struct {
    demand: Demand = .{},
    active: std.StringHashMapUnmanaged(bool) = .empty, // rule ID -> target is not direct
    presets: std.StringHashMapUnmanaged(struct { physical: usize, dynamic: bool }) = .empty,

    fn count(self: *Estimate, tree: Value, entrance: bool) void {
        for (tree.object.get("rules").?.array.items) |rule| {
            const non_direct = self.active.get(get(rule, "id")) orelse continue;
            const od = entrance and non_direct;
            const kind = get(rule, "match_type");
            if (eq(kind, "preset")) {
                // The missing or ambiguous preset may expand to either
                // family or both. Its physical lower bound is zero.
                const p = self.presets.get(get(rule, "preset_id")) orelse continue;
                self.demand.physicalRules += p.physical;
                if (od and p.dynamic) self.demand.additionalGroups = 1;
            } else if (eq(kind, "custom")) {
                if (rule.object.get("custom_ips")) |ips| {
                    if (ips.array.items.len != 0) self.demand.physicalRules += 1;
                }
                if (rule.object.get("custom_domains")) |domains| {
                    if (domains.array.items.len != 0) self.demand.physicalRules += 1;
                    if (!od or self.demand.additionalGroups != 0) continue;
                    for (domains.array.items) |d| {
                        if (projectable(trim(d.string))) {
                            self.demand.additionalGroups = 1;
                            break;
                        }
                    }
                }
            } else if (eq(kind, "protocol") or eq(kind, "any")) {
                self.demand.physicalRules += 1;
            }
        }
    }
};

/// Resource diagnostics only. Do not invent outbound tags, emit partial
/// routes or assemble candidate sets when B03 cannot bind an active target.
pub fn estimate(a: Allocator, profiles: Value, resolved: resolver.Report) !Demand {
    var b = Estimate{};
    for (resolved.references) |ref| {
        if (!ref.active or eq(ref.ruleId, "__default__")) continue;
        b.demand.logicalRules += 1;
        try b.active.put(a, ref.ruleId, !eq(ref.kind, "direct"));
    }
    if (b.demand.logicalRules == 0) return b.demand;
    for (resolved.presets) |preset| {
        if (!eq(preset.status, "exact")) continue;
        var physical: usize = 0;
        if (preset.domains.len != 0) physical += 1;
        if (preset.ips.len != 0) physical += 1;
        const dynamic = for (preset.domains) |domain| {
            if (projectable(domain)) break true;
        } else false;
        try b.presets.put(a, preset.id, .{ .physical = physical, .dynamic = dynamic });
    }
    for (profiles.object.get("devices").?.array.items) |card| {
        b.count(card, onDemand(card.object.get("gate").?));
    }
    const exposes_gate = profiles.object.get("default_acl_mode").? == .string;
    b.count(profiles.object.get(remaining).?, exposes_gate and onDemand(profiles.object.get("default_gate").?));
    return b.demand;
}

const sets = [_]Set{
    .{ .name = "shunt_od_dyn", .family = 4, .dynamic = true, .timeoutSec = 86400 },
    .{ .name = "shunt_od_static", .family = 4, .dynamic = false, .timeoutSec = 0 },
    .{ .name = "shunt_od_dyn6", .family = 6, .dynamic = true, .timeoutSec = 86400 },
    .{ .name = "shunt_od_static6", .family = 6, .dynamic = false, .timeoutSec = 0 },
};

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

fn get(obj: Value, field: Text) Text {
    return obj.object.get(field).?.string;
}

fn onDemand(gate: Value) bool {
    return eq(get(gate, "ingress_mode"), "on_demand");
}

fn card6(card: Value, v6: bool) bool {
    if (!v6) return false;
    const members = card.object.get("members") orelse return false;
    for (members.array.items) |m| {
        if (m.object.get("enabled").?.bool and eq(get(m, "ipv6_mode"), "mac")) return true;
    }
    return false;
}

fn card4(card: Value, v4mac: bool) bool {
    const members = card.object.get("members") orelse return false;
    for (members.array.items) |m| {
        if (m.object.get("enabled").?.bool and (v4mac or eq(get(m, "match_mode"), "ip"))) return true;
    }
    return false;
}

fn account(v: anytype, bytes_left: *usize) !void {
    var buf: [1024]u8 = undefined;
    var discard = std.Io.Writer.Discarding.init(&buf);
    try std.json.Stringify.value(v, .{}, &discard.writer);
    const size = discard.fullCount();
    if (size > bytes_left.*) return error.TooLarge;
    bytes_left.* -= @intCast(size);
}

fn ports(a: Allocator, value: Text) !Text {
    var out: std.ArrayList(u8) = .empty;
    var parts = std.mem.splitScalar(u8, value, ',');
    while (parts.next()) |part| {
        if (out.items.len > 0) try out.append(a, ',');
        try out.appendSlice(a, trim(part));
    }
    return out.items;
}

fn values(a: Allocator, rule: Value, field: Text) ![]const Text {
    const list = (rule.object.get(field) orelse return &.{}).array.items;
    if (list.len > 65536) return error.TooLarge;
    const result = try a.alloc(Text, list.len);
    for (list, result) |item, *dest| {
        const token = trim(item.string);
        // Bare Xray domain strings have substring semantics. The device
        // editor treats a bare hostname as a suffix. Preserve regexp bytes.
        dest.* = if (eq(field, "custom_domains") and std.mem.indexOfScalar(u8, token, ':') == null)
            try std.mem.concat(a, u8, &.{ "domain:", token })
        else
            token;
    }
    return result;
}

const Pool = struct {
    const Origins = struct {
        sources: std.ArrayList(Source) = .empty,
        ipv4: bool = false,
        ipv6: bool = false,
    };
    by_token: std.StringArrayHashMapUnmanaged(Origins) = .empty,

    fn add(self: *Pool, a: Allocator, token: Text, source: Source, v4: bool, v6: bool) !void {
        const found = try self.by_token.getOrPut(a, token);
        if (!found.found_existing) found.value_ptr.* = .{};
        const origins = found.value_ptr;
        origins.ipv4 = origins.ipv4 or v4;
        origins.ipv6 = origins.ipv6 or v6;
        // A rule's expressions are visited together. Repeating a token in
        // this same rule need not duplicate the contributor.
        if (origins.sources.getLastOrNull()) |last| {
            if (eq(last.ruleId, source.ruleId) and eq(last.cardId, source.cardId)) return;
        }
        try origins.sources.append(a, source);
    }

    fn finish(self: Pool, a: Allocator) ![]const Token {
        const result = try a.alloc(Token, self.by_token.count());
        for (self.by_token.keys(), self.by_token.values(), result) |token, owners, *dest| {
            dest.* = .{
                .token = token,
                .ipv4 = owners.ipv4,
                .ipv6 = owners.ipv6,
                .sources = owners.sources.items,
            };
        }
        return result;
    }
};

const Builder = struct {
    a: Allocator,
    main: Text,
    legacy: bool,
    refs: std.StringHashMapUnmanaged(resolver.Reference) = .empty,
    defaults: std.StringHashMapUnmanaged(resolver.Reference) = .empty,
    presets: std.StringHashMapUnmanaged(resolver.Preset) = .empty,
    ordinary: Pool = .{},
    dynamic: Pool = .{},
    fixed: Pool = .{},
    unprojectable: std.ArrayList(Unprojectable) = .empty,
    contributors: std.ArrayList(Text) = .empty,
    trees: std.ArrayList(Tree) = .empty,
    pool4: bool = false,
    pool6: bool = false,
    tokens_left: usize = 65536,
    bytes_left: usize = profile.max_input,

    fn unavailable(self: *Builder, e: Entry, reason: Text, token: Text) !void {
        try self.unprojectable.append(self.a, .{ .cardId = e.cardId, .ruleId = e.ruleId, .reason = reason, .token = token });
    }

    fn project(self: *Builder, t: Tree, e: Entry) !void {
        if (eq(e.outboundTag, "direct")) return;
        const od = t.exposesGate and t.ondemand;
        const proxy = !eq(e.outboundTag, "reject");
        const source = Source{ .cardId = e.cardId, .ruleId = e.ruleId, .ipv6 = t.ipv6 };
        for (e.domain) |d| {
            if (!projectable(d)) {
                if (od) try self.unavailable(e, if (d[0] == 'k') "keyword" else "regexp", d);
                continue;
            }
            if (!proxy and !od) continue;
            // DNS names compare case-insensitively. Leave the actual Xray
            // expression and DAT identifiers untouched.
            const token = if (std.mem.startsWith(u8, d, "geosite:") or std.mem.startsWith(u8, d, "ext:")) d else try std.ascii.allocLowerString(self.a, d);
            if (proxy) try self.ordinary.add(self.a, token, source, t.ipv4, t.ipv6);
            if (od) try self.dynamic.add(self.a, token, source, self.pool4, self.pool6);
        }
        if (!od) return;
        for (e.ip) |ip| {
            const geo = std.mem.startsWith(u8, ip, "geoip:") or std.mem.startsWith(u8, ip, "ext:");
            const colon = std.mem.indexOfScalar(u8, ip, ':') != null;
            const v4 = self.pool4 and (geo or !colon);
            const v6 = self.pool6 and (geo or colon);
            if (!v4 and !v6) {
                try self.unavailable(e, if (colon) "ipv6_inactive" else "ipv4_inactive", ip);
                continue;
            }
            try self.fixed.add(self.a, ip, source, v4, v6);
        }
        if (e.kind == .any) try self.unavailable(e, "any", "");
        for (e.protocol) |proto| try self.unavailable(e, "protocol", proto);
    }

    fn append(self: *Builder, t: Tree, list: *std.ArrayList(Entry), entry: Entry) !void {
        var e = entry;
        e.cardId = t.cardId;
        e.inboundTag = t.inboundTag;
        // Length-delimit the first ID: "a_b" + "c" and "a" + "b_c" must
        // never create the same tag. No array position or port in the tag.
        e.ruleTag = try std.fmt.allocPrint(self.a, "fss_m_{d}_{s}_{s}_{s}", .{
            t.cardId.len, t.cardId, e.ruleId, @tagName(e.kind),
        });
        const n = e.domain.len + e.ip.len + e.protocol.len;
        if (n > self.tokens_left) return error.TooLarge;
        self.tokens_left -= n;
        try account(e, &self.bytes_left);
        try self.project(t, e);
        try list.append(self.a, e);
    }

    fn user(self: *Builder, t: Tree, list: *std.ArrayList(Entry), rule: Value) !void {
        const id = get(rule, "id");
        const ref = self.refs.get(id) orelse return error.InvalidResolution;
        if (!eq(ref.cardId, t.cardId) or !eq(ref.kind, get(rule.object.get("target").?, "kind"))) return error.InvalidResolution;
        const kind = get(rule, "match_type");
        var entry = Entry{
            .kind = .any,
            .ruleId = id,
            .network = get(rule, "network"),
            .port = try ports(self.a, get(rule, "port")),
            .outboundTag = ref.outboundTag,
        };
        if (eq(kind, "protocol")) {
            entry.kind = .protocol;
            entry.protocol = try values(self.a, rule, "protocol");
            if (entry.protocol.len == 0) return error.InvalidResolution;
            return self.append(t, list, entry);
        }
        if (eq(kind, "any")) return self.append(t, list, entry);

        var domains: []const Text = &.{};
        var ips: []const Text = &.{};
        if (eq(kind, "preset")) {
            if (!eq(ref.presetId, get(rule, "preset_id"))) return error.InvalidResolution;
            const preset = self.presets.get(ref.presetId) orelse return error.InvalidResolution;
            if (!eq(preset.status, "exact")) return error.InvalidResolution;
            domains = preset.domains;
            ips = preset.ips;
        } else if (eq(kind, "custom")) {
            domains = try values(self.a, rule, "custom_domains");
            ips = try values(self.a, rule, "custom_ips");
        }
        if (domains.len == 0 and ips.len == 0) return error.InvalidResolution;
        // R9: mutually adjacent OR alternatives. Retain the same port,
        // transport and outbound, never combine domain and ip as an AND.
        if (domains.len != 0) {
            entry.kind = .domain;
            entry.domain = domains;
            try self.append(t, list, entry);
        }
        if (ips.len != 0) {
            entry.kind = .ip;
            entry.domain = &.{};
            entry.ip = ips;
            try self.append(t, list, entry);
        }
    }

    fn addTree(self: *Builder, tree: Tree, doc: ?Value) !void {
        var t = tree;
        var entries: std.ArrayList(Entry) = .empty;
        if (doc) |obj| {
            if (t.ondemand and t.exposesGate) try self.contributors.append(self.a, t.cardId);
            const blacklist = Entry{ .ruleId = "__blacklist__", .kind = .blacklist, .outboundTag = self.main };
            if (self.legacy) try self.append(t, &entries, blacklist);
            const first = entries.items.len;
            for (obj.object.get("rules").?.array.items) |rule| {
                if (!rule.object.get("enabled").?.bool) continue;
                try self.user(t, &entries, rule);
                t.logicalRules += 1;
            }
            t.physicalRules = entries.items.len - first;
            if (!self.legacy) try self.append(t, &entries, blacklist);
            if (t.ondemand) {
                try self.append(t, &entries, .{ .kind = .implicit_direct, .ruleId = "__ondemand_direct__", .outboundTag = "direct" });
            } else {
                const fallback = self.defaults.get(t.cardId) orelse return error.InvalidResolution;
                if (!eq(fallback.kind, get(obj.object.get("default_target").?, "kind"))) return error.InvalidResolution;
                try self.append(t, &entries, .{ .kind = .default, .ruleId = "__default__", .outboundTag = fallback.outboundTag });
            }
        } else {
            try self.append(t, &entries, .{ .kind = .pin_main, .ruleId = "__main__", .outboundTag = self.main });
        }
        t.entries = entries.items;
        try self.trees.append(self.a, t);
    }

    fn finish(self: Builder) !Result {
        const start: usize = if (self.pool4) 0 else 2;
        const end: usize = if (self.pool6) 4 else 2;
        var result = Result{
            .trees = self.trees.items,
            .dns = .{
                .ordinary = try self.ordinary.finish(self.a),
                .dynamic = try self.dynamic.finish(self.a),
                .static = try self.fixed.finish(self.a),
                .unprojectable = self.unprojectable.items,
                .contributors = self.contributors.items,
                .sets = sets[start..end],
                .filterOnDemandAAAA = self.dynamic.by_token.count() != 0 and !self.pool6,
                .additionalGroups = if (self.dynamic.by_token.count() == 0) 0 else 1,
            },
        };
        for (result.trees) |t| {
            result.logicalRules += t.logicalRules;
            result.physicalRules += t.physicalRules;
            result.totalEntries += t.entries.len;
        }
        var limit: usize = profile.max_input;
        try account(result, &limit);
        return result;
    }
};

/// Inputs borrow the same request arena. Only the B03 main tag is ordered:
/// it is registered first, even if no rule references the main node.
pub fn compile(a: Allocator, profiles: Value, resolved: resolver.Report, main_mode: u8, ipv6: bool, v6mac: bool, v4mac: bool) !Result {
    return compileWithGroups(a, profiles, resolved, null, main_mode, ipv6, v6mac, v4mac);
}

pub fn compileWithGroups(a: Allocator, profiles: Value, resolved: resolver.Report, grp: ?groups_mod.Result, main_mode: u8, ipv6: bool, v6mac: bool, v4mac: bool) !Result {
    const cards = profiles.object.get("devices").?.array.items;
    var has_xray = false;
    for (cards) |c| {
        if (c.object.get("enabled").?.bool and profile.number(c.object.get("mode").?) == 7) {
            has_xray = true;
            break;
        }
    }
    var has_main_group = false;
    if (profiles.object.get("main_target")) |mt| {
        if (mt == .object) {
            if (mt.object.get("kind")) |kv| {
                if (kv == .string and eq(kv.string, "group")) has_main_group = true;
            }
        }
    }
    if (main_mode != 7 and !has_xray and !has_main_group) return .{};
    if (!resolved.ok or !eq(resolved.mainStatus, "exact") or resolved.physicalTags.len == 0) return error.InvalidResolution;
    const effective_main = if (grp) |g| (if (g.mainOutboundTag.len > 0) g.mainOutboundTag else resolved.physicalTags[0]) else resolved.physicalTags[0];
    var b = Builder{
        .a = a,
        .main = effective_main,
        .legacy = eq(get(profiles, "blacklist_policy"), "legacy_before_user_rules"),
    };
    for (resolved.references) |raw_ref| {
        if (!raw_ref.active) continue;
        var ref = raw_ref;
        if (ref.groupId.len > 0) {
            if (grp) |gres| {
                if (gres.byId(ref.groupId)) |g| {
                    if (eq(g.strategy, "manual") and g.selectedTag.len > 0) {
                        ref.outboundTag = g.selectedTag;
                    }
                }
            }
        }
        if ((ref.status != .exact and ref.status != .rebound) or ref.outboundTag.len == 0) return error.InvalidResolution;
        if (eq(ref.ruleId, "__default__")) {
            try b.defaults.putNoClobber(a, ref.cardId, ref);
        } else try b.refs.putNoClobber(a, ref.ruleId, ref);
    }
    for (resolved.presets) |preset| try b.presets.putNoClobber(a, preset.id, preset);

    const default_gate = profiles.object.get("default_gate").?;
    const follows = profiles.object.get("default_acl_mode").? == .string;
    var pinned: std.ArrayList(Text) = .empty;
    var shared: std.ArrayList(Text) = .empty;
    var redir: std.ArrayList(Text) = .empty;
    var pin4 = false;
    var pin6 = false;
    var redir4 = main_mode != 7 and follows;
    var redir6 = main_mode != 7 and ipv6 and follows;
    var shared4 = main_mode == 7 and follows;
    var shared6 = main_mode == 7 and ipv6 and follows;
    b.pool4 = main_mode == 7 and follows and onDemand(default_gate);
    b.pool6 = shared6 and onDemand(default_gate);
    // Determine consumers first. Even a v4-only contributor's hostname can
    // fill the shared v6 set when another on-demand entrance supports v6.
    for (cards) |c| {
        if (!c.object.get("enabled").?.bool) continue;
        const v4 = card4(c, v4mac);
        const v6 = card6(c, ipv6 and v6mac);
        const mode = profile.number(c.object.get("mode").?).?;
        if (mode == 7) {
            if (onDemand(c.object.get("gate").?)) {
                b.pool4 = b.pool4 or v4;
                b.pool6 = b.pool6 or v6;
            }
        } else if (mode != 0) {
            if (main_mode != 7) {
                try redir.append(a, get(c, "id"));
                redir4 = redir4 or v4;
                redir6 = redir6 or v6;
            } else if (eq(get(c, "outbound_policy"), "follow_shunt")) {
                try shared.append(a, get(c, "id"));
                shared4 = shared4 or v4;
                shared6 = shared6 or v6;
            } else {
                try pinned.append(a, get(c, "id"));
                pin4 = pin4 or v4;
                pin6 = pin6 or v6;
            }
        }
    }

    for (cards) |c| {
        if (!c.object.get("enabled").?.bool or profile.number(c.object.get("mode").?) != 7) continue;
        const id = get(c, "id");
        try b.addTree(.{
            .cardId = id,
            .inboundTag = try std.mem.concat(a, u8, &.{ "in_", id }),
            .owners = try a.dupe(Text, &.{id}),
            .ipv4 = card4(c, v4mac),
            .ipv6 = card6(c, ipv6 and v6mac),
            .ondemand = onDemand(c.object.get("gate").?),
            .exposesGate = true,
        }, c);
    }
    if (main_mode == 7) {
        if (follows) try shared.append(a, remaining);
        if (shared.items.len > 0) try b.addTree(.{
            .cardId = remaining,
            .inboundTag = "tproxy-in",
            .owners = shared.items,
            .ipv4 = shared4,
            .ipv6 = shared6,
            .ondemand = onDemand(default_gate),
            .exposesGate = follows,
        }, profiles.object.get("remaining_xray").?);
        if (pinned.items.len > 0) try b.addTree(.{
            .cardId = "__main__",
            .inboundTag = "direct-main-in",
            .owners = pinned.items,
            .ipv4 = pin4,
            .ipv6 = pin6,
            .ondemand = false,
            .exposesGate = false,
        }, null);
    } else {
        if (follows) try redir.append(a, remaining);
        if (redir.items.len > 0) try b.addTree(.{
            .cardId = "__main__",
            .inboundTag = "redir-in",
            .owners = redir.items,
            .ipv4 = redir4,
            .ipv6 = redir6,
            .ondemand = false,
            .exposesGate = false,
        }, null);
    }
    return b.finish();
}

fn parse(a: Allocator, raw: Text) !Value {
    return std.json.parseFromSliceLeaky(Value, a, raw, .{});
}

// These are the routing fields consumed after B02. Exercise the real B03
// directory binding and preset expansion rather than synthetic tag lookup.
fn fixture(a: Allocator) !Value {
    return parse(a,
        \\{"blacklist_policy":"after_user_rules","default_acl_mode":0,"default_gate":{"ingress_mode":"on_demand"},
        \\"devices":[
        \\{"id":"a_b","enabled":true,"mode":7,"members":[{"id":"m1","enabled":true,"match_mode":"ip","ip":"192.0.2.10","ipv6_mode":"skip"}],"gate":{"ingress_mode":"on_demand"},
        \\"rules":[{"id":"port","enabled":true,"match_type":"any","port":"3000","network":"udp","target":{"kind":"block"}},
        \\{"id":"c","enabled":true,"match_type":"custom","port":"80, 443","network":"tcp,udp",
        \\"custom_domains":["one.test","regexp:^a[0-9]{1,3}\\.test$","keyword:foo","full:end.test"],
        \\"custom_ips":["8.8.8.8/32","2001:db8::/32"],"target":{"kind":"node","node_id":"3","identity":"saved"}},
        \\{"id":"skip","enabled":false,"match_type":"preset","preset_id":"gone","target":{"kind":"node","identity":"gone"}}],
        \\"default_target":{"kind":"node","identity":"gone"}},
        \\{"id":"a","enabled":true,"mode":7,"members":[{"id":"m1","enabled":true,"match_mode":"ip_mac","ip":"192.0.2.11","mac":"02:00:00:00:00:01","ipv6_mode":"mac"}],"gate":{"ingress_mode":"on_demand"},
        \\"rules":[{"id":"b_c","enabled":true,"match_type":"custom","port":"","network":"tcp",
        \\"custom_domains":["domain:ONE.TEST","domain:one.test"],"target":{"kind":"block"}},
        \\{"id":"set","enabled":true,"match_type":"preset","preset_id":"news","port":"","network":"tcp,udp","target":{"kind":"main"}},
        \\{"id":"ignore","enabled":true,"match_type":"custom","port":"","network":"tcp","custom_domains":["local.test"],"target":{"kind":"direct"}},
        \\{"id":"bt","enabled":true,"match_type":"protocol","port":"","network":"tcp,udp","protocol":["bittorrent"],"target":{"kind":"block"}}],
        \\"default_target":{"kind":"block"}}],
        \\"remaining_xray":{"rules":[{"id":"shared","enabled":true,"match_type":"custom","port":"","network":"tcp",
        \\"custom_domains":["shared.test"],"target":{"kind":"main"}}],"default_target":{"kind":"block"}}}
    );
}

fn resolveFixture(a: Allocator, doc: Value) !resolver.Report {
    return resolver.scanDocument(a, try parse(a,
        \\{"mainMode":7,"mainId":"1","nodes":[{"id":"1","identity":"first","type":4},
        \\{"id":"3","identity":"other","type":4},{"id":"7","identity":"saved","type":4}],
        \\"presets":[{"id":"news","site":["news"],"ip":["news"]}],"rulesetRev":"pinned"}
    ), doc);
}

test "plan routes: OR, C6, stable distinct tags and shared dual-stack projection" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const doc = try fixture(a);
    const refs = try resolveFixture(a, doc);
    const result = try compile(a, doc, refs, 7, true, true, true);
    const check = std.testing.expectEqualStrings;
    try std.testing.expectEqual(2, result.trees.len);
    try std.testing.expectEqual(6, result.logicalRules);
    try std.testing.expectEqual(8, result.physicalRules);
    try std.testing.expectEqual(12, result.totalEntries);
    const entries = result.trees[0].entries;
    try std.testing.expectEqual(Kind.any, entries[0].kind);
    try check("reject", entries[0].outboundTag);
    try check("3000", entries[0].port);
    try check("udp", entries[0].network);
    try std.testing.expectEqual(Kind.domain, entries[1].kind);
    try std.testing.expectEqual(Kind.ip, entries[2].kind);
    for (entries[1..3]) |entry| {
        try check("in_a_b", entry.inboundTag);
        try check("proxy7", entry.outboundTag);
        try check("c", entry.ruleId);
        try check("80,443", entry.port);
    }
    try check("regexp:^a[0-9]{1,3}\\.test$", entries[1].domain[1]);
    try std.testing.expect(entries[1].ip.len == 0 and entries[2].domain.len == 0);
    try std.testing.expect(!eq(entries[1].ruleTag, result.trees[1].entries[0].ruleTag));
    try std.testing.expectEqual(Kind.blacklist, entries[3].kind);
    try std.testing.expectEqual(Kind.implicit_direct, entries[4].kind);
    try check("direct", entries[4].outboundTag);
    try std.testing.expectEqual(3, result.dns.dynamic.len);
    try std.testing.expectEqual(3, result.dns.ordinary.len);
    try std.testing.expectEqual(3, result.dns.static.len);
    try std.testing.expectEqual(4, result.dns.unprojectable.len);
    try std.testing.expectEqual(4, result.dns.sets.len);
    try std.testing.expectEqual(1, result.dns.additionalGroups);
    const first = result.dns.dynamic[0];
    try check("domain:one.test", first.token);
    try std.testing.expectEqual(2, first.sources.len);
    try std.testing.expect(first.ipv6 and !first.sources[0].ipv6 and first.sources[1].ipv6);
    try check("8.8.8.8/32", result.dns.static[0].token);
    try std.testing.expect(!result.dns.static[0].ipv6 and !result.dns.static[1].ipv4);
    try check("geoip:news", result.dns.static[2].token);
    try check("geosite:news", result.dns.dynamic[2].token);
    const single = try compile(a, doc, refs, 7, true, false, true);
    try std.testing.expectEqual(2, single.dns.sets.len);
    try std.testing.expectEqual(2, single.dns.static.len);
    try std.testing.expect(!single.dns.dynamic[0].ipv6);
    try std.testing.expect(single.dns.filterOnDemandAAAA and !result.dns.filterOnDemandAAAA);
    // Mode 2 with active mode-7 device cards now compiles those device trees
    // (default_acl_mode=0 here so no redir-in tree is emitted).
    const mixed = try compile(a, doc, refs, 2, true, true, true);
    try std.testing.expectEqual(2, mixed.trees.len);
    try check("in_a_b", mixed.trees[0].inboundTag);
    try check("in_a", mixed.trees[1].inboundTag);
    const cards = doc.object.get("devices").?.array.items;
    try cards[0].object.put("enabled", .{ .bool = false });
    try cards[1].object.getPtr("members").?.array.items[0].object.put("match_mode", .{ .string = "mac" });
    const v6 = try compile(a, doc, try resolveFixture(a, doc), 7, true, true, false);
    try std.testing.expect(!v6.trees[0].ipv4 and v6.trees[0].ipv6);
    try std.testing.expectEqual(2, v6.dns.sets.len);
    try std.testing.expectEqual(6, v6.dns.sets[0].family);
    try std.testing.expect(!v6.dns.dynamic[0].ipv4 and !v6.dns.ordinary[0].ipv4);
    try std.testing.expect(!v6.dns.filterOnDemandAAAA and !v6.dns.static[0].ipv4);
}

test "plan routes: R4/R5, shared tree without a default entrance and disabled trees" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var doc = try fixture(a);
    try doc.object.put("blacklist_policy", .{ .string = "legacy_before_user_rules" });
    const cards = doc.object.getPtr("devices").?.array.items;
    try cards[0].object.put("mode", .{ .integer = 5 });
    try cards[0].object.put("outbound_policy", .{ .string = "follow_shunt" });
    try cards[1].object.put("mode", .{ .integer = 1 });
    try cards[1].object.put("outbound_policy", .{ .string = "pin_main" });
    const plan = try compile(a, doc, try resolveFixture(a, doc), 7, true, true, true);
    try std.testing.expectEqual(2, plan.trees.len);
    try std.testing.expectEqual(1, plan.logicalRules);
    const shared = plan.trees[0];
    try std.testing.expect(!shared.exposesGate and !shared.ipv6 and shared.ondemand);
    try std.testing.expectEqualStrings("tproxy-in", shared.inboundTag);
    try std.testing.expectEqual(Kind.blacklist, shared.entries[0].kind);
    try std.testing.expectEqual(Kind.implicit_direct, shared.entries[2].kind);
    try std.testing.expectEqualStrings("direct-main-in", plan.trees[1].inboundTag);
    try std.testing.expectEqualStrings("proxy1", plan.trees[1].entries[0].outboundTag);
    try std.testing.expectEqual(1, plan.dns.ordinary.len);
    try std.testing.expectEqual(0, plan.dns.contributors.len);
    try std.testing.expectEqual(0, plan.dns.dynamic.len);
    try std.testing.expectEqual(0, plan.dns.sets.len);
    try cards[0].object.put("outbound_policy", .{ .string = "pin_main" });
    const pinned = try compile(a, doc, try resolveFixture(a, doc), 7, true, true, true);
    try std.testing.expectEqual(1, pinned.trees.len);
    try std.testing.expectEqual(2, pinned.trees[0].owners.len);
    try std.testing.expectEqual(0, pinned.dns.ordinary.len);

    try doc.object.put("default_acl_mode", .{ .string = "follow" });
    const defaults = try compile(a, doc, try resolveFixture(a, doc), 7, true, false, true);
    try std.testing.expect(defaults.trees[0].ipv6 and defaults.trees[0].exposesGate);
    try std.testing.expect(defaults.dns.dynamic[0].ipv6);
    try std.testing.expect(!defaults.trees[1].ipv6);
    try doc.object.getPtr("default_gate").?.object.put("ingress_mode", .{ .string = "all" });
    const explicit = try compile(a, doc, try resolveFixture(a, doc), 7, true, false, true);
    try std.testing.expectEqual(Kind.default, explicit.trees[0].entries[2].kind);
    try std.testing.expectEqualStrings("reject", explicit.trees[0].entries[2].outboundTag);
}

test "plan routes: C6 with only a static contributor and after its removal" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const doc = try fixture(a);
    const cards = doc.object.get("devices").?.array.items;
    try cards[1].object.put("enabled", .{ .bool = false });
    const rules = cards[0].object.get("rules").?.array.items;
    try rules[1].object.put("custom_domains", try parse(a, "[]"));
    try rules[1].object.put("custom_ips", try parse(a,
        \\["8.8.8.8/32"]
    ));
    try rules[1].object.put("target", try parse(a,
        \\{"kind":"main"}
    ));
    const before = try compile(a, doc, try resolveFixture(a, doc), 7, false, false, true);
    try std.testing.expectEqual(0, before.dns.additionalGroups);
    try std.testing.expectEqual(1, before.dns.static.len);
    try std.testing.expectEqualStrings("c", before.dns.static[0].sources[0].ruleId);
    try std.testing.expectEqualStrings("reject", before.trees[0].entries[0].outboundTag);
    try std.testing.expectEqualStrings("proxy1", before.trees[0].entries[1].outboundTag);
    try rules[1].object.put("enabled", .{ .bool = false });
    const after = try compile(a, doc, try resolveFixture(a, doc), 7, false, false, true);
    try std.testing.expectEqual(0, after.dns.static.len + after.dns.dynamic.len);
    try std.testing.expectEqual(1, after.logicalRules);
    try std.testing.expectEqualStrings("port", after.dns.unprojectable[0].ruleId);
}

test "plan routes: unresolved references keep known OR, protocol and any demand without routes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const doc = try fixture(a);
    const known = try resolveFixture(a, doc);
    const plan = try compile(a, doc, known, 7, true, true, true);
    try std.testing.expectEqual(Demand{
        .logicalRules = plan.logicalRules,
        .physicalRules = plan.physicalRules,
        .additionalGroups = plan.dns.additionalGroups,
    }, try estimate(a, doc, known));

    const cards = doc.object.get("devices").?.array.items;
    const rules = cards[0].object.get("rules").?.array.items;
    try rules[2].object.put("enabled", .{ .bool = true }); // unknown preset and node
    const unresolved = try resolveFixture(a, doc);
    try std.testing.expect(!unresolved.ok);
    try std.testing.expectError(error.InvalidResolution, compile(a, doc, unresolved, 7, true, true, true));
    try std.testing.expectEqual(Demand{ .logicalRules = 7, .physicalRules = 8, .additionalGroups = 1 }, try estimate(a, doc, unresolved));

    try cards[1].object.put("enabled", .{ .bool = false });
    try rules[1].object.put("custom_domains", try parse(a,
        \\["keyword:test","regexp:^a{1,3}"]
    ));
    try std.testing.expectEqual(Demand{ .logicalRules = 3, .physicalRules = 3 }, try estimate(a, doc, try resolveFixture(a, doc)));
    // A real preset still contributes even when its target is missing.
    try rules[2].object.put("preset_id", .{ .string = "news" });
    try std.testing.expectEqual(Demand{ .logicalRules = 3, .physicalRules = 5, .additionalGroups = 1 }, try estimate(a, doc, try resolveFixture(a, doc)));
    try rules[2].object.put("target", try parse(a,
        \\{"kind":"direct"}
    ));
    try std.testing.expectEqual(Demand{ .logicalRules = 3, .physicalRules = 5 }, try estimate(a, doc, try resolveFixture(a, doc)));
}

test "plan routes: estimate skips defaults and shared trees without an on-demand entrance" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var doc = try fixture(a);
    const cards = doc.object.get("devices").?.array.items;
    try cards[0].object.put("mode", .{ .integer = 5 });
    try cards[0].object.put("outbound_policy", .{ .string = "follow_shunt" });
    try cards[1].object.put("enabled", .{ .bool = false });
    const shared = doc.object.getPtr(remaining).?;
    const r = &shared.object.get("rules").?.array.items[0];
    try r.object.put("target", try parse(a,
        \\{"kind":"node","identity":"gone"}
    ));
    try std.testing.expectEqual(Demand{ .logicalRules = 1, .physicalRules = 1 }, try estimate(a, doc, try resolveFixture(a, doc)));
    try doc.object.put("default_acl_mode", .{ .string = "follow" });
    try std.testing.expectEqual(Demand{ .logicalRules = 1, .physicalRules = 1, .additionalGroups = 1 }, try estimate(a, doc, try resolveFixture(a, doc)));

    try r.object.put("enabled", .{ .bool = false });
    try doc.object.getPtr(remaining).?.object.put("default_target", r.object.get("target").?);
    try doc.object.getPtr("default_gate").?.object.put("ingress_mode", .{ .string = "chnroute" });
    const only_default = try resolveFixture(a, doc);
    try std.testing.expect(!only_default.ok);
    try std.testing.expectEqual(Demand{}, try estimate(a, doc, only_default));
}

test "plan routes: refuse preset amplification" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const doc = try fixture(a);
    var refs = try resolveFixture(a, doc);
    const items = try a.alloc(Text, 65537);
    @memset(items, "domain:large.test");
    refs.presets = &.{.{ .id = "news", .status = "exact", .domains = items, .ips = &.{} }};
    try std.testing.expectError(error.TooLarge, compile(a, doc, refs, 7, true, true, true));
    // Size and occurrence limits are independent. A shared large token can
    // exceed the byte budget well before the occurrence cap.
    const long = items[0..4096];
    @memset(long, "domain:" ++ ("long.test." ** 410) ++ "test");
    refs.presets = &.{.{ .id = "news", .status = "exact", .domains = long, .ips = &.{} }};
    try std.testing.expectError(error.TooLarge, compile(a, doc, refs, 7, true, true, true));
}
