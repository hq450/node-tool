//! B11 exports a private, offline Xray candidate. The compiled B06 plan is
//! the only source of device selection, tree order, slots and route targets.
//! No access to DBus, live caches, services, shell generators or the network.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const planner = @import("shunt_plan.zig");
const groups_mod = @import("shunt_groups.zig");
const profile = @import("shunt_profile.zig");
const fields = @import("shunt_fields.zig");
const routes = @import("shunt_plan_routes.zig");
const migration = @import("shunt_migration.zig");
const files = @import("shunt_migration_files.zig");
const token = @import("shunt_confirmation.zig");
const Text = ctx.Text;
const Value = ctx.Value;
const Allocator = ctx.Allocator;
const eq = ctx.eq;
const Plan = planner.Plan;
const Texts = []const Text;

fn json(a: Allocator, value: anytype, options: std.json.Stringify.Options) !Text {
    var buffer: [2048]u8 = undefined;
    var counter = std.Io.Writer.Discarding.init(&buffer);
    try std.json.Stringify.value(value, options, &counter.writer);
    if (counter.fullCount() > profile.max_input) return error.TooLarge;
    return std.json.Stringify.valueAlloc(a, value, options);
}

fn valueOf(a: Allocator, value: anytype) !Value {
    return std.json.parseFromSliceLeaky(Value, a, try json(a, value, .{}), .{});
}

fn list(a: Allocator, obj: Value, key: Text, domain: bool) !Texts {
    const values = obj.object.get(key) orelse return error.InvalidLists;
    if (values != .array or values.array.items.len > 65536) return error.InvalidLists;
    var unique: std.StringArrayHashMapUnmanaged(void) = .empty;
    for (values.array.items) |item| {
        if (item != .string or !fields.validListItem(item.string, domain)) return error.InvalidLists;
        const term = if (domain and std.mem.indexOfScalar(u8, item.string, ':') == null)
            try std.mem.concat(a, u8, &.{ "domain:", item.string })
        else
            item.string;
        try unique.put(a, term, {});
    }
    return unique.keys();
}

const Rule = struct {
    type: Text = "field",
    ruleTag: Text,
    inboundTag: Texts,
    outboundTag: ?Text = null,
    balancerTag: ?Text = null,
    network: ?Text = null,
    port: ?Text = null,
    domain: ?Texts = null,
    ip: ?Texts = null,
    protocol: ?Texts = null,
};

fn assignTarget(rule: *Rule, target_tag: Text) void {
    if (groups_mod.isBalancerTag(target_tag)) {
        rule.balancerTag = target_tag;
        rule.outboundTag = null;
    } else {
        rule.outboundTag = target_tag;
        rule.balancerTag = null;
    }
}

fn ruleTargetTag(rule: Rule) Text {
    return rule.balancerTag orelse rule.outboundTag orelse "";
}

const Origin = struct {
    ruleTag: Text,
    inboundTag: Texts,
    outboundTag: Text,
    cardId: Text,
    ruleId: Text,
    branch: Text,
};

const Builder = struct {
    a: Allocator,
    main: Text,
    rules: std.ArrayList(Rule) = .empty,
    index: std.ArrayList(Origin) = .empty,
    seen: std.StringHashMapUnmanaged(void) = .empty,

    fn add(self: *Builder, rule: Rule, card: Text, id: Text, branch: Text) !void {
        const tgt = ruleTargetTag(rule);
        if (rule.inboundTag.len == 0 or tgt.len == 0 or
            (rule.ip != null and rule.domain != null)) return error.InvalidRoute;
        if ((try self.seen.getOrPut(self.a, rule.ruleTag)).found_existing) return error.InvalidRoute;
        try self.rules.append(self.a, rule);
        try self.index.append(self.a, .{
            .ruleTag = rule.ruleTag,
            .inboundTag = rule.inboundTag,
            .outboundTag = tgt,
            .cardId = card,
            .ruleId = id,
            .branch = branch,
        });
    }

    fn render(self: *Builder, p: *const Plan, lists: Value) !void {
        if (lists != .object or lists.object.count() != 4) return error.InvalidLists;
        const white = try list(self.a, lists, "whiteDomains", true);
        const white_ip = try list(self.a, lists, "whiteCidrs", false);
        const black = try list(self.a, lists, "blackDomains", true);
        const black_ip = try list(self.a, lists, "blackCidrs", false);
        // ChinaDNS and local probes use the loopback SOCKS listener. A
        // blanket port-53 rule would also capture unrelated device traffic.
        var socks_rule = Rule{ .ruleTag = "fss_socks_in", .inboundTag = &.{"socks-in"} };
        assignTarget(&socks_rule, self.main);
        try self.add(socks_rule, "__system__", "socks-in", "socks");
        try self.add(.{ .ruleTag = "fss_api_in", .inboundTag = &.{"api-in"}, .outboundTag = "api" }, "__system__", "api-in", "api");
        if (p.localSocks.enabled) {
            var lsocks_rule = Rule{ .ruleTag = "fss_local_socks_in", .inboundTag = &.{"local-socks-in"} };
            if (eq(p.localSocks.mode, "direct")) {
                lsocks_rule.outboundTag = p.system.directTag;
            } else {
                assignTarget(&lsocks_rule, self.main);
            }
            try self.add(lsocks_rule, "__system__", "local-socks-in", "local_socks");
        }
        const uses_xray = p.mainMode == 7 or p.resources.xrayCards > 0 or p.activeGroups > 0;
        if (!uses_xray) {
            // Pure kernel mode (no active mode-7 device cards or node groups).
            if (p.routing.trees.len != 0 or p.listeners.len > 1) return error.InvalidRoute;
            if (p.listeners.len != 0) {
                var main_rule = Rule{ .ruleTag = "fss_current_main", .inboundTag = &.{"redir-in"} };
                assignTarget(&main_rule, self.main);
                try self.add(main_rule, "__system__", "redir-in", "main");
            }
            return;
        }
        const trees = p.routing.trees;
        if (trees.len != p.listeners.len) return error.InvalidRoute;
        if (trees.len == 0) return;
        try self.renderTrees(trees, p.system.directTag, p.system.blockTag, p.system.guardDomains, white, white_ip, black, black_ip);
    }

    fn renderTrees(
        self: *Builder,
        trees: []const routes.Tree,
        direct_tag: Text,
        block_tag: Text,
        guard_domains: Texts,
        white: Texts,
        white_ip: Texts,
        black: Texts,
        black_ip: Texts,
    ) !void {
        const tags = try self.a.alloc(Text, trees.len);
        for (trees, tags) |t, *tag| tag.* = t.inboundTag;
        try self.add(.{ .ruleTag = "fss_internal_204", .inboundTag = tags, .outboundTag = direct_tag, .domain = guard_domains }, "__system__", "system_204", "domain");
        if (white.len != 0) try self.add(.{ .ruleTag = "fss_internal_direct_site", .inboundTag = tags, .outboundTag = direct_tag, .domain = white }, "__system__", "whitelist", "domain");
        if (white_ip.len != 0) try self.add(.{ .ruleTag = "fss_internal_direct_cidr", .inboundTag = tags, .outboundTag = direct_tag, .ip = white_ip }, "__system__", "whitelist", "ip");

        for (trees) |t| {
            const scope = try self.a.alloc(Text, 1);
            scope[0] = t.inboundTag;
            var tree_default: Text = "";
            for (t.entries) |e| {
                if (e.kind == .default and !eq(e.outboundTag, direct_tag) and !eq(e.outboundTag, block_tag)) {
                    tree_default = e.outboundTag;
                    break;
                }
            }
            for (t.entries) |e| {
                if (!eq(e.inboundTag, t.inboundTag) or !eq(e.cardId, t.cardId)) return error.InvalidRoute;
                if (tree_default.len != 0 and e.kind == .domain and eq(e.outboundTag, direct_tag) and hasGeositeCn(e.domain)) {
                    var guard_rule = Rule{
                        .ruleTag = try std.mem.concat(self.a, u8, &.{ e.ruleTag, "_cn_guard" }),
                        .inboundTag = scope,
                        .network = e.network,
                        .port = if (e.port.len == 0) null else e.port,
                        .domain = &gfw_cn_guard_domains,
                    };
                    assignTarget(&guard_rule, tree_default);
                    try self.add(guard_rule, e.cardId, e.ruleId, "cn_guard");
                }
                var rule = Rule{
                    .ruleTag = e.ruleTag,
                    .inboundTag = scope,
                    .network = e.network,
                    .port = if (e.port.len == 0) null else e.port,
                };
                assignTarget(&rule, e.outboundTag);
                switch (e.kind) {
                    .blacklist => {
                        // This placeholder can expand into zero, one or two
                        // adjacent branches. An empty catch-all is never safe.
                        if (black.len != 0) {
                            rule.ruleTag = try routes.blacklistTag(self.a, e.ruleTag, true);
                            rule.domain = black;
                            try self.add(rule, e.cardId, e.ruleId, "domain");
                        }
                        if (black_ip.len != 0) {
                            rule.ruleTag = try routes.blacklistTag(self.a, e.ruleTag, false);
                            rule.domain = null;
                            rule.ip = black_ip;
                            try self.add(rule, e.cardId, e.ruleId, "ip");
                        }
                        continue;
                    },
                    .domain => rule.domain = e.domain,
                    .ip => rule.ip = e.ip,
                    .protocol => rule.protocol = e.protocol,
                    .any, .default, .implicit_direct, .pin_main => {},
                }
                try self.add(rule, e.cardId, e.ruleId, @tagName(e.kind));
            }
        }
    }
};

// Domains resolved to overseas IPs by fancyss trust-dns (via gfw.txt / rotlist.txt)
// that overlap with geosite:cn (e.g. domain:cn or domestic Google entries). Without
// a guard ahead of `geosite:cn -> direct` (such as Global Ingress auto-added chnlist),
// Xray would route them to freedom direct and dial the GFW-blocked overseas IP.
const gfw_cn_guard_domains = [_]Text{
    "domain:googleapis.cn",
    "domain:ggpht.cn",
    "full:connectivitycheck.gstatic.com",
    "full:www.gstatic.com",
    "domain:bloomberg.cn",
    "domain:cnex.org.cn",
    "domain:hotels.cn",
    "domain:softonic.cn",
    "domain:zmw.cn",
};

fn hasGeositeCn(domains: Texts) bool {
    for (domains) |d| {
        if (std.ascii.eqlIgnoreCase(d, "geosite:cn")) return true;
    }
    return false;
}

// Non-standard TLS / push / IoT / voice / IM endpoints that break if sniffed SNI
// overrides the original destination IP under routeOnly=false (even on Web/CDN ports).
// Non-Web ports (995/993/465/587/5223/5228/8883/...) are preserved by Xray Patch 10,
// and IPv6 / .cn domains are preserved by Patches 07 & 08.
// Xray matches ExcludeForDomain against strings.ToLower(domain) and keeps ob.RouteTarget
// on transparent dokodemo-door/tunnel inbounds so local Xray domain routing still works.
const sniff_domains_excluded = [_]Text{
    "domain:push.apple.com",
    "mijia cloud",
    "full:dlg.io.mi.com",
    "domain:oray.com",
    "domain:sunlogin.net",
    "domain:vivox.com",
    "domain:c2c.wechat.com",
    "domain:kakao.com",
};

fn trimDomainEdges(raw: Text) Text {
    var s = std.mem.trim(u8, raw, " \t\r\n");
    while (std.mem.startsWith(u8, s, "*.") or std.mem.startsWith(u8, s, "+.")) {
        s = s[2..];
    }
    while (s.len > 0 and s[0] == '.') s = s[1..];
    while (s.len > 0 and s[s.len - 1] == '.') s = s[0 .. s.len - 1];
    return s;
}

fn isPlainDomainToken(s: Text) bool {
    if (s.len == 0 or s.len > 253) return false;
    var has_dot = false;
    var label_len: usize = 0;
    for (s) |c| {
        if (c == '.') {
            if (label_len == 0) return false;
            has_dot = true;
            label_len = 0;
            continue;
        }
        const ok = (c >= 'a' and c <= 'z') or (c >= 'A' and c <= 'Z') or (c >= '0' and c <= '9') or c == '-' or c == '_';
        if (!ok) return false;
        label_len += 1;
        if (label_len > 63) return false;
    }
    return has_dot and label_len > 0;
}

fn lowerDup(a: Allocator, s: Text) !Text {
    const out = try a.alloc(u8, s.len);
    for (s, 0..) |c, i| out[i] = std.ascii.toLower(c);
    return out;
}

fn normalizeSniffExcludeEntry(a: Allocator, raw: Text) !?Text {
    const s = std.mem.trim(u8, raw, " \t\r\n");
    if (s.len == 0 or s[0] == '#') return null;
    if (s.len >= 7 and std.ascii.eqlIgnoreCase(s[0..7], "regexp:")) {
        const body = std.mem.trim(u8, s[7..], " \t");
        if (body.len == 0) return null;
        return try std.mem.concat(a, u8, &.{ "regexp:", body });
    }
    if (s.len >= 7 and std.ascii.eqlIgnoreCase(s[0..7], "domain:")) {
        const body = trimDomainEdges(s[7..]);
        if (body.len == 0) return null;
        const low = try lowerDup(a, body);
        return try std.mem.concat(a, u8, &.{ "domain:", low });
    }
    if (s.len >= 5 and std.ascii.eqlIgnoreCase(s[0..5], "full:")) {
        const body = trimDomainEdges(s[5..]);
        if (body.len == 0) return null;
        const low = try lowerDup(a, body);
        return try std.mem.concat(a, u8, &.{ "full:", low });
    }
    if (s.len >= 8 and std.ascii.eqlIgnoreCase(s[0..8], "keyword:")) {
        const body = std.mem.trim(u8, s[8..], " \t");
        if (body.len == 0) return null;
        const low = try lowerDup(a, body);
        return try std.mem.concat(a, u8, &.{ "keyword:", low });
    }
    const stripped = trimDomainEdges(s);
    if (isPlainDomainToken(stripped)) {
        const low = try lowerDup(a, stripped);
        return try std.mem.concat(a, u8, &.{ "domain:", low });
    }
    return try lowerDup(a, s);
}

fn buildSniffExcluded(a: Allocator, custom: []const Text) ![]const Text {
    var out: std.ArrayList(Text) = .empty;
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    for (sniff_domains_excluded) |entry| {
        if (!seen.contains(entry)) {
            try seen.put(a, entry, {});
            try out.append(a, entry);
        }
    }
    for (custom) |raw| {
        const norm = (try normalizeSniffExcludeEntry(a, raw)) orelse continue;
        if (!seen.contains(norm)) {
            try seen.put(a, norm, {});
            try out.append(a, norm);
        }
    }
    return out.items;
}

fn inbounds(a: Allocator, p: *const Plan) ![]const Value {
    const extra: usize = if (p.localSocks.enabled) 1 else 0;
    const rows = try a.alloc(Value, p.listeners.len + 2 + extra);
    rows[0] = try valueOf(a, .{
        .tag = "socks-in",
        .listen = "127.0.0.1",
        .port = p.system.socksPort,
        .protocol = "socks",
        .settings = .{ .auth = "noauth", .udp = true, .ip = "127.0.0.1" },
    });
    rows[1] = try valueOf(a, .{
        .tag = "api-in",
        .listen = "127.0.0.1",
        .port = p.system.apiPort,
        .protocol = "dokodemo-door",
        .settings = .{ .address = "127.0.0.1" },
    });
    const uses_xray = p.mainMode == 7 or p.resources.xrayCards > 0 or p.activeGroups > 0;
    const sniff_excluded = try buildSniffExcluded(a, p.capabilities.sniffExclude);
    for (p.listeners, rows[2 .. 2 + p.listeners.len]) |l, *row| {
        if (!uses_xray) {
            if (!l.tcp or !eq(l.inboundTag, "redir-in") or l.port != 3333 or !eq(l.protocol, "current-core")) return error.InvalidRoute;
        } else if (!l.tcp or !l.udp or !l.followRedirect or !eq(l.protocol, "dokodemo-door")) return error.InvalidRoute;
        const sniff_val = if (l.routeOnly)
            try valueOf(a, .{ .enabled = true, .routeOnly = true, .destOverride = .{ "http", "tls", "quic" } })
        else
            try valueOf(a, .{ .enabled = true, .routeOnly = false, .destOverride = .{ "http", "tls", "quic" }, .domainsExcluded = sniff_excluded });
        row.* = try valueOf(a, .{
            .tag = l.inboundTag,
            .port = l.port,
            .protocol = "dokodemo-door",
            .listen = if (l.ipv6) @as(Text, "::") else "0.0.0.0",
            .settings = .{ .network = if (l.udp) @as(Text, "tcp,udp") else "tcp", .followRedirect = true },
            .sniffing = sniff_val,
        });
    }
    if (p.localSocks.enabled) {
        if (p.localSocks.port < 1024) return error.InvalidRoute;
        const ls_listen: Text = if (p.localSocks.ipv6) "::" else "0.0.0.0";
        if (p.localSocks.auth) {
            const Account = struct { user: Text, pass: Text };
            const accounts = [_]Account{.{
                .user = p.capabilities.localSocks.user,
                .pass = p.capabilities.localSocks.pass,
            }};
            rows[2 + p.listeners.len] = try valueOf(a, .{
                .tag = "local-socks-in",
                .listen = ls_listen,
                .port = p.localSocks.port,
                .protocol = "socks",
                .settings = .{ .auth = "password", .accounts = &accounts, .udp = true },
            });
        } else {
            rows[2 + p.listeners.len] = try valueOf(a, .{
                .tag = "local-socks-in",
                .listen = ls_listen,
                .port = p.localSocks.port,
                .protocol = "socks",
                .settings = .{ .auth = "noauth", .udp = true },
            });
        }
    }
    return rows;
}

// Inject anti-loop SO_MARK into an Xray outbound so router-local OUTPUT
// transparent proxy rules (SHADOWSOCKS_OUT) never recapture Xray's own sockets
// (both built-in direct/freedom and proxy outbounds, including WireGuard which
// dials via FinalMask.DialUDP -> DialSystem in Xray v26.12+). Skip chain landing
// outbounds that dial via dialerProxy and internal non-socket protocols.
fn attachBypassMark(a: Allocator, outbound: *Value, mark: u32) !void {
    if (mark == 0 or outbound.* != .object) return;
    const proto = try ctx.read(outbound.*, "protocol", "");
    if (ctx.includes(&.{ "blackhole", "block", "dns", "loopback" }, proto)) return;
    if (!outbound.object.contains("streamSettings")) {
        try outbound.object.put("streamSettings", .{ .object = std.json.ObjectMap.init(a) });
    }
    const stream = outbound.object.getPtr("streamSettings").?;
    if (stream.* != .object) return;
    if (!stream.object.contains("sockopt")) {
        try stream.object.put("sockopt", .{ .object = std.json.ObjectMap.init(a) });
    }
    const sockopt = stream.object.getPtr("sockopt").?;
    if (sockopt.* != .object) return;
    if (sockopt.object.get("dialerProxy")) |dp| {
        if (dp == .string and dp.string.len > 0) return;
    }
    if (sockopt.object.get("mark")) |existing| {
        if (existing == .integer and existing.integer != 0) return;
    }
    try sockopt.object.put("mark", .{ .integer = @intCast(mark) });
}

// B12 supplies exactly one ready fragment per planned tag. Bind content,
// not just the tag. Never skip a missing fragment or invent a direct proxy.
fn outbounds(a: Allocator, p: *const Plan, raw: Value) ![]const Value {
    if (raw != .array or raw.array.items.len != p.outbounds.len) return error.InvalidOutbound;
    var by_tag: std.StringHashMapUnmanaged(Value) = .empty;
    for (raw.array.items) |item| {
        if (item != .object) return error.InvalidOutbound;
        const tag = try ctx.read(item, "tag", "");
        const proto = try ctx.read(item, "protocol", "");
        if (tag.len == 0 or proto.len == 0 or ctx.includes(&.{ "freedom", "direct", "blackhole", "block", "dns", "loopback" }, proto)) return error.InvalidOutbound;
        const slot = try by_tag.getOrPut(a, tag);
        if (slot.found_existing) return error.InvalidOutbound;
        slot.value_ptr.* = item;
    }
    const bypass_mark: u32 = if (p.routerProxy) p.system.bypassMark else 0;
    const rows = try a.alloc(Value, p.outbounds.len + 2);
    for (p.outbounds, rows[0..p.outbounds.len]) |target, *row| {
        const fragment = by_tag.get(target.tag) orelse return error.InvalidOutbound;
        if (!eq(target.configDigest, try migration.canonicalDigest(a, fragment))) return error.OutboundMismatch;
        var copy = try migration.sortedCopy(a, fragment);
        try attachBypassMark(a, &copy, bypass_mark);
        row.* = try migration.sortedCopy(a, copy);
    }
    if (bypass_mark != 0) {
        rows[p.outbounds.len] = try valueOf(a, .{
            .tag = p.system.directTag,
            .protocol = "freedom",
            .settings = struct {}{},
            .streamSettings = .{ .sockopt = .{ .mark = bypass_mark } },
        });
    } else {
        rows[p.outbounds.len] = try valueOf(a, .{
            .tag = p.system.directTag,
            .protocol = "freedom",
            .settings = struct {}{},
        });
    }
    rows[p.outbounds.len + 1] = try valueOf(a, .{ .tag = p.system.blockTag, .protocol = "blackhole", .settings = struct {}{} });
    // Xray registers the API handler itself under its reserved tag.
    return rows;
}

pub const Verified = struct { plan: Plan, plan_digest: Text, stamp: token.Stamp };

// In-process verification of a freshly compiled plan before rendering outputs.
pub fn verifyCompiled(a: Allocator, snapshot: Value, compiled: *const planner.Compiled, writer: *std.Io.Writer, cold: bool) !?Verified {
    const p = &compiled.plan;
    if (!p.ok or !p.routingCompiled) {
        try std.json.Stringify.value(.{ .ok = false, .status = "blocked", .errors = p.errors }, .{}, writer);
        try writer.writeByte('\n');
        return null;
    }
    const uses_xray = p.mainMode == 7 or p.resources.xrayCards > 0 or p.activeGroups > 0;
    const non_shunt_ok = cold and p.outbounds.len >= 1 and eq(p.outbounds[0].nodeId, p.mainId) and
        (p.outbounds.len == 1 or (p.outbounds.len == 2 and eq(p.outbounds[0].protocol, "chain") and eq(p.outbounds[1].nodeId, p.outbounds[0].relayId)));
    if (!uses_xray and !non_shunt_ok) return error.Inactive;
    // Release the canonical JSON scratch before rendering the three outputs.
    const plan_digest = blk: {
        var temp = std.heap.ArenaAllocator.init(std.heap.c_allocator);
        defer temp.deinit();
        const scratch = temp.allocator();
        break :blk try a.dupe(u8, try migration.canonicalDigest(scratch, try valueOf(scratch, p.*)));
    };
    const stamp = try token.stamp(a, snapshot, compiled);
    var log = ctx.Log{ .arena = a };
    const risks = try token.risks(a, compiled, snapshot, stamp, &log);
    if (log.errors.items.len > 0) {
        try std.json.Stringify.value(.{ .ok = false, .status = "blocked", .errors = log.errors.items, .risks = risks }, .{}, writer);
        try writer.writeByte('\n');
        return null;
    }
    return .{ .plan = p.*, .plan_digest = plan_digest, .stamp = stamp };
}

fn buildBalancerItem(a: Allocator, g: groups_mod.ResolvedGroup) !?Value {
    if (!g.active or !g.usesBalancer or g.selectors.len == 0) return null;
    const single = g.selectors.len <= 1;
    const st_type: Text = if (single)
        "roundRobin"
    else if (eq(g.strategy, "failover") or eq(g.strategy, "manual"))
        "failover"
    else if (eq(g.strategy, "least_ping"))
        "leastPing"
    else if (eq(g.strategy, "least_load"))
        "leastLoad"
    else
        "roundRobin";
    if (!single and eq(g.strategy, "least_load")) {
        const tol = @as(f64, @floatFromInt(g.leastLoadTolerancePct)) / 100.0;
        if (g.leastLoadMaxRttMs > 0) {
            const rtt_str = if (g.leastLoadMaxRttMs % 1000 == 0)
                try std.fmt.allocPrint(a, "{d}s", .{g.leastLoadMaxRttMs / 1000})
            else
                try std.fmt.allocPrint(a, "{d}ms", .{g.leastLoadMaxRttMs});
            return try valueOf(a, .{
                .tag = g.balancerTag,
                .selector = g.selectors,
                .strategy = .{
                    .type = st_type,
                    .settings = .{
                        .expected = @as(u32, 1),
                        .maxRTT = rtt_str,
                        .tolerance = tol,
                        .competeEnabled = g.competeEnabled,
                        .switchToleranceMs = g.switchToleranceMs,
                        .switchCooldownSec = g.switchCooldownSec,
                        .fastEnabled = g.fastEnabled,
                        .fastIntervalLevel = g.fastIntervalLevel,
                        .fastC1Enabled = g.fastC1Enabled,
                        .fastC1Count = g.fastC1Count,
                        .fastC2Enabled = g.fastC2Enabled,
                        .fastC2Window = g.fastC2Window,
                        .fastC2Limit = g.fastC2Limit,
                        .fastC3Enabled = g.fastC3Enabled,
                        .fastC3Window = g.fastC3Window,
                        .fastC3RttMs = g.fastC3RttMs,
                    },
                },
                .fallbackTag = g.fallbackTag,
            });
        }
        return try valueOf(a, .{
            .tag = g.balancerTag,
            .selector = g.selectors,
            .strategy = .{
                .type = st_type,
                .settings = .{
                    .expected = @as(u32, 1),
                    .tolerance = tol,
                    .competeEnabled = g.competeEnabled,
                    .switchToleranceMs = g.switchToleranceMs,
                    .switchCooldownSec = g.switchCooldownSec,
                    .fastEnabled = g.fastEnabled,
                    .fastIntervalLevel = g.fastIntervalLevel,
                    .fastC1Enabled = g.fastC1Enabled,
                    .fastC1Count = g.fastC1Count,
                    .fastC2Enabled = g.fastC2Enabled,
                    .fastC2Window = g.fastC2Window,
                    .fastC2Limit = g.fastC2Limit,
                    .fastC3Enabled = g.fastC3Enabled,
                    .fastC3Window = g.fastC3Window,
                    .fastC3RttMs = g.fastC3RttMs,
                },
            },
            .fallbackTag = g.fallbackTag,
        });
    }
    if (!single and eq(g.strategy, "least_ping")) {
        return try valueOf(a, .{
            .tag = g.balancerTag,
            .selector = g.selectors,
            .strategy = .{
                .type = st_type,
                .settings = .{
                    .competeEnabled = g.competeEnabled,
                    .switchToleranceMs = g.switchToleranceMs,
                    .switchCooldownSec = g.switchCooldownSec,
                    .fastEnabled = g.fastEnabled,
                    .fastIntervalLevel = g.fastIntervalLevel,
                    .fastC1Enabled = g.fastC1Enabled,
                    .fastC1Count = g.fastC1Count,
                    .fastC2Enabled = g.fastC2Enabled,
                    .fastC2Window = g.fastC2Window,
                    .fastC2Limit = g.fastC2Limit,
                    .fastC3Enabled = g.fastC3Enabled,
                    .fastC3Window = g.fastC3Window,
                    .fastC3RttMs = g.fastC3RttMs,
                },
            },
            .fallbackTag = g.fallbackTag,
        });
    }
    if (!single and eq(g.strategy, "failover")) {
        return try valueOf(a, .{
            .tag = g.balancerTag,
            .selector = g.selectors,
            .strategy = .{
                .type = st_type,
                .settings = .{
                    .failbackEnabled = g.failbackEnabled,
                    .fastEnabled = g.fastEnabled,
                    .fastIntervalLevel = g.fastIntervalLevel,
                    .fastC1Enabled = g.fastC1Enabled,
                    .fastC1Count = g.fastC1Count,
                    .fastC2Enabled = g.fastC2Enabled,
                    .fastC2Window = g.fastC2Window,
                    .fastC2Limit = g.fastC2Limit,
                    .fastC3Enabled = g.fastC3Enabled,
                    .fastC3Window = g.fastC3Window,
                    .fastC3RttMs = g.fastC3RttMs,
                },
            },
            .fallbackTag = g.fallbackTag,
        });
    }
    if (!single and eq(g.strategy, "manual")) {
        return try valueOf(a, .{
            .tag = g.balancerTag,
            .selector = g.selectors,
            .strategy = .{
                .type = st_type,
                .settings = .{
                    .failbackEnabled = false,
                    .fastEnabled = false,
                },
            },
            .fallbackTag = g.fallbackTag,
        });
    }
    return try valueOf(a, .{
        .tag = g.balancerTag,
        .selector = g.selectors,
        .strategy = .{ .type = st_type },
        .fallbackTag = g.fallbackTag,
    });
}

fn buildBalancers(a: Allocator, p: *const Plan) !?[]const Value {
    if (p.activeGroups == 0) return null;
    var list_bal: std.ArrayList(Value) = .empty;
    for (p.nodeGroups) |g| {
        if (try buildBalancerItem(a, g)) |item| {
            try list_bal.append(a, item);
        }
    }
    if (list_bal.items.len == 0) return null;
    return list_bal.items;
}

fn buildBurstObservatory(a: Allocator, p: *const Plan) !Value {
    if (!p.observatory.enabled or p.observatory.subjectSelector.len == 0) {
        const empty_sel: []const Text = &.{};
        return try valueOf(a, .{
            .subjectSelector = empty_sel,
            .pingConfig = .{
                .destination = "https://www.gstatic.com/generate_204",
                .interval = "60s",
                .sampling = @as(u32, 3),
                .timeout = "3000ms",
                .httpMethod = "HEAD",
            },
        });
    }
    const iv = try std.fmt.allocPrint(a, "{d}s", .{p.observatory.intervalSec});
    const to = try std.fmt.allocPrint(a, "{d}ms", .{p.observatory.timeoutMs});
    if (p.observatory.connectivity.len > 0) {
        return try valueOf(a, .{
            .subjectSelector = p.observatory.subjectSelector,
            .pingConfig = .{
                .destination = p.observatory.destination,
                .connectivity = p.observatory.connectivity,
                .interval = iv,
                .sampling = p.observatory.sampling,
                .timeout = to,
                .httpMethod = "HEAD",
            },
        });
    }
    return try valueOf(a, .{
        .subjectSelector = p.observatory.subjectSelector,
        .pingConfig = .{
            .destination = p.observatory.destination,
            .interval = iv,
            .sampling = p.observatory.sampling,
            .timeout = to,
            .httpMethod = "HEAD",
        },
    });
}

pub fn renderVerified(a: Allocator, verified: Verified, lists: Value, artifacts: Value) ![3]files.Artifact {
    const p = &verified.plan;
    const plan_digest = verified.plan_digest;
    const stamp = verified.stamp;
    const main = if (p.mainOutboundTag.len > 0) p.mainOutboundTag else try std.mem.concat(a, u8, &.{ "proxy", p.mainId });
    var b = Builder{ .a = a, .main = main };
    try b.render(p, lists);
    const balancers = try buildBalancers(a, p);
    const burst_obs = try buildBurstObservatory(a, p);
    const services = [_]Text{ "StatsService", "HandlerService", "RoutingService", "ObservatoryService" };
    const config = try json(a, .{
        .log = .{ .access = "none", .@"error" = "none", .loglevel = "warning" },
        .api = .{ .tag = "api", .services = &services },
        .stats = struct {}{},
        .policy = .{ .system = .{ .statsOutboundUplink = true, .statsOutboundDownlink = true } },
        .burstObservatory = burst_obs,
        .inbounds = try inbounds(a, p),
        .outbounds = try outbounds(a, p, artifacts),
        .routing = .{ .domainStrategy = "AsIs", .balancers = balancers, .rules = b.rules.items },
    }, .{ .emit_null_optional_fields = false });
    const index = try json(a, b.index.items, .{});
    const receipt = try json(a, .{
        .ok = true,
        .status = "candidate",
        .offline = true,
        .applied = false,
        .planDigest = plan_digest,
        .candidateDigest = stamp.binding,
        .rulesetRev = p.rulesetRev,
        .listsDigest = p.xrayListsDigest,
        .configDigest = try migration.digest(a, config),
        .indexDigest = try migration.digest(a, index),
        .transparentListeners = p.listeners.len,
        .physicalRules = b.index.items.len,
        .logicalRules = p.routing.logicalRules,
        .proxyOutbounds = p.outbounds.len,
    }, .{});
    return .{
        .{ .name = "xray.json", .bytes = config },
        .{ .name = "rules.json", .bytes = index },
        .{ .name = "receipt.json", .bytes = receipt },
    };
}

test "buildBalancerItem emits single-winner leastLoad and handles balancer vs direct manual groups" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const selectors = [_]Text{ "=proxy1", "=proxy2", "=proxy3" };
    const members = [_]Text{ "1", "2", "3" };
    const tags = [_]Text{ "proxy1", "proxy2", "proxy3" };
    const base = groups_mod.ResolvedGroup{
        .id = "grp_mix",
        .name = "mix",
        .balancerTag = "bal_grp_mix",
        .strategy = "least_load",
        .active = true,
        .usesBalancer = true,
        .memberNodeIds = &members,
        .memberTags = &tags,
        .selectors = &selectors,
        .fallbackTag = "proxy1",
        .probeUrl = "http://www.gstatic.com/generate_204",
        .probeIntervalSec = 60,
        .probeTimeoutMs = 3000,
        .probeSampling = 3,
        .status = "ok",
    };

    const ll_val = (try buildBalancerItem(a, base)) orelse return error.TestUnexpectedResult;
    const strat = ll_val.object.get("strategy").?.object;
    try std.testing.expectEqualStrings("leastLoad", strat.get("type").?.string);
    const settings = strat.get("settings").?.object;
    try std.testing.expectEqual(@as(i64, 1), settings.get("expected").?.integer);
    try std.testing.expectEqualStrings("1s", settings.get("maxRTT").?.string);
    try std.testing.expectApproxEqAbs(@as(f64, 0.01), settings.get("tolerance").?.float, 1e-6);
    try std.testing.expect(settings.get("competeEnabled").?.bool);
    try std.testing.expectEqual(@as(i64, 30), settings.get("switchToleranceMs").?.integer);
    try std.testing.expectEqual(@as(i64, 180), settings.get("switchCooldownSec").?.integer);
    try std.testing.expect(settings.get("fastEnabled").?.bool);
    try std.testing.expectEqual(@as(i64, 2), settings.get("fastIntervalLevel").?.integer);
    try std.testing.expect(settings.get("baselines") == null);

    var custom_ll = base;
    custom_ll.leastLoadMaxRttMs = 1500;
    custom_ll.leastLoadTolerancePct = 10;
    const cll_val = (try buildBalancerItem(a, custom_ll)) orelse return error.TestUnexpectedResult;
    const csettings = cll_val.object.get("strategy").?.object.get("settings").?.object;
    try std.testing.expectEqualStrings("1500ms", csettings.get("maxRTT").?.string);
    try std.testing.expectApproxEqAbs(@as(f64, 0.10), csettings.get("tolerance").?.float, 1e-6);

    var nolimit_ll = base;
    nolimit_ll.leastLoadMaxRttMs = 0;
    nolimit_ll.leastLoadTolerancePct = 0;
    const nll_val = (try buildBalancerItem(a, nolimit_ll)) orelse return error.TestUnexpectedResult;
    const nsettings = nll_val.object.get("strategy").?.object.get("settings").?.object;
    try std.testing.expect(nsettings.get("maxRTT") == null);

    var manual_bal = base;
    manual_bal.strategy = "manual";
    manual_bal.usesBalancer = true;
    const mb_val = (try buildBalancerItem(a, manual_bal)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("failover", mb_val.object.get("strategy").?.object.get("type").?.string);

    var manual_direct = base;
    manual_direct.strategy = "manual";
    manual_direct.usesBalancer = false;
    try std.testing.expect((try buildBalancerItem(a, manual_direct)) == null);
}

test "attachBypassMark injects anti-loop mark on freedom, normal proxies, and standalone wireguard while skipping dialerProxy and internal protocols" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var vless = try std.json.parseFromSliceLeaky(Value, a, "{\"tag\":\"proxy1\",\"protocol\":\"vless\",\"settings\":{}}", .{});
    try attachBypassMark(a, &vless, 0x0800);
    try std.testing.expectEqual(@as(i64, 0x0800), vless.object.get("streamSettings").?.object.get("sockopt").?.object.get("mark").?.integer);

    var vless_off = try std.json.parseFromSliceLeaky(Value, a, "{\"tag\":\"proxy0\",\"protocol\":\"vless\",\"settings\":{}}", .{});
    try attachBypassMark(a, &vless_off, 0);
    try std.testing.expect(vless_off.object.get("streamSettings") == null);

    var chain_ob = try std.json.parseFromSliceLeaky(Value, a, "{\"tag\":\"proxy2\",\"protocol\":\"vless\",\"streamSettings\":{\"sockopt\":{\"dialerProxy\":\"proxy1\"}}}", .{});
    try attachBypassMark(a, &chain_ob, 0x0800);
    try std.testing.expect(chain_ob.object.get("streamSettings").?.object.get("sockopt").?.object.get("mark") == null);

    var wg_ob = try std.json.parseFromSliceLeaky(Value, a, "{\"tag\":\"proxy3\",\"protocol\":\"wireguard\",\"settings\":{}}", .{});
    try attachBypassMark(a, &wg_ob, 0x0800);
    try std.testing.expectEqual(@as(i64, 0x0800), wg_ob.object.get("streamSettings").?.object.get("sockopt").?.object.get("mark").?.integer);

    var wg_chain_ob = try std.json.parseFromSliceLeaky(Value, a, "{\"tag\":\"proxy3c\",\"protocol\":\"wireguard\",\"settings\":{},\"streamSettings\":{\"sockopt\":{\"dialerProxy\":\"proxy1\"}}}", .{});
    try attachBypassMark(a, &wg_chain_ob, 0x0800);
    try std.testing.expect(wg_chain_ob.object.get("streamSettings").?.object.get("sockopt").?.object.get("mark") == null);

    var block_ob = try std.json.parseFromSliceLeaky(Value, a, "{\"tag\":\"block\",\"protocol\":\"blackhole\",\"settings\":{}}", .{});
    try attachBypassMark(a, &block_ob, 0x0800);
    try std.testing.expect(block_ob.object.get("streamSettings") == null);

    var custom_mark = try std.json.parseFromSliceLeaky(Value, a, "{\"tag\":\"proxy4\",\"protocol\":\"trojan\",\"streamSettings\":{\"sockopt\":{\"mark\":123}}}", .{});
    try attachBypassMark(a, &custom_mark, 0x0800);
    try std.testing.expectEqual(@as(i64, 123), custom_mark.object.get("streamSettings").?.object.get("sockopt").?.object.get("mark").?.integer);
}

test "Builder inserts GFW .cn guard before geosite:cn direct rule on proxy-default trees" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const cn_doms = [_]Text{"geosite:cn"};
    const entries_proxy = [_]routes.Entry{
        .{ .cardId = "remaining_xray", .inboundTag = "tproxy-in", .ruleId = "r_cn", .ruleTag = "fss_m_14_remaining_xray_r_cn_domain", .kind = .domain, .domain = &cn_doms, .outboundTag = "direct" },
        .{ .cardId = "remaining_xray", .inboundTag = "tproxy-in", .ruleId = "__default__", .ruleTag = "fss_m_14_remaining_xray___default___default", .kind = .default, .outboundTag = "bal_grp1" },
    };
    const entries_direct = [_]routes.Entry{
        .{ .cardId = "dev1", .inboundTag = "in_dev1", .ruleId = "r_cn2", .ruleTag = "fss_m_4_dev1_r_cn2_domain", .kind = .domain, .domain = &cn_doms, .outboundTag = "direct" },
        .{ .cardId = "dev1", .inboundTag = "in_dev1", .ruleId = "__ondemand_direct__", .ruleTag = "fss_m_4_dev1___ondemand_direct___implicit_direct", .kind = .implicit_direct, .outboundTag = "direct" },
    };
    const trees = [_]routes.Tree{
        .{ .cardId = "remaining_xray", .inboundTag = "tproxy-in", .owners = &.{"remaining_xray"}, .ipv4 = true, .ipv6 = false, .ondemand = false, .exposesGate = true, .entries = &entries_proxy },
        .{ .cardId = "dev1", .inboundTag = "in_dev1", .owners = &.{"dev1"}, .ipv4 = true, .ipv6 = false, .ondemand = true, .exposesGate = true, .entries = &entries_direct },
    };

    var b = Builder{ .a = a, .main = "bal_grp1" };
    try b.renderTrees(&trees, "direct", "reject", &ctx.direct_204, &.{}, &.{}, &.{}, &.{});

    var guard_idx: ?usize = null;
    var cn_idx: ?usize = null;
    var dev1_guard = false;
    for (b.rules.items, 0..) |r, i| {
        if (eq(r.ruleTag, "fss_m_14_remaining_xray_r_cn_domain_cn_guard")) {
            guard_idx = i;
            try std.testing.expectEqualStrings("bal_grp1", r.balancerTag.?);
            try std.testing.expect(r.outboundTag == null);
            try std.testing.expect(r.domain != null and r.domain.?.len == gfw_cn_guard_domains.len);
        }
        if (eq(r.ruleTag, "fss_m_14_remaining_xray_r_cn_domain")) cn_idx = i;
        if (eq(r.ruleTag, "fss_m_4_dev1_r_cn2_domain_cn_guard")) dev1_guard = true;
    }
    try std.testing.expect(guard_idx != null and cn_idx != null and guard_idx.? + 1 == cn_idx.?);
    try std.testing.expect(!dev1_guard);
}

test "buildSniffExcluded normalizes, deduplicates and merges built-in and custom entries" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const custom = [_]Text{
        "  # comment line ",
        "*.Example.COM.",
        "+.example.com",
        "kakao.com",
        "full:API.Test.Net.",
        "keyword:CustomSNI",
        "regexp:^chat[0-9]+\\.app\\.net$",
        "Custom Device Name",
    };
    const merged = try buildSniffExcluded(a, &custom);
    // 8 built-ins + 5 unique custom entries (example.com deduped, kakao.com already built-in)
    try std.testing.expectEqual(@as(usize, sniff_domains_excluded.len + 5), merged.len);
    try std.testing.expectEqualStrings("domain:push.apple.com", merged[0]);
    try std.testing.expectEqualStrings("domain:kakao.com", merged[7]);
    try std.testing.expectEqualStrings("domain:example.com", merged[8]);
    try std.testing.expectEqualStrings("full:api.test.net", merged[9]);
    try std.testing.expectEqualStrings("keyword:customsni", merged[10]);
    try std.testing.expectEqualStrings("regexp:^chat[0-9]+\\.app\\.net$", merged[11]);
    try std.testing.expectEqualStrings("custom device name", merged[12]);
}

test "local-socks-in inbound and fss_local_socks_in rule render for auth/noauth, proxy/direct, and dual-stack" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const raw_snap =
        \\{
        \\  "mainMode": 2, "mainId": "1", "rulesetRev": "r1", "proxyIpv6": false,
        \\  "capabilities": {
        \\    "arch":"aarch64","isLite":false,"ipv6Ready":false,"ipv6Deferred":false,"xtMacV4":true,"xtMacV6":false,"ipsetV6":false,"ip6tables":true,
        \\    "localSocks":{"enabled":true,"port":10808,"scope":"wan","mode":"direct","user":"u1","pass":"p1"},
        \\    "dnsPlan":"chinadns-ng","dnsGroupsUsed":2,"dnsGroupsMax":20,"supportedSidecars":[],"unsupportedProtocols":[]
        \\  },
        \\  "presets": [],
        \\  "nodes": [{"id":"1","type":4,"name":"HK 01","group":"airportA","identity":"id_1"}],
        \\  "profiles": {
        \\    "version": 2, "rev": 1, "updated_at": 1,
        \\    "default_acl_mode": "follow",
        \\    "default_gate": {"ingress_mode":"chnroute","ports":"all","custom_ports":"","udp":false,"quic_block":false},
        \\    "devices": [],
        \\    "remaining_xray": {"rules": [], "default_target": {"kind":"main"}, "outbound_order": ["main"], "global_ack": false, "global_ack_digest": ""}
        \\  }
        \\}
    ;
    const snap = try std.json.parseFromSliceLeaky(Value, a, raw_snap, .{});
    const compiled = switch (try planner.build(a, snap)) { .compiled => |c| c, .failure => return error.TestUnexpectedResult };
    const inbs = try inbounds(a, &compiled.plan);
    const last = inbs[inbs.len - 1].object;
    try std.testing.expectEqualStrings("local-socks-in", last.get("tag").?.string);
    try std.testing.expectEqualStrings("::", last.get("listen").?.string);
    try std.testing.expectEqual(@as(i64, 10808), last.get("port").?.integer);
    const st = last.get("settings").?.object;
    try std.testing.expectEqualStrings("password", st.get("auth").?.string);
    try std.testing.expect(st.get("udp").?.bool);
    const acct = st.get("accounts").?.array.items[0].object;
    try std.testing.expectEqualStrings("u1", acct.get("user").?.string);
    try std.testing.expectEqualStrings("p1", acct.get("pass").?.string);

    const empty_lists = try std.json.parseFromSliceLeaky(Value, a, "{\"whiteDomains\":[],\"whiteCidrs\":[],\"blackDomains\":[],\"blackCidrs\":[]}", .{});
    var b = Builder{ .a = a, .main = "proxy1" };
    try b.render(&compiled.plan, empty_lists);
    var found_rule = false;
    for (b.rules.items) |r| {
        if (eq(r.ruleTag, "fss_local_socks_in")) {
            found_rule = true;
            try std.testing.expectEqualStrings("local-socks-in", r.inboundTag[0]);
            try std.testing.expectEqualStrings("direct", r.outboundTag.?);
        }
    }
    try std.testing.expect(found_rule);
}
