//! Pure B07 packet trace. Only the effective plan and caller-provided
//! evidence are inspected. No DNS lookup, Xray or router state is consulted.
const std = @import("std");
const ctx = @import("shunt_plan_context.zig");
const kernel = @import("shunt_plan_kernel.zig");
const routes = @import("shunt_plan_routes.zig");
const Plan = @import("shunt_plan.zig").Plan;
const fields = @import("shunt_fields.zig");
const literal = @import("ip_address.zig");
const profile = @import("shunt_profile.zig");
const Text = ctx.Text;
const Allocator = ctx.Allocator;
const Value = ctx.Value;
const eq = ctx.eq;
const trim = fields.trimField;
const invalid = error.InvalidQuery;

pub const Action = enum { proxy, direct, reject, unknown };
pub const Result = struct {
    deviceId: Text = "",
    inboundTag: Text = "",
    inboundPort: u16 = 0,
    ruleId: Text = "",
    ruleTag: Text = "",
    outboundTag: Text = "",
    kernelAction: Action = .unknown,
    action: Action = .unknown,
    certainty: enum { certain, conditional, insufficient } = .certain,
    steps: []const Text = &.{},
    notes: []const Text = &.{},
};

const Ip = struct {
    v6: bool,
    bits: u128,

    fn parse(raw: Text) !Ip {
        if (std.mem.indexOfAny(u8, raw, "%/") != null) return invalid;
        if (std.mem.indexOfScalar(u8, raw, ':') != null) {
            // The std parser alone also accepts "::1:" and "::00000".
            if (!literal.isValidIpv6Strict(raw)) return invalid;
            const ip = std.net.Ip6Address.parse(raw, 0) catch return invalid;
            return .{ .v6 = true, .bits = std.mem.readInt(u128, &ip.sa.addr, .big) };
        }
        const ip = std.net.Ip4Address.parse(raw, 0) catch return invalid;
        return .{ .v6 = false, .bits = std.mem.bigToNative(u32, ip.sa.addr) };
    }

    fn optional(raw: Text, v6: bool) !?Ip {
        if (raw.len == 0) return null;
        const ip = try parse(raw);
        if (ip.v6 != v6) return invalid;
        return ip;
    }

    fn matches(self: Ip, raw: Text) bool {
        const cidr = trim(raw);
        const slash = std.mem.indexOfScalar(u8, cidr, '/') orelse cidr.len;
        const host = parse(cidr[0..slash]) catch return false;
        if (host.v6 != self.v6) return false;
        if (slash == cidr.len) return host.bits == self.bits;
        const prefix = std.fmt.parseUnsigned(u8, cidr[slash + 1 ..], 10) catch return false;
        const width: u8 = if (self.v6) 128 else 32;
        if (prefix > width) return false;
        if (prefix == 0) return true;
        const shift: u7 = @intCast(width - prefix);
        return self.bits >> shift == host.bits >> shift;
    }
};

fn portMatches(port: u16, expression: Text) bool {
    if (expression.len == 0 or eq(expression, "all")) return true;
    var items = std.mem.splitScalar(u8, expression, ',');
    while (items.next()) |item| {
        const part = trim(item);
        const dash = std.mem.indexOfScalar(u8, part, '-') orelse part.len;
        const low = std.fmt.parseUnsigned(u16, part[0..dash], 10) catch return false;
        const high = if (dash == part.len) low else std.fmt.parseUnsigned(u16, part[dash + 1 ..], 10) catch return false;
        if (low <= port and port <= high) return true;
    }
    return false;
}

fn selectedPort(gate: Value, port: u16) bool {
    const kind = ctx.get(gate, "ports");
    if (eq(kind, "custom")) return portMatches(port, ctx.get(gate, "custom_ports"));
    if (eq(kind, "common")) return portMatches(port, "22,80,443,8080,8443");
    if (eq(kind, "web")) return port == 80 or port == 443;
    return portMatches(port, kind);
}

// Xray common/geodata/rule_parser.go folds site/IP codes to uppercase
// and attribute names to lowercase. Compare DAT witnesses accordingly.
const Folded = struct {
    pub fn hash(_: @This(), name: Text) u64 {
        var h = std.hash.Wyhash.init(0);
        for (name) |c| h.update(&.{std.ascii.toLower(c)});
        return h.final();
    }

    pub fn eql(_: @This(), lhs: Text, rhs: Text) bool {
        return std.ascii.eqlIgnoreCase(lhs, rhs);
    }
};
const Names = std.HashMapUnmanaged(Text, void, Folded, std.hash_map.default_max_load_percentage);

// DNS can populate a kernel set for many names sharing one IP. Only the
// Xray lists for this request (or legacy positive domain witnesses) establish
// a user-list match. Missing list, empty list and a hit are distinct.
const ListHit = enum { unknown, miss, domain, cidr };
const XrayLists = struct {
    white: ListHit = .unknown,
    black: ListHit = .unknown,

    fn check(raw: ?Value, key: Text, domain: bool, q: Query, witness: bool) !ListHit {
        const list = if (raw) |obj| obj.object.get(key) else null;
        const data = list orelse return if (witness) .domain else .unknown;
        if (data != .array or data.array.items.len > 65536) return invalid;
        var result: ListHit = .miss;
        for (data.array.items) |v| {
            if (v != .string or !fields.validListItem(v.string, domain)) return invalid;
            const token = v.string;
            if (domain) {
                switch (domainMatch(token, q)) {
                    .yes => result = .domain,
                    .host => result = .unknown,
                    else => {},
                }
            } else {
                if ((std.mem.indexOfScalar(u8, token, ':') != null) != q.v6) continue;
                if (q.dest) |ip| {
                    if (ip.matches(token)) result = .cidr;
                } else result = .unknown;
            }
        }
        if (witness and result != .domain) return invalid;
        return result;
    }

    fn combine(domains: ListHit, cidrs: ListHit) ListHit {
        if (domains == .domain or cidrs == .cidr) return if (domains == .domain) .domain else .cidr;
        return if (domains == .miss and cidrs == .miss) .miss else .unknown;
    }

    fn parse(raw: ?Value, q: Query) !XrayLists {
        if (raw) |obj| {
            if (obj != .object) return invalid;
            for (obj.object.keys()) |key| {
                if (!ctx.includes(&.{ "whiteDomains", "whiteCidrs", "blackDomains", "blackCidrs" }, key)) return invalid;
            }
        }
        return .{
            .white = combine(try check(raw, "whiteDomains", true, q, q.member("white_domain")), try check(raw, "whiteCidrs", false, q, false)),
            .black = combine(try check(raw, "blackDomains", true, q, q.member("black_domain")), try check(raw, "blackCidrs", false, q, false)),
        };
    }
};

const Query = struct {
    v6: bool,
    ip: ?Ip,
    dest: ?Ip,
    mac: Text,
    domain: Text,
    network: Text,
    port: u16,
    protocol: Text,
    system: Text,
    skip: bool,
    sniffed: bool,
    sets: ?Names = null,
    dat: ?Names = null,
    lists: XrayLists = .{},

    fn evidence(a: Allocator, raw: Value, field: Text, v6: bool) !?Names {
        const data = raw.object.get(field) orelse return null;
        if (data != .array or data.array.items.len > 65536) return invalid;
        var names: Names = .empty;
        for (data.array.items) |value| {
            if (value != .string or !profile.singleLine(value.string)) return invalid;
            var name = value.string;
            if (eq(field, "sets") and (eq(name, "white_domain") or eq(name, "black_domain"))) {
                // This is Xray domain evidence, not an IP-family ipset.
            } else if (eq(field, "sets")) {
                if (v6) {
                    if (!std.mem.endsWith(u8, name, "6")) return invalid;
                    name = name[0 .. name.len - 1];
                }
                for ([_]Text{ "ignlist", "white_list", "black_list", "chnroute", "gfwlist", "router", "shunt_od_dyn", "shunt_od_static" }) |allowed| {
                    if (eq(name, allowed)) break;
                } else return invalid;
            } else {
                const geoip = std.mem.startsWith(u8, name, "geoip:") and fields.validRuleIp(name);
                const geosite = std.mem.startsWith(u8, name, "geosite:") and fields.validDomain(name);
                if ((!geoip and !geosite) or !eq(name, trim(name))) return invalid;
            }
            try names.put(a, name, {});
        }
        return names;
    }

    fn parse(a: Allocator, raw: Value) !Query {
        if (raw != .object) return invalid;
        for (raw.object.keys()) |key| {
            for ([_]Text{ "family", "ip", "mac", "targetType", "domain", "destIp", "network", "port", "protocol", "skipDeviceMatch", "sets", "dat", "sniffed", "system", "xrayLists" }) |field| {
                if (eq(key, field)) break;
            } else return invalid;
        }
        const family = ctx.read(raw, "family", "") catch return invalid;
        if (!eq(family, "ipv4") and !eq(family, "ipv6")) return invalid;
        const v6 = eq(family, "ipv6");
        const port = profile.number(raw.object.get("port") orelse return invalid) orelse return invalid;
        if (port < 1 or port > 65535) return invalid;
        const network = ctx.read(raw, "network", "") catch return invalid;
        if (!eq(network, "tcp") and !eq(network, "udp")) return invalid;
        const system = ctx.read(raw, "system", "") catch return invalid;
        const mac = trim(ctx.read(raw, "mac", "") catch return invalid);
        if (mac.len != 0 and !fields.validMac(mac)) return invalid;
        const domain = trim(ctx.read(raw, "domain", "") catch return invalid);
        const host = if (std.mem.endsWith(u8, domain, ".")) domain[0 .. domain.len - 1] else domain;
        if (domain.len != 0 and (host.len > 253 or std.mem.indexOfScalar(u8, host, ':') != null or
            literal.isValidIpv4Strict(host) or !fields.validDomain(host))) return invalid;
        const kind = ctx.read(raw, "targetType", "") catch return invalid;
        if (kind.len != 0 and !eq(kind, "domain") and !eq(kind, "ip")) return invalid;
        const proto = ctx.read(raw, "protocol", "") catch return invalid;
        if (proto.len != 0 and !ctx.includes(&.{ "quic", "tls", "http", "bittorrent", "unknown" }, proto)) return invalid;
        const sets = try evidence(a, raw, "sets", v6);
        if (sets) |known| {
            if (domain.len == 0 and (known.contains("white_domain") or known.contains("black_domain"))) return invalid;
        }
        var q = Query{
            .v6 = v6,
            .ip = try Ip.optional(trim(ctx.read(raw, "ip", "") catch return invalid), v6),
            .dest = try Ip.optional(trim(ctx.read(raw, "destIp", "") catch return invalid), v6),
            .mac = mac,
            .domain = try std.ascii.allocLowerString(a, host),
            .network = network,
            .port = @intCast(port),
            .protocol = proto,
            .system = system,
            .skip = ctx.flag(raw, "skipDeviceMatch", false) catch return invalid,
            .sniffed = ctx.flag(raw, "sniffed", false) catch return invalid,
            .sets = sets,
            .dat = try evidence(a, raw, "dat", v6),
        };
        q.lists = try XrayLists.parse(raw.object.get("xrayLists"), q);
        return q;
    }

    fn member(q: Query, name: Text) bool {
        return if (q.sets) |sets| sets.contains(name) else false;
    }
};

const Match = enum { yes, no, source, host, address, protocol, data, regexp };

fn sourceMatch(e: kernel.Entry, q: Query) Match {
    var pending: Match = .no;
    for (e.sources) |s| {
        if (eq(s.kind, "default")) return .yes;
        if (q.skip) continue;
        const ip = trim(s.ip);
        const mac = trim(s.mac);
        if (ip.len != 0 and q.ip != null and !q.ip.?.matches(ip)) continue;
        if (mac.len != 0 and q.mac.len != 0 and !std.ascii.eqlIgnoreCase(mac, q.mac)) continue;
        if ((ip.len != 0 and q.ip == null) or (mac.len != 0 and q.mac.len == 0)) {
            pending = .source;
            continue;
        }
        return .yes;
    }
    return pending;
}

fn datMatch(token: Text, q: Query) Match {
    const dat = q.dat orelse return .data;
    return if (dat.contains(token)) .yes else .no;
}

fn domainMatch(token: Text, q: Query) Match {
    if (q.domain.len == 0) return if (q.sniffed) .no else .host;
    if (std.mem.startsWith(u8, token, "geosite:") or std.mem.startsWith(u8, token, "ext:")) return datMatch(token, q);
    if (std.mem.startsWith(u8, token, "regexp:")) return .regexp;
    if (std.mem.startsWith(u8, token, "keyword:")) return if (std.ascii.indexOfIgnoreCase(q.domain, token[8..]) != null) .yes else .no;
    if (std.mem.startsWith(u8, token, "full:")) return if (std.ascii.eqlIgnoreCase(q.domain, token[5..])) .yes else .no;
    const suffix = if (std.mem.startsWith(u8, token, "domain:")) token[7..] else token;
    if (!std.ascii.endsWithIgnoreCase(q.domain, suffix)) return .no;
    return if (q.domain.len == suffix.len or q.domain[q.domain.len - suffix.len - 1] == '.') .yes else .no;
}

fn ipMatch(token: Text, q: Query) Match {
    if (q.dest == null) return .address;
    if (std.mem.startsWith(u8, token, "geoip:") or std.mem.startsWith(u8, token, "ext:")) return datMatch(token, q);
    return if (q.dest.?.matches(token)) .yes else .no;
}

fn ruleMatch(e: routes.Entry, q: Query) Match {
    if ((!eq(e.network, "tcp,udp") and !eq(e.network, q.network)) or !portMatches(q.port, e.port)) return .no;
    var possible: Match = .no;
    switch (e.kind) {
        .blacklist => return switch (q.lists.black) {
            .domain, .cidr => .yes,
            .unknown, .miss => .no,
        },
        .default, .implicit_direct, .pin_main, .any => return .yes,
        .protocol => {
            if (std.ascii.eqlIgnoreCase(q.protocol, "unknown") or (q.protocol.len == 0 and !q.sniffed)) return .protocol;
            return if (ctx.includes(e.protocol, q.protocol)) .yes else .no;
        },
        .domain, .ip => {
            const list = if (e.kind == .domain) e.domain else e.ip;
            for (list) |token| {
                const hit = if (e.kind == .domain) domainMatch(token, q) else ipMatch(token, q);
                if (hit == .yes) return .yes;
                if (hit != .no) possible = hit;
            }
        },
    }
    return possible;
}

const Walk = struct {
    a: Allocator,
    plan: *const Plan,
    q: Query,
    result: Result = .{},
    steps: std.ArrayList(Text) = .empty,
    notes: std.ArrayList(Text) = .empty,

    fn step(self: *Walk, text: Text) !void {
        try self.steps.append(self.a, text);
    }

    fn assume(self: *Walk, note: Text) !void {
        self.result.certainty = .conditional;
        try self.notes.append(self.a, note);
    }

    fn finish(self: *Walk, action: Action, tag: Text) Result {
        self.result.action = action;
        self.result.outboundTag = tag;
        if (self.result.kernelAction == .unknown) self.result.kernelAction = action;
        self.result.steps = self.steps.items;
        self.result.notes = self.notes.items;
        return self.result;
    }

    fn insufficient(self: *Walk, note: Text) !Result {
        self.result.certainty = .insufficient;
        try self.notes.append(self.a, note);
        return self.finish(.unknown, "");
    }

    fn direct(self: *Walk, reason: Text) !Result {
        try self.step(reason);
        return self.finish(.direct, self.plan.system.directTag);
    }

    fn onDemand(self: *Walk) !bool {
        const q = self.q;
        if (q.member("shunt_od_dyn") or q.member("shunt_od_static")) {
            try self.step(if (q.member("shunt_od_dyn")) "实际命中按需动态集合。" else "实际命中按需静态集合。");
            return true;
        }
        const dns = self.plan.routing.dns;
        for (dns.static) |token| {
            if (!(if (q.v6) token.ipv6 else token.ipv4)) continue;
            if (ipMatch(token.token, q) == .yes) {
                try self.step(try std.fmt.allocPrint(self.a, "命中共享静态候选 {s}。", .{token.token}));
                return true;
            }
        }
        // A domain selector alone does not establish DNS/ipset membership.
        // With a full negative set snapshot it cannot admit this packet.
        if (q.sets != null and q.dest != null) {
            try self.step("未观察到目标地址回填。客户端 DoH、缓存或 IP 直连可能绕过路由器 DNS。");
            return false;
        }
        for (dns.dynamic) |token| {
            if (!(if (q.v6) token.ipv6 else token.ipv4)) continue;
            if (domainMatch(token.token, q) == .yes) {
                try self.assume("域名属于共享候选，尚未确认 DNS 回填，客户端 DoH、缓存或 IP 直连均可能旁路。以下按已引流推演，未回填时可能直连。");
                return true;
            }
        }
        // Preserve V20's useful inside-Xray branch but never claim its broad
        // protocol/port rule can independently bring the flow into Xray.
        try self.assume("未确认按需地址命中，客户端 DoH、缓存或 IP 直连可能旁路。仅模拟已由共享地址或黑名单引流的分支，否则内核直连。");
        return true;
    }

    fn destination(self: *Walk, e: kernel.Entry) !bool {
        const q = self.q;
        if (q.sets == null) try self.assume("未提供内核地址集合，暂按未命中动态豁免和内核黑白集合推演。");
        if (q.dest == null) try self.assume("没有实际目标 IP，入口判定仍取决于解析结果。");
        for (e.policy) |decision| {
            const set = decision.set;
            if (eq(set, "ondemand")) {
                if (!try self.onDemand()) continue;
            } else if (eq(set, "gfwlist") and e.mode == 1 and q.sets == null) {
                try self.assume("缺少 GFWList 和路由器集合证据，以下假设命中转发集合。");
                return decision.forward;
            } else if (!eq(set, "all") and !q.member(set)) continue;
            try self.step(try std.fmt.allocPrint(self.a, "入口目的筛选 {s}，{s}。", .{
                set, if (decision.forward) "待转发" else "直连",
            }));
            return decision.forward;
        }
        return false;
    }

    fn route(self: *Walk, tree: routes.Tree) !Result {
        const q = self.q;
        var pending: Match = .no;
        var pending_id: Text = "";
        for (tree.entries) |e| {
            // An unknown domain branch may be followed by a known IP match
            // of the very same logical OR rule. Never skip past that rule.
            if (pending != .no and (e.kind != .ip or !eq(e.ruleId, pending_id))) break;
            // The marker may occur before OR after user rules. A later
            // unknown blacklist cannot weaken a rule that has already won.
            if (e.kind == .blacklist) switch (q.lists.black) {
                .unknown => try self.assume("Xray 用户黑名单证据不完整，以下按未命中推演。若命中则走主节点。"),
                .domain => try self.step("命中 Xray 用户黑名单域名。"),
                .cidr => try self.step("命中 Xray 用户黑名单地址或网段。"),
                .miss => {},
            };
            const hit = ruleMatch(e, q);
            if (hit == .no) continue;
            if (hit != .yes) {
                if (pending == .no) pending = hit;
                pending_id = e.ruleId;
                continue;
            }
            self.result.ruleId = e.ruleId;
            if (pending == .no) {
                self.result.ruleTag = if (e.kind == .blacklist) try routes.blacklistTag(self.a, e.ruleTag, q.lists.black == .domain) else e.ruleTag;
            } else {
                try self.assume("同一规则的 IP 已命中，前一域名分支缺少证据，无法确定物理标签。");
            }
            try self.step(try std.fmt.allocPrint(self.a, "入站 {s} 命中 {s}，出站 {s}。", .{ tree.inboundTag, e.ruleId, e.outboundTag }));
            const action: Action = if (eq(e.outboundTag, self.plan.system.directTag)) .direct else if (eq(e.outboundTag, self.plan.system.blockTag)) .reject else .proxy;
            return self.finish(action, e.outboundTag);
        }
        if (pending_id.len != 0) try self.step(try std.fmt.allocPrint(self.a, "无法排除优先规则 {s}。", .{pending_id}));
        return self.insufficient(switch (pending) {
            .data => "缺少目标在真实 DAT 分类中的归属，不能把样例当成实际命中或未命中。",
            .regexp => "当前试算不执行正则，无法确认优先规则是否命中。",
            .host => "未确认嗅探域名，无法判断域名规则。",
            .protocol => "未确认嗅探协议，无法判断协议规则。",
            .address => "缺少目标 IP，无法判断地址规则。",
            else => "没有匹配的完整路由，无法确定出口。",
        });
    }

    fn device(self: *Walk, e: kernel.Entry) !Result {
        const q = self.q;
        self.result.deviceId = e.deviceId;
        try self.step(try std.fmt.allocPrint(self.a, "锁定 {s}，模式 {d}。", .{ e.deviceId, e.mode }));
        if (e.mode == 0) return self.direct("直连策略，不再匹配后续设备。");
        const tcp = eq(q.network, "tcp");
        const quic = !tcp and q.port == 443 and e.udp443 == .return_then_filter;
        if (!quic) {
            if (!tcp and e.udp == .bypass) return self.direct("UDP 未代理。");
            if ((tcp or e.udp == .tproxy_selected) and !selectedPort(e.gate, q.port))
                return self.direct("端口未纳入本设备，停止匹配。");
        }
        if (q.dest == null and q.domain.len == 0 and (q.protocol.len == 0 or std.ascii.eqlIgnoreCase(q.protocol, "unknown")))
            return self.insufficient("请提供目的地址、域名或协议。");
        try self.step(if (quic) "UDP 443 先从 mangle 返回，按目的筛选决定是否拒绝。" else "通过端口和传输层检查。");
        if (!try self.destination(e)) return self.direct("目标由内核直接放行。");
        if (quic and e.filter443 == .reject_forward) {
            if (q.member("shunt_od_dyn") and eq(ctx.get(e.gate, "ingress_mode"), "on_demand"))
                try self.step("共享 CDN 地址可能来自其他设备，内核无法区分同 IP 的域名，UDP 443 存在误拦风险。");
            try self.step("UDP 443 在 FORWARD 拒绝，不进入 Xray。");
            return self.finish(.reject, self.plan.system.blockTag);
        }
        if (e.port == 0 or e.inboundTag.len == 0) return self.insufficient("缺少可用透明入口。");
        self.result.kernelAction = .proxy;
        self.result.inboundTag = e.inboundTag;
        self.result.inboundPort = e.port;
        try self.step(try std.fmt.allocPrint(self.a, "进入 {s}，端口 {d}。", .{ e.inboundTag, e.port }));
        if (self.plan.routing.trees.len == 0 or eq(e.inboundTag, "redir-in")) {
            if (eq(self.plan.mainTargetKind, "group") and self.plan.mainOutboundTag.len > 0) {
                try self.step(try std.fmt.allocPrint(self.a, "经当前代理核心走主节点分组 {s}。", .{self.plan.mainOutboundTag}));
                return self.finish(.proxy, self.plan.mainOutboundTag);
            }
            for (self.plan.outbounds) |node| {
                if (eq(node.nodeId, self.plan.mainId)) {
                    try self.step("经当前代理核心走主节点。");
                    return self.finish(.proxy, node.tag);
                }
            }
            return self.insufficient("主节点不可用，无法确认实际出口。");
        }
        if (!q.sniffed) try self.assume("缺少实际嗅探证据，按填入的域名和协议可识别推演。");
        for (self.plan.system.guardDomains) |token| {
            if (domainMatch(token, q) == .yes) return self.direct("系统连通性检测域名优先直连。");
        }
        switch (q.lists.white) {
            .domain => return self.direct("命中 Xray 用户白名单域名，优先直连。"),
            .cidr => return self.direct("命中 Xray 用户白名单地址或网段，优先直连。"),
            .unknown => try self.assume("Xray 用户白名单证据不完整，以下按未命中推演。若命中则直连。"),
            .miss => {},
        }
        if (q.member("black_list")) try self.step("内核黑名单集合可由 DNS 回填，Xray 按当前域名和地址独立判断。");
        for (self.plan.routing.trees) |tree| {
            if (eq(e.inboundTag, tree.inboundTag)) return self.route(tree);
        }
        return self.insufficient("未找到对应的活动入站规则树。");
    }

    fn run(self: *Walk) !Result {
        const q = self.q;
        if (q.system.len != 0 and !eq(q.system, "router_local") and !eq(q.system, "system_probe") and
            !ctx.includes(self.plan.system.localServices, q.system)) return invalid;
        if (!self.plan.routingCompiled) return self.insufficient("活动引用未解析，计划没有可供试算的路由。");
        const family = if (q.v6) self.plan.ipv6 else self.plan.ipv4;
        if (!family.enabled) return self.direct("当前地址族未启用透明代理。");
        if (q.system.len > 0) return self.direct("系统流量保留原路径，跳过设备与用户规则。");
        if (q.dest) |ip| {
            for (ctx.guardAddresses) |guard| {
                if (ip.matches(guard)) return self.direct("命中系统保留地址。");
            }
        }
        if (q.member("ignlist")) {
            if (q.dest == null) try self.assume("未提供目标 IP，按所填豁免标记推演。");
            return self.direct("命中系统动态豁免集合。");
        }
        if (q.skip) try self.step("仅查默认策略，跳过设备匹配。");
        for (family.entries) |e| {
            switch (sourceMatch(e, q)) {
                .yes => return self.device(e),
                .no => continue,
                else => return self.insufficient("缺少优先设备所需的来源 IP 或 MAC，无法确认归属。"),
            }
        }
        return self.insufficient("没有有效默认策略。");
    }
};

pub fn trace(a: Allocator, plan: *const Plan, query: Value) !Result {
    var walk = Walk{ .a = a, .plan = plan, .q = try Query.parse(a, query) };
    return walk.run();
}

fn json(a: Allocator, s: Text) !Value {
    return std.json.parseFromSliceLeaky(Value, a, s, .{});
}

test "packet trace: literal families, partial-byte CIDR and exact port ranges" {
    const ip = try Ip.parse("198.51.100.255");
    try std.testing.expect(ip.matches("198.51.100.128/25") and !ip.matches("198.51.100.0/25"));
    const ip6 = try Ip.parse("2001:db8:0:1:7fff::a");
    try std.testing.expect(ip6.matches("2001:DB8:0:1::/65"));
    try std.testing.expect(!ip6.matches("2001:db8:0:1:8000::/65"));
    try std.testing.expect(!ip6.matches("198.51.100.255"));
    try std.testing.expect(ip6.matches("2001:db8:0:1:7fff::a/128"));
    try std.testing.expectError(error.InvalidQuery, Ip.parse("::1:"));
    try std.testing.expectError(error.InvalidQuery, Ip.parse("::00000"));
    try std.testing.expect(portMatches(1000, "80, 1000-1001, 65535"));
    try std.testing.expect(!portMatches(1002, "80, 1000-1001"));
}

test "packet trace: active B06 tree, OR siblings and no guessed DAT, regexp or source" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const doc = try json(a,
        \\{"profiles":{"version":2,"rev":1,"updated_at":0,"blacklist_policy":"after_user_rules",
        \\"devices":[],"default_acl_mode":"follow","default_gate":{"ports":"all","ingress_mode":"all",
        \\"udp":true,"quic_block":false,"custom_ports":"","legacy_udp_port_coupling":false},
        \\"remaining_xray":{"rules":[{"id":"test","enabled":true,"match_type":"custom","port":"","network":"tcp",
        \\"custom_domains":["geosite:media"],"custom_ips":["198.51.100.128/25"],"target":{"kind":"block"}},
        \\{"id":"reg","enabled":true,"match_type":"custom","network":"udp","port":"80",
        \\"custom_domains":["regexp:^hello[0-9]{1,3}"],"target":{"kind":"direct"}}],
        \\"default_target":{"kind":"main"},"outbound_order":[],"global_ack":false,"global_ack_digest":""}},
        \\"mainMode":7,"proxyIpv6":true,"nodes":[{"id":"1","identity":"main","type":4}],
        \\"mainId":"1","presets":[],"rulesetRev":"fixture",
        \\"capabilities":{"ipv6Ready":true,"ipv6Deferred":false,"ipsetV6":true,"xtMacV4":true,"xtMacV6":true,
        \\"isLite":false,"dnsPlan":"smartdns","dnsGroupsUsed":0,"dnsGroupsMax":20,
        \\"supportedSidecars":[],"unsupportedProtocols":[]}}
    );
    const built = try @import("shunt_plan.zig").build(a, doc);
    const plan = &built.compiled.plan;
    var q = try json(a,
        \\{"family":"ipv4","domain":"one.test","destIp":"198.51.100.10","network":"tcp","port":80,"sets":[],"sniffed":true,
        \\"xrayLists":{"whiteDomains":[],"whiteCidrs":[],"blackDomains":[],"blackCidrs":[]}}
    );
    const unknown = try trace(a, plan, q);
    try std.testing.expect(unknown.action == .unknown and unknown.certainty == .insufficient);
    try q.object.put("destIp", .{ .string = "198.51.100.128" });
    const same = try trace(a, plan, q);
    try std.testing.expect(same.action == .reject and eq(same.ruleId, "test") and same.ruleTag.len == 0);
    try q.object.put("dat", try json(a, "[]"));
    const certain = try trace(a, plan, q);
    try std.testing.expect(certain.action == .reject and certain.certainty == .certain and certain.ruleTag.len > 0);
    try q.object.put("network", .{ .string = "udp" });
    const regex = try trace(a, plan, q);
    try std.testing.expect(regex.certainty == .insufficient and regex.ruleId.len == 0);
    try q.object.put("sets", try json(a,
        \\["white_list","black_list"]
    ));
    try std.testing.expect((try trace(a, plan, q)).kernelAction == .direct);
    try q.object.put("port", .{ .integer = 0 });
    try std.testing.expectError(error.InvalidQuery, trace(a, plan, q));
}

test "all-mode xray cards and standalone pure-kernel transitions" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const planner = @import("shunt_plan.zig");
    const diff = @import("shunt_plan_diff.zig");
    const auth = @import("shunt_confirmation.zig");

    // 1) Mode 2 + TUIC main + 0 Xray cards -> pure kernel standalone (0 sidecars, current-core).
    const pure_tuic = try json(a,
        \\{"profiles":{"version":2,"rev":1,"updated_at":0,"blacklist_policy":"after_user_rules",
        \\"devices":[],"default_acl_mode":"follow","default_gate":{"ports":"all","ingress_mode":"chnroute",
        \\"udp":false,"quic_block":true,"custom_ports":"","legacy_udp_port_coupling":false},
        \\"remaining_xray":{"rules":[],"default_target":{"kind":"main"},"outbound_order":[],"global_ack":false,"global_ack_digest":""}},
        \\"mainMode":2,"proxyIpv6":false,"nodes":[
        \\{"id":"1","identity":"tuic1","type":7,"shuntSupported":true},
        \\{"id":"2","identity":"vless2","type":4,"shuntSupported":true}],
        \\"mainId":"1","presets":[],"rulesetRev":"fixture",
        \\"capabilities":{"ipv6Ready":false,"ipv6Deferred":false,"ipsetV6":false,"xtMacV4":true,"xtMacV6":false,
        \\"isLite":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":20,
        \\"supportedSidecars":["ssr","anytls","tuic"],"unsupportedProtocols":["naive"]}}
    );
    const b_pure = try planner.build(a, pure_tuic);
    const p_pure = &b_pure.compiled.plan;
    try std.testing.expect(p_pure.ok);
    try std.testing.expectEqual(@as(usize, 0), p_pure.sidecars.len);
    try std.testing.expectEqual(@as(usize, 0), p_pure.resources.xrayCards);
    try std.testing.expectEqual(@as(usize, 0), p_pure.routing.trees.len);
    try std.testing.expectEqual(@as(usize, 1), p_pure.listeners.len);
    try std.testing.expectEqualStrings("current-core", p_pure.listeners[0].protocol);

    // 2) Mode 2 + TUIC main + 1 active Xray card -> mixed mode (Xray + TUIC sidecar, in_pc + redir-in).
    const mixed_tuic = try json(a,
        \\{"profiles":{"version":2,"rev":2,"updated_at":0,"blacklist_policy":"after_user_rules",
        \\"devices":[{"id":"pc","name":"PC","enabled":true,
        \\"members":[
        \\  {"id":"m_home","label":"在家","enabled":true,"match_mode":"ip","ip":"192.168.7.10","mac":"","ipv6_mode":"skip"},
        \\  {"id":"m_ts","label":"Tailscale","enabled":true,"match_mode":"ip","ip":"100.70.172.84","mac":"","ipv6_mode":"skip"}
        \\],
        \\"mode":7,"outbound_policy":"follow_shunt","port_slot":null,
        \\"gate":{"ports":"all","ingress_mode":"chnroute","udp":false,"quic_block":true,"custom_ports":"","legacy_udp_port_coupling":false},
        \\"rules":[{"id":"r1","enabled":true,"match_type":"custom","port":"","network":"tcp",
        \\"custom_domains":["example.org"],"custom_ips":[],"target":{"kind":"node","node_id":"2","identity":"vless2"}}],
        \\"default_target":{"kind":"main"},"outbound_order":[],"global_ack":false,"global_ack_digest":""}],
        \\"default_acl_mode":"follow","default_gate":{"ports":"all","ingress_mode":"chnroute",
        \\"udp":false,"quic_block":true,"custom_ports":"","legacy_udp_port_coupling":false},
        \\"remaining_xray":{"rules":[],"default_target":{"kind":"main"},"outbound_order":[],"global_ack":false,"global_ack_digest":""}},
        \\"mainMode":2,"proxyIpv6":false,"nodes":[
        \\{"id":"1","identity":"tuic1","type":7,"shuntSupported":true},
        \\{"id":"2","identity":"vless2","type":4,"shuntSupported":true}],
        \\"mainId":"1","presets":[],"rulesetRev":"fixture",
        \\"capabilities":{"ipv6Ready":false,"ipv6Deferred":false,"ipsetV6":false,"xtMacV4":true,"xtMacV6":false,
        \\"isLite":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":20,
        \\"supportedSidecars":["ssr","anytls","tuic"],"unsupportedProtocols":["naive"]}}
    );
    const b_mixed = try planner.build(a, mixed_tuic);
    const p_mixed = &b_mixed.compiled.plan;
    try std.testing.expect(p_mixed.ok);
    try std.testing.expectEqual(@as(usize, 1), p_mixed.resources.xrayCards);
    try std.testing.expectEqual(@as(usize, 1), p_mixed.sidecars.len);
    try std.testing.expectEqualStrings("tuic", p_mixed.sidecars[0].protocol);
    try std.testing.expectEqual(@as(usize, 2), p_mixed.listeners.len);
    try std.testing.expectEqualStrings("dokodemo-door", p_mixed.listeners[0].protocol);
    try std.testing.expectEqual(@as(usize, 2), p_mixed.routing.trees.len);
    try std.testing.expectEqualStrings("in_pc", p_mixed.routing.trees[0].inboundTag);
    try std.testing.expectEqualStrings("redir-in", p_mixed.routing.trees[1].inboundTag);

    // Trace PC (both home LAN IP and Tailscale IP in same policy card!) vs remaining host under Mode 2 mixed.
    const q_pc = try json(a,
        \\{"family":"ipv4","ip":"192.168.7.10","domain":"example.org","destIp":"93.184.216.34","network":"tcp","port":443,"sets":[],"sniffed":true,
        \\"xrayLists":{"whiteDomains":[],"whiteCidrs":[],"blackDomains":[],"blackCidrs":[]}}
    );
    const t_pc = try trace(a, p_mixed, q_pc);
    try std.testing.expectEqualStrings("pc", t_pc.deviceId);
    try std.testing.expectEqualStrings("proxy2", t_pc.outboundTag);
    const q_ts = try json(a,
        \\{"family":"ipv4","ip":"100.70.172.84","domain":"example.org","destIp":"93.184.216.34","network":"tcp","port":443,"sets":[],"sniffed":true,
        \\"xrayLists":{"whiteDomains":[],"whiteCidrs":[],"blackDomains":[],"blackCidrs":[]}}
    );
    const t_ts = try trace(a, p_mixed, q_ts);
    try std.testing.expectEqualStrings("pc", t_ts.deviceId);
    try std.testing.expectEqualStrings("proxy2", t_ts.outboundTag);
    const q_other = try json(a,
        \\{"family":"ipv4","ip":"192.168.7.99","domain":"example.org","destIp":"93.184.216.34","network":"tcp","port":443,"sets":[],"sniffed":true,
        \\"xrayLists":{"whiteDomains":[],"whiteCidrs":[],"blackDomains":[],"blackCidrs":[]}}
    );
    const t_other = try trace(a, p_mixed, q_other);
    try std.testing.expectEqualStrings("remaining_xray", t_other.deviceId);
    try std.testing.expectEqualStrings("proxy1", t_other.outboundTag);

    // 4) naiveStandaloneJson produces valid listen + percent-encoded proxy URL.
    const naive_raw = try json(a,
        \\{"type":6,"naive_prot":"https","naive_server":"nv.example.com","naive_port":"443","naive_user":"u@1","naive_pass":"p:w/d"}
    );
    const naive_cfg = try @import("main.zig").naiveStandaloneJson(a, naive_raw, 23456);
    try std.testing.expectEqualStrings("socks://127.0.0.1:23456", naive_cfg.object.get("listen").?.string);
    try std.testing.expectEqualStrings("https://u%401:p%3Aw%2Fd@nv.example.com:443", naive_cfg.object.get("proxy").?.string);

    // Standalone <-> Xray+sidecar transitions must be Tier 4 in both directions.
    const s_pure = try auth.stamp(a, pure_tuic, &b_pure.compiled);
    const s_mixed = try auth.stamp(a, mixed_tuic, &b_mixed.compiled);
    try std.testing.expectEqual(@as(u8, 4), (try diff.compare(a, &b_pure.compiled, &b_mixed.compiled, s_pure, s_mixed)).tier);
    try std.testing.expectEqual(@as(u8, 4), (try diff.compare(a, &b_mixed.compiled, &b_pure.compiled, s_mixed, s_pure)).tier);

    // 3) Mode 2 + NaiveProxy main: allowed standalone (0 Xray cards), blocked when Xray card added.
    const pure_naive = try json(a,
        \\{"profiles":{"version":2,"rev":1,"updated_at":0,"blacklist_policy":"after_user_rules",
        \\"devices":[],"default_acl_mode":"follow","default_gate":{"ports":"all","ingress_mode":"chnroute",
        \\"udp":false,"quic_block":true,"custom_ports":"","legacy_udp_port_coupling":false},
        \\"remaining_xray":{"rules":[],"default_target":{"kind":"main"},"outbound_order":[],"global_ack":false,"global_ack_digest":""}},
        \\"mainMode":2,"proxyIpv6":false,"nodes":[
        \\{"id":"1","identity":"nv1","type":6,"shuntSupported":false},
        \\{"id":"2","identity":"vless2","type":4,"shuntSupported":true}],
        \\"mainId":"1","presets":[],"rulesetRev":"fixture",
        \\"capabilities":{"ipv6Ready":false,"ipv6Deferred":false,"ipsetV6":false,"xtMacV4":true,"xtMacV6":false,
        \\"isLite":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":20,
        \\"supportedSidecars":["ssr","anytls","tuic"],"unsupportedProtocols":["naive"]}}
    );
    const b_naive_pure = try planner.build(a, pure_naive);
    try std.testing.expect(b_naive_pure.compiled.plan.ok);
    try std.testing.expectEqual(@as(usize, 0), b_naive_pure.compiled.plan.sidecars.len);

    const mixed_naive = try json(a,
        \\{"profiles":{"version":2,"rev":2,"updated_at":0,"blacklist_policy":"after_user_rules",
        \\"devices":[{"id":"pc","name":"PC","enabled":true,
        \\"members":[{"id":"m1","label":"PC","enabled":true,"match_mode":"ip","ip":"192.168.7.10","mac":"","ipv6_mode":"skip"}],
        \\"mode":7,"outbound_policy":"follow_shunt","port_slot":null,
        \\"gate":{"ports":"all","ingress_mode":"chnroute","udp":false,"quic_block":true,"custom_ports":"","legacy_udp_port_coupling":false},
        \\"rules":[],"default_target":{"kind":"node","node_id":"2","identity":"vless2"},"outbound_order":[],"global_ack":false,"global_ack_digest":""}],
        \\"default_acl_mode":"follow","default_gate":{"ports":"all","ingress_mode":"chnroute",
        \\"udp":false,"quic_block":true,"custom_ports":"","legacy_udp_port_coupling":false},
        \\"remaining_xray":{"rules":[],"default_target":{"kind":"main"},"outbound_order":[],"global_ack":false,"global_ack_digest":""}},
        \\"mainMode":2,"proxyIpv6":false,"nodes":[
        \\{"id":"1","identity":"nv1","type":6,"shuntSupported":false},
        \\{"id":"2","identity":"vless2","type":4,"shuntSupported":true}],
        \\"mainId":"1","presets":[],"rulesetRev":"fixture",
        \\"capabilities":{"ipv6Ready":false,"ipv6Deferred":false,"ipsetV6":false,"xtMacV4":true,"xtMacV6":false,
        \\"isLite":false,"dnsPlan":"chinadns-ng","dnsGroupsUsed":0,"dnsGroupsMax":20,
        \\"supportedSidecars":["ssr","anytls","tuic"],"unsupportedProtocols":["naive"]}}
    );
    const b_naive_mixed = try planner.build(a, mixed_naive);
    try std.testing.expect(!b_naive_mixed.compiled.plan.ok);
    try std.testing.expectEqualStrings("unsupported_node", b_naive_mixed.compiled.plan.errors[0].code);
}
