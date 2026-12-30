//! Physical outbound ownership and protocol helpers. No process inspection
//! or launching: capability and identity evidence comes from the same snapshot.
const std = @import("std");
const app = @import("main.zig");
const chain_source = @import("chain_source.zig");
const ctx = @import("shunt_plan_context.zig");
const refs = @import("shunt_resolver.zig");
const kernel = @import("shunt_plan_kernel.zig");
const groups_mod = @import("shunt_groups.zig");
const profile = @import("shunt_profile.zig");
const Value = ctx.Value;
const Text = ctx.Text;
const eq = ctx.eq;
const Allocator = ctx.Allocator;

pub const Owner = struct { deviceId: Text, ruleId: Text, role: Text };
pub const Outbound = struct {
    tag: Text,
    nodeId: Text,
    identity: Text,
    protocol: Text,
    configDigest: Text,
    relayId: Text = "",
    landingId: Text = "",
    owners: []const Owner,
};
pub const Sidecar = struct {
    nodeId: Text,
    protocol: Text,
    processKey: Text,
    outboundTag: Text,
};
pub const Inventory = struct {
    outbounds: []const Outbound,
    sidecars: []const Sidecar,
    processes: usize,
    anytls: usize,
    tuic: usize,
    ssr: usize,
};

fn protocol(row: Value) Text {
    return switch (profile.number(row.object.get("type").?).?) {
        0 => "ss",
        1 => "ssr",
        3 => "v2ray",
        4 => "xray",
        5 => "trojan",
        6 => "naive",
        7 => "tuic",
        8 => "hysteria2",
        9 => "anytls",
        10 => "chain",
        11 => "mieru",
        else => "unknown",
    };
}

const Subscription = struct {
    source: Text,
    profile_id: Text,
    airport_identity: Text,
    source_scope: Text,
    source_url_hash: Text,
    group: Text,

    fn from(row: Value) !Subscription {
        return .{
            .source = try ctx.read(row, "_source", ""),
            .profile_id = try ctx.read(row, "_profile_id", ""),
            .airport_identity = try ctx.read(row, "_airport_identity", ""),
            .source_scope = try ctx.read(row, "_source_scope", ""),
            .source_url_hash = try ctx.read(row, "_source_url_hash", ""),
            .group = try ctx.read(row, "group", ""),
        };
    }
};

const Target = struct {
    node: Value,
    owners: std.ArrayList(Owner) = .empty,
    relay: Text = "",
    landing: Text = "",
};

const Dependencies = struct {
    a: Allocator,
    log: *ctx.Log,
    caps: ctx.Capabilities,
    directory: *const refs.Directory,
    nodes: std.StringHashMapUnmanaged(Value) = .empty,
    targets: std.StringArrayHashMapUnmanaged(Target) = .empty,

    fn add(self: *Dependencies, id: Text, owner: Owner) !void {
        const raw = self.nodes.get(id) orelse {
            try self.log.fail(.{ .code = "main_unavailable", .message = "未取得当前主节点，无法规划出口。" });
            return;
        };
        const item = try self.targets.getOrPut(self.a, id);
        if (!item.found_existing) item.value_ptr.* = .{ .node = raw };
        try item.value_ptr.owners.append(self.a, owner);
    }

    fn checkNode(self: *Dependencies, n: Value, shunt: bool) !void {
        const proto = protocol(n);
        const id = ctx.get(n, "id");
        const hint = try ctx.read(n, "cfgErr", "");
        const obfs = try ctx.read(n, "ss_obfs", "");
        const standalone_naive = !shunt and eq(proto, "naive") and !self.caps.isLite;
        const unavailable = !standalone_naive and ctx.includes(self.caps.unsupportedProtocols, proto);
        const incompatible = shunt and (!try ctx.flag(n, "shuntSupported", true) or eq(proto, "naive") or
            (eq(proto, "ss") and !ctx.includes(&.{ "", "0", "http" }, obfs)));
        if (eq(proto, "unknown") or unavailable or incompatible or hint.len != 0 or try ctx.flag(n, "retired", false)) {
            try self.log.fail(.{ .code = "unsupported_node", .nodeId = id, .message = "节点协议、静态配置或固件能力不支持该出口。" });
        }
    }

    fn endpoint(self: *Dependencies, raw: Value, relay: bool) !?Value {
        const key: Text = if (relay) "chain_relay_id" else "chain_landing_id";
        const proof: Text = if (relay) "chain_relay_identity" else "chain_landing_identity";
        const id = try ctx.read(raw, key, "");
        const identity = try ctx.read(raw, proof, "");
        var ref = refs.Reference{ .kind = "node", .cardId = "", .ruleId = "", .active = true };
        self.directory.resolve(&ref, id, identity);
        if (!ref.status.valid()) {
            try self.log.fail(.{ .code = "chain_endpoint", .nodeId = ctx.get(raw, "id"), .field = key, .message = "链式中继或落地节点身份缺失、存在歧义或不受支持。" });
            return null;
        }
        if (ref.status == .rebound) try self.log.warn(.{ .code = "chain_rebound", .nodeId = ref.nodeId, .field = key, .message = "链式端点按唯一身份换号，原始节点未改写。" });
        return self.nodes.get(ref.nodeId);
    }

    fn chain(self: *Dependencies, index: usize) !void {
        const raw = self.targets.values()[index].node;
        const id = ctx.get(raw, "id");
        const relay = try self.endpoint(raw, true);
        const landing = try self.endpoint(raw, false);
        if (relay == null or landing == null) return;
        const r = relay.?;
        const l = landing.?;
        const rid = ctx.get(r, "id");
        const lid = ctx.get(l, "id");
        if (eq(rid, lid) or eq(ctx.get(r, "identity"), ctx.get(l, "identity")) or eq(protocol(r), "chain") or
            !ctx.includes(&.{ "ss", "v2ray", "xray", "trojan", "hysteria2", "mieru" }, protocol(l)))
        {
            try self.log.fail(.{ .code = "invalid_chain", .nodeId = id, .message = "中继和落地不能相同或嵌套，落地须使用原生协议。" });
            return;
        }
        if (chain_source.sameAirportNodes(try Subscription.from(r), try Subscription.from(l))) {
            try self.log.fail(.{ .code = "chain_same_source", .nodeId = id, .message = "链式端点来自同一订阅或机场。" });
            return;
        }
        const rhost = try chain_source.normalizeHostAlloc(self.a, app.effectiveEndpointValue(self.a, r).server);
        const lhost = try chain_source.normalizeHostAlloc(self.a, app.effectiveEndpointValue(self.a, l).server);
        if (rhost.len > 0 and eq(rhost, lhost)) {
            try self.log.fail(.{ .code = "chain_same_server", .nodeId = id, .message = "中继与落地使用同一服务器地址。" });
            return;
        }
        if (rhost.len == 0 or lhost.len == 0) try self.log.warn(.{
            .code = "chain_host_unverified",
            .nodeId = id,
            .message = "快照未包含两端地址，仍需核对是否为同一服务器。",
        });
        try self.checkNode(l, true);
        self.targets.values()[index].relay = rid;
        self.targets.values()[index].landing = lid;
        // The landing is embedded in the chain outbound. Only the relay
        // creates a second outbound; a relay may itself have direct owners.
        const owners = self.targets.values()[index].owners.items;
        for (owners) |owner| try self.add(rid, .{ .deviceId = owner.deviceId, .ruleId = owner.ruleId, .role = "chain_relay" });
    }
};

pub fn collect(a: Allocator, input: Value, mode: u8, caps: ctx.Capabilities, directory: *const refs.Directory, resolved: refs.Report, projection: kernel.Projection, grp: groups_mod.Result, log: *ctx.Log) !Inventory {
    var d = Dependencies{ .a = a, .caps = caps, .directory = directory, .log = log };
    for (input.object.get("nodes").?.array.items) |n| try d.nodes.put(a, ctx.get(n, "id"), n);
    const main = ctx.get(input, "mainId");
    const system = Owner{ .deviceId = "__main__", .ruleId = "__main__", .role = "system" };
    const main_is_group = eq(grp.mainTargetKind, "group");
    const uses_xray = mode == 7 or projection.xrayCards > 0 or grp.activeCount > 0;
    if (!main_is_group) {
        try d.add(main, system);
        if (d.nodes.get(main)) |n| {
            const udp = !eq(protocol(n), "naive") and !(eq(protocol(n), "ss") and eq(try ctx.read(n, "ss_obfs", ""), "tls"));
            if (!udp and (projection.ipv4.requiresUdpRoute or projection.ipv6.requiresUdpRoute))
                try log.fail(.{ .code = "udp_unsupported", .nodeId = main, .message = "主节点不支持已请求的 UDP 转发。" });
            for (projection.listeners) |listener| {
                if (eq(listener.inboundTag, "redir-in") or eq(listener.inboundTag, "direct-main-in")) {
                    for (listener.owners) |owner| try d.add(main, .{ .deviceId = owner, .ruleId = "__main__", .role = "main" });
                }
            }
        }
    }
    for (grp.groups) |g| {
        if (!g.active) continue;
        if (eq(g.strategy, "manual") and !g.usesBalancer) {
            if (g.selectedNodeId.len > 0) {
                try d.add(g.selectedNodeId, .{ .deviceId = "__group__", .ruleId = g.id, .role = "group_member" });
            }
        } else {
            for (g.memberNodeIds) |nid| {
                try d.add(nid, .{ .deviceId = "__group__", .ruleId = g.id, .role = "group_member" });
            }
        }
        if (g.fallbackNodeId.len > 0) {
            try d.add(g.fallbackNodeId, .{ .deviceId = "__group__", .ruleId = g.id, .role = "group_fallback" });
        }
    }
    for (resolved.references) |ref| {
        if (ref.active and ref.nodeId.len != 0 and ref.status.valid()) try d.add(ref.nodeId, .{
            .deviceId = ref.cardId,
            .ruleId = ref.ruleId,
            .role = ref.kind,
        });
    }
    if (d.targets.count() == 0 and main.len > 0 and d.nodes.contains(main)) {
        try d.add(main, system);
    }
    const initial = d.targets.count();
    for (0..initial) |i| {
        if (eq(protocol(d.targets.values()[i].node), "chain")) try d.chain(i);
    }

    const bindings = try a.alloc(Outbound, d.targets.count());
    var helpers = std.ArrayList(Sidecar).empty;
    var anytls: usize = 0;
    var tuic: usize = 0;
    var ssr: usize = 0;
    for (d.targets.values(), bindings) |target, *out| {
        const n = target.node;
        const id = ctx.get(n, "id");
        const proto = protocol(n);
        const tag = try std.mem.concat(a, u8, &.{ "proxy", id });
        try d.checkNode(n, uses_xray or !eq(main, id));
        out.* = .{
            .nodeId = id,
            .identity = try ctx.read(n, "identity", ""),
            .tag = tag,
            .protocol = proto,
            .configDigest = try ctx.read(n, "configDigest", ""),
            .owners = target.owners.items,
            .relayId = target.relay,
            .landingId = target.landing,
        };
        if (!uses_xray and eq(main, id)) continue;
        if (eq(proto, "anytls")) anytls += 1 else if (eq(proto, "tuic")) tuic += 1 else if (eq(proto, "ssr")) ssr += 1 else continue;
        if (!ctx.includes(caps.supportedSidecars, proto)) try log.fail(.{
            .code = "sidecar_unavailable",
            .nodeId = id,
            .field = proto,
            .message = "固件能力快照中没有所需旁路程序。",
        });
        const key = if (eq(proto, "anytls")) "anytls" else try std.mem.concat(a, u8, &.{ proto, ":", id });
        try helpers.append(a, .{ .nodeId = id, .protocol = proto, .processKey = key, .outboundTag = tag });
    }
    return .{ .outbounds = bindings, .sidecars = helpers.items, .processes = tuic + ssr + @as(usize, @intFromBool(anytls != 0)), .anytls = anytls, .tuic = tuic, .ssr = ssr };
}
