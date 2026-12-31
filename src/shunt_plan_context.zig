//! Shared input boundary and diagnostics for the read-only v2 plan.
const std = @import("std");
const profile = @import("shunt_profile.zig");
pub const Text = []const u8;
pub const Value = std.json.Value;
pub const Allocator = std.mem.Allocator;

pub fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

pub fn get(obj: Value, name: Text) Text {
    return obj.object.get(name).?.string;
}

pub fn required(obj: Value, name: Text) !Value {
    if (obj != .object) return error.InvalidContext;
    return obj.object.get(name) orelse error.InvalidContext;
}

pub fn read(obj: Value, name: Text, fallback: Text) !Text {
    const v = obj.object.get(name) orelse return fallback;
    if (v != .string or !profile.singleLine(v.string)) return error.InvalidContext;
    return v.string;
}

pub fn flag(obj: Value, name: Text, fallback: bool) !bool {
    const v = obj.object.get(name) orelse return fallback;
    if (v != .bool) return error.InvalidContext;
    return v.bool;
}

pub fn count(v: Value) !u32 {
    const n = profile.number(v) orelse return error.InvalidContext;
    if (n > std.math.maxInt(u32)) return error.InvalidContext;
    return @intCast(n);
}

pub fn includes(values: []const Text, key: Text) bool {
    for (values) |name| if (std.ascii.eqlIgnoreCase(name, key)) return true;
    return false;
}

pub const Diagnostic = struct {
    code: Text,
    message: Text,
    deviceId: Text = "",
    ruleId: Text = "",
    nodeId: Text = "",
    field: Text = "",
    used: ?usize = null,
    limit: ?usize = null,
};

pub const Log = struct {
    arena: Allocator,
    errors: std.ArrayList(Diagnostic) = .empty,
    warnings: std.ArrayList(Diagnostic) = .empty,

    pub fn fail(self: *Log, d: Diagnostic) !void {
        try self.errors.append(self.arena, d);
    }

    pub fn warn(self: *Log, d: Diagnostic) !void {
        try self.warnings.append(self.arena, d);
    }

    pub fn quota(self: *Log, field: Text, used: usize, limit: ?u32) !void {
        if (limit) |max| {
            if (used > max) try self.fail(.{
                .code = "quota_exceeded",
                .field = field,
                .used = used,
                .limit = max,
                .message = "超过有效资源上限，计划保留全部需求，不能裁剪后应用。",
            });
        }
    }
};

pub const LocalSocks = struct {
    enabled: bool = false,
    requestedPort: u16 = 10808,
    port: u16 = 10808,
    scope: Text = "lan",
    mode: Text = "proxy",
    user: Text = "",
    pass: Text = "",

    pub fn hasAuth(self: LocalSocks) bool {
        return self.user.len > 0 and self.pass.len > 0;
    }

    pub fn jsonStringify(self: LocalSocks, jw: anytype) !void {
        var pass_digest: [64]u8 = undefined;
        var digest_slice: []const u8 = "";
        if (self.pass.len > 0) {
            var raw: [32]u8 = undefined;
            @import("shunt_sha256.zig").Sha256.hash(self.pass, &raw);
            pass_digest = std.fmt.bytesToHex(raw, .lower);
            digest_slice = &pass_digest;
        }
        try jw.write(.{
            .enabled = self.enabled,
            .requestedPort = self.requestedPort,
            .port = self.port,
            .scope = self.scope,
            .mode = self.mode,
            .user = self.user,
            .auth = self.hasAuth(),
            .passDigest = digest_slice,
        });
    }
};

pub const Capabilities = struct {
    arch: Text = "unknown",
    isLite: bool,
    ipv6Ready: bool,
    ipv6Deferred: bool,
    xtMacV4: bool,
    xtMacV6: bool,
    ipsetV6: bool,
    ip6tables: bool = true,
    // Older snapshots predate the distinct userspace REDIRECT probe.
    redirectV6: bool = true,
    policyRoutingV6: bool = true,
    tproxyV6: bool = true,
    tproxyV4: bool = true,
    policyRoutingV4: bool = true,
    // Stored inside capabilities (which older binaries parse with ignore_unknown_fields)
    // so snapshots remain downgrade-compatible with 3.7.0's strict top-level allowlist.
    routerProxy: bool = false,
    // 0=off, 1=redirect LAN/VPN :53 to :1053 (default), 2=redirect LAN/VPN :53 to local :53 (dnsmasq/AGH)
    dnsHijack: u8 = 1,
    // Transparent proxy sniffing destination override (false -> routeOnly=true on all ports).
    sniffOverride: bool = true,
    // Custom domains excluded from sniffing destination override (still routeOnly-routed).
    sniffExclude: []const Text = &.{},
    // Optional local SOCKS5 inbound hosted inside Xray (LAN-only or LAN+WAN).
    localSocks: LocalSocks = .{},
    dnsPlan: Text,
    dnsGroupsUsed: u32,
    dnsGroupsMax: u32,
    supportedSidecars: []const Text,
    unsupportedProtocols: []const Text,

    pub fn parse(a: Allocator, v: Value) !Capabilities {
        if (v != .object) return error.InvalidContext;
        // Reject numeric strings and non-string protocol names. Extra host
        // metadata can be present but must not alter effective limits.
        _ = try count(try required(v, "dnsGroupsUsed"));
        _ = try count(try required(v, "dnsGroupsMax"));
        _ = try read(v, "arch", "unknown");
        _ = try read(v, "dnsPlan", "");
        var caps = std.json.parseFromValueLeaky(Capabilities, a, v, .{ .ignore_unknown_fields = true }) catch return error.InvalidContext;
        if (caps.dnsHijack > 2) return error.InvalidContext;
        if (!eq(caps.dnsPlan, "chinadns-ng") and !eq(caps.dnsPlan, "smartdns")) return error.InvalidContext;
        if (!profile.singleLine(caps.arch) or caps.arch.len == 0) return error.InvalidContext;
        for ([_]Text{ "supportedSidecars", "unsupportedProtocols" }) |field| {
            const list = try required(v, field);
            if (list != .array) return error.InvalidContext;
            for (list.array.items) |s| if (s != .string or !profile.singleLine(s.string) or s.string.len == 0) return error.InvalidContext;
        }
        if (v.object.get("sniffExclude")) |list| {
            if (list != .array or list.array.items.len > 1024) return error.InvalidContext;
            for (list.array.items) |s| if (s != .string or !profile.singleLine(s.string) or s.string.len == 0 or s.string.len > 512) return error.InvalidContext;
        }
        if (v.object.get("localSocks")) |ls_val| {
            if (ls_val != .object) return error.InvalidContext;
            if (ls_val.object.get("port")) |pv| _ = try count(pv);
            if (ls_val.object.get("requestedPort")) |rv| _ = try count(rv);
            if (!eq(caps.localSocks.scope, "lan") and !eq(caps.localSocks.scope, "wan")) return error.InvalidContext;
            if (!eq(caps.localSocks.mode, "proxy") and !eq(caps.localSocks.mode, "direct")) return error.InvalidContext;
            if (!profile.singleLine(caps.localSocks.user) or caps.localSocks.user.len > 128) return error.InvalidContext;
            if (!profile.singleLine(caps.localSocks.pass) or caps.localSocks.pass.len > 128) return error.InvalidContext;
            if (!ls_val.object.contains("requestedPort") and ls_val.object.contains("port")) {
                caps.localSocks.requestedPort = caps.localSocks.port;
            } else if (ls_val.object.contains("requestedPort") and !ls_val.object.contains("port")) {
                caps.localSocks.port = caps.localSocks.requestedPort;
            }
        }
        return caps;
    }

    pub fn dnsHijackPort(self: Capabilities) u16 {
        return switch (self.dnsHijack) {
            0 => 0,
            2 => 53,
            else => 1053,
        };
    }

    pub fn v6Reason(self: Capabilities, requested: bool) Text {
        if (!requested) return "disabled";
        if (self.ipv6Deferred) return "deferred";
        if (!self.ipv6Ready) return "wan_not_ready";
        if (!self.ip6tables) return "ip6tables_unavailable";
        if (!self.ipsetV6) return "ipset6_unavailable";
        if (!self.redirectV6) return "redirect6_unavailable";
        return "";
    }
};

pub const Limits = struct {
    maxDevices: u32 = 56,
    maxKernelCards: u32 = 32,
    maxXrayCards: u32 = 24,
    maxRules: u32 = 64,
    maxPhysicalRules: ?u32 = null,
    maxTargets: u32 = 256,
    maxGroups: u32 = 16,
    maxGroupMembers: u32 = 128,
    maxRoundRobinMembers: u32 = 16,
    maxSidecars: u32 = 16,
    maxSidecarProcesses: ?u32 = null,
    maxTuic: u32 = 1,
    maxSsr: u32 = 2,
    maxAnytls: ?u32 = null,
    maxListenerFds: ?u32 = null,
    isLite: bool = false,

    pub fn parse(raw: ?Value, caps: Capabilities) !Limits {
        const is64 = includes(&.{ "aarch64", "arm64", "hnd_v8", "ipq64", "mtk", "x86_64", "amd64" }, caps.arch);
        const tuic: u32 = if (is64) 2 else 1;
        const ssr: u32 = if (is64) 3 else 2;
        const grp_members: u32 = if (is64) 128 else 64;
        const rr_members: u32 = if (is64) 16 else 12;
        const targets: u32 = if (is64) 256 else 128;
        const sidecars: u32 = if (is64) 16 else 8;
        var limits = Limits{
            .maxTargets = targets,
            .maxSidecars = sidecars,
            .maxTuic = tuic,
            .maxSsr = ssr,
            .maxGroupMembers = grp_members,
            .maxRoundRobinMembers = rr_members,
            .isLite = caps.isLite,
        };
        if (raw) |v| {
            if (v != .object) return error.InvalidContext;
            for (v.object.keys(), v.object.values()) |key, value| {
                var known = false;
                inline for (std.meta.fields(Limits)) |field| {
                    if (eq(key, field.name)) {
                        known = true;
                        if (comptime field.type == bool) {
                            if (value != .bool or value.bool != caps.isLite) return error.InvalidContext;
                        } else @field(limits, field.name) = try count(value);
                    }
                }
                if (!known) return error.InvalidContext;
            }
        }
        // Current sidecar executables impose a ceiling even if a host
        // supplies a more generous software quota. Never infer Lite support.
        limits.maxTuic = if (includes(caps.supportedSidecars, "tuic")) @min(tuic, limits.maxTuic) else 0;
        limits.maxSsr = if (includes(caps.supportedSidecars, "ssr")) @min(ssr, limits.maxSsr) else 0;
        if (!includes(caps.supportedSidecars, "anytls")) limits.maxAnytls = 0;
        return limits;
    }
};

// Same protected domains as the single-tree runtime builder.
pub const direct_204 = [_][]const u8{
    "full:connectivitycheck.platform.hicloud.com",
    "full:connectivitycheck.platform.hihonorcloud.com",
    "full:connectivitycheck.cbg-app.huawei.com",
    "full:connect.rom.miui.com",
    "full:wifi.vivo.com.cn",
    "full:conn1.oppomobile.com",
    "full:conn2.oppomobile.com",
    "full:connectivity.samsung.com.cn",
    "full:www.qualcomm.cn",
};
