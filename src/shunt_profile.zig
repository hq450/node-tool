//! Read-only Schema v2 boundary. Never consult skipd, node caches or the
//! running router here. Both the raw input and the normalized result must pass.
const std = @import("std");
const fields = @import("shunt_fields.zig");
const Value = std.json.Value;
const Text = []const u8;
const Allocator = std.mem.Allocator;

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

pub const version = 2;
pub const max_input = 16 * 1024 * 1024;
const max_depth = 32;
const max_safe_integer = 9007199254740991;
const reserved = [_]Text{ "remaining", "remaining_xray", "default_kernel", "__default__", "__main__", "__blacklist__", "__ondemand_direct__", "__group__" };
const tree_keys = [_]Text{ "rules", "default_target", "outbound_order", "global_ack", "global_ack_digest" };
const member_keys = [_]Text{ "id", "label", "enabled", "match_mode", "ip", "mac", "mac_hint", "ipv6_mode" };
const device_keys = tree_keys ++ [_]Text{ "id", "enabled", "name", "icon", "mode", "members", "gate", "port_slot" };
const rule_keys = [_]Text{ "id", "enabled", "name", "match_type", "preset_id", "custom_domains", "custom_ips", "protocol", "network", "port", "target" };
const group_keys = [_]Text{ "id", "name", "strategy", "members", "selected_member", "probe", "fallback_mode", "fallback_target" };
const group_member_keys = [_]Text{ "node_id", "identity", "label_snapshot" };
const group_probe_keys = [_]Text{
    "url",                 "connectivity",      "interval_sec",      "timeout_ms",
    "sampling",            "max_rtt_ms",        "tolerance_pct",     "compete_enabled",
    "switch_tolerance_ms", "switch_cooldown_sec", "failback_enabled", "fast_enabled",
    "fast_interval_level", "fast_c1_enabled",   "fast_c1_count",     "fast_c2_enabled",
    "fast_c2_window",      "fast_c2_limit",     "fast_c3_enabled",   "fast_c3_window",
    "fast_c3_rtt_ms",
};
const protocols = [_]Text{ "bittorrent", "quic", "tls", "http" };

pub const Status = enum { ok, not_initialized, empty, corrupted, future_schema, @"error" };
const Issue = struct {
    path: Text,
    code: Text,
    message: Text,
    device_id: ?Text = null,
    rule_id: ?Text = null,
};

pub const Result = struct {
    status: Status,
    schema_version: ?i64 = null,
    issue: ?Issue = null,
    profiles: ?Value = null,

    pub fn failure(status: Status, code: Text, message: Text) Result {
        return .{ .status = status, .issue = .{ .path = "$", .code = code, .message = message } };
    }

    pub fn write(self: *const Result, writer: *std.Io.Writer) !void {
        const errors: []const Issue = if (self.issue) |issue| &.{issue} else &.{};
        if (self.profiles) |p| {
            try std.json.Stringify.value(.{
                .ok = true,
                .status = self.status,
                .schemaVersion = self.schema_version,
                .errors = errors,
                .profiles = p,
            }, .{}, writer);
        } else {
            try std.json.Stringify.value(.{
                .ok = false,
                .status = self.status,
                .schemaVersion = self.schema_version,
                .errors = errors,
            }, .{}, writer);
        }
        try writer.writeByte('\n');
    }
};

fn oneOf(s: Text, choices: []const Text) bool {
    for (choices) |choice| if (eq(s, choice)) return true;
    return false;
}

fn trim(s: Text) Text {
    return fields.trimField(s);
}

pub fn singleLine(s: Text) bool {
    return std.mem.indexOfAny(u8, s, "\x00\r\n") == null;
}

pub fn sanitizeSingleLine(a: Allocator, s: Text) !Text {
    if (singleLine(s)) return s;
    var out = try std.ArrayList(u8).initCapacity(a, s.len);
    for (s) |ch| {
        if (ch == 0) continue;
        if (ch == '\r' or ch == '\n') {
            out.appendAssumeCapacity(' ');
            continue;
        }
        out.appendAssumeCapacity(ch);
    }
    return std.mem.trim(u8, out.items, " \t");
}

// Match JS Number.isSafeInteger rather than silently truncating JSON floats.
pub fn number(v: Value) ?i64 {
    switch (v) {
        .integer => |n| if (n >= 0 and n <= max_safe_integer) return n,
        .float => |n| if (n >= 0 and n <= max_safe_integer and @floor(n) == n) return @intFromFloat(n),
        else => {},
    }
    return null;
}

fn validId(s: Text) bool {
    if (s.len == 0 or s.len > 64) return false;
    for (s) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return false;
    return true;
}

pub fn positiveId(s: Text) bool {
    if (s.len == 0 or s[0] == '0') return false;
    for (s) |c| if (!std.ascii.isDigit(c)) return false;
    return true;
}

fn orderKey(s: Text) bool {
    if (oneOf(s, &.{ "direct", "block", "main" })) return true;
    if (std.mem.startsWith(u8, s, "group:")) return validId(s[6..]);
    if (!std.mem.startsWith(u8, s, "node:")) return false;
    const rest = s[5..];
    if (std.mem.indexOfScalar(u8, rest, '@')) |at| {
        return positiveId(rest[0..at]) and trim(rest[at + 1 ..]).len != 0;
    }
    return positiveId(rest);
}

const CheckError = error{ InvalidProfile, OutOfMemory };

const Validator = struct {
    arena: Allocator,
    ids: std.StringHashMapUnmanaged(void) = .empty,
    slots: std.StaticBitSet(59) = .initEmpty(),
    device_id: ?Text = null,
    rule_id: ?Text = null,
    issue: ?Issue = null,

    fn path(self: *Validator, parent: Text, key: Text) !Text {
        if (parent.len == 0) return key;
        if (key.len == 0) return parent;
        return std.fmt.allocPrint(self.arena, "{s}.{s}", .{ parent, key });
    }

    fn invalid(self: *Validator, parent: Text, key: Text, code: Text, message: Text) CheckError {
        self.issue = .{
            .path = try self.path(parent, key),
            .code = code,
            .message = message,
            .device_id = self.device_id,
            .rule_id = self.rule_id,
        };
        return error.InvalidProfile;
    }

    fn object(self: *Validator, obj: Value, base: Text, allowed: []const Text) !void {
        if (obj != .object) return self.invalid(base, "", "type", "需要 JSON 对象");
        for (obj.object.keys()) |key| {
            if (!oneOf(key, allowed)) return self.invalid(base, if (validId(key)) key else "?", "unknown_field", "未识别的字段");
        }
    }

    fn required(self: *Validator, obj: Value, base: Text, key: Text) !Value {
        return obj.object.get(key) orelse return self.invalid(base, key, "required", "缺少必填字段");
    }

    fn boolean(self: *Validator, obj: Value, base: Text, key: Text) !void {
        if (try self.required(obj, base, key) != .bool) return self.invalid(base, key, "type", "需要布尔值");
    }

    fn text(self: *Validator, obj: Value, base: Text, key: Text, mandatory: bool) !Text {
        if (!mandatory and !obj.object.contains(key)) return "";
        const v = try self.required(obj, base, key);
        if (v != .string or !singleLine(v.string)) return self.invalid(base, key, "type", "需要单行字符串");
        return v.string;
    }

    fn choice(self: *Validator, obj: Value, base: Text, key: Text, options: []const Text) !Text {
        const v = try self.required(obj, base, key);
        if (v != .string or !oneOf(v.string, options)) return self.invalid(base, key, "invalid_enum", "不支持的选项");
        return v.string;
    }

    fn checkUniqueId(self: *Validator, obj: Value, base: Text, is_rule: bool) !void {
        const raw = try self.required(obj, base, "id");
        const id = if (raw == .string) raw.string else "";
        if (!validId(id)) return self.invalid(base, "id", "invalid_id", "ID 仅允许 1–64 位字母、数字、下划线和连字符");
        if (is_rule) self.rule_id = id else self.device_id = id;
        if (oneOf(id, &reserved)) return self.invalid(base, "id", "reserved_id", "系统保留的 ID");
        if ((try self.ids.getOrPut(self.arena, id)).found_existing) return self.invalid(base, "id", "duplicate_id", "设备和规则 ID 必须全档唯一");
        _ = try self.text(obj, base, "name", false);
    }

    fn checkId(self: *Validator, obj: Value, base: Text, is_rule: bool) !void {
        try self.checkUniqueId(obj, base, is_rule);
        try self.boolean(obj, base, "enabled");
    }

    fn gate(self: *Validator, g: Value, base: Text) !void {
        try self.object(g, base, &.{ "ingress_mode", "ports", "custom_ports", "udp", "quic_block" });
        _ = try self.choice(g, base, "ingress_mode", &.{ "chnroute", "all", "on_demand" });
        const preset = try self.choice(g, base, "ports", &.{ "all", "common", "web", "443", "custom" });
        const ports = try self.text(g, base, "custom_ports", true);
        if (eq(preset, "custom") and !fields.validPorts(ports, true))
            return self.invalid(base, "custom_ports", "invalid_port", "自定义入口端口无效或超过 15 个槽位");
        try self.boolean(g, base, "udp");
        try self.boolean(g, base, "quic_block");
    }

    fn target(self: *Validator, t: Value, base: Text) !void {
        if (t != .object) return self.invalid(base, "", "type", "需要出站对象");
        const kind = try self.choice(t, base, "kind", &.{ "direct", "main", "block", "node", "group" });
        if (eq(kind, "group")) {
            try self.object(t, base, &.{ "kind", "group_id", "label_snapshot" });
            const gid = try self.text(t, base, "group_id", true);
            if (!validId(gid)) return self.invalid(base, "group_id", "invalid_id", "节点分组 ID 无效");
            _ = try self.text(t, base, "label_snapshot", false);
            return;
        }
        if (!eq(kind, "node")) return self.object(t, base, &.{"kind"});
        try self.object(t, base, &.{ "kind", "node_id", "identity", "label_snapshot" });
        const raw = t.object.get("node_id") orelse .null;
        const id = if (raw == .string) raw.string else "";
        const identity = try self.text(t, base, "identity", false);
        _ = try self.text(t, base, "label_snapshot", false);
        if (t.object.contains("node_id") and !positiveId(id))
            return self.invalid(base, "node_id", "invalid_target", "节点编号须为正整数字符串");
        if (id.len == 0 and trim(identity).len == 0)
            return self.invalid(base, "", "invalid_target", "缺少节点编号或稳定身份");
    }

    fn groupMember(self: *Validator, m: Value, base: Text) !void {
        if (m != .object) return self.invalid(base, "", "type", "需要分组成员对象");
        try self.object(m, base, &group_member_keys);
        const raw = m.object.get("node_id") orelse .null;
        const id = if (raw == .string) raw.string else "";
        const identity = try self.text(m, base, "identity", false);
        _ = try self.text(m, base, "label_snapshot", false);
        if (m.object.contains("node_id") and id.len > 0 and !positiveId(id))
            return self.invalid(base, "node_id", "invalid_target", "节点编号须为正整数字符串");
        if (id.len == 0 and trim(identity).len == 0)
            return self.invalid(base, "", "invalid_target", "缺少节点编号或稳定身份");
    }

    fn nodeGroup(self: *Validator, g: Value, base: Text) !void {
        if (g != .object) return self.invalid(base, "", "type", "需要节点分组对象");
        try self.checkUniqueId(g, base, false);
        try self.object(g, base, &group_keys);
        _ = try self.choice(g, base, "strategy", &.{ "failover", "least_ping", "least_load", "round_robin", "manual" });
        const members = try self.list(g, base, "members", false);
        for (members, 0..) |m, i| {
            try self.groupMember(m, try std.fmt.allocPrint(self.arena, "{s}.members[{d}]", .{ base, i }));
        }
        if (g.object.get("selected_member")) |sm| {
            if (sm != .null) try self.groupMember(sm, try self.path(base, "selected_member"));
        }
        if (g.object.get("probe")) |pv| {
            if (pv != .null) {
                const pbase = try self.path(base, "probe");
                try self.object(pv, pbase, &group_probe_keys);
                _ = try self.text(pv, pbase, "url", false);
                const conn_url = try self.text(pv, pbase, "connectivity", false);
                if (conn_url.len > 0 and !std.mem.startsWith(u8, conn_url, "http://") and !std.mem.startsWith(u8, conn_url, "https://"))
                    return self.invalid(pbase, "connectivity", "invalid_url", "断网预检 URL 须以 http:// 或 https:// 开头");
                if (pv.object.get("interval_sec")) |iv| {
                    const n = number(iv) orelse -1;
                    if (n < 15 or n > 600) return self.invalid(pbase, "interval_sec", "invalid_range", "探测间隔须在 15–600 秒之间");
                }
                if (pv.object.get("timeout_ms")) |tv| {
                    const n = number(tv) orelse -1;
                    if (n < 500 or n > 15000) return self.invalid(pbase, "timeout_ms", "invalid_range", "探测超时须在 500–15000 毫秒之间");
                }
                if (pv.object.get("sampling")) |sv| {
                    const n = number(sv) orelse -1;
                    if (n < 1 or n > 10) return self.invalid(pbase, "sampling", "invalid_range", "采样窗口须在 1–10 之间");
                }
                if (pv.object.get("max_rtt_ms")) |mv| {
                    const n = number(mv) orelse -1;
                    if (n != 0 and (n < 100 or n > 15000)) return self.invalid(pbase, "max_rtt_ms", "invalid_range", "最大延迟门槛须为 0（不限制）或 100–15000 毫秒");
                }
                if (pv.object.get("tolerance_pct")) |tolv| {
                    const n = number(tolv) orelse -1;
                    if (n < 0 or n > 100) return self.invalid(pbase, "tolerance_pct", "invalid_range", "最大失败容忍度须在 0–100% 之间");
                }
                if (pv.object.get("compete_enabled")) |v| if (v != .bool) return self.invalid(pbase, "compete_enabled", "type", "需要布尔值");
                if (pv.object.get("switch_tolerance_ms")) |v| {
                    const n = number(v) orelse -1;
                    if (n < 0 or n > 500) return self.invalid(pbase, "switch_tolerance_ms", "invalid_range", "切换容差须在 0–500 毫秒之间");
                }
                if (pv.object.get("switch_cooldown_sec")) |v| {
                    const n = number(v) orelse -1;
                    if (n < 0 or n > 3600) return self.invalid(pbase, "switch_cooldown_sec", "invalid_range", "切换冷却须在 0–3600 秒之间");
                }
                if (pv.object.get("failback_enabled")) |v| if (v != .bool) return self.invalid(pbase, "failback_enabled", "type", "需要布尔值");
                if (pv.object.get("fast_enabled")) |v| if (v != .bool) return self.invalid(pbase, "fast_enabled", "type", "需要布尔值");
                if (pv.object.get("fast_interval_level")) |v| {
                    const n = number(v) orelse -1;
                    if (n < 1 or n > 5) return self.invalid(pbase, "fast_interval_level", "invalid_range", "主出口探活档位须为 1–5");
                }
                if (pv.object.get("fast_c1_enabled")) |v| if (v != .bool) return self.invalid(pbase, "fast_c1_enabled", "type", "需要布尔值");
                if (pv.object.get("fast_c1_count")) |v| {
                    const n = number(v) orelse -1;
                    if (n < 2 or n > 5) return self.invalid(pbase, "fast_c1_count", "invalid_range", "连续故障次数须在 2–5 之间");
                }
                if (pv.object.get("fast_c2_enabled")) |v| if (v != .bool) return self.invalid(pbase, "fast_c2_enabled", "type", "需要布尔值");
                if (pv.object.get("fast_c2_window")) |v| {
                    const n = number(v) orelse -1;
                    if (n < 5 or n > 20) return self.invalid(pbase, "fast_c2_window", "invalid_range", "故障率统计窗口须在 5–20 之间");
                }
                if (pv.object.get("fast_c2_limit")) |v| {
                    const n = number(v) orelse -1;
                    if (n < 1 or n > 19) return self.invalid(pbase, "fast_c2_limit", "invalid_range", "窗口故障阈值须在 1–19 之间");
                }
                if (pv.object.get("fast_c3_enabled")) |v| if (v != .bool) return self.invalid(pbase, "fast_c3_enabled", "type", "需要布尔值");
                if (pv.object.get("fast_c3_window")) |v| {
                    const n = number(v) orelse -1;
                    if (n < 3 or n > 20) return self.invalid(pbase, "fast_c3_window", "invalid_range", "高延迟统计窗口须在 3–20 之间");
                }
                if (pv.object.get("fast_c3_rtt_ms")) |v| {
                    const n = number(v) orelse -1;
                    if (n < 100 or n > 5000) return self.invalid(pbase, "fast_c3_rtt_ms", "invalid_range", "平均延迟让位阈值须在 100–5000 毫秒之间");
                }
            }
        }
        if (g.object.contains("fallback_mode")) {
            _ = try self.choice(g, base, "fallback_mode", &.{ "first_member", "direct", "block", "main", "node" });
        }
        if (g.object.get("fallback_target")) |ft| {
            if (ft != .null) try self.target(ft, try self.path(base, "fallback_target"));
        }
    }

    fn list(self: *Validator, obj: Value, base: Text, key: Text, mandatory: bool) ![]const Value {
        if (!mandatory and !obj.object.contains(key)) return &.{};
        const value = try self.required(obj, base, key);
        if (value != .array) return self.invalid(base, key, "type", "需要数组");
        return value.array.items;
    }

    fn rule(self: *Validator, r: Value, base: Text) !void {
        if (r != .object) return self.invalid(base, "", "type", "需要规则对象");
        try self.checkId(r, base, true);
        try self.object(r, base, &rule_keys);
        const kind = try self.choice(r, base, "match_type", &.{ "preset", "protocol", "custom", "any" });
        _ = try self.choice(r, base, "network", &.{ "tcp", "udp", "tcp,udp" });
        const port = try self.required(r, base, "port");
        if (port != .string or !fields.validPorts(port.string, false))
            return self.invalid(base, "port", "invalid_port", "规则目标端口无效");
        const preset = try self.text(r, base, "preset_id", false);
        if (eq(kind, "preset") and trim(preset).len == 0)
            return self.invalid(base, "preset_id", "required", "需要预设 ID");
        var conditions: usize = 0;
        inline for (.{ "custom_domains", "custom_ips", "protocol" }) |key| {
            const items = try self.list(r, base, key, false);
            if (comptime eq(key, "protocol")) {
                if (eq(kind, "protocol") and items.len == 0) return self.invalid(base, key, "required", "需要至少一项协议");
            } else conditions += items.len;
            for (items, 0..) |v, i| {
                const ok = v == .string and singleLine(v.string) and trim(v.string).len > 0 and
                    (if (comptime eq(key, "protocol")) oneOf(v.string, &protocols) else if (comptime eq(key, "custom_ips")) fields.validRuleIp(v.string) else fields.validDomain(v.string));
                if (!ok) {
                    const field = try std.fmt.allocPrint(self.arena, "{s}[{d}]", .{ key, i });
                    const code = if (comptime eq(key, "protocol")) "invalid_enum" else if (comptime eq(key, "custom_ips")) "invalid_ip" else "invalid_domain";
                    return self.invalid(base, field, code, "规则条件无效");
                }
            }
        }
        if (eq(kind, "custom") and conditions == 0)
            return self.invalid(base, "", "required", "自定义规则必须包含域名或地址");
        try self.target(try self.required(r, base, "target"), try self.path(base, "target"));
    }

    fn tree(self: *Validator, obj: Value, base: Text) !void {
        try self.target(try self.required(obj, base, "default_target"), try self.path(base, "default_target"));
        try self.boolean(obj, base, "global_ack");
        _ = try self.text(obj, base, "global_ack_digest", true);
        const order = try self.list(obj, base, "outbound_order", true);
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        for (order, 0..) |v, i| {
            const invalid_key = v != .string or !singleLine(v.string) or !orderKey(v.string);
            if (invalid_key or (try seen.getOrPut(self.arena, v.string)).found_existing) {
                const key = try std.fmt.allocPrint(self.arena, "outbound_order[{d}]", .{i});
                return self.invalid(base, key, if (invalid_key) "invalid_target" else "duplicate_target", "出站顺序无效或重复");
            }
        }
        const rules = try self.list(obj, base, "rules", true);
        for (rules, 0..) |r, i| {
            defer self.rule_id = null;
            try self.rule(r, try std.fmt.allocPrint(self.arena, "{s}.rules[{d}]", .{ base, i }));
        }
    }

    fn member(self: *Validator, m: Value, base: Text, seen_members: *std.StringHashMapUnmanaged(void)) !void {
        if (m != .object) return self.invalid(base, "", "type", "需要设备成员对象");
        try self.object(m, base, &member_keys);
        const raw_id = try self.required(m, base, "id");
        const mid = if (raw_id == .string) raw_id.string else "";
        if (!validId(mid)) return self.invalid(base, "id", "invalid_id", "成员 ID 仅允许 1–64 位字母、数字、下划线和连字符");
        if ((try seen_members.getOrPut(self.arena, mid)).found_existing)
            return self.invalid(base, "id", "duplicate_id", "同一策略卡内的成员 ID 不能重复");
        try self.boolean(m, base, "enabled");
        _ = try self.text(m, base, "label", false);
        // mac_hint is display-only, never a binding or a fallback for mac.
        _ = try self.text(m, base, "mac_hint", false);
        const match = try self.choice(m, base, "match_mode", &.{ "ip", "mac", "ip_mac" });
        const ipv6 = try self.choice(m, base, "ipv6_mode", &.{ "skip", "mac" });
        const ip_only = eq(match, "ip");
        const mac_only = eq(match, "mac");
        if ((ip_only and !eq(ipv6, "skip")) or (mac_only and !eq(ipv6, "mac")))
            return self.invalid(base, "ipv6_mode", "invalid_enum", "IPv6 策略与来源匹配方式不一致");
        const ip = try self.text(m, base, "ip", !mac_only);
        if ((!mac_only or ip.len > 0) and !fields.validSource(ip, !eq(match, "ip_mac")))
            return self.invalid(base, "ip", "invalid_ip", "设备 IPv4 地址或网段无效");
        const mac = try self.text(m, base, "mac", !ip_only);
        if ((!ip_only or mac.len > 0) and !fields.validMac(mac))
            return self.invalid(base, "mac", "invalid_mac", "设备缺少有效的单播 MAC 地址");
    }

    fn device(self: *Validator, c: Value, base: Text) !void {
        if (c != .object) return self.invalid(base, "", "type", "需要策略卡对象");
        try self.checkId(c, base, false);
        try self.object(c, base, &device_keys);
        _ = try self.text(c, base, "icon", false);
        const mode = number(try self.required(c, base, "mode")) orelse -1;
        switch (mode) {
            0, 1, 2, 3, 5, 6, 7 => {},
            else => return self.invalid(base, "mode", "invalid_enum", "策略模式必须是有效数字"),
        }
        const members = try self.list(c, base, "members", true);
        var seen_members: std.StringHashMapUnmanaged(void) = .empty;
        for (members, 0..) |m, i| {
            try self.member(m, try std.fmt.allocPrint(self.arena, "{s}.members[{d}]", .{ base, i }), &seen_members);
        }

        const slot = try self.required(c, base, "port_slot");
        if (slot != .null) {
            const port = number(slot) orelse -1;
            if (port < 3341 or port > 3399) return self.invalid(base, "port_slot", "invalid_slot", "监听槽位应为 3341–3399 的整数或 null");
            const index: usize = @intCast(port - 3341);
            if (self.slots.isSet(index)) return self.invalid(base, "port_slot", "duplicate_slot", "监听槽位重复");
            self.slots.set(index);
        }
        try self.gate(try self.required(c, base, "gate"), try self.path(base, "gate"));
        // Suspended, standby and non-Xray cards keep their full tree. Validate it too.
        try self.tree(c, base);
    }

    fn document(self: *Validator, root: Value) !void {
        try self.object(root, "", &.{ "version", "rev", "updated_at", "default_acl_mode", "default_gate", "devices", "remaining_xray", "node_groups", "main_target" });
        for ([_]Text{ "rev", "updated_at" }) |key| {
            if (number(try self.required(root, "", key)) == null)
                return self.invalid("", key, "type", "需要非负安全整数");
        }
        if (root.object.get("main_target")) |mt| {
            if (mt != .null) {
                if (mt != .object) return self.invalid("", "main_target", "type", "主出口目标需要对象");
                const k = try self.choice(mt, "main_target", "kind", &.{ "main", "group" });
                if (eq(k, "group")) {
                    try self.object(mt, "main_target", &.{ "kind", "group_id", "label_snapshot" });
                    const gid = try self.text(mt, "main_target", "group_id", true);
                    if (!validId(gid)) return self.invalid("main_target", "group_id", "invalid_id", "主出口节点分组 ID 无效");
                    _ = try self.text(mt, "main_target", "label_snapshot", false);
                } else {
                    try self.object(mt, "main_target", &.{"kind"});
                }
            }
        }
        const groups = try self.list(root, "", "node_groups", false);
        for (groups, 0..) |g, i| {
            defer self.device_id = null;
            try self.nodeGroup(g, try std.fmt.allocPrint(self.arena, "node_groups[{d}]", .{i}));
        }
        const fallback = try self.required(root, "", "default_acl_mode");
        if (number(fallback) != 0 and !(fallback == .string and eq(fallback.string, "follow")))
            return self.invalid("", "default_acl_mode", "invalid_enum", "默认策略只接受数字 0 或 follow");
        try self.gate(try self.required(root, "", "default_gate"), "default_gate");
        const devices = try self.list(root, "", "devices", true);
        for (devices, 0..) |c, i| {
            defer self.device_id = null;
            try self.device(c, try std.fmt.allocPrint(self.arena, "devices[{d}]", .{i}));
        }
        const rem = try self.required(root, "", "remaining_xray");
        try self.object(rem, "remaining_xray", &tree_keys);
        try self.tree(rem, "remaining_xray");
    }
};

// Always detach mutable storage before editing or passing a tree to B02.
// Strings are immutable and borrow the input. The transport limits depth.
pub fn cloneValue(arena: Allocator, v: Value) Allocator.Error!Value {
    switch (v) {
        .object => |o| {
            const result = try o.cloneWithAllocator(arena);
            for (result.values()) |*child| child.* = try cloneValue(arena, child.*);
            return .{ .object = result };
        },
        .array => |a| {
            var result = try std.json.Array.initCapacity(arena, a.items.len);
            for (a.items) |item| result.appendAssumeCapacity(try cloneValue(arena, item));
            return .{ .array = result };
        },
        else => return v,
    }
}

fn addDefault(obj: *Value, key: Text, value: Value) !void {
    if (!obj.object.contains(key)) try obj.object.put(key, value);
}

fn normalizeTarget(t: *Value) !void {
    const kind = t.object.get("kind").?.string;
    if (eq(kind, "node")) {
        try addDefault(t, "identity", .{ .string = "" });
        try addDefault(t, "label_snapshot", .{ .string = "" });
    } else if (eq(kind, "group")) {
        try addDefault(t, "label_snapshot", .{ .string = "" });
    }
}

fn normalizeTree(arena: Allocator, tree: *Value) !void {
    try normalizeTarget(tree.object.getPtr("default_target").?);
    for (tree.object.getPtr("rules").?.array.items) |*r| {
        try addDefault(r, "name", .{ .string = "" });
        try addDefault(r, "preset_id", .{ .string = "" });
        for ([_]Text{ "custom_domains", "custom_ips", "protocol" }) |key|
            try addDefault(r, key, .{ .array = std.json.Array.init(arena) });
        try normalizeTarget(r.object.getPtr("target").?);
    }
}

fn normalize(arena: Allocator, root: *Value) !void {
    // Optional display/unused fields only. Do not invent identities, timestamps,
    // selections, slot allocations or fallbacks. Never sort either array.
    if (root.object.getPtr("node_groups")) |gv| {
        for (gv.array.items) |*g| {
            try addDefault(g, "name", .{ .string = "" });
            try addDefault(g, "members", .{ .array = std.json.Array.init(arena) });
            try addDefault(g, "fallback_mode", .{ .string = "first_member" });
            for (g.object.getPtr("members").?.array.items) |*m| {
                try addDefault(m, "identity", .{ .string = "" });
                try addDefault(m, "label_snapshot", .{ .string = "" });
            }
            if (g.object.getPtr("selected_member")) |sm| {
                if (sm.* == .object) {
                    try addDefault(sm, "identity", .{ .string = "" });
                    try addDefault(sm, "label_snapshot", .{ .string = "" });
                }
            }
            if (g.object.getPtr("fallback_target")) |ft| {
                if (ft.* == .object) try normalizeTarget(ft);
            }
        }
    }
    try normalizeTree(arena, root.object.getPtr("remaining_xray").?);
    for (root.object.getPtr("devices").?.array.items) |*c| {
        try addDefault(c, "name", .{ .string = "" });
        try addDefault(c, "icon", .{ .string = "device" });
        for (c.object.getPtr("members").?.array.items) |*m| {
            for ([_]Text{ "label", "ip", "mac", "mac_hint" }) |key| try addDefault(m, key, .{ .string = "" });
            const ip = m.object.getPtr("ip").?;
            ip.string = trim(ip.string);
            const mac = m.object.getPtr("mac").?;
            mac.string = try std.ascii.allocUpperString(arena, trim(mac.string));
        }
        try normalizeTree(arena, c);
    }
}

fn preflight(arena: Allocator, bytes: Text) !void {
    // Keep pathological nesting and huge numbers of tiny allocations out of
    // std.json.Value. The scanner also rejects extra data after the root.
    var scanner = std.json.Scanner.initCompleteInput(arena, bytes);
    defer scanner.deinit();
    var depth: usize = 0;
    var values: usize = 0;
    while (true) {
        switch (try scanner.next()) {
            .end_of_document => return,
            .object_begin, .array_begin => {
                depth += 1;
                if (depth > max_depth) return error.TooDeep;
            },
            .object_end, .array_end => {
                depth -= 1;
                continue;
            },
            .string, .number, .true, .false, .null => {},
            else => continue,
        }
        values += 1;
        if (values > 262144) return error.TooManyValues;
    }
}

fn invalidDocument(v: *Validator, root: Value) !?Result {
    v.document(root) catch |err| switch (err) {
        error.InvalidProfile => return Result{ .status = .corrupted, .schema_version = version, .issue = v.issue.? },
        error.OutOfMemory => return error.OutOfMemory,
    };
    return null;
}

/// The caller owns the arena. Results contain slices into the parsed document.
pub fn validate(arena: Allocator, bytes: Text) !Result {
    const doc = try readDocument(arena, bytes);
    return switch (doc) {
        .failure => |failure| failure,
        .value => |value| validateValue(arena, value),
    };
}

pub const Document = union(enum) {
    failure: Result,
    value: Value,

    fn invalid(status: Status, code: Text, message: Text) Document {
        return .{ .failure = Result.failure(status, code, message) };
    }
};

/// Share the exact transport limits and duplicate-key policy with read-only
/// commands embedding a profile. Do not serialize and reparse the subtree.
pub fn readDocument(arena: Allocator, bytes: Text) !Document {
    if (bytes.len > max_input) return Document.invalid(.@"error", "too_large", "档案超出读取上限");
    if (std.mem.trim(u8, bytes, " \t\r\n").len == 0) return Document.invalid(.empty, "empty", "空文件或仅有空白");
    if (!std.unicode.utf8ValidateSlice(bytes)) return Document.invalid(.corrupted, "invalid_utf8", "档案必须为 UTF-8");
    preflight(arena, bytes) catch |err| return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        error.TooDeep => Document.invalid(.corrupted, "too_deep", "JSON 嵌套过深"),
        error.TooManyValues => Document.invalid(.@"error", "too_large", "JSON 字段或元素过多"),
        else => Document.invalid(.corrupted, "invalid_json", "JSON 格式无效或内容不完整"),
    };
    const root = std.json.parseFromSliceLeaky(Value, arena, bytes, .{ .duplicate_field_behavior = .@"error" }) catch |err| return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        error.DuplicateField => Document.invalid(.corrupted, "duplicate_key", "JSON 存在重复字段"),
        else => Document.invalid(.corrupted, "invalid_json", "JSON 格式无效"),
    };
    return .{ .value = root };
}

pub fn validateValue(arena: Allocator, value: Value) !Result {
    var root = value;
    if (root != .object) return Result.failure(.corrupted, "type", "档案根节点应为 JSON 对象");
    const version_field = root.object.get("version") orelse return .{
        .status = .corrupted,
        .issue = .{ .path = "version", .code = "required", .message = "缺少版本号" },
    };
    const stored_version = number(version_field);
    if (stored_version != version) {
        const newer = (stored_version orelse 0) > version;
        return .{
            .status = if (newer) .future_schema else .corrupted,
            .schema_version = stored_version,
            .issue = .{ .path = "version", .code = "unsupported_version", .message = if (newer) "档案版本较新，只读保护" else "需要 Schema v2 档案" },
        };
    }
    var checker = Validator{ .arena = arena };
    if (try invalidDocument(&checker, root)) |invalid| return invalid;
    try normalize(arena, &root);
    checker.ids.clearRetainingCapacity();
    checker.slots = .initEmpty();
    if (try invalidDocument(&checker, root)) |invalid| return invalid;
    return .{ .status = .ok, .schema_version = version, .profiles = root };
}

const sample =
    \\{
    \\  "version":2,"rev":0,"updated_at":0,"default_acl_mode":0,
    \\  "default_gate":{"ports":"common","custom_ports":"","ingress_mode":"chnroute","udp":true,"quic_block":false},
    \\  "devices":[{"id":"television","enabled":true,"mode":7,"port_slot":3341,
    \\    "members":[
    \\      {"id":"m_home","label":"家里 Wi-Fi","enabled":true,"match_mode":"ip_mac","ip":"192.0.2.9","mac":"02:00:00:00:00:ab","mac_hint":"02:00:00:00:00:CD","ipv6_mode":"skip"},
    \\      {"id":"m_ts","label":"Tailscale","enabled":true,"match_mode":"ip","ip":"100.70.172.84","ipv6_mode":"skip"}
    \\    ],
    \\    "gate":{"ports":"custom","custom_ports":"80,443,8000-8100","ingress_mode":"on_demand","udp":true,"quic_block":true},
    \\    "global_ack":false,"global_ack_digest":"","outbound_order":["direct","main"],"default_target":{"kind":"main"},
    \\    "rules":[{"id":"stream","enabled":false,"network":"tcp","port":"443","match_type":"custom",
    \\      "custom_domains":["regexp:^cdn[0-9]{1,3}\\.example\\.org$"],"custom_ips":["2001:db8::1/128"],"target":{"kind":"node","identity":"stored"}}]}],
    \\  "remaining_xray":{"rules":[],"outbound_order":[],"default_target":{"kind":"direct"},"global_ack":false,"global_ack_digest":""}
    \\}
;

test "v2 validates, normalizes only optional fields, and round trips" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    const result = try validate(a, sample);
    try std.testing.expectEqual(Status.ok, result.status);
    const root = result.profiles.?.object;
    const dev = root.get("devices").?.array.items[0].object;
    const members = dev.get("members").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), members.len);
    const m0 = members[0].object;
    try std.testing.expectEqualStrings("02:00:00:00:00:AB", m0.get("mac").?.string);
    try std.testing.expectEqualStrings("02:00:00:00:00:CD", m0.get("mac_hint").?.string);
    try std.testing.expectEqualStrings("skip", m0.get("ipv6_mode").?.string);
    const m1 = members[1].object;
    try std.testing.expectEqualStrings("100.70.172.84", m1.get("ip").?.string);
    try std.testing.expectEqualStrings("", m1.get("mac").?.string);
    try std.testing.expectEqual(@as(i64, 0), root.get("updated_at").?.integer);
    const first = try std.json.Stringify.valueAlloc(a, result.profiles.?, .{});
    const repeated = try validate(a, first);
    try std.testing.expectEqualStrings(first, try std.json.Stringify.valueAlloc(a, repeated.profiles.?, .{}));
}

test "v2 rejects missing binding before normalization and validates disabled rules" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    const missing = try std.mem.replaceOwned(u8, a, sample, "02:00:00:00:00:ab", "");
    const hint = try validate(a, missing);
    try std.testing.expect(hint.profiles == null);
    try std.testing.expectEqualStrings("devices[0].members[0].mac", hint.issue.?.path);
    const bad_ip = try std.mem.replaceOwned(u8, a, sample, "::1/128", "::1/129");
    const invalid = try validate(a, bad_ip);
    try std.testing.expect(invalid.profiles == null);
    try std.testing.expectEqualStrings("television", invalid.issue.?.device_id.?);
    try std.testing.expectEqualStrings("stream", invalid.issue.?.rule_id.?);
    try std.testing.expectEqualStrings("devices[0].rules[0].custom_ips[0]", invalid.issue.?.path);
}

test "v2 reader distinguishes malformed and future input without emitting a fallback" {
    const cases = [_]struct { bytes: Text, status: Status }{
        .{ .bytes = " \r\n", .status = .empty },
        .{ .bytes = "{}", .status = .corrupted },
        .{ .bytes = sample ++ " {}", .status = .corrupted },
        .{ .bytes = "[\xff]", .status = .corrupted },
        .{ .bytes = "{\"version\":2,\"vers\\u0069on\":2}", .status = .corrupted },
        .{ .bytes = "{\"version\":3}", .status = .future_schema },
    };
    for (cases) |case| {
        var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer memory.deinit();
        const result = try validate(memory.allocator(), case.bytes);
        try std.testing.expectEqual(case.status, result.status);
        try std.testing.expect(result.issue != null and result.profiles == null);
    }
}

test "sanitizeSingleLine preserves clean utf8 and strips control chars" {
    var memory = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer memory.deinit();
    const a = memory.allocator();
    try std.testing.expectEqualStrings("🇭🇰 香港S01", try sanitizeSingleLine(a, "🇭🇰 香港S01"));
    const cleaned = try sanitizeSingleLine(a, "🇭🇰 香港\r\nS01\x00\n");
    try std.testing.expect(singleLine(cleaned));
    try std.testing.expectEqualStrings("🇭🇰 香港  S01", cleaned);
}
