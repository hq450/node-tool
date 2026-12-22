const std = @import("std");
const shunt_profile = @import("shunt_profile.zig");
const shunt_resolver = @import("shunt_resolver.zig");
const shunt_legacy_acl = @import("shunt_legacy_acl.zig");
const shunt_migration = @import("shunt_migration.zig");
const shunt_journal = @import("shunt_journal.zig");
const shunt_plan = @import("shunt_plan.zig");
const shunt_xray = @import("shunt_xray.zig");
const shunt_runtime = @import("shunt_runtime.zig");
const shunt_tcp = @import("shunt_tcp.zig");
const shunt_udp = @import("shunt_udp.zig");
const shunt_dual = @import("shunt_dual.zig");
const shunt_ondemand = @import("shunt_ondemand.zig");
const shunt_preview = @import("shunt_preview.zig");
const ip_address = @import("ip_address.zig");

const app_version = "0.1.60";
const webtest_cache_gen_rev = "20261216_no_global_tfo";
const shunt_cache_gen_rev = "20261221_tuic_eager";
const skipd_socket_path_default = "/tmp/.skipd_server_sock";
const skipd_magic = "magicv1 ";
const skipd_header_prefix = 16;
const max_skipd_frame = 16 * 1024 * 1024;
var posix_cksum_table: ?[256]u32 = null;

const Command = enum {
    list,
    stat,
    find,
    current_env,
    airport_domains,
    find_duplicates,
    export_sources,
    prune_export_sources,
    sync_refs,
    dedup_offline,
    bind_ids,
    validate_jsonl,
    webtest_groups,
    node2json,
    sync_source,
    json2node,
    add_node,
    delete_node,
    delete_nodes,
    dedupe,
    compact_ids,
    warm_cache,
    runtime_artifact,
    build_config,
    validate_chain,
    reorder,
    plan,
    migrate_legacy,
    normalize_secrets,
    node_stamp,
    airport_dns_runtime,
    build_shunt_config,
    shunt_profile_validate,
    shunt_profile_resolve,
    shunt_legacy_acl,
    shunt_profile_migrate,
    shunt_plan,
    shunt_xray,
    shunt_cold,
    shunt_runtime,
    shunt_bundle,
    shunt_tcp,
    shunt_udp,
    shunt_dual,
    shunt_ondemand,
    shunt_journal,
    shunt_request,
    shunt_digest,
    shunt_preview,
    shunt_confirm,
    shunt_trace,
    version,
};

const OutputFormat = enum {
    table,
    json,
    jsonl,
    text,
    summary,
    shell,
};

const MutationMode = enum {
    append,
    replace,
};

const RuntimeArtifactProfile = enum {
    webtest,
    shunt,
};

const Options = struct {
    command: Command,
    query: QueryOptions = .{},
};

const QueryOptions = struct {
    ids_csv: ?[]const u8 = null,
    source: ?[]const u8 = null,
    source_tag: ?[]const u8 = null,
    profile_id: ?[]const u8 = null,
    effective: bool = false,
    airport_identity: ?[]const u8 = null,
    group: ?[]const u8 = null,
    protocol: ?[]const u8 = null,
    name: ?[]const u8 = null,
    identity: ?[]const u8 = null,
    format: ?[]const u8 = null,
    sort: ?[]const u8 = null,
    input: ?[]const u8 = null,
    ids_file: ?[]const u8 = null,
    output_dir: ?[]const u8 = null,
    bin_dir: ?[]const u8 = null,
    dat_dir: ?[]const u8 = null,
    profile: ?[]const u8 = null,
    meta_path: ?[]const u8 = null,
    accounts_path: ?[]const u8 = null,
    all_jsonl_path: ?[]const u8 = null,
    active_source_tags_path: ?[]const u8 = null,
    plan_input: ?[]const u8 = null,
    old_current_id: ?[]const u8 = null,
    old_current_name: ?[]const u8 = null,
    old_failover_id: ?[]const u8 = null,
    old_failover_name: ?[]const u8 = null,
    output_path: ?[]const u8 = null,
    from_path: ?[]const u8 = null,
    renamed_output: ?[]const u8 = null,
    refs_output: ?[]const u8 = null,
    sync_refs: bool = false,
    check_fast_append: bool = false,
    from_profiles: bool = false,
    normalized_output: ?[]const u8 = null,
    plan_output: ?[]const u8 = null,
    plan_format: ?[]const u8 = null,
    fields: ?[]const u8 = null,
    position: ?[]const u8 = null,
    mode: ?[]const u8 = null,
    canonical: bool = false,
    schema2: bool = false,
    reuse_ids: bool = false,
    dry_run: bool = false,
    stdin_input: bool = false,
    all: bool = false,
    all_subscribe: bool = false,
    warm_env: bool = false,
    warm_json: bool = false,
    warm_direct_domains: bool = false,
    warm_webtest: bool = false,
    duplicate_match: ?[]const u8 = null,
    relay_id: ?[]const u8 = null,
    landing_id: ?[]const u8 = null,
    resolve_dns: bool = false,
    node_id: ?[]const u8 = null,
    node_json_file: ?[]const u8 = null,
    obfs_port: ?[]const u8 = null,
    chain_dir: ?[]const u8 = null,
    force: bool = false,
    anytls_only: bool = false,
    conf_dir: ?[]const u8 = null,
    airport_domains_path: ?[]const u8 = null,
    current_airport: ?[]const u8 = null,
    default_target: ?[]const u8 = null,
    runtime_dir: ?[]const u8 = null,
    backend: ?[]const u8 = null,
    presets_file: ?[]const u8 = null,
    anytls_conf: ?[]const u8 = null,
    tuic_limit: ?[]const u8 = null,
    ssr_limit: ?[]const u8 = null,
    arch_label: ?[]const u8 = null,
    socket_path: []const u8 = skipd_socket_path_default,
};

const DbPair = struct {
    key: []u8,
    value: []u8,

    fn deinit(self: *DbPair, allocator: std.mem.Allocator) void {
        allocator.free(self.key);
        allocator.free(self.value);
    }
};

const ProfileState = struct {
    id: []u8,
    name: []u8,
    scope: []u8,
    enabled: bool,

    fn deinit(self: *ProfileState, allocator: std.mem.Allocator) void {
        allocator.free(self.id);
        allocator.free(self.name);
        allocator.free(self.scope);
    }
};

const SkipdClient = struct {
    fd: std.posix.fd_t,

    fn connect(socket_path: []const u8) !SkipdClient {
        const address = try std.net.Address.initUnix(socket_path);
        const fd = try std.posix.socket(std.posix.AF.UNIX, std.posix.SOCK.STREAM, 0);
        errdefer std.posix.close(fd);
        try std.posix.connect(fd, &address.any, address.getOsSockLen());
        return .{ .fd = fd };
    }

    fn deinit(self: *SkipdClient) void {
        std.posix.close(self.fd);
    }

    fn writeAll(self: *SkipdClient, bytes: []const u8) !void {
        var offset: usize = 0;
        while (offset < bytes.len) {
            const written = try std.posix.write(self.fd, bytes[offset..]);
            if (written == 0) return error.WriteFailed;
            offset += written;
        }
    }

    fn readExact(self: *SkipdClient, bytes: []u8) !void {
        var offset: usize = 0;
        while (offset < bytes.len) {
            const n = try std.posix.read(self.fd, bytes[offset..]);
            if (n == 0) return error.UnexpectedEof;
            offset += n;
        }
    }

    fn sendCommand(self: *SkipdClient, allocator: std.mem.Allocator, command: []const u8, arg: []const u8) !void {
        const body = if (arg.len > 0)
            try std.fmt.allocPrint(allocator, "{s} {s}\n", .{ command, arg })
        else
            try std.fmt.allocPrint(allocator, "{s}\n", .{command});
        defer allocator.free(body);

        const request = try std.fmt.allocPrint(allocator, "{s}{d:0>7} {s}", .{ skipd_magic, body.len, body });
        defer allocator.free(request);
        try self.writeAll(request);
    }

    fn readFrameBodyAlloc(self: *SkipdClient, allocator: std.mem.Allocator) ![]u8 {
        var header: [skipd_header_prefix]u8 = undefined;
        try self.readExact(&header);
        if (!std.mem.eql(u8, header[0..skipd_magic.len], skipd_magic)) {
            return error.InvalidSkipdHeader;
        }
        const len = try std.fmt.parseInt(usize, header[skipd_magic.len .. skipd_magic.len + 7], 10);
        if (len > max_skipd_frame) return error.FrameTooLarge;

        const body = try allocator.alloc(u8, len);
        errdefer allocator.free(body);
        try self.readExact(body);
        return body;
    }

    fn getAlloc(self: *SkipdClient, allocator: std.mem.Allocator, key: []const u8) !?[]u8 {
        try self.sendCommand(allocator, "get", key);
        const body = try self.readFrameBodyAlloc(allocator);
        errdefer allocator.free(body);

        const parsed = try parseSkipdBody(body);
        if (!std.mem.eql(u8, parsed.command, "get")) return error.InvalidSkipdBody;
        if (!std.mem.eql(u8, parsed.key, key)) return error.InvalidSkipdBody;
        if (std.mem.eql(u8, parsed.value, "none")) {
            allocator.free(body);
            return null;
        }

        const value = try allocator.dupe(u8, parsed.value);
        allocator.free(body);
        return value;
    }

    fn listAlloc(self: *SkipdClient, allocator: std.mem.Allocator, prefix: []const u8) ![]DbPair {
        try self.sendCommand(allocator, "list", prefix);

        var pairs = std.ArrayList(DbPair){};
        errdefer {
            for (pairs.items) |*pair| pair.deinit(allocator);
            pairs.deinit(allocator);
        }

        while (true) {
            const body = try self.readFrameBodyAlloc(allocator);
            defer allocator.free(body);
            if (std.mem.indexOf(u8, body, "__end__") != null) break;

            const parsed = try parseSkipdBody(body);
            if (!std.mem.eql(u8, parsed.command, "list")) return error.InvalidSkipdBody;
            try pairs.append(allocator, .{
                .key = try allocator.dupe(u8, parsed.key),
                .value = try allocator.dupe(u8, parsed.value),
            });
        }

        return try pairs.toOwnedSlice(allocator);
    }

    fn ignoreResult(self: *SkipdClient, allocator: std.mem.Allocator) !void {
        const body = try self.readFrameBodyAlloc(allocator);
        allocator.free(body);
    }

    fn setChanged(self: *SkipdClient, allocator: std.mem.Allocator, key: []const u8, value: []const u8) !void {
        const before = try self.getAlloc(allocator, key);
        defer if (before) |v| allocator.free(v);
        if (!std.mem.eql(u8, before orelse "", value)) try self.setValue(allocator, key, value);
    }

    fn setValue(self: *SkipdClient, allocator: std.mem.Allocator, key: []const u8, value: []const u8) !void {
        if (value.len == 0) {
            try self.removeKey(allocator, key);
            return;
        }
        const arg = try std.fmt.allocPrint(allocator, "{s} {s}", .{ key, value });
        defer allocator.free(arg);
        try self.sendCommand(allocator, "set", arg);
        try self.ignoreResult(allocator);
    }

    fn removeKey(self: *SkipdClient, allocator: std.mem.Allocator, key: []const u8) !void {
        try self.sendCommand(allocator, "remove", key);
        try self.ignoreResult(allocator);
    }
};

const SkipdBody = struct {
    command: []const u8,
    key: []const u8,
    value: []const u8,
};

const NodeJson = struct {
    v2ray_network: ?std.json.Value = null,
    xray_network: ?std.json.Value = null,
    v2ray_use_json: ?std.json.Value = null,
    xray_use_json: ?std.json.Value = null,
    v2ray_json: ?std.json.Value = null,
    xray_json: ?std.json.Value = null,
    v2ray_kcp_seed: ?std.json.Value = null,
    xray_kcp_seed: ?std.json.Value = null,
    v2ray_headtype_kcp: ?std.json.Value = null,
    xray_headtype_kcp: ?std.json.Value = null,
    xray_flow: ?std.json.Value = null,
    xray_xhttp_extra: ?std.json.Value = null,
    xray_network_security: ?std.json.Value = null,
    _id: ?[]const u8 = null,
    _schema: ?u64 = null,
    _rev: ?u64 = null,
    _source: ?[]const u8 = null,
    _profile_id: ?[]const u8 = null,
    _airport_identity: ?[]const u8 = null,
    _source_scope: ?[]const u8 = null,
    _source_url_hash: ?[]const u8 = null,
    _identity: ?[]const u8 = null,
    _identity_primary: ?[]const u8 = null,
    _identity_secondary: ?[]const u8 = null,
    _created_at: ?u64 = null,
    _updated_at: ?u64 = null,
    group: ?[]const u8 = null,
    name: ?[]const u8 = null,
    type: ?[]const u8 = null,
    xray_prot: ?[]const u8 = null,
    server: ?[]const u8 = null,
    port: ?[]const u8 = null,
    naive_server: ?[]const u8 = null,
    naive_port: ?[]const u8 = null,
    tuic_json: ?std.json.Value = null,
    hy2_server: ?[]const u8 = null,
    hy2_port: ?[]const u8 = null,
    anytls_server: ?[]const u8 = null,
    anytls_port: ?[]const u8 = null,
    server_ip: ?[]const u8 = null,
    latency: ?[]const u8 = null,
    ping: ?[]const u8 = null,
};

const NodeRecord = struct {
    id: []u8,
    type_id: []u8,
    protocol: []u8,
    protocol_label: []u8,
    name: []u8,
    group: []u8,
    source: []u8,
    source_tag: []u8,
    profile_id: []u8,
    airport_identity: []u8,
    source_scope: []u8,
    source_url_hash: []u8,
    identity: []u8,
    identity_primary: []u8,
    identity_secondary: []u8,
    server: []u8,
    port: []u8,
    server_ip: []u8,
    latency: []u8,
    ping: []u8,
    schema: u64,
    rev: u64,
    created_at: u64,
    updated_at: u64,
    retired_transport: bool,
    raw_json: []u8,

    fn deinit(self: *NodeRecord, allocator: std.mem.Allocator) void {
        allocator.free(self.id);
        allocator.free(self.type_id);
        allocator.free(self.protocol);
        allocator.free(self.protocol_label);
        allocator.free(self.name);
        allocator.free(self.group);
        allocator.free(self.source);
        allocator.free(self.source_tag);
        allocator.free(self.profile_id);
        allocator.free(self.airport_identity);
        allocator.free(self.source_scope);
        allocator.free(self.source_url_hash);
        allocator.free(self.identity);
        allocator.free(self.identity_primary);
        allocator.free(self.identity_secondary);
        allocator.free(self.server);
        allocator.free(self.port);
        allocator.free(self.server_ip);
        allocator.free(self.latency);
        allocator.free(self.ping);
        allocator.free(self.raw_json);
    }
};

const SchemaState = struct {
    nodes: []NodeRecord,
    current_id: []u8,
    current_identity: []u8,
    failover_id: []u8,
    failover_identity: []u8,
    next_id: usize,

    fn deinit(self: *SchemaState, allocator: std.mem.Allocator) void {
        freeNodeSlice(allocator, self.nodes);
        allocator.free(self.current_id);
        allocator.free(self.current_identity);
        allocator.free(self.failover_id);
        allocator.free(self.failover_identity);
    }
};

const StatItem = struct {
    key: []u8,
    count: usize,

    fn deinit(self: *StatItem, allocator: std.mem.Allocator) void {
        allocator.free(self.key);
    }
};

const SourceExportBucket = struct {
    source: []u8,
    key: []u8,
    label: []u8,
    path: []u8,
    count: usize,
    content: std.ArrayList(u8),

    fn deinit(self: *SourceExportBucket, allocator: std.mem.Allocator) void {
        allocator.free(self.source);
        allocator.free(self.key);
        allocator.free(self.label);
        allocator.free(self.path);
        self.content.deinit(allocator);
    }
};

const WebtestGroupBucket = struct {
    tag: []u8,
    path: []u8,
    content: std.ArrayList(u8),

    fn deinit(self: *WebtestGroupBucket, allocator: std.mem.Allocator) void {
        allocator.free(self.tag);
        allocator.free(self.path);
        self.content.deinit(allocator);
    }
};

pub const ShuntMaterial = struct {
    outbound: ?std.json.Value = null,
    helper: ?std.json.Value = null,
};

const WebtestRuntimeConfig = struct {
    // When producing a B12 candidate the existing native leaf renderers
    // return JSON in memory. Never write/execute their legacy helper scripts.
    linux_ver: []u8,
    resolv_mode: []u8,
    resolver: []u8,
    capture: ?*ShuntMaterial = null,
    profile: RuntimeArtifactProfile = .webtest,

    fn emit(self: WebtestRuntimeConfig, a: std.mem.Allocator, path: []const u8, bytes: []const u8) !void {
        const sink = self.capture orelse return writeFileAtomic(path, bytes);
        const value = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .allocate = .alloc_always });
        if (value != .object) return error.InvalidMaterial;
        if (std.mem.endsWith(u8, path, "_outbounds.json")) sink.outbound = value else sink.helper = value;
    }

    fn deinit(self: *WebtestRuntimeConfig, allocator: std.mem.Allocator) void {
        allocator.free(self.linux_ver);
        allocator.free(self.resolv_mode);
        allocator.free(self.resolver);
    }
};

const RuntimeArtifactSummary = struct {
    native_count: usize = 0,
    shell_count: usize = 0,
    missing_count: usize = 0,
    other_count: usize = 0,
    shell_reasons: std.ArrayList(StatItem),

    fn init() RuntimeArtifactSummary {
        return .{
            .shell_reasons = std.ArrayList(StatItem){},
        };
    }

    fn deinit(self: *RuntimeArtifactSummary, allocator: std.mem.Allocator) void {
        freeStatItems(allocator, &self.shell_reasons);
    }
};

const PlanItem = struct {
    id: []u8,
    name: []u8,
    protocol: []u8,
    identity: []u8,
    changes: std.ArrayList(PlanFieldChange),

    fn deinit(self: *PlanItem, allocator: std.mem.Allocator) void {
        allocator.free(self.id);
        allocator.free(self.name);
        allocator.free(self.protocol);
        allocator.free(self.identity);
        for (self.changes.items) |*change| change.deinit(allocator);
        self.changes.deinit(allocator);
    }
};

const tracked_plan_fields = [_][]const u8{
    "name",
    "group",
    "server",
    "port",
    "type",
    "xray_prot",
    "method",
    "ss_obfs",
    "xray_network",
    "xray_network_security",
    "xray_network_security_sni",
    "xray_publickey",
    "xray_shortid",
    "trojan_uuid",
    "trojan_sni",
    "naive_server",
    "naive_port",
    "hy2_server",
    "hy2_port",
    "hy2_hop_interval",
    "hy2_sni",
    "hy2_obfs",
    "hy2_up",
    "hy2_dl",
    "hy2_fm",
    "anytls_server",
    "anytls_port",
    "anytls_sni",
    "anytls_no_reuse",
    "anytls_dial_timeout",
    "anytls_idle_check",
    "anytls_idle_timeout",
    "anytls_min_idle",
    "chain_relay_id",
    "chain_relay_identity",
    "chain_landing_id",
    "chain_landing_identity",
};

const PlanFieldChange = struct {
    field: []u8,
    old_value: []u8,
    new_value: []u8,

    fn deinit(self: *PlanFieldChange, allocator: std.mem.Allocator) void {
        allocator.free(self.field);
        allocator.free(self.old_value);
        allocator.free(self.new_value);
    }
};

const ReconcileMapItem = struct {
    match_reason: []u8,
    old_id: []u8,
    old_identity: []u8,
    old_name: []u8,
    new_id: []u8,
    new_identity: []u8,
    new_name: []u8,

    fn deinit(self: *ReconcileMapItem, allocator: std.mem.Allocator) void {
        allocator.free(self.match_reason);
        allocator.free(self.old_id);
        allocator.free(self.old_identity);
        allocator.free(self.old_name);
        allocator.free(self.new_id);
        allocator.free(self.new_identity);
        allocator.free(self.new_name);
    }
};

const PlanSummary = struct {
    added: std.ArrayList(PlanItem),
    updated: std.ArrayList(PlanItem),
    removed: std.ArrayList(PlanItem),
    moved: std.ArrayList(PlanItem),
    mappings: std.ArrayList(ReconcileMapItem),
    unmapped: std.ArrayList(ReconcileMapItem),
    current_before_id: []u8,
    current_before_identity: []u8,
    current_after_id: []u8,
    current_after_identity: []u8,
    failover_before_id: []u8,
    failover_before_identity: []u8,
    failover_after_id: []u8,
    failover_after_identity: []u8,
    final_order: []u8,
    final_count: usize,
    order_changed: bool,

    fn deinit(self: *PlanSummary, allocator: std.mem.Allocator) void {
        for (self.added.items) |*item| item.deinit(allocator);
        self.added.deinit(allocator);
        for (self.updated.items) |*item| item.deinit(allocator);
        self.updated.deinit(allocator);
        for (self.removed.items) |*item| item.deinit(allocator);
        self.removed.deinit(allocator);
        for (self.moved.items) |*item| item.deinit(allocator);
        self.moved.deinit(allocator);
        for (self.mappings.items) |*item| item.deinit(allocator);
        self.mappings.deinit(allocator);
        for (self.unmapped.items) |*item| item.deinit(allocator);
        self.unmapped.deinit(allocator);
        allocator.free(self.current_before_id);
        allocator.free(self.current_before_identity);
        allocator.free(self.current_after_id);
        allocator.free(self.current_after_identity);
        allocator.free(self.failover_before_id);
        allocator.free(self.failover_before_identity);
        allocator.free(self.failover_after_id);
        allocator.free(self.failover_after_identity);
        allocator.free(self.final_order);
    }
};

const ImportHints = struct {
    preferred_id: ?[]u8 = null,
    identity: ?[]u8 = null,
    identity_primary: ?[]u8 = null,
    identity_secondary: ?[]u8 = null,
    profile_id: []u8 = "",
    name: []u8 = "",
    source_scope: ?[]u8 = null,

    fn deinit(self: *ImportHints, allocator: std.mem.Allocator) void {
        if (self.preferred_id) |value| allocator.free(value);
        if (self.identity) |value| allocator.free(value);
        if (self.identity_primary) |value| allocator.free(value);
        if (self.identity_secondary) |value| allocator.free(value);
        if (self.profile_id.len > 0) allocator.free(self.profile_id);
        if (self.name.len > 0) allocator.free(self.name);
        if (self.source_scope) |value| allocator.free(value);
    }
};

const ImportResult = enum {
    added,
    updated,
    skipped,
};

const DuplicateKind = enum {
    identity,
    config,
};

const DuplicateItem = struct {
    kind: DuplicateKind,
    keep_id: []u8,
    keep_name: []u8,
    remove_id: []u8,
    remove_name: []u8,
    signature: []u8,

    fn deinit(self: *DuplicateItem, allocator: std.mem.Allocator) void {
        allocator.free(self.keep_id);
        allocator.free(self.keep_name);
        allocator.free(self.remove_id);
        allocator.free(self.remove_name);
        allocator.free(self.signature);
    }
};

const DuplicateSummary = struct {
    items: std.ArrayList(DuplicateItem),

    fn deinit(self: *DuplicateSummary, allocator: std.mem.Allocator) void {
        for (self.items.items) |*item| item.deinit(allocator);
        self.items.deinit(allocator);
    }
};

const LegacyNodeDraft = struct {
    id: []const u8,
    numeric_id: usize,
    fields: std.json.ObjectMap,
    has_name: bool = false,
};

const LegacyMigrationStats = struct {
    subscribe_nodes: usize = 0,
    legacy_keys_removed: usize = 0,
};

const SourceMetaRow = struct {
    tag: []const u8,
    profile_id: []const u8,
    airport_identity: []const u8,
    source_scope: []const u8,
    url_hash: []const u8,
    group_label: []const u8,
};

pub fn main() void {
    run() catch |err| {
        const stderr = std.fs.File.stderr().deprecatedWriter();
        switch (err) {
            error.HelpRequested => {
                printUsage(std.fs.File.stdout().deprecatedWriter()) catch {};
                std.process.exit(0);
            },
            error.ProfileRejected => std.process.exit(1),
            error.InvalidArguments => {
                printUsage(stderr) catch {};
            },
            error.UnsupportedSchema => {
                stderr.print("error: node-tool currently only supports schema2 storage\n", .{}) catch {};
            },
            error.NodeIdConflict => {
                stderr.print("error: explicit _id conflicts with an existing node; use --reuse-ids if you intend to update it\n", .{}) catch {};
            },
            else => {
                stderr.print("error: {s}\n", .{@errorName(err)}) catch {};
            },
        }
        std.process.exit(1);
    };
}

fn run() !void {
    const allocator = std.heap.c_allocator;
    const args = try std.process.argsAlloc(allocator);
    defer std.process.argsFree(allocator, args);

    const options = try parseArgs(args);
    switch (options.command) {
        .current_env => {
            if (resolveCurrentEnvDirectId(options.query)) |node_id| {
                var node = try loadSchema2NodeById(allocator, options.query.socket_path, node_id);
                defer node.deinit(allocator);
                try runCurrentEnvSingle(allocator, node.id, node.raw_json, options.query);
            } else {
                var nodes = try loadSchema2Nodes(allocator, options.query.socket_path);
                defer freeNodeSlice(allocator, nodes);
                try filterNodeSliceInPlace(allocator, &nodes, options.query);
                if (options.query.ids_file) |ids_file| {
                    try filterNodeSliceByIdsFileInPlace(allocator, &nodes, ids_file);
                }
                try runCurrentEnv(allocator, nodes, options.query);
            }
        },
        .version => {
            try std.fs.File.stdout().writeAll(app_version);
            try std.fs.File.stdout().writeAll("\n");
        },
        .migrate_legacy => {
            runMigrateLegacy(allocator, options.query) catch |err| {
                const stderr = std.fs.File.stderr().deprecatedWriter();
                stderr.print("error: migrate-legacy failed: {s}\n", .{@errorName(err)}) catch {};
                return err;
            };
        },
        .normalize_secrets => {
            try runNormalizeSecrets(allocator, options.query);
        },
        .node_stamp => {
            try runNodeStamp(allocator, options.query);
        },
        .airport_dns_runtime => {
            try runAirportDnsRuntime(allocator, options.query);
        },
        .shunt_profile_validate, .shunt_profile_resolve, .shunt_legacy_acl, .shunt_profile_migrate, .shunt_plan, .shunt_xray, .shunt_cold, .shunt_runtime, .shunt_bundle, .shunt_tcp, .shunt_udp, .shunt_dual, .shunt_ondemand, .shunt_journal, .shunt_request, .shunt_digest, .shunt_preview, .shunt_confirm, .shunt_trace => try runShuntProfile(allocator, options.query, options.command),
        .build_shunt_config => {
            try runBuildShuntConfig(allocator, options.query);
        },
        .prune_export_sources => {
            try runPruneExportSources(allocator, options.query);
        },
        .sync_refs => {
            var state = try loadSchema2State(allocator, options.query.socket_path);
            defer state.deinit(allocator);
            try runSyncRefs(allocator, &state, options.query);
        },
        .dedup_offline => {
            var state = try loadSchema2State(allocator, options.query.socket_path);
            defer state.deinit(allocator);
            try runDedupOffline(allocator, &state, options.query);
        },
        .bind_ids => {
            try runBindIds(allocator, options.query);
        },
        .validate_jsonl => {
            try runValidateJsonl(allocator, options.query);
        },
        .list, .stat, .find, .airport_domains, .export_sources, .webtest_groups, .node2json => {
            var nodes = try loadSchema2Nodes(allocator, options.query.socket_path);
            defer freeNodeSlice(allocator, nodes);
            try filterNodeSliceInPlace(allocator, &nodes, options.query);
            if (options.query.ids_file) |ids_file| {
                try filterNodeSliceByIdsFileInPlace(allocator, &nodes, ids_file);
            }

            switch (options.command) {
                .list => try runList(allocator, nodes, options.query),
                .stat => try runStat(allocator, nodes, options.query),
                .find => try runFind(allocator, nodes, options.query),
                .airport_domains => try runAirportDomains(allocator, nodes, options.query),
                .export_sources => try runExportSources(allocator, nodes, options.query),
                .webtest_groups => try runWebtestGroups(allocator, nodes, options.query),
                .node2json => try runNode2Json(allocator, nodes, options.query),
                else => unreachable,
            }
        },
        .runtime_artifact => {
            const all_nodes = try loadSchema2Nodes(allocator, options.query.socket_path);
            defer freeNodeSlice(allocator, all_nodes);
            var selected = try loadSchema2Nodes(allocator, options.query.socket_path);
            defer freeNodeSlice(allocator, selected);
            try filterNodeSliceInPlace(allocator, &selected, options.query);
            if (options.query.ids_file) |ids_file| {
                try filterNodeSliceByIdsFileInPlace(allocator, &selected, ids_file);
            }
            try runRuntimeArtifact(allocator, all_nodes, selected, options.query);
        },
        .build_config => {
            try runBuildConfig(allocator, options.query);
        },
        .validate_chain => {
            const all_nodes = try loadSchema2Nodes(allocator, options.query.socket_path);
            defer freeNodeSlice(allocator, all_nodes);
            try runValidateChain(allocator, all_nodes, options.query);
        },
        .find_duplicates => {
            var state = try loadSchema2State(allocator, options.query.socket_path);
            defer state.deinit(allocator);
            try runFindDuplicates(allocator, &state, options.query);
        },
        .sync_source, .json2node, .add_node, .delete_node, .delete_nodes, .compact_ids => {
            var state = try loadSchema2State(allocator, options.query.socket_path);
            defer state.deinit(allocator);
            switch (options.command) {
                .sync_source => try runSyncSource(allocator, &state, options.query),
                .json2node => try runJson2Node(allocator, &state, options.query),
                .add_node => try runAddNode(allocator, &state, options.query),
                .delete_node => try runDeleteNode(allocator, &state, options.query),
                .delete_nodes => try runDeleteNodes(allocator, &state, options.query),
                .compact_ids => try runCompactIds(allocator, &state, options.query),
                else => unreachable,
            }
        },
        .dedupe => {
            var state = try loadSchema2State(allocator, options.query.socket_path);
            defer state.deinit(allocator);
            try runDedupe(allocator, &state, options.query);
        },
        .reorder, .plan => {
            var state = try loadSchema2State(allocator, options.query.socket_path);
            defer state.deinit(allocator);
            switch (options.command) {
                .reorder => try runReorder(allocator, &state, options.query),
                .plan => try runPlan(allocator, &state, options.query),
                else => unreachable,
            }
        },
        .warm_cache => {
            var state = try loadSchema2State(allocator, options.query.socket_path);
            defer state.deinit(allocator);
            try runWarmCache(allocator, &state, options.query);
        },
    }
}

fn parseArgs(args: []const []const u8) !Options {
    if (args.len < 2) return error.InvalidArguments;

    const command = blk: {
        if (std.mem.eql(u8, args[1], "-h") or std.mem.eql(u8, args[1], "--help")) return error.HelpRequested;
        if (std.mem.eql(u8, args[1], "list")) break :blk Command.list;
        if (std.mem.eql(u8, args[1], "stat")) break :blk Command.stat;
        if (std.mem.eql(u8, args[1], "find")) break :blk Command.find;
        if (std.mem.eql(u8, args[1], "current-env")) break :blk Command.current_env;
        if (std.mem.eql(u8, args[1], "airport-domains")) break :blk Command.airport_domains;
        if (std.mem.eql(u8, args[1], "find-duplicates")) break :blk Command.find_duplicates;
        if (std.mem.eql(u8, args[1], "export-sources")) break :blk Command.export_sources;
        if (std.mem.eql(u8, args[1], "prune-export-sources")) break :blk Command.prune_export_sources;
        if (std.mem.eql(u8, args[1], "sync-refs")) break :blk Command.sync_refs;
        if (std.mem.eql(u8, args[1], "dedup-offline")) break :blk Command.dedup_offline;
        if (std.mem.eql(u8, args[1], "bind-ids")) break :blk Command.bind_ids;
        if (std.mem.eql(u8, args[1], "validate-jsonl")) break :blk Command.validate_jsonl;
        if (std.mem.eql(u8, args[1], "webtest-groups")) break :blk Command.webtest_groups;
        if (std.mem.eql(u8, args[1], "node2json")) break :blk Command.node2json;
        if (std.mem.eql(u8, args[1], "sync-source")) break :blk Command.sync_source;
        if (std.mem.eql(u8, args[1], "json2node")) break :blk Command.json2node;
        if (std.mem.eql(u8, args[1], "add-node")) break :blk Command.add_node;
        if (std.mem.eql(u8, args[1], "delete-node")) break :blk Command.delete_node;
        if (std.mem.eql(u8, args[1], "delete-nodes")) break :blk Command.delete_nodes;
        if (std.mem.eql(u8, args[1], "dedupe")) break :blk Command.dedupe;
        if (std.mem.eql(u8, args[1], "compact-ids")) break :blk Command.compact_ids;
        if (std.mem.eql(u8, args[1], "warm-cache")) break :blk Command.warm_cache;
        if (std.mem.eql(u8, args[1], "runtime-artifact")) break :blk Command.runtime_artifact;
        if (std.mem.eql(u8, args[1], "build-config")) break :blk Command.build_config;
        if (std.mem.eql(u8, args[1], "validate-chain")) break :blk Command.validate_chain;
        if (std.mem.eql(u8, args[1], "reorder")) break :blk Command.reorder;
        if (std.mem.eql(u8, args[1], "plan")) break :blk Command.plan;
        if (std.mem.eql(u8, args[1], "migrate-legacy")) break :blk Command.migrate_legacy;
        if (std.mem.eql(u8, args[1], "normalize-secrets")) break :blk Command.normalize_secrets;
        if (std.mem.eql(u8, args[1], "node-stamp")) break :blk Command.node_stamp;
        if (std.mem.eql(u8, args[1], "airport-dns-runtime")) break :blk Command.airport_dns_runtime;
        if (std.mem.eql(u8, args[1], "shunt-profile-validate")) break :blk Command.shunt_profile_validate;
        if (std.mem.eql(u8, args[1], "shunt-profile-resolve")) break :blk Command.shunt_profile_resolve;
        if (std.mem.eql(u8, args[1], "shunt-legacy-acl")) break :blk Command.shunt_legacy_acl;
        if (std.mem.eql(u8, args[1], "shunt-tcp4")) break :blk Command.shunt_tcp;
        if (std.mem.eql(u8, args[1], "shunt-udp4")) break :blk Command.shunt_udp;
        if (std.mem.eql(u8, args[1], "shunt-dual")) break :blk Command.shunt_dual;
        if (std.mem.eql(u8, args[1], "shunt-request")) break :blk Command.shunt_request;
        if (std.mem.eql(u8, args[1], "shunt-digest")) break :blk Command.shunt_digest;
        if (std.mem.eql(u8, args[1], "shunt-journal")) break :blk Command.shunt_journal;
        if (std.mem.eql(u8, args[1], "shunt-ondemand")) break :blk Command.shunt_ondemand;
        if (std.mem.eql(u8, args[1], "shunt-bundle")) break :blk Command.shunt_bundle;
        if (std.mem.eql(u8, args[1], "shunt-runtime")) break :blk Command.shunt_runtime;
        if (std.mem.eql(u8, args[1], "shunt-xray")) break :blk Command.shunt_xray;
        if (std.mem.eql(u8, args[1], "shunt-cold")) break :blk Command.shunt_cold;
        if (std.mem.eql(u8, args[1], "shunt-plan")) break :blk Command.shunt_plan;
        if (std.mem.eql(u8, args[1], "shunt-preview")) break :blk Command.shunt_preview;
        if (std.mem.eql(u8, args[1], "shunt-confirm")) break :blk Command.shunt_confirm;
        if (std.mem.eql(u8, args[1], "shunt-trace")) break :blk Command.shunt_trace;
        if (std.mem.eql(u8, args[1], "shunt-profile-migrate")) break :blk Command.shunt_profile_migrate;
        if (std.mem.eql(u8, args[1], "build-shunt-config")) break :blk Command.build_shunt_config;
        if (std.mem.eql(u8, args[1], "version")) break :blk Command.version;
        return error.InvalidArguments;
    };

    var query = QueryOptions{};
    // These offline commands have no socket or live output path. Only the
    // migrator and candidate compiler accept a private export directory.
    const exporting = command == .shunt_profile_migrate or command == .shunt_xray or command == .shunt_cold or command == .shunt_runtime or command == .shunt_bundle or command == .shunt_tcp or command == .shunt_udp or command == .shunt_dual or command == .shunt_ondemand or command == .shunt_journal;
    if (command == .shunt_profile_validate or command == .shunt_profile_resolve or
        command == .shunt_legacy_acl or exporting or command == .shunt_plan or
        command == .shunt_preview or command == .shunt_confirm or command == .shunt_trace or command == .shunt_request or command == .shunt_digest)
    {
        if (args.len == 3 and (std.mem.eql(u8, args[2], "--help") or std.mem.eql(u8, args[2], "-h"))) {
            try printCommandUsage(command, std.fs.File.stdout().deprecatedWriter());
            std.process.exit(0);
        }
        var pos: usize = 2;
        while (pos < args.len) : (pos += 1) {
            const option = args[pos];
            if ((command == .shunt_ondemand or command == .shunt_bundle) and std.mem.eql(u8, option, "--dat-dir")) {
                pos += 1;
                if (pos == args.len or query.dat_dir != null or !std.fs.path.isAbsolute(args[pos])) return error.InvalidArguments;
                query.dat_dir = args[pos];
                continue;
            }
            if ((command == .shunt_runtime or command == .shunt_bundle or command == .shunt_ondemand) and std.mem.eql(u8, option, "--bin-dir")) {
                pos += 1;
                if (pos == args.len or query.bin_dir != null or !std.fs.path.isAbsolute(args[pos])) return error.InvalidArguments;
                query.bin_dir = args[pos];
                continue;
            }
            if (exporting and std.mem.eql(u8, option, "--output-dir")) {
                pos += 1;
                if (pos == args.len or query.output_dir != null or args[pos].len == 0 or
                    std.mem.startsWith(u8, args[pos], "--")) return error.InvalidArguments;
                query.output_dir = args[pos];
                continue;
            }
            if (query.stdin_input or query.input != null) return error.InvalidArguments;
            if (std.mem.eql(u8, option, "--stdin") or std.mem.eql(u8, option, "-")) {
                query.stdin_input = true;
            } else if (std.mem.eql(u8, option, "--file") or std.mem.eql(u8, option, "--input")) {
                pos += 1;
                if (pos == args.len or args[pos].len == 0 or std.mem.startsWith(u8, args[pos], "--"))
                    return error.InvalidArguments;
                if (std.mem.eql(u8, args[pos], "-")) query.stdin_input = true else query.input = args[pos];
            } else return error.InvalidArguments;
        }
        if (exporting and query.output_dir == null) return error.InvalidArguments;
        if (query.input == null) query.stdin_input = true;
        return .{ .command = command, .query = query };
    }
    var i: usize = 2;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "-h") or std.mem.eql(u8, arg, "--help")) {
            try printCommandUsage(command, std.fs.File.stdout().deprecatedWriter());
            std.process.exit(0);
        } else if (std.mem.eql(u8, arg, "--ids")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.ids_csv = args[i];
        } else if (std.mem.eql(u8, arg, "--source")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.source = args[i];
        } else if (std.mem.eql(u8, arg, "--source-tag")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.source_tag = args[i];
        } else if (std.mem.eql(u8, arg, "--profile-id")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.profile_id = args[i];
        } else if (std.mem.eql(u8, arg, "--effective")) {
            query.effective = true;
        } else if (std.mem.eql(u8, arg, "--airport-identity")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.airport_identity = args[i];
        } else if (std.mem.eql(u8, arg, "--group")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.group = args[i];
        } else if (std.mem.eql(u8, arg, "--protocol")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.protocol = args[i];
        } else if (std.mem.eql(u8, arg, "--name")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.name = args[i];
        } else if (std.mem.eql(u8, arg, "--identity")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.identity = args[i];
        } else if (std.mem.eql(u8, arg, "--format")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.format = args[i];
        } else if (std.mem.eql(u8, arg, "--sort")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.sort = args[i];
        } else if (std.mem.eql(u8, arg, "--input")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.input = args[i];
        } else if (std.mem.eql(u8, arg, "--ids-file")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.ids_file = args[i];
        } else if (std.mem.eql(u8, arg, "--output-dir")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.output_dir = args[i];
        } else if (std.mem.eql(u8, arg, "--profile")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.profile = args[i];
        } else if (std.mem.eql(u8, arg, "--meta")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.meta_path = args[i];
        } else if (std.mem.eql(u8, arg, "--accounts")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.accounts_path = args[i];
        } else if (std.mem.eql(u8, arg, "--plan")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.plan_input = args[i];
        } else if (std.mem.eql(u8, arg, "--old-current-id")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.old_current_id = args[i];
        } else if (std.mem.eql(u8, arg, "--old-current-name")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.old_current_name = args[i];
        } else if (std.mem.eql(u8, arg, "--old-failover-id")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.old_failover_id = args[i];
        } else if (std.mem.eql(u8, arg, "--old-failover-name")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.old_failover_name = args[i];
        } else if (std.mem.eql(u8, arg, "--output")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.output_path = args[i];
        } else if (std.mem.eql(u8, arg, "--from")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.from_path = args[i];
        } else if (std.mem.eql(u8, arg, "--renamed-output")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.renamed_output = args[i];
        } else if (std.mem.eql(u8, arg, "--refs-output")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.refs_output = args[i];
        } else if (std.mem.eql(u8, arg, "--sync-refs")) {
            query.sync_refs = true;
        } else if (std.mem.eql(u8, arg, "--check-fast-append")) {
            query.check_fast_append = true;
        } else if (std.mem.eql(u8, arg, "--from-profiles")) {
            query.from_profiles = true;
        } else if (std.mem.eql(u8, arg, "--all-jsonl")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.all_jsonl_path = args[i];
        } else if (std.mem.eql(u8, arg, "--active-source-tags")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.active_source_tags_path = args[i];
        } else if (std.mem.eql(u8, arg, "--normalized-output")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.normalized_output = args[i];
        } else if (std.mem.eql(u8, arg, "--plan-output")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.plan_output = args[i];
        } else if (std.mem.eql(u8, arg, "--plan-format")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.plan_format = args[i];
        } else if (std.mem.eql(u8, arg, "--fields")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.fields = args[i];
        } else if (std.mem.eql(u8, arg, "--stdin")) {
            query.stdin_input = true;
        } else if (std.mem.eql(u8, arg, "--position")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.position = args[i];
        } else if (std.mem.eql(u8, arg, "--mode")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.mode = args[i];
        } else if (std.mem.eql(u8, arg, "--canonical")) {
            query.canonical = true;
        } else if (std.mem.eql(u8, arg, "--schema2")) {
            query.schema2 = true;
        } else if (std.mem.eql(u8, arg, "--reuse-ids")) {
            query.reuse_ids = true;
        } else if (std.mem.eql(u8, arg, "--dry-run")) {
            query.dry_run = true;
        } else if (std.mem.eql(u8, arg, "--all")) {
            query.all = true;
        } else if (std.mem.eql(u8, arg, "--all-subscribe")) {
            query.all_subscribe = true;
        } else if (std.mem.eql(u8, arg, "--env")) {
            query.warm_env = true;
        } else if (std.mem.eql(u8, arg, "--json")) {
            query.warm_json = true;
        } else if (std.mem.eql(u8, arg, "--direct-domains")) {
            query.warm_direct_domains = true;
        } else if (std.mem.eql(u8, arg, "--webtest")) {
            query.warm_webtest = true;
        } else if (std.mem.eql(u8, arg, "--match")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.duplicate_match = args[i];
        } else if (std.mem.eql(u8, arg, "--relay-id")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.relay_id = args[i];
        } else if (std.mem.eql(u8, arg, "--landing-id")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.landing_id = args[i];
        } else if (std.mem.eql(u8, arg, "--resolve-dns")) {
            query.resolve_dns = true;
        } else if (std.mem.eql(u8, arg, "--id")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.node_id = args[i];
        } else if (std.mem.eql(u8, arg, "--node-json-file")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.node_json_file = args[i];
        } else if (std.mem.eql(u8, arg, "--obfs-port")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.obfs_port = args[i];
        } else if (std.mem.eql(u8, arg, "--chain-dir")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.chain_dir = args[i];
        } else if (std.mem.eql(u8, arg, "--force")) {
            query.force = true;
        } else if (std.mem.eql(u8, arg, "--anytls-only")) {
            query.anytls_only = true;
        } else if (std.mem.eql(u8, arg, "--conf-dir")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.conf_dir = args[i];
        } else if (std.mem.eql(u8, arg, "--airport-domains")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.airport_domains_path = args[i];
        } else if (std.mem.eql(u8, arg, "--current-airport")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.current_airport = args[i];
        } else if (std.mem.eql(u8, arg, "--default-target")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.default_target = args[i];
        } else if (std.mem.eql(u8, arg, "--runtime-dir")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.runtime_dir = args[i];
        } else if (std.mem.eql(u8, arg, "--backend")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.backend = args[i];
        } else if (std.mem.eql(u8, arg, "--presets-file")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.presets_file = args[i];
        } else if (std.mem.eql(u8, arg, "--anytls-conf")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.anytls_conf = args[i];
        } else if (std.mem.eql(u8, arg, "--tuic-limit")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.tuic_limit = args[i];
        } else if (std.mem.eql(u8, arg, "--ssr-limit")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.ssr_limit = args[i];
        } else if (std.mem.eql(u8, arg, "--arch-label")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.arch_label = args[i];
        } else if (std.mem.eql(u8, arg, "--socket")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            query.socket_path = args[i];
        } else {
            return error.InvalidArguments;
        }
    }

    return .{
        .command = command,
        .query = query,
    };
}

fn runList(allocator: std.mem.Allocator, nodes: []NodeRecord, query: QueryOptions) !void {
    const format = try resolveListFormat(query.format);
    switch (format) {
        .table => try writeListTable(std.fs.File.stdout().deprecatedWriter(), nodes),
        .json => try writeListJson(allocator, std.fs.File.stdout().deprecatedWriter(), nodes, false),
        .jsonl => try writeListJson(allocator, std.fs.File.stdout().deprecatedWriter(), nodes, true),
        else => unreachable,
    }
}

fn runFind(allocator: std.mem.Allocator, nodes: []NodeRecord, query: QueryOptions) !void {
    const format = try resolveListFormat(query.format);
    switch (format) {
        .table => try writeListTable(std.fs.File.stdout().deprecatedWriter(), nodes),
        .json => try writeListJson(allocator, std.fs.File.stdout().deprecatedWriter(), nodes, false),
        .jsonl => try writeListJson(allocator, std.fs.File.stdout().deprecatedWriter(), nodes, true),
        else => unreachable,
    }
}

fn runCurrentEnv(allocator: std.mem.Allocator, nodes: []NodeRecord, query: QueryOptions) !void {
    if (nodes.len == 0) return error.InvalidArguments;
    const node = nodes[0];
    try runCurrentEnvSingle(allocator, node.id, node.raw_json, query);
}

fn runCurrentEnvSingle(allocator: std.mem.Allocator, node_id: []const u8, raw_json: []const u8, query: QueryOptions) !void {
    const stdout = std.fs.File.stdout().deprecatedWriter();
    const rendered = try renderFancyssNodeEnvAlloc(allocator, node_id, raw_json, query.fields);
    defer allocator.free(rendered);
    try stdout.writeAll(rendered);
}

fn resolveCurrentEnvDirectId(query: QueryOptions) ?[]const u8 {
    if (query.source != null or
        query.source_tag != null or
        query.profile_id != null or
        query.effective or
        query.airport_identity != null or
        query.group != null or
        query.protocol != null or
        query.name != null or
        query.identity != null or
        query.ids_file != null or
        query.all or
        query.all_subscribe)
    {
        return null;
    }
    const ids_csv = query.ids_csv orelse return null;
    var it = std.mem.splitScalar(u8, ids_csv, ',');
    const first = std.mem.trim(u8, it.next() orelse return null, " \t\r\n");
    if (first.len == 0) return null;
    if (it.next()) |rest| {
        if (std.mem.trim(u8, rest, " \t\r\n").len > 0) return null;
        while (it.next()) |more| {
            if (std.mem.trim(u8, more, " \t\r\n").len > 0) return null;
        }
    }
    return first;
}

fn runAirportDomains(allocator: std.mem.Allocator, nodes: []NodeRecord, query: QueryOptions) !void {
    const format = try resolveAirportDomainsFormat(query.format);
    var items = std.ArrayList([]u8){};
    defer {
        for (items.items) |item| allocator.free(item);
        items.deinit(allocator);
    }

    var domain_arena = std.heap.ArenaAllocator.init(allocator);
    defer domain_arena.deinit();
    const arena = domain_arena.allocator();

    for (nodes) |node| {
        var node_domains = std.ArrayList([]const u8){};
        defer node_domains.deinit(arena);
        try collectNodeDirectDomains(arena, node, &node_domains);
        if (node_domains.items.len == 0) continue;
        const airport = try effectiveAirportIdentityAlloc(allocator, node);
        defer allocator.free(airport);
        for (node_domains.items) |domain| {
            const line = try std.fmt.allocPrint(allocator, "{s}\t{s}", .{ airport, domain });
            if (containsSlice(items.items, line)) {
                allocator.free(line);
                continue;
            }
            try items.append(allocator, line);
        }
    }

    std.mem.sort([]u8, items.items, {}, lessThanString);
    const stdout = std.fs.File.stdout().deprecatedWriter();
    switch (format) {
        .text => {
            for (items.items) |item| {
                try stdout.writeAll(item);
                try stdout.writeAll("\n");
            }
        },
        .json => {
            try stdout.writeAll("[");
            for (items.items, 0..) |item, idx| {
                const tab_pos = std.mem.indexOfScalar(u8, item, '\t') orelse continue;
                if (idx > 0) try stdout.writeAll(",");
                try stdout.writeAll("{\"airport_identity\":");
                try writeJsonString(stdout, item[0..tab_pos]);
                try stdout.writeAll(",\"domain\":");
                try writeJsonString(stdout, item[tab_pos + 1 ..]);
                try stdout.writeAll("}");
            }
            try stdout.writeAll("]\n");
        },
        else => unreachable,
    }
}

fn effectiveAirportIdentityAlloc(allocator: std.mem.Allocator, node: NodeRecord) ![]const u8 {
    if (std.mem.eql(u8, node.source, "subscribe")) {
        if (splitGroupSuffix(node.group)) |parts| {
            return try slugifyAlloc(allocator, parts.base, "sub");
        }
        if (node.group.len > 0) {
            return try slugifyAlloc(allocator, node.group, "sub");
        }
    }
    if (node.airport_identity.len > 0) {
        return try allocator.dupe(u8, node.airport_identity);
    }
    return try allocator.dupe(u8, "local");
}

fn runFindDuplicates(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    var dupes = try findDuplicates(allocator, state.nodes, query.duplicate_match);
    defer dupes.deinit(allocator);

    const format = query.format orelse "text";
    if (std.ascii.eqlIgnoreCase(format, "json")) {
        try writeDuplicateJson(allocator, std.fs.File.stdout().deprecatedWriter(), &dupes);
    } else if (std.ascii.eqlIgnoreCase(format, "shell")) {
        try writeDuplicateShell(std.fs.File.stdout().deprecatedWriter(), &dupes);
    } else {
        try writeDuplicateText(std.fs.File.stdout().deprecatedWriter(), &dupes);
    }
}

fn runDedupe(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    const old_nodes = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, old_nodes);

    var dupes = try findDuplicates(allocator, state.nodes, query.duplicate_match);
    defer dupes.deinit(allocator);

    var removed: usize = 0;
    for (dupes.items.items) |dupe| {
        const count = try deleteByExactId(allocator, state, dupe.remove_id);
        removed += count;
    }

    if (!query.dry_run) {
        try writeSchema2State(allocator, query.socket_path, old_nodes, state);
    }
    try printMutationSummary("dedupe", 0, 0, removed, 0, state.nodes.len, query.dry_run);
}

fn runNode2Json(allocator: std.mem.Allocator, nodes: []NodeRecord, query: QueryOptions) !void {
    const format = try resolveNode2JsonFormat(query.format);
    if (query.canonical) {
        switch (format) {
            .json => try writeCanonicalJson(allocator, std.fs.File.stdout().deprecatedWriter(), nodes, false),
            .jsonl => try writeCanonicalJson(allocator, std.fs.File.stdout().deprecatedWriter(), nodes, true),
            else => unreachable,
        }
        return;
    }

    switch (format) {
        .json => {
            const stdout = std.fs.File.stdout().deprecatedWriter();
            try stdout.writeAll("[\n");
            for (nodes, 0..) |node, idx| {
                if (idx > 0) try stdout.writeAll(",\n");
                try stdout.writeAll(node.raw_json);
            }
            try stdout.writeAll("\n]\n");
        },
        .jsonl => {
            const stdout = std.fs.File.stdout().deprecatedWriter();
            for (nodes) |node| {
                try stdout.writeAll(node.raw_json);
                try stdout.writeAll("\n");
            }
        },
        else => unreachable,
    }
}

fn runStat(allocator: std.mem.Allocator, nodes: []NodeRecord, query: QueryOptions) !void {
    const format = try resolveStatFormat(query.format);
    var protocols = std.ArrayList(StatItem){};
    defer freeStatItems(allocator, &protocols);
    var airports = std.ArrayList(StatItem){};
    defer freeStatItems(allocator, &airports);
    var sources = std.ArrayList(StatItem){};
    defer freeStatItems(allocator, &sources);

    var user_count: usize = 0;
    var subscribe_count: usize = 0;

    for (nodes) |node| {
        if (std.mem.eql(u8, node.source, "subscribe")) {
            subscribe_count += 1;
        } else {
            user_count += 1;
        }
        try bumpStatItem(allocator, &protocols, node.protocol);
        try bumpStatItem(allocator, &airports, if (node.airport_identity.len > 0) node.airport_identity else "local");
        try bumpStatItem(allocator, &sources, if (node.source.len > 0) node.source else "user");
    }

    switch (format) {
        .text => {
            const stdout = std.fs.File.stdout().deprecatedWriter();
            try stdout.print("total: {d}\n", .{nodes.len});
            try stdout.print("user: {d}\n", .{user_count});
            try stdout.print("subscribe: {d}\n", .{subscribe_count});
            try stdout.writeAll("protocols:\n");
            for (protocols.items) |item| try stdout.print("  {s}: {d}\n", .{ item.key, item.count });
            try stdout.writeAll("airports:\n");
            for (airports.items) |item| try stdout.print("  {s}: {d}\n", .{ item.key, item.count });
            try stdout.writeAll("sources:\n");
            for (sources.items) |item| try stdout.print("  {s}: {d}\n", .{ item.key, item.count });
        },
        .json => {
            const stdout = std.fs.File.stdout().deprecatedWriter();
            try stdout.writeAll("{");
            try stdout.print("\"total\":{d},\"user\":{d},\"subscribe\":{d},", .{ nodes.len, user_count, subscribe_count });
            try stdout.writeAll("\"protocols\":[");
            try writeStatArray(stdout, protocols.items);
            try stdout.writeAll("],\"airports\":[");
            try writeStatArray(stdout, airports.items);
            try stdout.writeAll("],\"sources\":[");
            try writeStatArray(stdout, sources.items);
            try stdout.writeAll("]}\n");
        },
        .summary => {
            const stdout = std.fs.File.stdout().deprecatedWriter();
            for (protocols.items, 0..) |item, idx| {
                if (idx > 0) try stdout.writeAll("；");
                try stdout.print("{s}：{d}个", .{ item.key, item.count });
            }
            if (protocols.items.len == 0) {
                try stdout.writeAll("无");
            }
            try stdout.writeAll("\n");
        },
        else => unreachable,
    }
}

fn runExportSources(allocator: std.mem.Allocator, nodes: []const NodeRecord, query: QueryOptions) !void {
    if (query.from_profiles) {
        const output_dir = query.output_dir orelse return error.InvalidArguments;
        try ensureDirExistsCompat(output_dir);
        const accounts = try loadAccountsFromProfilesAlloc(allocator, query.socket_path, output_dir);
        defer {
            for (accounts) |*acc| acc.deinit(allocator);
            allocator.free(accounts);
        }
        try runExportSourcesWithAccountList(allocator, nodes, query, accounts);
        return;
    }
    if (query.accounts_path) |accounts_path| {
        try runExportSourcesWithAccounts(allocator, nodes, query, accounts_path);
        return;
    }
    const output_dir = query.output_dir orelse return error.InvalidArguments;
    const meta_path = query.meta_path orelse return error.InvalidArguments;
    const format = try resolveExportSourcesFormat(query.format);

    std.fs.cwd().makePath(output_dir) catch |err| {
        if (std.fs.cwd().openDir(output_dir, .{})) |opened_dir| {
            var dir = opened_dir;
            dir.close();
        } else |_| {
            return err;
        }
    };

    var buckets = std.ArrayList(SourceExportBucket){};
    defer {
        for (buckets.items) |*bucket| bucket.deinit(allocator);
        buckets.deinit(allocator);
    }
    var all_jsonl = std.ArrayList(u8){};
    defer all_jsonl.deinit(allocator);

    var next_sub_idx: usize = 0;
    for (nodes) |node| {
        const bucket_idx = try findOrCreateSourceBucket(allocator, &buckets, output_dir, node, &next_sub_idx);
        var bucket = &buckets.items[bucket_idx];
        try bucket.content.appendSlice(allocator, node.raw_json);
        try bucket.content.append(allocator, '\n');
        bucket.count += 1;

        try all_jsonl.appendSlice(allocator, node.raw_json);
        try all_jsonl.append(allocator, '\n');
    }

    if (query.all_jsonl_path) |all_jsonl_path| {
        try writeFileAtomic(all_jsonl_path, all_jsonl.items);
    }
    try writeSourceBuckets(allocator, &buckets);
    try writeSourceMetaFile(allocator, meta_path, buckets.items);

    switch (format) {
        .text => try writeSourceExportText(std.fs.File.stdout().deprecatedWriter(), buckets.items, nodes.len),
        .shell => try writeSourceExportShell(std.fs.File.stdout().deprecatedWriter(), buckets.items, nodes.len),
        .json => try writeSourceExportJson(allocator, std.fs.File.stdout().deprecatedWriter(), buckets.items, nodes.len),
        else => unreachable,
    }
}

fn runWebtestGroups(allocator: std.mem.Allocator, nodes: []const NodeRecord, query: QueryOptions) !void {
    const output_dir = query.output_dir orelse return error.InvalidArguments;
    try ensureDirExistsCompat(output_dir);

    const profiles = try loadProfileStatesAlloc(allocator, query.socket_path);
    defer freeProfileStates(allocator, profiles);
    const card_order_csv = try loadCardOrderCsvAlloc(allocator, query.socket_path);
    defer allocator.free(card_order_csv);
    const ordered_indices = try computeFrontendDisplayOrderIndicesAlloc(allocator, nodes, profiles, card_order_csv);
    defer allocator.free(ordered_indices);

    var groups = std.ArrayList(WebtestGroupBucket){};
    defer {
        for (groups.items) |*group| group.deinit(allocator);
        groups.deinit(allocator);
    }
    var xray_group = std.ArrayList(u8){};
    defer xray_group.deinit(allocator);
    var display_order = std.ArrayList(u8){};
    defer display_order.deinit(allocator);
    var nodes_file_name = std.ArrayList(u8){};
    defer nodes_file_name.deinit(allocator);

    for (ordered_indices) |node_idx| {
        const node = nodes[node_idx];
        const tag = try webtestGroupTagAlloc(allocator, node);
        defer allocator.free(tag);
        if (tag.len == 0) continue;
        try display_order.appendSlice(allocator, node.id);
        try display_order.append(allocator, '\n');
        const idx = try findOrCreateWebtestGroup(allocator, &groups, output_dir, tag);
        try groups.items[idx].content.appendSlice(allocator, node.id);
        try groups.items[idx].content.append(allocator, '\n');
        if (isWebtestXrayLikeTag(tag)) {
            try xray_group.appendSlice(allocator, node.id);
            try xray_group.append(allocator, '\n');
        }
    }

    for (groups.items) |group| {
        try writeFileAtomic(group.path, group.content.items);
        try nodes_file_name.appendSlice(allocator, group.path);
        try nodes_file_name.append(allocator, '\n');
    }
    if (xray_group.items.len > 0) {
        const xray_path = try std.fmt.allocPrint(allocator, "{s}/wt_xray_group.txt", .{output_dir});
        defer allocator.free(xray_path);
        try writeFileAtomic(xray_path, xray_group.items);
    }
    if (display_order.items.len > 0) {
        const display_path = try std.fmt.allocPrint(allocator, "{s}/wt_display_order.txt", .{output_dir});
        defer allocator.free(display_path);
        try writeFileAtomic(display_path, display_order.items);
    }
    const names_path = try std.fmt.allocPrint(allocator, "{s}/nodes_file_name.txt", .{output_dir});
    defer allocator.free(names_path);
    try writeFileAtomic(names_path, nodes_file_name.items);

    const stdout = std.fs.File.stdout().deprecatedWriter();
    try stdout.print("command: webtest-groups\n", .{});
    try stdout.print("groups: {d}\n", .{groups.items.len});
}

fn runPruneExportSources(allocator: std.mem.Allocator, query: QueryOptions) !void {
    const meta_path = query.meta_path orelse return error.InvalidArguments;
    const active_path = query.active_source_tags_path orelse return error.InvalidArguments;
    const format = try resolveExportSourcesFormat(query.format);

    const meta_bytes = try readInputCompatAlloc(allocator, meta_path, false, max_skipd_frame);
    defer allocator.free(meta_bytes);
    const active_bytes = try readInputCompatAlloc(allocator, active_path, false, max_skipd_frame);
    defer allocator.free(active_bytes);

    var active_tags = std.ArrayList([]u8){};
    defer freeStringSlice(allocator, active_tags.items);
    var active_iter = std.mem.splitScalar(u8, active_bytes, '\n');
    while (active_iter.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t\r\n");
        if (line.len == 0) continue;
        try active_tags.append(allocator, try allocator.dupe(u8, line));
    }

    var kept_meta = std.ArrayList(u8){};
    defer kept_meta.deinit(allocator);
    var removed = std.ArrayList(SourceExportBucket){};
    defer {
        for (removed.items) |*item| item.deinit(allocator);
        removed.deinit(allocator);
    }
    var kept_count: usize = 0;

    var line_iter = std.mem.splitScalar(u8, meta_bytes, '\n');
    while (line_iter.next()) |raw_line| {
        const line = std.mem.trimRight(u8, raw_line, "\r");
        if (line.len == 0) continue;
        var fields = std.mem.splitScalar(u8, line, '\t');
        const path = fields.next() orelse continue;
        const count_raw = fields.next() orelse "0";
        const key = fields.next() orelse "";
        const label = fields.next() orelse "";
        const count = std.fmt.parseInt(usize, count_raw, 10) catch 0;

        if (key.len == 0 or std.mem.eql(u8, key, "user") or std.mem.eql(u8, key, "null") or containsSliceOwned(active_tags.items, key)) {
            try kept_meta.appendSlice(allocator, line);
            try kept_meta.append(allocator, '\n');
            kept_count += 1;
            continue;
        }

        std.fs.cwd().deleteFile(path) catch {};
        try removed.append(allocator, .{
            .source = try allocator.dupe(u8, "subscribe"),
            .key = try allocator.dupe(u8, key),
            .label = try allocator.dupe(u8, label),
            .path = try allocator.dupe(u8, path),
            .count = count,
            .content = std.ArrayList(u8){},
        });
    }

    try writeFileAtomic(meta_path, kept_meta.items);

    switch (format) {
        .text => try writePruneExportText(std.fs.File.stdout().deprecatedWriter(), kept_count, removed.items),
        .shell => try writePruneExportShell(std.fs.File.stdout().deprecatedWriter(), kept_count, removed.items),
        .json => try writePruneExportJson(allocator, std.fs.File.stdout().deprecatedWriter(), kept_count, removed.items),
        else => unreachable,
    }
}

fn runJson2Node(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    const input_bytes = try readInputCompatAlloc(allocator, query.input, query.stdin_input or query.input == null, max_skipd_frame);
    defer allocator.free(input_bytes);

    var old_state = try cloneSchemaState(allocator, state.*);
    defer old_state.deinit(allocator);
    const old_nodes = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, old_nodes);

    const mode = resolveMutationMode(query.mode);
    const docs = try parseInputJsonDocumentsAlloc(allocator, input_bytes);
    defer freeStringSlice(allocator, docs);

    var added: usize = 0;
    var updated: usize = 0;
    var skipped: usize = 0;
    if (mode == .replace) {
        freeNodeSlice(allocator, state.nodes);
        state.nodes = try allocator.alloc(NodeRecord, 0);
    }

    for (docs) |raw_doc| {
        const result = try importNodeDocument(allocator, state, raw_doc, query, "tail", if (mode == .replace) old_nodes else null);
        switch (result) {
            .added => added += 1,
            .updated => updated += 1,
            .skipped => skipped += 1,
        }
    }

    try reconcileReferenceState(allocator, state, old_nodes);
    var plan = try buildPlanSummary(allocator, &old_state, old_nodes, state, state.nodes);
    defer plan.deinit(allocator);

    if (query.normalized_output) |normalized_output| {
        try writeRawJsonlToPath(normalized_output, state.nodes);
    }
    if (query.plan_output) |plan_output| {
        try writePlanToPath(allocator, plan_output, query.plan_format orelse "shell", &plan);
    }

    if (!query.dry_run) {
        try writeSchema2State(allocator, query.socket_path, old_nodes, state);
        if (query.sync_refs) {
            try runInlineSyncRefsAfterWrite(allocator, state, &plan, query);
        }
    }
    try printMutationSummary("json2node", plan.added.items.len, plan.updated.items.len, plan.removed.items.len, skipped, state.nodes.len, query.dry_run);
}

fn runSyncSource(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    const target_tag = query.source_tag orelse return error.InvalidArguments;
    const input_bytes = try readInputCompatAlloc(allocator, query.input, query.stdin_input or query.input == null, max_skipd_frame);
    defer allocator.free(input_bytes);

    var old_state = try cloneSchemaState(allocator, state.*);
    defer old_state.deinit(allocator);
    const old_nodes = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, old_nodes);

    const docs = try parseInputJsonDocumentsAlloc(allocator, input_bytes);
    defer freeStringSlice(allocator, docs);

    var old_source_nodes = std.ArrayList(NodeRecord){};
    defer {
        for (old_source_nodes.items) |*node| node.deinit(allocator);
        old_source_nodes.deinit(allocator);
    }
    for (old_nodes) |node| {
        if (!std.mem.eql(u8, node.source_tag, target_tag)) continue;
        try old_source_nodes.append(allocator, .{
            .id = try allocator.dupe(u8, node.id),
            .type_id = try allocator.dupe(u8, node.type_id),
            .protocol = try allocator.dupe(u8, node.protocol),
            .protocol_label = try allocator.dupe(u8, node.protocol_label),
            .name = try allocator.dupe(u8, node.name),
            .group = try allocator.dupe(u8, node.group),
            .source = try allocator.dupe(u8, node.source),
            .source_tag = try allocator.dupe(u8, node.source_tag),
            .profile_id = try allocator.dupe(u8, node.profile_id),
            .airport_identity = try allocator.dupe(u8, node.airport_identity),
            .source_scope = try allocator.dupe(u8, node.source_scope),
            .source_url_hash = try allocator.dupe(u8, node.source_url_hash),
            .identity = try allocator.dupe(u8, node.identity),
            .identity_primary = try allocator.dupe(u8, node.identity_primary),
            .identity_secondary = try allocator.dupe(u8, node.identity_secondary),
            .server = try allocator.dupe(u8, node.server),
            .port = try allocator.dupe(u8, node.port),
            .server_ip = try allocator.dupe(u8, node.server_ip),
            .latency = try allocator.dupe(u8, node.latency),
            .ping = try allocator.dupe(u8, node.ping),
            .schema = node.schema,
            .rev = node.rev,
            .created_at = node.created_at,
            .updated_at = node.updated_at,
            .retired_transport = node.retired_transport,
            .raw_json = try allocator.dupe(u8, node.raw_json),
        });
    }

    var source_state = SchemaState{
        .nodes = try allocator.alloc(NodeRecord, 0),
        .current_id = try allocator.dupe(u8, ""),
        .current_identity = try allocator.dupe(u8, ""),
        .failover_id = try allocator.dupe(u8, ""),
        .failover_identity = try allocator.dupe(u8, ""),
        .next_id = state.next_id,
    };
    defer source_state.deinit(allocator);

    var skipped: usize = 0;
    for (docs) |raw_doc| {
        const result = try importNodeDocument(allocator, &source_state, raw_doc, query, "tail", old_source_nodes.items);
        if (result == .skipped) skipped += 1;
    }
    if (query.normalized_output) |normalized_output| {
        try writeRawJsonlToPath(normalized_output, source_state.nodes);
    }

    var final_nodes = std.ArrayList(NodeRecord){};
    defer final_nodes.deinit(allocator);
    var inserted = false;
    var saw_target = false;
    for (state.nodes) |*node| {
        if (std.mem.eql(u8, node.source_tag, target_tag)) {
            saw_target = true;
            if (!inserted) {
                for (source_state.nodes) |new_node| {
                    try final_nodes.append(allocator, new_node);
                }
                allocator.free(source_state.nodes);
                source_state.nodes = try allocator.alloc(NodeRecord, 0);
                inserted = true;
            }
            node.deinit(allocator);
            continue;
        }
        try final_nodes.append(allocator, node.*);
    }
    if (!saw_target) {
        for (source_state.nodes) |new_node| {
            try final_nodes.append(allocator, new_node);
        }
        allocator.free(source_state.nodes);
        source_state.nodes = try allocator.alloc(NodeRecord, 0);
    }
    allocator.free(state.nodes);
    state.nodes = try final_nodes.toOwnedSlice(allocator);
    state.next_id = source_state.next_id;

    try reconcileReferenceState(allocator, state, old_nodes);
    var plan = try buildPlanSummary(allocator, &old_state, old_nodes, state, state.nodes);
    defer plan.deinit(allocator);

    if (query.plan_output) |plan_output| {
        try writePlanToPath(allocator, plan_output, query.plan_format orelse "shell", &plan);
    }
    if (!query.dry_run) {
        try writeSchema2State(allocator, query.socket_path, old_nodes, state);
        if (query.sync_refs) {
            try runInlineSyncRefsAfterWrite(allocator, state, &plan, query);
        }
    }
    try printMutationSummary("sync-source", plan.added.items.len, plan.updated.items.len, plan.removed.items.len, skipped, state.nodes.len, query.dry_run);
}

fn runAddNode(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    const input_bytes = try readInputCompatAlloc(allocator, query.input, query.stdin_input or query.input == null, max_skipd_frame);
    defer allocator.free(input_bytes);
    const docs = try parseInputJsonDocumentsAlloc(allocator, input_bytes);
    defer freeStringSlice(allocator, docs);
    if (docs.len != 1) return error.InvalidArguments;

    const old_nodes = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, old_nodes);

    const position = query.position orelse "tail";
    var skipped: usize = 0;
    var added: usize = 0;
    var updated: usize = 0;
    const result = try importNodeDocument(allocator, state, docs[0], query, position, null);
    switch (result) {
        .added => added += 1,
        .updated => updated += 1,
        .skipped => skipped += 1,
    }

    if (!query.dry_run) {
        try writeSchema2State(allocator, query.socket_path, old_nodes, state);
    }
    try printMutationSummary("add-node", added, updated, 0, skipped, state.nodes.len, query.dry_run);
}

fn runDeleteNode(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    const old_nodes = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, old_nodes);

    const removed = try deleteMatchingNodes(allocator, state, query, true);
    if (!query.dry_run) {
        try writeSchema2State(allocator, query.socket_path, old_nodes, state);
    }
    try printMutationSummary("delete-node", 0, 0, removed, 0, state.nodes.len, query.dry_run);
}

fn runDeleteNodes(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    const old_nodes = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, old_nodes);

    const removed = try deleteMatchingNodes(allocator, state, query, false);
    if (!query.dry_run) {
        try writeSchema2State(allocator, query.socket_path, old_nodes, state);
    }
    try printMutationSummary("delete-nodes", 0, 0, removed, 0, state.nodes.len, query.dry_run);
}

fn rewriteNodeIdAlloc(allocator: std.mem.Allocator, raw_json: []const u8, new_id: []const u8) ![]u8 {
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var parsed = try std.json.parseFromSlice(std.json.Value, arena, raw_json, .{});
    const root = &parsed.value;
    if (root.* != .object) return error.InvalidArguments;
    const obj = &root.object;
    try jsonPutString(arena, obj, "_id", new_id);
    return try renderCompactJsonAlloc(allocator, root.*);
}

fn remapChainAfterCompaction(allocator: std.mem.Allocator, node: *NodeRecord, old: []const NodeRecord, next: []const NodeRecord) !void {
    if (!std.mem.eql(u8, node.type_id, "10")) return;
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var doc = try std.json.parseFromSliceLeaky(std.json.Value, a, node.raw_json, .{});
    var dirty = false;
    for ([_][]const u8{ "chain_relay_id", "chain_landing_id" }, [_][]const u8{ "chain_relay_identity", "chain_landing_identity" }) |key, proof| {
        const id = jsonObjStrField(doc.object, key);
        const identity = jsonObjStrField(doc.object, proof);
        const idx = boundIndex(old, id, identity) orelse {
            if (id.len != 0 and identity.len == 0) return error.InvalidChain;
            continue;
        };
        if (old[idx].identity.len == 0) return error.InvalidChain;
        if (!std.mem.eql(u8, next[idx].id, id) or identity.len == 0) {
            try jsonPutString(a, &doc.object, key, next[idx].id);
            try jsonPutString(a, &doc.object, proof, old[idx].identity);
            dirty = true;
        }
    }
    if (dirty) {
        const json = try renderCompactJsonAlloc(allocator, doc);
        allocator.free(node.raw_json);
        node.raw_json = json;
    }
}

fn runCompactIds(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    const old_nodes = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, old_nodes);

    var changed: usize = 0;
    for (state.nodes, 0..) |*node, idx| {
        const new_id = try std.fmt.allocPrint(allocator, "{d}", .{idx + 1});
        defer allocator.free(new_id);
        if (std.mem.eql(u8, node.id, new_id)) continue;

        const rewritten = try rewriteNodeIdAlloc(allocator, node.raw_json, new_id);
        allocator.free(node.raw_json);
        node.raw_json = rewritten;
        allocator.free(node.id);
        node.id = try allocator.dupe(u8, new_id);
        changed += 1;
    }

    state.next_id = state.nodes.len + 1;
    if (!query.dry_run and changed > 0) {
        try anchorSelection(allocator, old_nodes, state.current_id, &state.current_identity);
        try anchorSelection(allocator, old_nodes, state.failover_id, &state.failover_identity);
        // This operation knows the positional mapping; a duplicate identity
        // alone could not establish the destination after renumbering.
        if (boundIndex(old_nodes, state.current_id, state.current_identity)) |idx|
            try replaceOwnedString(allocator, &state.current_id, state.nodes[idx].id);
        if (boundIndex(old_nodes, state.failover_id, state.failover_identity)) |idx|
            try replaceOwnedString(allocator, &state.failover_id, state.nodes[idx].id);
        for (state.nodes) |*node| try remapChainAfterCompaction(allocator, node, old_nodes, state.nodes);
        try writeSchema2State(allocator, query.socket_path, old_nodes, state);
        const installed = std.mem.eql(u8, query.socket_path, skipd_socket_path_default);
        if (installed) clearNodeIdBoundCaches();
        // Schema-v2 profiles use the journal. Never rewrite their archived
        // legacy fallback in the middle of a catalog operation.
        if (!managedShunt(query.socket_path)) {
            var refs = ParsedPlanRefs{};
            defer refs.maps.deinit(allocator); // borrowed strings from the two snapshots
            for (old_nodes, state.nodes) |old, new| try refs.maps.append(allocator, .{
                .same_endpoint = true, .old_id = old.id, .old_identity = old.identity,
                .new_id = new.id, .new_identity = new.identity,
            });
            var client = try SkipdClient.connect(query.socket_path);
            defer client.deinit();
            try runSyncRefsCore(allocator, &client, state, &refs, query, std.io.null_writer);
        }
    }

    const stdout = std.fs.File.stdout().deprecatedWriter();
    try stdout.print("command: compact-ids\n", .{});
    try stdout.print("dry_run: {s}\n", .{if (query.dry_run) "1" else "0"});
    try stdout.print("changed: {d}\n", .{changed});
    try stdout.print("final_count: {d}\n", .{state.nodes.len});
    try stdout.print("next_id: {d}\n", .{state.next_id});
}

fn clearNodeIdBoundCaches() void {
    std.fs.cwd().deleteTree("/koolshare/configs/fancyss/node_json_cache") catch {};
    std.fs.cwd().deleteFile("/koolshare/configs/fancyss/node_json_cache.meta") catch {};
    std.fs.cwd().deleteTree("/koolshare/configs/fancyss/webtest_cache") catch {};
}

fn runReorder(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    const old_nodes = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, old_nodes);

    if (query.ids_csv) |ids_csv| {
        try reorderByIds(allocator, &state.nodes, ids_csv);
    } else if (query.sort) |sort_key| {
        try reorderBySort(allocator, &state.nodes, query, sort_key);
    } else {
        return error.InvalidArguments;
    }

    if (!query.dry_run) {
        try writeSchema2State(allocator, query.socket_path, old_nodes, state);
    }

    const order_csv = try joinNodeOrderCsvAlloc(allocator, state.nodes);
    defer allocator.free(order_csv);
    const stdout = std.fs.File.stdout().deprecatedWriter();
    try stdout.print("command: reorder\n", .{});
    try stdout.print("dry_run: {s}\n", .{if (query.dry_run) "1" else "0"});
    try stdout.print("final_count: {d}\n", .{state.nodes.len});
    try stdout.print("order: {s}\n", .{order_csv});
}

fn runPlan(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    const input_bytes = try readInputCompatAlloc(allocator, query.input, query.stdin_input or query.input == null, max_skipd_frame);
    defer allocator.free(input_bytes);

    const old_nodes = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, old_nodes);
    var draft = try cloneSchemaState(allocator, state.*);
    defer draft.deinit(allocator);

    const docs = try parseInputJsonDocumentsAlloc(allocator, input_bytes);
    defer freeStringSlice(allocator, docs);

    const mode = resolveMutationMode(query.mode);
    var added: usize = 0;
    var updated: usize = 0;
    var removed: usize = 0;

    if (mode == .replace) {
        removed = draft.nodes.len;
        freeNodeSlice(allocator, draft.nodes);
        draft.nodes = try allocator.alloc(NodeRecord, 0);
    }
    for (docs) |raw_doc| {
        const result = try importNodeDocument(allocator, &draft, raw_doc, query, "tail", if (mode == .replace) old_nodes else null);
        switch (result) {
            .added => added += 1,
            .updated => updated += 1,
            .skipped => {},
        }
    }
    try reconcileReferenceState(allocator, &draft, old_nodes);

    var plan = try buildPlanSummary(allocator, state, old_nodes, &draft, draft.nodes);
    defer plan.deinit(allocator);

    const format = query.format orelse "json";
    if (std.ascii.eqlIgnoreCase(format, "text")) {
        try writePlanText(std.fs.File.stdout().deprecatedWriter(), &plan);
    } else if (std.ascii.eqlIgnoreCase(format, "shell")) {
        try writePlanShell(std.fs.File.stdout().deprecatedWriter(), &plan);
    } else {
        try writePlanJson(allocator, std.fs.File.stdout().deprecatedWriter(), &plan);
    }
}

fn runWarmCache(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    var targets = try cloneNodeSlice(allocator, state.nodes);
    defer freeNodeSlice(allocator, targets);
    try filterNodeSliceInPlace(allocator, &targets, query);
    if (query.ids_file) |ids_file| {
        try filterNodeSliceByIdsFileInPlace(allocator, &targets, ids_file);
    }

    const no_specific = !query.warm_env and !query.warm_json and !query.warm_direct_domains and !query.warm_webtest;
    const do_env = query.warm_env;
    const do_json = query.warm_json or no_specific;
    const do_direct = query.warm_direct_domains or no_specific;
    const do_webtest = query.warm_webtest or no_specific;

    var json_count: usize = 0;
    var env_count: usize = 0;
    var direct_count: usize = 0;
    var webtest_count: usize = 0;

    const allow_json_skip = targets.len == state.nodes.len;
    if (do_json) json_count = try warmJsonCache(allocator, query.socket_path, targets, allow_json_skip);
    if (do_env) env_count = try warmEnvCache(allocator, query.socket_path, targets);
    if (do_direct) direct_count = try warmDirectDomainsCache(allocator, query.socket_path, state.nodes);
    if (do_webtest) {
        if (!do_json) json_count = try warmJsonCache(allocator, query.socket_path, targets, allow_json_skip);
        webtest_count = try warmWebtestArtifacts(allocator, query.socket_path, targets);
    }

    const stdout = std.fs.File.stdout().deprecatedWriter();
    try stdout.print("command: warm-cache\n", .{});
    try stdout.print("json: {d}\n", .{json_count});
    try stdout.print("env: {d}\n", .{env_count});
    try stdout.print("direct_domains: {d}\n", .{direct_count});
    try stdout.print("webtest: {d}\n", .{webtest_count});
    if (do_webtest) {
        var summary = try collectRuntimeArtifactSummary(allocator, "/koolshare/configs/fancyss/webtest_cache/meta", targets, .webtest);
        defer summary.deinit(allocator);
        try writeRuntimeArtifactSummary(stdout, summary);
    }
}

fn runRuntimeArtifact(allocator: std.mem.Allocator, all_nodes: []const NodeRecord, selected_nodes: []const NodeRecord, query: QueryOptions) !void {
    const output_dir = query.output_dir orelse return error.InvalidArguments;
    const profile = try resolveRuntimeArtifactProfile(query.profile);
    const count = try materializeRuntimeArtifactsFresh(allocator, query.socket_path, all_nodes, selected_nodes, output_dir, profile);
    const meta_dir = try std.fmt.allocPrint(allocator, "{s}/meta", .{output_dir});
    defer allocator.free(meta_dir);
    var summary = try collectRuntimeArtifactSummary(allocator, meta_dir, selected_nodes, profile);
    defer summary.deinit(allocator);

    const stdout = std.fs.File.stdout().deprecatedWriter();
    try stdout.print("command: runtime-artifact\n", .{});
    try stdout.print("profile: {s}\n", .{runtimeArtifactProfileLabel(profile)});
    try stdout.print("output_dir: {s}\n", .{output_dir});
    try stdout.print("count: {d}\n", .{count});
    try writeRuntimeArtifactSummary(stdout, summary);
}

fn runBuildConfig(allocator: std.mem.Allocator, query: QueryOptions) !void {
    const output_path = query.output_path orelse return error.InvalidArguments;
    const stderr = std.fs.File.stderr().deprecatedWriter();
    const stdout = std.fs.File.stdout().deprecatedWriter();

    var owned_nodes = std.ArrayList(NodeRecord){};
    defer {
        for (owned_nodes.items) |*node| node.deinit(allocator);
        owned_nodes.deinit(allocator);
    }

    var all_nodes_slice: []const NodeRecord = &.{};
    var loaded_skipd_nodes: ?[]NodeRecord = null;
    defer if (loaded_skipd_nodes) |s| freeNodeSlice(allocator, s);

    var runtime_cfg: WebtestRuntimeConfig = undefined;
    var runtime_cfg_loaded = false;
    defer if (runtime_cfg_loaded) runtime_cfg.deinit(allocator);

    if (query.node_json_file) |json_file| {
        const content = try readFileAllocCompat(allocator, json_file, max_skipd_frame);
        defer allocator.free(content);
        var line_it = std.mem.splitScalar(u8, content, '\n');
        var seq: usize = 1;
        while (line_it.next()) |raw_line| {
            const trimmed = std.mem.trim(u8, raw_line, " \t\r\n");
            if (trimmed.len == 0) continue;
            const rec = try parseNodeRecordFromRawJson(allocator, trimmed);
            if (rec.id.len == 0) {
                allocator.free(rec.id);
                var rec_mut = rec;
                rec_mut.id = try std.fmt.allocPrint(allocator, "{d}", .{seq});
                try owned_nodes.append(allocator, rec_mut);
            } else {
                try owned_nodes.append(allocator, rec);
            }
            seq += 1;
        }
        all_nodes_slice = owned_nodes.items;
        runtime_cfg = .{
            .linux_ver = try linuxVerStringAlloc(allocator),
            .resolv_mode = try allocator.dupe(u8, "2"),
            .resolver = try allocator.dupe(u8, ""),
        };
        runtime_cfg_loaded = true;
    } else {
        const nodes = try loadSchema2Nodes(allocator, query.socket_path);
        loaded_skipd_nodes = nodes;
        all_nodes_slice = nodes;
        runtime_cfg = try loadWebtestRuntimeConfig(allocator, query.socket_path);
        runtime_cfg_loaded = true;
    }

    const target_id = query.node_id orelse blk: {
        if (all_nodes_slice.len == 1) break :blk all_nodes_slice[0].id;
        return error.InvalidArguments;
    };
    const target_idx = findNodeIndexById(all_nodes_slice, target_id) orelse {
        try stderr.print("error: node {s} not found\n", .{target_id});
        std.process.exit(1);
    };
    const target_node = all_nodes_slice[target_idx];

    const obfs_port_opt: ?u16 = if (query.obfs_port) |p_str|
        std.fmt.parseUnsigned(u16, p_str, 10) catch {
            try stderr.print("error: invalid --obfs-port: {s}\n", .{p_str});
            std.process.exit(1);
        }
    else
        null;

    // A single-node chain can itself use a TUIC relay.
    if (query.chain_dir != null) runtime_cfg.profile = .shunt;
    var result = buildSingleXrayConfigAlloc(
        allocator,
        target_node,
        all_nodes_slice,
        runtime_cfg,
        obfs_port_opt,
        query.chain_dir,
    ) catch |err| {
        try stderr.print("error: build-config failed for node {s} (type {s}): {s}\n", .{ target_node.id, target_node.type_id, @errorName(err) });
        std.process.exit(1);
    };
    defer result.deinit(allocator);

    try writeFileAtomic(output_path, result.config_json);
    try stdout.print("command: build-config\n", .{});
    try stdout.print("node_id: {s}\n", .{target_node.id});
    try stdout.print("node_type: {s}\n", .{target_node.type_id});
    try stdout.print("outbound_server: {s}\n", .{result.outbound_server});
    if (result.relay_id.len > 0) {
        try stdout.print("relay_id: {s}\n", .{result.relay_id});
    }
    try stdout.print("output: {s}\n", .{output_path});
}

const SingleXrayConfigResult = struct {
    config_json: []u8,
    outbound_server: []u8,
    relay_id: []u8,

    fn deinit(self: *SingleXrayConfigResult, allocator: std.mem.Allocator) void {
        allocator.free(self.config_json);
        allocator.free(self.outbound_server);
        allocator.free(self.relay_id);
    }
};

fn buildSingleXrayConfigAlloc(
    allocator: std.mem.Allocator,
    target_node: NodeRecord,
    all_nodes: []const NodeRecord,
    runtime_cfg: WebtestRuntimeConfig,
    obfs_port_opt: ?u16,
    chain_dir_opt: ?[]const u8,
) !SingleXrayConfigResult {
    const supported = std.mem.eql(u8, target_node.type_id, "0") or
        std.mem.eql(u8, target_node.type_id, "3") or
        std.mem.eql(u8, target_node.type_id, "4") or
        std.mem.eql(u8, target_node.type_id, "5") or
        std.mem.eql(u8, target_node.type_id, "8") or
        std.mem.eql(u8, target_node.type_id, "10");
    if (!supported) return error.UnsupportedNodeType;

    const is_chain = std.mem.eql(u8, target_node.type_id, "10");
    const keep_dir = is_chain and chain_dir_opt != null;
    const work_root = if (keep_dir)
        try allocator.dupe(u8, chain_dir_opt.?)
    else
        try std.fmt.allocPrint(allocator, "/tmp/.fss_build_cfg_{s}_{d}", .{ target_node.id, std.time.microTimestamp() });
    defer {
        if (!keep_dir) std.fs.cwd().deleteTree(work_root) catch {};
        allocator.free(work_root);
    }
    if (keep_dir) {
        std.fs.cwd().deleteTree(work_root) catch {};
    }
    const node_dir = try std.fmt.allocPrint(allocator, "{s}/nodes", .{work_root});
    defer allocator.free(node_dir);
    const meta_dir = try std.fmt.allocPrint(allocator, "{s}/meta", .{work_root});
    defer allocator.free(meta_dir);
    try ensureDirExistsCompat(node_dir);
    try ensureDirExistsCompat(meta_dir);

    var obfs_ports = std.StringHashMap(u16).init(allocator);
    defer obfs_ports.deinit();
    var relay_id_buf: []const u8 = "";
    if (is_chain) {
        const pair = (try resolveChainEndpoints(allocator, target_node, all_nodes)) orelse return error.ChainEndpointMissing;
        relay_id_buf = pair.relay.id;
        try obfs_ports.put(pair.relay.id, obfs_port_opt orelse 23510);
    } else if (obfs_port_opt) |port| {
        try obfs_ports.put(target_node.id, port);
    }

    const ok = try buildWebtestNodeArtifactNative(allocator, target_node, all_nodes, node_dir, meta_dir, runtime_cfg, &obfs_ports);
    if (!ok) return error.NativeBuildUnsupported;

    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const is_linux_26 = std.mem.eql(u8, runtime_cfg.linux_ver, "26");

    const primary_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, target_node.id });
    defer allocator.free(primary_path);
    const primary_bytes = try readFileAllocCompat(allocator, primary_path, max_skipd_frame);
    defer allocator.free(primary_bytes);
    var primary_val = try std.json.parseFromSliceLeaky(std.json.Value, arena, primary_bytes, .{});
    if (primary_val != .object) return error.InvalidOutboundJson;
    try normalizeRuntimeOutboundValue(arena, &primary_val, is_linux_26);
    const primary_tag = try std.fmt.allocPrint(arena, "proxy{s}", .{target_node.id});
    try jsonPutString(arena, &primary_val.object, "tag", primary_tag);

    const extracted_server = extractOutboundServerAddress(primary_val);
    const outbound_server = try allocator.dupe(u8, if (extracted_server.len > 0) extracted_server else target_node.server);
    errdefer allocator.free(outbound_server);

    var outbounds_arr = std.json.Array.init(arena);
    try outbounds_arr.append(primary_val);

    if (is_chain) {
        const relay_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, relay_id_buf });
        defer allocator.free(relay_path);
        const relay_bytes = try readFileAllocCompat(allocator, relay_path, max_skipd_frame);
        defer allocator.free(relay_bytes);
        var relay_val = try std.json.parseFromSliceLeaky(std.json.Value, arena, relay_bytes, .{});
        if (relay_val != .object) return error.InvalidOutboundJson;
        try normalizeRuntimeOutboundValue(arena, &relay_val, is_linux_26);
        try outbounds_arr.append(relay_val);
    }

    const base_template =
        \\{
        \\  "log": {
        \\    "access": "none",
        \\    "error": "none",
        \\    "loglevel": "none"
        \\  },
        \\  "api": {
        \\    "tag": "api",
        \\    "services": ["HandlerService", "RoutingService"]
        \\  },
        \\  "inbounds": [
        \\    {
        \\      "tag": "api-in",
        \\      "listen": "127.0.0.1",
        \\      "port": 10085,
        \\      "protocol": "dokodemo-door",
        \\      "settings": {
        \\        "address": "127.0.0.1"
        \\      }
        \\    },
        \\    {
        \\      "tag": "socks-in",
        \\      "port": 23456,
        \\      "listen": "127.0.0.1",
        \\      "protocol": "socks",
        \\      "settings": {
        \\        "auth": "noauth",
        \\        "udp": true,
        \\        "ip": "127.0.0.1"
        \\      }
        \\    },
        \\    {
        \\      "tag": "redir-in",
        \\      "listen": "0.0.0.0",
        \\      "port": 3333,
        \\      "protocol": "dokodemo-door",
        \\      "settings": {
        \\        "network": "tcp,udp",
        \\        "followRedirect": true
        \\      }
        \\    }
        \\  ],
        \\  "routing": {
        \\    "rules": [
        \\      {
        \\        "type": "field",
        \\        "inboundTag": ["api-in"],
        \\        "outboundTag": "api"
        \\      },
        \\      {
        \\        "type": "field",
        \\        "ruleTag": "fss_default",
        \\        "network": "tcp,udp",
        \\        "outboundTag": ""
        \\      }
        \\    ]
        \\  }
        \\}
    ;
    var root = try std.json.parseFromSliceLeaky(std.json.Value, arena, base_template, .{});
    try root.object.put("outbounds", .{ .array = outbounds_arr });
    const rules_arr = root.object.getPtr("routing").?.object.getPtr("rules").?.array.items;
    try jsonPutString(arena, &rules_arr[1].object, "outboundTag", primary_tag);

    const rendered = try std.json.Stringify.valueAlloc(arena, root, .{ .whitespace = .indent_2 });
    const config_json = try std.fmt.allocPrint(allocator, "{s}\n", .{rendered});
    errdefer allocator.free(config_json);
    const relay_id_out = try allocator.dupe(u8, relay_id_buf);

    return .{
        .config_json = config_json,
        .outbound_server = outbound_server,
        .relay_id = relay_id_out,
    };
}

fn runValidateChain(allocator: std.mem.Allocator, all_nodes: []const NodeRecord, query: QueryOptions) !void {
    const relay_id = query.relay_id orelse return error.InvalidArguments;
    const landing_id = query.landing_id orelse return error.InvalidArguments;
    const stdout = std.fs.File.stdout().deprecatedWriter();
    const stderr = std.fs.File.stderr().deprecatedWriter();

    const r_idx = findNodeIndexById(all_nodes, relay_id) orelse {
        try stderr.print("error: 前置节点不存在\n", .{});
        std.process.exit(1);
    };
    const l_idx = findNodeIndexById(all_nodes, landing_id) orelse {
        try stderr.print("error: 落地节点不存在\n", .{});
        std.process.exit(1);
    };
    const require_bins = fileExists("/koolshare/bin/xray");
    if (try validateChainPairAlloc(allocator, all_nodes[r_idx], all_nodes[l_idx], query.resolve_dns, require_bins)) |err_msg| {
        defer allocator.free(err_msg);
        try stderr.print("error: {s}\n", .{err_msg});
        std.process.exit(1);
    }
    try stdout.print("ok: valid\n", .{});
}

fn filterNodeSliceByIdsFileInPlace(allocator: std.mem.Allocator, nodes: *[]NodeRecord, ids_file: []const u8) !void {
    const content = try readFileAllocCompat(allocator, ids_file, max_skipd_frame);
    defer allocator.free(content);

    var ids = std.ArrayList([]const u8){};
    defer ids.deinit(allocator);
    var it = std.mem.splitScalar(u8, content, '\n');
    while (it.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t\r\n");
        if (line.len == 0) continue;
        try ids.append(allocator, line);
    }

    var kept = std.ArrayList(NodeRecord){};
    errdefer kept.deinit(allocator);
    for (nodes.*) |node| {
        if (!containsSliceConst(ids.items, node.id)) continue;
        try kept.append(allocator, node);
    }
    allocator.free(nodes.*);
    nodes.* = try kept.toOwnedSlice(allocator);
}

fn writePlanToPath(allocator: std.mem.Allocator, path: []const u8, format: []const u8, plan: *PlanSummary) !void {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    if (std.ascii.eqlIgnoreCase(format, "text")) {
        try writePlanText(writer, plan);
    } else if (std.ascii.eqlIgnoreCase(format, "shell")) {
        try writePlanShell(writer, plan);
    } else {
        try writePlanJson(allocator, writer, plan);
    }
    try writeFileAtomic(path, out.items);
}

fn writeRawJsonlToPath(path: []const u8, nodes: []const NodeRecord) !void {
    var out = std.ArrayList(u8){};
    defer out.deinit(std.heap.c_allocator);
    const writer = out.writer(std.heap.c_allocator);
    for (nodes) |node| {
        try writer.writeAll(node.raw_json);
        try writer.writeByte('\n');
    }
    try writeFileAtomic(path, out.items);
}

fn runStub(command_name: []const u8, query: QueryOptions) !void {
    const stdout = std.fs.File.stdout().deprecatedWriter();
    try stdout.print("node-tool: {s} is planned but not implemented yet\n", .{command_name});
    if (query.ids_csv) |ids| try stdout.print("ids: {s}\n", .{ids});
}

fn resolveListFormat(raw: ?[]const u8) !OutputFormat {
    const format = raw orelse "table";
    if (std.ascii.eqlIgnoreCase(format, "table")) return .table;
    if (std.ascii.eqlIgnoreCase(format, "json")) return .json;
    if (std.ascii.eqlIgnoreCase(format, "jsonl")) return .jsonl;
    return error.InvalidArguments;
}

fn resolveNode2JsonFormat(raw: ?[]const u8) !OutputFormat {
    const format = raw orelse "json";
    if (std.ascii.eqlIgnoreCase(format, "json")) return .json;
    if (std.ascii.eqlIgnoreCase(format, "jsonl")) return .jsonl;
    return error.InvalidArguments;
}

fn resolveStatFormat(raw: ?[]const u8) !OutputFormat {
    const format = raw orelse "text";
    if (std.ascii.eqlIgnoreCase(format, "text")) return .text;
    if (std.ascii.eqlIgnoreCase(format, "json")) return .json;
    if (std.ascii.eqlIgnoreCase(format, "summary")) return .summary;
    return error.InvalidArguments;
}

fn resolveExportSourcesFormat(raw: ?[]const u8) !OutputFormat {
    const format = raw orelse "text";
    if (std.ascii.eqlIgnoreCase(format, "text")) return .text;
    if (std.ascii.eqlIgnoreCase(format, "json")) return .json;
    if (std.ascii.eqlIgnoreCase(format, "shell")) return .shell;
    return error.InvalidArguments;
}

fn resolveAirportDomainsFormat(raw: ?[]const u8) !OutputFormat {
    const format = raw orelse "text";
    if (std.ascii.eqlIgnoreCase(format, "text")) return .text;
    if (std.ascii.eqlIgnoreCase(format, "json")) return .json;
    return error.InvalidArguments;
}

fn runMigrateLegacy(allocator: std.mem.Allocator, query: QueryOptions) !void {
    const old_nodes = try allocator.alloc(NodeRecord, 0);
    defer allocator.free(old_nodes);

    var client = try SkipdClient.connect(query.socket_path);
    defer client.deinit();

    const current_value = try client.getAlloc(allocator, "ssconf_basic_node");
    defer if (current_value) |value| allocator.free(value);
    const failover_value = try client.getAlloc(allocator, "ss_failover_s4_3");
    defer if (failover_value) |value| allocator.free(value);

    const pairs = try client.listAlloc(allocator, "ssconf_basic_");
    defer {
        for (pairs) |*pair| pair.deinit(allocator);
        allocator.free(pairs);
    }

    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const source_meta_rows = try loadSourceMetaRows(arena, query.meta_path);
    var drafts = std.ArrayList(LegacyNodeDraft){};
    errdefer drafts.deinit(arena);
    var stats = LegacyMigrationStats{};

    for (pairs) |pair| {
        const parsed = parseLegacyNodeKey(pair.key) orelse continue;
        const draft_idx = try findOrCreateLegacyDraft(arena, &drafts, parsed.id);
        var draft = &drafts.items[draft_idx];
        try putLegacyField(arena, &draft.fields, parsed.field, pair.value);
        if (std.mem.eql(u8, parsed.field, "name")) draft.has_name = true;
    }

    var nodes = std.ArrayList(NodeRecord){};
    errdefer {
        for (nodes.items) |*node| node.deinit(allocator);
        nodes.deinit(allocator);
    }

    std.mem.sort(LegacyNodeDraft, drafts.items, {}, lessThanLegacyDraftId);

    var max_id: usize = 0;
    const ts = nowMs();
    for (drafts.items) |*draft| {
        if (!draft.has_name) continue;
        if (draft.numeric_id > max_id) max_id = draft.numeric_id;

        const raw_node = try buildLegacyNodeJsonAlloc(allocator, arena, draft, source_meta_rows, ts, &stats);
        defer allocator.free(raw_node);
        const normalized = try normalizeNodeJsonForWriteAlloc(allocator, raw_node, draft.id, null, null);
        errdefer allocator.free(normalized);
        try nodes.append(allocator, try parseNodeRecordFromDecodedOwnedJson(allocator, normalized, draft.id));
    }

    if (nodes.items.len == 0) return error.InvalidArguments;

    const current_id = resolveLegacyReferenceId(nodes.items, if (current_value) |value| value else null, true);
    const failover_id = resolveLegacyReferenceId(nodes.items, if (failover_value) |value| value else null, false);
    var state = SchemaState{
        .nodes = try nodes.toOwnedSlice(allocator),
        .current_id = try allocator.dupe(u8, current_id),
        .current_identity = try allocator.dupe(u8, ""),
        .failover_id = try allocator.dupe(u8, failover_id),
        .failover_identity = try allocator.dupe(u8, ""),
        .next_id = max_id + 1,
    };
    defer state.deinit(allocator);

    if (!query.dry_run) {
        try clearSchema2NodeKeys(allocator, &client);
        try writeSchema2State(allocator, query.socket_path, old_nodes, &state);
        stats.legacy_keys_removed = try clearLegacyNodeKeys(allocator, &client, pairs);
        const next_id_str = try std.fmt.allocPrint(allocator, "{d}", .{state.next_id});
        defer allocator.free(next_id_str);
        try client.setValue(allocator, "fss_node_next_id", next_id_str);
        try client.setValue(allocator, "fss_data_migrated", "1");
        try client.setValue(allocator, "fss_data_secret_mode", "raw");
    }

    const stdout = std.fs.File.stdout().deprecatedWriter();
    try stdout.print("command: migrate-legacy\n", .{});
    try stdout.print("dry_run: {s}\n", .{if (query.dry_run) "1" else "0"});
    try stdout.print("migrated: {d}\n", .{state.nodes.len});
    try stdout.print("subscribe_nodes: {d}\n", .{stats.subscribe_nodes});
    try stdout.print("legacy_keys_removed: {d}\n", .{stats.legacy_keys_removed});
    try stdout.print("current: {s}\n", .{state.current_id});
    try stdout.print("failover: {s}\n", .{state.failover_id});
    try stdout.print("next_id: {d}\n", .{state.next_id});
}

fn clearSchema2NodeKeys(allocator: std.mem.Allocator, client: *SkipdClient) !void {
    const pairs = try client.listAlloc(allocator, "fss_node_");
    defer {
        for (pairs) |*pair| pair.deinit(allocator);
        allocator.free(pairs);
    }
    for (pairs) |pair| {
        try client.removeKey(allocator, pair.key);
    }
    try client.removeKey(allocator, "fss_node_order");
    try client.removeKey(allocator, "fss_node_current");
    try client.removeKey(allocator, "fss_node_current_identity");
    try client.removeKey(allocator, "fss_node_failover_backup");
    try client.removeKey(allocator, "fss_node_failover_identity");
    try client.removeKey(allocator, "fss_current_node_identity");
    try client.removeKey(allocator, "fss_failover_node_identity");
}

fn clearLegacyNodeKeys(allocator: std.mem.Allocator, client: *SkipdClient, pairs: []const DbPair) !usize {
    var removed: usize = 0;
    for (pairs) |pair| {
        if (parseLegacyNodeKey(pair.key) == null) continue;
        try client.removeKey(allocator, pair.key);
        removed += 1;
    }
    return removed;
}

fn parseLegacyNodeKey(key: []const u8) ?struct { id: []const u8, field: []const u8 } {
    if (!std.mem.startsWith(u8, key, "ssconf_basic_")) return null;
    const rest = key["ssconf_basic_".len..];
    const pos = std.mem.lastIndexOfScalar(u8, rest, '_') orelse return null;
    const field = rest[0..pos];
    const id = rest[pos + 1 ..];
    if (field.len == 0 or id.len == 0) return null;
    for (id) |ch| {
        if (!std.ascii.isDigit(ch)) return null;
    }
    return .{ .id = id, .field = field };
}

fn findOrCreateLegacyDraft(allocator: std.mem.Allocator, drafts: *std.ArrayList(LegacyNodeDraft), id: []const u8) !usize {
    for (drafts.items, 0..) |draft, idx| {
        if (std.mem.eql(u8, draft.id, id)) return idx;
    }
    try drafts.append(allocator, .{
        .id = try allocator.dupe(u8, id),
        .numeric_id = std.fmt.parseInt(usize, id, 10) catch 0,
        .fields = std.json.ObjectMap.init(allocator),
    });
    return drafts.items.len - 1;
}

fn putLegacyField(allocator: std.mem.Allocator, obj: *std.json.ObjectMap, field: []const u8, raw_value: []const u8) !void {
    if (raw_value.len == 0) return;
    const value = if (isLegacyB64Field(field))
        try decodeLegacyB64StringAlloc(allocator, field, raw_value)
    else
        try allocator.dupe(u8, raw_value);
    try obj.put(field, .{ .string = value });
}

fn decodeLegacyB64StringAlloc(allocator: std.mem.Allocator, field: []const u8, raw_value: []const u8) ![]u8 {
    const decoded = decodeBase64SmartAlloc(allocator, raw_value) catch return try allocator.dupe(u8, raw_value);
    if (!isLegacyJsonB64Field(field)) return decoded;
    var parsed = std.json.parseFromSlice(std.json.Value, allocator, decoded, .{}) catch |err| switch (err) {
        error.SyntaxError, error.UnexpectedEndOfInput => return decoded,
        else => return err,
    };
    defer parsed.deinit();
    allocator.free(decoded);
    return try renderCompactJsonAlloc(allocator, parsed.value);
}

fn isLegacyB64Field(field: []const u8) bool {
    return std.mem.eql(u8, field, "password") or
        std.mem.eql(u8, field, "naive_pass") or
        std.mem.eql(u8, field, "v2ray_json") or
        std.mem.eql(u8, field, "xray_json") or
        std.mem.eql(u8, field, "tuic_json");
}

fn isLegacyJsonB64Field(field: []const u8) bool {
    return std.mem.eql(u8, field, "v2ray_json") or
        std.mem.eql(u8, field, "xray_json") or
        std.mem.eql(u8, field, "tuic_json");
}

fn buildLegacyNodeJsonAlloc(allocator: std.mem.Allocator, arena: std.mem.Allocator, draft: *LegacyNodeDraft, source_meta_rows: []const SourceMetaRow, ts: u64, stats: *LegacyMigrationStats) ![]u8 {
    const node_type = try jsonGetStringAlloc(arena, &draft.fields, "type");
    const group = try jsonGetStringAlloc(arena, &draft.fields, "group");

    try normalizeLegacyBoolField(arena, &draft.fields, "v2ray_use_json");
    try normalizeLegacyBoolField(arena, &draft.fields, "v2ray_mux_enable");
    try normalizeLegacyBoolField(arena, &draft.fields, "v2ray_network_security_ai");
    try normalizeLegacyBoolField(arena, &draft.fields, "v2ray_network_security_alpn_h3");
    try normalizeLegacyBoolField(arena, &draft.fields, "v2ray_network_security_alpn_h2");
    try normalizeLegacyBoolField(arena, &draft.fields, "v2ray_network_security_alpn_http");
    try normalizeLegacyBoolField(arena, &draft.fields, "xray_use_json");
    try normalizeLegacyBoolField(arena, &draft.fields, "xray_network_security_ai");
    try normalizeLegacyBoolField(arena, &draft.fields, "xray_network_security_alpn_h3");
    try normalizeLegacyBoolField(arena, &draft.fields, "xray_network_security_alpn_h2");
    try normalizeLegacyBoolField(arena, &draft.fields, "xray_network_security_alpn_http");
    try normalizeLegacyBoolField(arena, &draft.fields, "xray_show");
    try normalizeLegacyBoolField(arena, &draft.fields, "trojan_ai");
    try normalizeLegacyBoolField(arena, &draft.fields, "trojan_alpn_h3");
    try normalizeLegacyBoolField(arena, &draft.fields, "trojan_alpn_h2");
    try normalizeLegacyBoolField(arena, &draft.fields, "trojan_alpn_http");
    try normalizeLegacyBoolField(arena, &draft.fields, "trojan_tfo");
    try normalizeLegacyBoolField(arena, &draft.fields, "hy2_ai");
    try normalizeLegacyBoolField(arena, &draft.fields, "hy2_tfo");
    try normalizeLegacyBoolField(arena, &draft.fields, "anytls_ai");
    try normalizeNodeDefaultFields(arena, &draft.fields);

    _ = draft.fields.orderedRemove("server_ip");
    _ = draft.fields.orderedRemove("latency");
    _ = draft.fields.orderedRemove("ping");
    if (std.mem.eql(u8, node_type, "4")) {
        const xray_prot = try jsonGetStringAlloc(arena, &draft.fields, "xray_prot");
        if (xray_prot.len == 0) try jsonPutString(arena, &draft.fields, "xray_prot", "vless");
    }

    try pruneLegacyNodeFields(arena, &draft.fields, node_type);

    const meta = findSourceMetaForGroup(group, source_meta_rows);
    try jsonPutInteger(&draft.fields, "_schema", 2);
    try jsonPutString(arena, &draft.fields, "_id", draft.id);
    try jsonPutInteger(&draft.fields, "_rev", 1);
    try jsonPutString(arena, &draft.fields, "_b64_mode", "raw");
    if (meta) |row| {
        try jsonPutString(arena, &draft.fields, "_source", "subscribe");
        try jsonPutString(arena, &draft.fields, "_profile_id", row.profile_id);
        try jsonPutString(arena, &draft.fields, "_airport_identity", row.airport_identity);
        try jsonPutString(arena, &draft.fields, "_source_scope", row.source_scope);
        try jsonPutString(arena, &draft.fields, "_source_url_hash", row.url_hash);
        stats.subscribe_nodes += 1;
    } else {
        try jsonPutString(arena, &draft.fields, "_source", "migration");
    }
    try jsonPutInteger(&draft.fields, "_updated_at", @as(i64, @intCast(ts)));
    try jsonPutInteger(&draft.fields, "_created_at", @as(i64, @intCast(ts)));
    try jsonPutString(arena, &draft.fields, "_migrated_from", draft.id);

    return try renderCompactJsonAlloc(allocator, .{ .object = draft.fields });
}

fn normalizeLegacyBoolField(allocator: std.mem.Allocator, obj: *std.json.ObjectMap, field: []const u8) !void {
    const value = try jsonGetStringAlloc(allocator, obj, field);
    try jsonPutString(allocator, obj, field, if (std.mem.eql(u8, value, "1")) "1" else "0");
}

fn normalizeLegacyDefaultField(allocator: std.mem.Allocator, obj: *std.json.ObjectMap, field: []const u8, default_value: []const u8) !void {
    const value = try jsonGetStringAlloc(allocator, obj, field);
    if (value.len == 0) try jsonPutString(allocator, obj, field, default_value);
}

fn normalizeNodeDefaultFields(allocator: std.mem.Allocator, obj: *std.json.ObjectMap) !void {
    const node_type = try jsonGetStringAlloc(allocator, obj, "type");
    const ss_obfs = try jsonGetStringAlloc(allocator, obj, "ss_obfs");
    const default_mode: []const u8 = if (std.mem.eql(u8, node_type, "6") or (std.mem.eql(u8, node_type, "0") and std.mem.eql(u8, ss_obfs, "tls"))) "2" else "7";
    try normalizeLegacyDefaultField(allocator, obj, "mode", default_mode);
    if (std.mem.eql(u8, node_type, "0")) {
        try normalizeLegacyDefaultField(allocator, obj, "ss_obfs", "0");
    } else if (std.mem.eql(u8, node_type, "1")) {
        try normalizeLegacyDefaultField(allocator, obj, "rss_protocol", "origin");
        try normalizeLegacyDefaultField(allocator, obj, "rss_obfs", "plain");
    } else if (std.mem.eql(u8, node_type, "3")) {
        try normalizeLegacyDefaultField(allocator, obj, "v2ray_alterid", "0");
        try normalizeLegacyDefaultField(allocator, obj, "v2ray_security", "auto");
        try normalizeLegacyDefaultField(allocator, obj, "v2ray_network", "tcp");
        try normalizeLegacyDefaultField(allocator, obj, "v2ray_headtype_tcp", "none");
        try normalizeLegacyDefaultField(allocator, obj, "v2ray_headtype_kcp", "none");
        try normalizeLegacyDefaultField(allocator, obj, "v2ray_headtype_quic", "none");
        try normalizeLegacyDefaultField(allocator, obj, "v2ray_grpc_mode", "multi");
        try normalizeLegacyDefaultField(allocator, obj, "v2ray_network_security", "none");
    } else if (std.mem.eql(u8, node_type, "4")) {
        try normalizeLegacyDefaultField(allocator, obj, "xray_alterid", "0");
        try normalizeLegacyDefaultField(allocator, obj, "xray_encryption", "none");
        try normalizeLegacyDefaultField(allocator, obj, "xray_network", "tcp");
        try normalizeLegacyDefaultField(allocator, obj, "xray_headtype_tcp", "none");
        try normalizeLegacyDefaultField(allocator, obj, "xray_headtype_kcp", "none");
        try normalizeLegacyDefaultField(allocator, obj, "xray_headtype_quic", "none");
        try normalizeLegacyDefaultField(allocator, obj, "xray_grpc_mode", "gun");
        try normalizeLegacyDefaultField(allocator, obj, "xray_xhttp_mode", "auto");
        try normalizeLegacyDefaultField(allocator, obj, "xray_network_security", "none");
    } else if (std.mem.eql(u8, node_type, "6")) {
        try normalizeLegacyDefaultField(allocator, obj, "naive_prot", "https");
    } else if (std.mem.eql(u8, node_type, "8")) {
        try normalizeLegacyDefaultField(allocator, obj, "hy2_obfs", "0");
    } else if (std.mem.eql(u8, node_type, "9")) {
        try normalizeLegacyDefaultField(allocator, obj, "anytls_ai", "0");
    }
}

fn pruneLegacyNodeFields(allocator: std.mem.Allocator, obj: *std.json.ObjectMap, node_type: []const u8) !void {
    var remove_keys = std.ArrayList([]const u8){};
    defer remove_keys.deinit(allocator);

    var it = obj.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (std.mem.startsWith(u8, key, "_") or keepLegacyCommonField(key) or keepLegacyTypeField(node_type, key)) continue;
        try remove_keys.append(allocator, key);
    }
    for (remove_keys.items) |key| {
        _ = obj.orderedRemove(key);
    }
}

fn keepLegacyCommonField(key: []const u8) bool {
    return std.mem.eql(u8, key, "group") or
        std.mem.eql(u8, key, "name") or
        std.mem.eql(u8, key, "mode") or
        std.mem.eql(u8, key, "type");
}

fn keepLegacyTypeField(node_type: []const u8, key: []const u8) bool {
    if (std.mem.eql(u8, node_type, "0")) {
        return stringIn(key, &.{ "server", "port", "method", "password", "ss_obfs", "ss_obfs_host" });
    }
    if (std.mem.eql(u8, node_type, "1")) {
        return stringIn(key, &.{ "server", "port", "method", "password", "rss_protocol", "rss_protocol_param", "rss_obfs", "rss_obfs_param" });
    }
    if (std.mem.eql(u8, node_type, "3")) {
        return stringIn(key, &.{ "server", "port", "v2ray_uuid", "v2ray_alterid", "v2ray_security", "v2ray_network", "v2ray_headtype_tcp", "v2ray_headtype_kcp", "v2ray_kcp_seed", "v2ray_headtype_quic", "v2ray_grpc_mode", "v2ray_grpc_authority", "v2ray_network_path", "v2ray_network_host", "v2ray_network_security", "v2ray_network_security_ai", "v2ray_network_security_alpn_h3", "v2ray_network_security_alpn_h2", "v2ray_network_security_alpn_http", "v2ray_network_security_sni", "v2ray_mux_concurrency", "v2ray_json", "v2ray_use_json", "v2ray_mux_enable" });
    }
    if (std.mem.eql(u8, node_type, "4")) {
        return stringIn(key, &.{ "server", "port", "xray_uuid", "xray_alterid", "xray_prot", "xray_encryption", "xray_flow", "xray_network", "xray_headtype_tcp", "xray_headtype_kcp", "xray_kcp_seed", "xray_headtype_quic", "xray_grpc_mode", "xray_grpc_authority", "xray_xhttp_mode", "xray_xhttp_extra", "xray_fm", "xray_network_path", "xray_network_host", "xray_network_security", "xray_network_security_ai", "xray_network_security_alpn_h3", "xray_network_security_alpn_h2", "xray_network_security_alpn_http", "xray_network_security_sni", "xray_pcs", "xray_vcn", "xray_fingerprint", "xray_publickey", "xray_shortid", "xray_spiderx", "xray_show", "xray_json", "xray_use_json" });
    }
    if (std.mem.eql(u8, node_type, "5")) {
        return stringIn(key, &.{ "server", "port", "trojan_ai", "trojan_uuid", "trojan_sni", "trojan_alpn_h3", "trojan_alpn_h2", "trojan_alpn_http", "trojan_pcs", "trojan_vcn", "trojan_tfo", "trojan_plugin", "trojan_obfs", "trojan_obfshost", "trojan_obfsuri" });
    }
    if (std.mem.eql(u8, node_type, "6")) {
        return stringIn(key, &.{ "naive_prot", "naive_server", "naive_port", "naive_user", "naive_pass" });
    }
    if (std.mem.eql(u8, node_type, "7")) {
        return std.mem.eql(u8, key, "tuic_json");
    }
    if (std.mem.eql(u8, node_type, "8")) {
        return stringIn(key, &.{ "hy2_server", "hy2_port", "hy2_hop_interval", "hy2_pass", "hy2_up", "hy2_dl", "hy2_obfs", "hy2_obfs_pass", "hy2_sni", "hy2_pcs", "hy2_vcn", "hy2_ai", "hy2_tfo", "hy2_cg", "hy2_fm" });
    }
    if (std.mem.eql(u8, node_type, "9")) {
        return stringIn(key, &.{ "anytls_server", "anytls_port", "anytls_pass", "anytls_sni", "anytls_no_reuse", "anytls_dial_timeout", "anytls_idle_check", "anytls_idle_timeout", "anytls_min_idle", "anytls_ai" });
    }
    if (std.mem.eql(u8, node_type, "10")) {
        return stringIn(key, &.{ "chain_relay_id", "chain_relay_identity", "chain_landing_id", "chain_landing_identity" });
    }
    return false;
}

fn stringIn(value: []const u8, items: []const []const u8) bool {
    for (items) |item| {
        if (std.mem.eql(u8, value, item)) return true;
    }
    return false;
}

fn loadSourceMetaRows(allocator: std.mem.Allocator, meta_path: ?[]const u8) ![]SourceMetaRow {
    const path = meta_path orelse return try allocator.alloc(SourceMetaRow, 0);
    const bytes = readInputCompatAlloc(allocator, path, false, max_skipd_frame) catch return try allocator.alloc(SourceMetaRow, 0);
    defer allocator.free(bytes);

    var rows = std.ArrayList(SourceMetaRow){};
    errdefer rows.deinit(allocator);
    var line_iter = std.mem.splitScalar(u8, bytes, '\n');
    while (line_iter.next()) |raw_line| {
        const line = std.mem.trimRight(u8, raw_line, "\r");
        if (line.len == 0) continue;
        var fields = std.mem.splitScalar(u8, line, '\t');
        const tag = fields.next() orelse continue;
        const profile_id = fields.next() orelse "";
        const airport_identity = fields.next() orelse "";
        const source_scope = fields.next() orelse "";
        const url_hash = fields.next() orelse "";
        const group_label = fields.next() orelse "";
        if (tag.len == 0) continue;
        try rows.append(allocator, .{
            .tag = try allocator.dupe(u8, tag),
            .profile_id = try allocator.dupe(u8, profile_id),
            .airport_identity = try allocator.dupe(u8, airport_identity),
            .source_scope = try allocator.dupe(u8, source_scope),
            .url_hash = try allocator.dupe(u8, url_hash),
            .group_label = try allocator.dupe(u8, group_label),
        });
    }
    return try rows.toOwnedSlice(allocator);
}

fn findSourceMetaForGroup(group: []const u8, rows: []const SourceMetaRow) ?SourceMetaRow {
    if (group.len == 0) return null;
    var exact_group_match: ?SourceMetaRow = null;
    var exact_group_count: usize = 0;
    for (rows) |row| {
        if (row.group_label.len == 0 or !std.mem.eql(u8, row.group_label, group)) continue;
        exact_group_match = row;
        exact_group_count += 1;
    }
    if (exact_group_count == 1) return exact_group_match;

    if (splitGroupSuffix(group)) |parts| {
        for (rows) |row| {
            if (std.mem.eql(u8, row.tag, parts.suffix)) return row;
        }
        var group_match: ?SourceMetaRow = null;
        var count: usize = 0;
        for (rows) |row| {
            if (row.group_label.len == 0 or !std.mem.eql(u8, row.group_label, parts.base)) continue;
            group_match = row;
            count += 1;
        }
        if (count == 1) return group_match;
    }
    return null;
}

fn resolveLegacyReferenceId(nodes: []const NodeRecord, candidate: ?[]const u8, fallback_first: bool) []const u8 {
    if (candidate) |value| {
        if (value.len > 0 and findNodeIndexById(nodes, value) != null) return value;
    }
    if (fallback_first and nodes.len > 0) return nodes[0].id;
    return "";
}

fn lessThanLegacyDraftId(_: void, lhs: LegacyNodeDraft, rhs: LegacyNodeDraft) bool {
    return lhs.numeric_id < rhs.numeric_id;
}

fn loadSchema2Nodes(allocator: std.mem.Allocator, socket_path: []const u8) ![]NodeRecord {
    var client = try SkipdClient.connect(socket_path);
    defer client.deinit();

    const schema_value = try client.getAlloc(allocator, "fss_data_schema");
    defer if (schema_value) |value| allocator.free(value);
    if (schema_value == null or !std.mem.eql(u8, schema_value.?, "2")) {
        return error.UnsupportedSchema;
    }

    const order_csv = try client.getAlloc(allocator, "fss_node_order");
    defer if (order_csv) |value| allocator.free(value);

    const pairs = try client.listAlloc(allocator, "fss_node_");
    defer {
        for (pairs) |*pair| pair.deinit(allocator);
        allocator.free(pairs);
    }

    var nodes = std.ArrayList(NodeRecord){};
    errdefer {
        for (nodes.items) |*node| node.deinit(allocator);
        nodes.deinit(allocator);
    }

    for (pairs) |pair| {
        if (!isNumericNodeKey(pair.key)) continue;
        try nodes.append(allocator, try parseNodeRecord(allocator, pair.key, pair.value));
    }

    return try reorderNodeRecordsAlloc(allocator, nodes.items, order_csv);
}

fn loadSchema2NodeById(allocator: std.mem.Allocator, socket_path: []const u8, node_id: []const u8) !NodeRecord {
    var client = try SkipdClient.connect(socket_path);
    defer client.deinit();

    const schema_value = try client.getAlloc(allocator, "fss_data_schema");
    defer if (schema_value) |value| allocator.free(value);
    if (schema_value == null or !std.mem.eql(u8, schema_value.?, "2")) {
        return error.UnsupportedSchema;
    }

    const key = try std.fmt.allocPrint(allocator, "fss_node_{s}", .{node_id});
    defer allocator.free(key);
    const encoded_value = try client.getAlloc(allocator, key);
    defer if (encoded_value) |value| allocator.free(value);
    if (encoded_value == null) return error.InvalidArguments;
    return parseNodeRecord(allocator, key, encoded_value.?);
}

fn loadSchema2State(allocator: std.mem.Allocator, socket_path: []const u8) !SchemaState {
    var client = try SkipdClient.connect(socket_path);
    defer client.deinit();

    const schema_value = try client.getAlloc(allocator, "fss_data_schema");
    defer if (schema_value) |value| allocator.free(value);
    if (schema_value == null or !std.mem.eql(u8, schema_value.?, "2")) {
        return error.UnsupportedSchema;
    }

    const order_csv = try client.getAlloc(allocator, "fss_node_order");
    defer if (order_csv) |value| allocator.free(value);

    const pairs = try client.listAlloc(allocator, "fss_node_");
    defer {
        for (pairs) |*pair| pair.deinit(allocator);
        allocator.free(pairs);
    }

    var nodes = std.ArrayList(NodeRecord){};
    errdefer {
        for (nodes.items) |*node| node.deinit(allocator);
        nodes.deinit(allocator);
    }
    for (pairs) |pair| {
        if (!isNumericNodeKey(pair.key)) continue;
        try nodes.append(allocator, try parseNodeRecord(allocator, pair.key, pair.value));
    }

    const reordered = try reorderNodeRecordsAlloc(allocator, nodes.items, order_csv);
    const current_id = try dupOrEmpty(allocator, try client.getAlloc(allocator, "fss_node_current"));
    const current_identity = try dupOrEmpty(allocator, try client.getAlloc(allocator, "fss_node_current_identity"));
    const failover_id = try dupOrEmpty(allocator, try client.getAlloc(allocator, "fss_node_failover_backup"));
    const failover_identity = try dupOrEmpty(allocator, try client.getAlloc(allocator, "fss_node_failover_identity"));
    const next_id_value = try client.getAlloc(allocator, "fss_node_next_id");
    defer if (next_id_value) |value| allocator.free(value);

    const computed_next_id = computeNextId(reordered);
    const resolved_next_id = if (next_id_value) |value| blk: {
        const parsed = parsePositiveInt(value) catch break :blk computed_next_id;
        break :blk @max(parsed, computed_next_id);
    } else computed_next_id;

    return .{
        .nodes = reordered,
        .current_id = current_id,
        .current_identity = current_identity,
        .failover_id = failover_id,
        .failover_identity = failover_identity,
        .next_id = resolved_next_id,
    };
}

fn dupOrEmpty(allocator: std.mem.Allocator, value: ?[]u8) ![]u8 {
    defer if (value) |buf| allocator.free(buf);
    return try allocator.dupe(u8, if (value) |buf| buf else "");
}

fn parsePositiveInt(raw: []const u8) !usize {
    const trimmed = std.mem.trim(u8, raw, " \t\r\n");
    if (trimmed.len == 0) return error.InvalidInteger;
    return try std.fmt.parseInt(usize, trimmed, 10);
}

fn computeNextId(nodes: []const NodeRecord) usize {
    var max_id: usize = 0;
    for (nodes) |node| {
        const value = std.fmt.parseInt(usize, node.id, 10) catch continue;
        if (value > max_id) max_id = value;
    }
    return max_id + 1;
}

fn nowMs() u64 {
    return @as(u64, @intCast(std.time.milliTimestamp()));
}

fn findNodeIndexById(nodes: []const NodeRecord, id: []const u8) ?usize {
    for (nodes, 0..) |node, idx| {
        if (std.mem.eql(u8, node.id, id)) return idx;
    }
    return null;
}

fn findNodeIndexByIdentity(nodes: []const NodeRecord, identity: []const u8) ?usize {
    for (nodes, 0..) |node, idx| {
        if (std.mem.eql(u8, node.identity, identity)) return idx;
    }
    return null;
}

fn findNodeIndexByRawJson(nodes: []const NodeRecord, raw_json: []const u8) ?usize {
    for (nodes, 0..) |node, idx| {
        if (std.mem.eql(u8, node.raw_json, raw_json)) return idx;
    }
    return null;
}

fn findUniqueNodeIndexByPrimary(nodes: []const NodeRecord, primary: []const u8) ?usize {
    var found: ?usize = null;
    for (nodes, 0..) |node, idx| {
        if (!std.mem.eql(u8, node.identity_primary, primary)) continue;
        if (found != null) return null;
        found = idx;
    }
    return found;
}

fn findUniqueNodeIndexByScopeSecondary(nodes: []const NodeRecord, source_scope: []const u8, secondary: []const u8) ?usize {
    var found: ?usize = null;
    for (nodes, 0..) |node, idx| {
        if (!std.mem.eql(u8, node.source_scope, source_scope)) continue;
        if (!std.mem.eql(u8, node.identity_secondary, secondary)) continue;
        if (found != null) return null;
        found = idx;
    }
    return found;
}

fn findUniqueNodeIndexByProfileSecondary(nodes: []const NodeRecord, profile_id: []const u8, secondary: []const u8) ?usize {
    if (profile_id.len == 0 or secondary.len == 0) return null;
    var found: ?usize = null;
    for (nodes, 0..) |node, idx| {
        if (!std.mem.eql(u8, node.profile_id, profile_id)) continue;
        if (!std.mem.eql(u8, node.identity_secondary, secondary)) continue;
        if (found != null) return null;
        found = idx;
    }
    return found;
}

fn findUniqueNodeIndexByProfileName(nodes: []const NodeRecord, profile_id: []const u8, name: []const u8) ?usize {
    if (profile_id.len == 0 or name.len == 0) return null;
    var found: ?usize = null;
    for (nodes, 0..) |node, idx| {
        if (!std.mem.eql(u8, node.profile_id, profile_id)) continue;
        if (!std.mem.eql(u8, node.name, name)) continue;
        if (found != null) return null;
        found = idx;
    }
    return found;
}

fn resolveReusableNodeIndex(nodes: []const NodeRecord, hints: ImportHints) ?usize {
    if (hints.preferred_id) |value| {
        if (findNodeIndexById(nodes, value)) |idx| return idx;
    }
    if (hints.identity) |value| {
        if (findNodeIndexByIdentity(nodes, value)) |idx| return idx;
    }
    if (hints.profile_id.len > 0) {
        if (hints.name.len > 0) {
            if (findUniqueNodeIndexByProfileName(nodes, hints.profile_id, hints.name)) |idx| return idx;
        }
        if (hints.identity_secondary) |secondary| {
            if (findUniqueNodeIndexByProfileSecondary(nodes, hints.profile_id, secondary)) |idx| return idx;
        }
    }
    if (hints.source_scope) |scope| {
        if (hints.identity_secondary) |secondary| {
            if (findUniqueNodeIndexByScopeSecondary(nodes, scope, secondary)) |idx| return idx;
        }
    }
    if (hints.identity_primary) |primary| {
        if (findUniqueNodeIndexByPrimary(nodes, primary)) |idx| return idx;
    }
    return null;
}

fn readStreamCompatAlloc(allocator: std.mem.Allocator, file: std.fs.File, max_bytes: usize) ![]u8 {
    var list = std.ArrayList(u8){};
    defer list.deinit(allocator);

    var buf: [4096]u8 = undefined;
    while (true) {
        const n = try file.read(&buf);
        if (n == 0) break;
        if (list.items.len + n > max_bytes) return error.FileTooBig;
        try list.appendSlice(allocator, buf[0..n]);
    }

    return try list.toOwnedSlice(allocator);
}

fn readInputCompatAlloc(allocator: std.mem.Allocator, input_path: ?[]const u8, use_stdin: bool, max_bytes: usize) ![]u8 {
    if (use_stdin or input_path == null) {
        return try readStreamCompatAlloc(allocator, std.fs.File.stdin(), max_bytes);
    }
    const file = try std.fs.cwd().openFile(input_path.?, .{});
    defer file.close();
    return try readStreamCompatAlloc(allocator, file, max_bytes);
}

fn runShuntProfile(allocator: std.mem.Allocator, query: QueryOptions, command: Command) !void {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const data = readInputCompatAlloc(allocator, query.input, query.stdin_input, shunt_profile.max_input);
    defer if (data) |bytes| allocator.free(bytes) else |_| {};
    if (command == .shunt_digest) {
        const hash = try @import("shunt_migration.zig").digest(arena.allocator(), try data);
        return std.fs.File.stdout().deprecatedWriter().print("{s}\n", .{hash[7..]});
    }
    const document: shunt_profile.Document = if (data) |bytes|
        shunt_profile.readDocument(arena.allocator(), bytes) catch
            .{ .failure = shunt_profile.Result.failure(.@"error", "memory", "读取资源不足") }
    else |err|
        .{ .failure = switch (err) {
            error.FileNotFound => shunt_profile.Result.failure(.not_initialized, "missing_file", "档案尚未初始化"),
            error.FileTooBig => shunt_profile.Result.failure(.@"error", "too_large", "档案超出读取上限"),
            else => shunt_profile.Result.failure(.@"error", "read_error", "无法读取档案"),
        } };

    var buffer: [4096]u8 = undefined;
    var output = std.fs.File.stdout().writerStreaming(&buffer);
    if ((command == .shunt_preview or command == .shunt_confirm or command == .shunt_trace) and document == .value) {
        const ok = try shunt_preview.run(arena.allocator(), document.value, &output.interface, switch (command) {
            .shunt_preview => .preview,
            .shunt_confirm => .confirm,
            .shunt_trace => .trace,
            else => unreachable,
        });
        try output.interface.flush();
        if (!ok) return error.ProfileRejected;
        return;
    }
    if ((command == .shunt_tcp or command == .shunt_udp or command == .shunt_dual) and document == .value) {
        const render = switch (command) {
            .shunt_tcp => &shunt_tcp.run,
            .shunt_udp => &shunt_udp.run,
            .shunt_dual => &shunt_dual.run,
            else => unreachable,
        };
        const ok = try render(arena.allocator(), document.value, query.output_dir.?, &output.interface);
        try output.interface.flush();
        if (!ok) return error.ProfileRejected;
        return;
    }
    if (command == .shunt_request) {
        if (document != .value) return error.InvalidRequest;
        try @import("shunt_request.zig").check(arena.allocator(), try data, document.value, &output.interface);
        try output.interface.flush();
        return;
    }
    if (command == .shunt_journal) {
        if (document != .value) return error.ProfileRejected;
        try shunt_journal.run(arena.allocator(), document.value, query.output_dir.?, &output.interface);
        try output.interface.flush();
        return;
    }
    if (command == .shunt_ondemand and document == .value) {
        const ok = try shunt_ondemand.run(arena.allocator(), document.value, query.output_dir.?, query.bin_dir orelse "/koolshare/bin", query.dat_dir orelse "/koolshare/ss/rules_ng2/dat", &output.interface);
        try output.interface.flush();
        if (!ok) return error.ProfileRejected;
        return;
    }
    if ((command == .shunt_runtime or command == .shunt_bundle) and document == .value) {
        const ok = try shunt_runtime.run(arena.allocator(), document.value, query.output_dir.?, query.bin_dir orelse "/koolshare/bin", if (command == .shunt_bundle) query.dat_dir orelse "/koolshare/ss/rules_ng2/dat" else null, &output.interface);
        try output.interface.flush();
        if (!ok) return error.ProfileRejected;
        return;
    }
    if ((command == .shunt_xray or command == .shunt_cold) and document == .value) {
        const ok = try shunt_xray.run(arena.allocator(), document.value, query.output_dir.?, &output.interface, command == .shunt_cold);
        try output.interface.flush();
        if (!ok) return error.ProfileRejected;
        return;
    }
    if (command == .shunt_plan and document == .value) {
        const ok = try shunt_plan.run(arena.allocator(), document.value, &output.interface);
        try output.interface.flush();
        if (!ok) return error.ProfileRejected;
        return;
    }
    if (command == .shunt_profile_migrate and document == .value) {
        const ok = try shunt_migration.run(arena.allocator(), try data, document.value, query.output_dir.?, &output.interface);
        try output.interface.flush();
        if (!ok) return error.ProfileRejected;
        return;
    }
    if (command == .shunt_legacy_acl) {
        const rejected = switch (document) {
            .failure => |failure| failure,
            .value => |value| if (shunt_legacy_acl.inspect(arena.allocator(), value)) |acl| {
                try std.json.Stringify.value(acl, .{}, &output.interface);
                try output.interface.writeByte('\n');
                try output.interface.flush();
                return;
            } else |err| shunt_legacy_acl.failure(err),
        };
        try rejected.write(&output.interface);
        try output.interface.flush();
        return error.ProfileRejected;
    }
    const result: shunt_resolver.Result = switch (document) {
        .failure => |failure| .{ .validation = failure },
        .value => |value| if (command == .shunt_profile_validate)
            .{ .validation = shunt_profile.validateValue(arena.allocator(), value) catch
                shunt_profile.Result.failure(.@"error", "memory", "校验资源不足") }
        else
            shunt_resolver.resolve(arena.allocator(), value) catch |err| .{ .validation = switch (err) {
                error.OutOfMemory => shunt_profile.Result.failure(.@"error", "memory", "解析资源不足"),
                error.TooLarge => shunt_profile.Result.failure(.@"error", "too_large", "引用结果超过容量限制"),
                else => shunt_profile.Result.failure(.corrupted, "invalid_catalog", "节点、预设目录或解析上下文无效"),
            } },
    };
    const ok = try result.write(&output.interface);
    try output.interface.flush();
    if (!ok) return error.ProfileRejected;
}

test "preview, confirmation and trace accept snapshot input only" {
    for ([_][]const u8{ "shunt-preview", "shunt-confirm", "shunt-trace" }) |cmd| {
        try std.testing.expect((try parseArgs(&.{ "node-tool", cmd, "--stdin" })).query.stdin_input);
        try std.testing.expectEqualStrings("draft 2.json", (try parseArgs(&.{ "node-tool", cmd, "--file", "draft 2.json" })).query.input.?);
        for ([_][]const u8{ "--socket", "--output", "--output-dir", "--plan", "--source" }) |option|
            try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", cmd, option, "unused" }));
        try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", cmd, "--file", "file", "--stdin" }));
    }
}

test "shunt-plan accepts only snapshot input" {
    const cmd = "shunt-plan";
    try std.testing.expect((try parseArgs(&.{ "node-tool", cmd })).query.stdin_input);
    try std.testing.expectEqualStrings("x y", (try parseArgs(&.{ "node-tool", cmd, "--file", "x y" })).query.input.?);
    for ([_][]const u8{ "--output-dir", "--output", "--socket", "--plan" }) |option| {
        try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", cmd, option, "/tmp/not-used" }));
    }
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", cmd, "--stdin", "--file", "test" }));
}

test "migration accepts exactly one temporary destination and has no live options" {
    const cmd = "shunt-profile-migrate";
    const args = (try parseArgs(&.{ "node-tool", cmd, "--output-dir", "/tmp/new", "--file", "test input" })).query;
    try std.testing.expectEqualStrings("/tmp/new", args.output_dir.?);
    try std.testing.expectEqualStrings("test input", args.input.?);
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", cmd, "--stdin" }));
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", cmd, "--output-dir", "/tmp/a", "--output-dir", "/tmp/b" }));
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", cmd, "--output-dir", "/tmp/a", "--socket", "skipd" }));
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", cmd, "--file", "a", "--output-dir", "/tmp/a", "--stdin" }));
}

test "shunt-profile-validate input is unambiguous" {
    try std.testing.expect((try parseArgs(&.{ "node-tool", "shunt-profile-resolve" })).query.stdin_input);
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", "shunt-profile-resolve", "--socket", "bad" }));
    try std.testing.expect((try parseArgs(&.{ "node-tool", "shunt-profile-validate" })).query.stdin_input);
    try std.testing.expectEqualStrings("a b", (try parseArgs(&.{ "node-tool", "shunt-profile-validate", "--file", "a b" })).query.input.?);
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", "shunt-profile-validate", "--stdin", "--file", "a" }));
    try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "node-tool", "shunt-profile-validate", "--output", "a" }));
}

test {
    _ = shunt_profile;
    _ = shunt_resolver;
    _ = shunt_legacy_acl;
    _ = shunt_migration;
    _ = shunt_plan;
    _ = shunt_xray;
    _ = shunt_runtime;
    _ = shunt_tcp;
    _ = shunt_udp;
    _ = shunt_dual;
    _ = shunt_ondemand;
    _ = shunt_journal;
    _ = shunt_preview;
    _ = @import("shunt_migration_files.zig");
    _ = @import("shunt_migrate_demo.zig");
    _ = @import("shunt_migrate_rules.zig");
    _ = @import("shunt_presets.zig");
}

fn writeSchema2State(allocator: std.mem.Allocator, socket_path: []const u8, old_nodes: []const NodeRecord, state: *SchemaState) !void {
    var client = try SkipdClient.connect(socket_path);
    defer client.deinit();

    const old_order_csv = try joinNodeOrderCsvAlloc(allocator, old_nodes);
    defer allocator.free(old_order_csv);
    try reconcileReferenceState(allocator, state, old_nodes);
    const new_order_csv = try joinNodeOrderCsvAlloc(allocator, state.nodes);
    defer allocator.free(new_order_csv);

    var node_data_changed = false;

    for (old_nodes) |old_node| {
        if (findNodeIndexById(state.nodes, old_node.id) == null) {
            const key = try std.fmt.allocPrint(allocator, "fss_node_{s}", .{old_node.id});
            defer allocator.free(key);
            try client.removeKey(allocator, key);
            node_data_changed = true;
        }
    }

    for (state.nodes) |node| {
        if (findNodeIndexById(old_nodes, node.id)) |idx| {
            if (std.mem.eql(u8, old_nodes[idx].raw_json, node.raw_json)) continue;
        }
        const key = try std.fmt.allocPrint(allocator, "fss_node_{s}", .{node.id});
        defer allocator.free(key);
        const encoded = try encodeBase64StandardAlloc(allocator, node.raw_json);
        defer allocator.free(encoded);
        try client.setValue(allocator, key, encoded);
        node_data_changed = true;
    }

    const order_changed = !std.mem.eql(u8, old_order_csv, new_order_csv);
    if (order_changed) {
        if (new_order_csv.len > 0) {
            try client.setValue(allocator, "fss_node_order", new_order_csv);
        } else {
            try client.removeKey(allocator, "fss_node_order");
        }
    }

    const new_next_id = computeNextId(state.nodes);
    const next_id_str = try std.fmt.allocPrint(allocator, "{d}", .{new_next_id});
    defer allocator.free(next_id_str);
    const stored_next_id = try client.getAlloc(allocator, "fss_node_next_id");
    defer if (stored_next_id) |value| allocator.free(value);
    const stored_next_id_trimmed = if (stored_next_id) |value| std.mem.trim(u8, value, " \t\r\n") else "";
    if (!std.mem.eql(u8, stored_next_id_trimmed, next_id_str)) {
        try client.setValue(allocator, "fss_node_next_id", next_id_str);
    }
    state.next_id = new_next_id;
    try client.setChanged(allocator, "fss_data_schema", "2");

    if (node_data_changed or order_changed) {
        const ts = nowMs();
        const ts_str = try std.fmt.allocPrint(allocator, "{d}", .{ts});
        defer allocator.free(ts_str);
        try client.setValue(allocator, "fss_node_catalog_ts", ts_str);
        try client.setValue(allocator, "fss_node_config_ts", ts_str);
    }

    try client.setChanged(allocator, "fss_node_current_identity", state.current_identity);
    try client.setChanged(allocator, "fss_node_current", state.current_id);
    try client.setChanged(allocator, "ssconf_basic_node", state.current_id);
    try client.setChanged(allocator, "fss_node_failover_identity", state.failover_identity);
    try client.setChanged(allocator, "fss_node_failover_backup", state.failover_id);
    try client.setChanged(allocator, "ss_failover_s4_3", state.failover_id);
}

// Numeric IDs can be reused during an import or compaction. A recorded
// identity is authoritative; never pick the first of several candidates.
fn boundIndex(nodes: []const NodeRecord, id: []const u8, identity: []const u8) ?usize {
    const pair = if (id.len > 0) findNodeIndexById(nodes, id) else null;
    if (identity.len == 0) return pair;
    if (pair) |idx| if (std.mem.eql(u8, nodes[idx].identity, identity)) return idx;
    var match: ?usize = null;
    for (nodes, 0..) |n, idx| {
        if (!std.mem.eql(u8, n.identity, identity)) continue;
        if (match != null) return null;
        match = idx;
    }
    return match;
}

fn selectionIndex(allocator: std.mem.Allocator, old: []const NodeRecord, nodes: []const NodeRecord, id: []const u8, identity: []const u8) !?usize {
    if (boundIndex(nodes, id, identity)) |idx| return idx;
    if (identity.len == 0 or findNodeIndexByIdentity(nodes, identity) != null) return null;
    const from = boundIndex(old, "", identity) orelse return null;
    const to = findNodeIndexById(nodes, id) orelse return null;
    if (!std.mem.eql(u8, old[from].id, id) or nodes[to].identity.len == 0 or
        boundIndex(nodes, "", nodes[to].identity) == null or findNodeIndexByIdentity(old, nodes[to].identity) != null) return null;
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const before = try std.json.parseFromSliceLeaky(std.json.Value, a, old[from].raw_json, .{});
    const after = try std.json.parseFromSliceLeaky(std.json.Value, a, nodes[to].raw_json, .{});
    return if (try @import("shunt_catalog.zig").sniOnly(a, before, after)) to else null;
}

fn anchorSelection(a: std.mem.Allocator, old: []const NodeRecord, id: []const u8, identity: *[]u8) !void {
    if (id.len == 0 or identity.*.len != 0) return;
    const idx = findNodeIndexById(old, id) orelse return;
    try replaceOwnedString(a, identity, old[idx].identity);
}

fn reconcileReferenceState(allocator: std.mem.Allocator, state: *SchemaState, old_nodes: []const NodeRecord) !void {
    try anchorSelection(allocator, old_nodes, state.current_id, &state.current_identity);
    try anchorSelection(allocator, old_nodes, state.failover_id, &state.failover_identity);
    const first_install = state.current_id.len == 0 and state.current_identity.len == 0 and state.nodes.len > 0;
    const current = if (first_install) @as(?usize, 0) else try selectionIndex(allocator, old_nodes, state.nodes, state.current_id, state.current_identity);
    if (current) |idx| {
        try replaceOwnedString(allocator, &state.current_id, state.nodes[idx].id);
        try replaceOwnedString(allocator, &state.current_identity, state.nodes[idx].identity);
    } else {
        // Keep the proof for a later recovery; old clients must not use the number.
        try replaceOwnedString(allocator, &state.current_id, "");
    }
    if (try selectionIndex(allocator, old_nodes, state.nodes, state.failover_id, state.failover_identity)) |idx| {
        try replaceOwnedString(allocator, &state.failover_id, state.nodes[idx].id);
        try replaceOwnedString(allocator, &state.failover_identity, state.nodes[idx].identity);
    } else {
        try replaceOwnedString(allocator, &state.failover_id, "");
    }
}

fn replaceOwnedString(allocator: std.mem.Allocator, target: *[]u8, value: []const u8) !void {
    allocator.free(target.*);
    target.* = try allocator.dupe(u8, value);
}

fn joinNodeOrderCsvAlloc(allocator: std.mem.Allocator, nodes: []const NodeRecord) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    for (nodes, 0..) |node, idx| {
        if (idx > 0) try writer.writeByte(',');
        try writer.writeAll(node.id);
    }
    return try out.toOwnedSlice(allocator);
}

fn resolveMutationMode(raw: ?[]const u8) MutationMode {
    const value = raw orelse "append";
    if (std.ascii.eqlIgnoreCase(value, "replace")) return .replace;
    return .append;
}

fn cloneNodeSlice(allocator: std.mem.Allocator, nodes: []const NodeRecord) ![]NodeRecord {
    var out = std.ArrayList(NodeRecord){};
    errdefer {
        for (out.items) |*node| node.deinit(allocator);
        out.deinit(allocator);
    }
    for (nodes) |node| {
        try out.append(allocator, .{
            .id = try allocator.dupe(u8, node.id),
            .type_id = try allocator.dupe(u8, node.type_id),
            .protocol = try allocator.dupe(u8, node.protocol),
            .protocol_label = try allocator.dupe(u8, node.protocol_label),
            .name = try allocator.dupe(u8, node.name),
            .group = try allocator.dupe(u8, node.group),
            .source = try allocator.dupe(u8, node.source),
            .source_tag = try allocator.dupe(u8, node.source_tag),
            .profile_id = try allocator.dupe(u8, node.profile_id),
            .airport_identity = try allocator.dupe(u8, node.airport_identity),
            .source_scope = try allocator.dupe(u8, node.source_scope),
            .source_url_hash = try allocator.dupe(u8, node.source_url_hash),
            .identity = try allocator.dupe(u8, node.identity),
            .identity_primary = try allocator.dupe(u8, node.identity_primary),
            .identity_secondary = try allocator.dupe(u8, node.identity_secondary),
            .server = try allocator.dupe(u8, node.server),
            .port = try allocator.dupe(u8, node.port),
            .server_ip = try allocator.dupe(u8, node.server_ip),
            .latency = try allocator.dupe(u8, node.latency),
            .ping = try allocator.dupe(u8, node.ping),
            .schema = node.schema,
            .rev = node.rev,
            .created_at = node.created_at,
            .updated_at = node.updated_at,
            .retired_transport = node.retired_transport,
            .raw_json = try allocator.dupe(u8, node.raw_json),
        });
    }
    return try out.toOwnedSlice(allocator);
}

fn cloneSchemaState(allocator: std.mem.Allocator, state: SchemaState) !SchemaState {
    return .{
        .nodes = try cloneNodeSlice(allocator, state.nodes),
        .current_id = try allocator.dupe(u8, state.current_id),
        .current_identity = try allocator.dupe(u8, state.current_identity),
        .failover_id = try allocator.dupe(u8, state.failover_id),
        .failover_identity = try allocator.dupe(u8, state.failover_identity),
        .next_id = state.next_id,
    };
}

fn freeStringSlice(allocator: std.mem.Allocator, items: [][]u8) void {
    for (items) |item| allocator.free(item);
    allocator.free(items);
}

fn parseInputJsonDocumentsAlloc(allocator: std.mem.Allocator, input_bytes: []const u8) ![][]u8 {
    const trimmed = std.mem.trim(u8, input_bytes, " \t\r\n");
    if (trimmed.len == 0) return error.InvalidArguments;

    if (try parseInputAsWholeJsonAlloc(allocator, trimmed)) |docs| {
        return docs;
    }
    return try parseInputAsJsonLinesAlloc(allocator, trimmed);
}

fn parseInputAsWholeJsonAlloc(allocator: std.mem.Allocator, input_bytes: []const u8) !?[][]u8 {
    var parsed = std.json.parseFromSlice(std.json.Value, allocator, input_bytes, .{}) catch return null;
    defer parsed.deinit();

    switch (parsed.value) {
        .object => {
            const rendered = try renderCompactJsonAlloc(allocator, parsed.value);
            errdefer allocator.free(rendered);
            const docs = try allocator.alloc([]u8, 1);
            docs[0] = rendered;
            return docs;
        },
        .array => |arr| {
            var docs = std.ArrayList([]u8){};
            errdefer {
                for (docs.items) |doc| allocator.free(doc);
                docs.deinit(allocator);
            }
            for (arr.items) |item| {
                if (item != .object) return error.InvalidArguments;
                try docs.append(allocator, try renderCompactJsonAlloc(allocator, item));
            }
            return try docs.toOwnedSlice(allocator);
        },
        else => return error.InvalidArguments,
    }
}

fn parseInputAsJsonLinesAlloc(allocator: std.mem.Allocator, input_bytes: []const u8) ![][]u8 {
    var docs = std.ArrayList([]u8){};
    errdefer {
        for (docs.items) |doc| allocator.free(doc);
        docs.deinit(allocator);
    }

    var lines = std.mem.splitScalar(u8, input_bytes, '\n');
    while (lines.next()) |line_raw| {
        const line = std.mem.trim(u8, line_raw, " \t\r\n");
        if (line.len == 0) continue;
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, line, .{});
        defer parsed.deinit();
        if (parsed.value != .object) return error.InvalidArguments;
        try docs.append(allocator, try renderCompactJsonAlloc(allocator, parsed.value));
    }

    if (docs.items.len == 0) return error.InvalidArguments;
    return try docs.toOwnedSlice(allocator);
}

fn renderCompactJsonAlloc(allocator: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return try std.json.Stringify.valueAlloc(allocator, value, .{});
}

fn stripNullJsonValue(allocator: std.mem.Allocator, value: *std.json.Value) !void {
    switch (value.*) {
        .object => |*obj| {
            var remove_keys = std.ArrayList([]const u8){};
            defer remove_keys.deinit(allocator);

            var it = obj.iterator();
            while (it.next()) |entry| {
                try stripNullJsonValue(allocator, entry.value_ptr);
                if (entry.value_ptr.* == .null) {
                    try remove_keys.append(allocator, entry.key_ptr.*);
                }
            }

            for (remove_keys.items) |key| {
                _ = obj.orderedRemove(key);
            }
        },
        .array => |*arr| {
            for (arr.items) |*item| {
                try stripNullJsonValue(allocator, item);
            }
        },
        else => {},
    }
}

fn putXrayFormObject(arena: std.mem.Allocator, parent: *std.json.Value, key: []const u8, raw: ?[]const u8) !void {
    const text = raw orelse return;
    if (text.len == 0) return;
    const value = try std.json.parseFromSliceLeaky(std.json.Value, arena, text, .{});
    if (value != .object) return error.InvalidXrayFormObject;
    try parent.object.put(key, value);
}

fn writePrettyJsonStripNullsFile(runtime_cfg: WebtestRuntimeConfig, allocator: std.mem.Allocator, path: []const u8, content: []const u8) !void {
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, content, .{});
    defer parsed.deinit();
    try stripNullJsonValue(allocator, &parsed.value);

    const pretty = try std.json.Stringify.valueAlloc(allocator, parsed.value, .{ .whitespace = .indent_2 });
    defer allocator.free(pretty);
    const with_newline = try std.fmt.allocPrint(allocator, "{s}\n", .{pretty});
    defer allocator.free(with_newline);
    try runtime_cfg.emit(allocator, path, with_newline);
}

fn wrapUserOutboundJsonAlloc(allocator: std.mem.Allocator, user_json: []const u8, target_addr: []const u8, tag_name: []const u8) !?[]u8 {
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const trimmed = std.mem.trim(u8, user_json, " \t\r\n");
    if (trimmed.len == 0) return null;
    const json_src = if (trimmed[0] == '{')
        trimmed
    else
        decodeBase64SmartAlloc(arena, trimmed) catch trimmed;

    var parsed = std.json.parseFromSlice(std.json.Value, arena, json_src, .{}) catch |err| switch (err) {
        error.SyntaxError, error.UnexpectedEndOfInput, error.InvalidCharacter, error.UnexpectedToken => return null,
        else => return err,
    };
    const root = &parsed.value;
    if (root.* != .object) return null;

    var outbound_ptr: ?*std.json.Value = null;
    if (root.object.getPtr("outbound")) |value_ptr| {
        outbound_ptr = value_ptr;
    } else if (root.object.getPtr("outbounds")) |list_ptr| {
        if (list_ptr.* == .array and list_ptr.array.items.len > 0) {
            for (list_ptr.array.items) |*item| {
                if (item.* != .object) continue;
                const p = if (item.object.get("protocol")) |pv| switch (pv) {
                    .string => pv.string,
                    else => "",
                } else "";
                if (std.mem.eql(u8, p, "freedom") or std.mem.eql(u8, p, "blackhole") or std.mem.eql(u8, p, "dns")) continue;
                outbound_ptr = item;
                break;
            }
            if (outbound_ptr == null) outbound_ptr = &list_ptr.array.items[0];
        }
    } else if (root.object.get("protocol") != null) {
        outbound_ptr = root;
    }
    if (outbound_ptr == null or outbound_ptr.?.* != .object) return null;

    if (target_addr.len > 0) {
        const outbound_obj = &outbound_ptr.?.object;
        const protocol = if (outbound_obj.get("protocol")) |protocol_value|
            switch (protocol_value) {
                .string => protocol_value.string,
                else => "",
            }
        else
            "";
        if (std.mem.eql(u8, protocol, "vmess") or std.mem.eql(u8, protocol, "vless")) {
            if (outbound_obj.getPtr("settings")) |settings_ptr| {
                if (settings_ptr.* == .object) {
                    if (settings_ptr.object.getPtr("vnext")) |vnext_ptr| {
                        if (vnext_ptr.* == .array and vnext_ptr.array.items.len > 0 and vnext_ptr.array.items[0] == .object) {
                            try jsonPutString(arena, &vnext_ptr.array.items[0].object, "address", target_addr);
                        }
                    }
                }
            }
        } else if (std.mem.eql(u8, protocol, "socks") or std.mem.eql(u8, protocol, "shadowsocks") or std.mem.eql(u8, protocol, "trojan")) {
            if (outbound_obj.getPtr("settings")) |settings_ptr| {
                if (settings_ptr.* == .object) {
                    if (settings_ptr.object.getPtr("servers")) |servers_ptr| {
                        if (servers_ptr.* == .array and servers_ptr.array.items.len > 0 and servers_ptr.array.items[0] == .object) {
                            try jsonPutString(arena, &servers_ptr.array.items[0].object, "address", target_addr);
                        }
                    }
                }
            }
        } else if (std.mem.eql(u8, protocol, "hysteria")) {
            if (outbound_obj.getPtr("settings")) |settings_ptr| {
                if (settings_ptr.* == .object) {
                    try jsonPutString(arena, &settings_ptr.object, "address", target_addr);
                }
            }
        }
    }

    try normalizeRuntimeOutboundValue(arena, outbound_ptr.?, false);
    try jsonPutString(arena, &outbound_ptr.?.object, "tag", tag_name);
    return try renderCompactJsonAlloc(allocator, outbound_ptr.?.*);
}

fn extractOutboundServerAddress(outbound: std.json.Value) []const u8 {
    if (outbound != .object) return "";
    const settings = outbound.object.get("settings") orelse return "";
    if (settings != .object) return "";
    if (settings.object.get("vnext")) |vnext| {
        if (vnext == .array and vnext.array.items.len > 0 and vnext.array.items[0] == .object) {
            if (vnext.array.items[0].object.get("address")) |a| {
                if (a == .string) return a.string;
            }
        }
    }
    if (settings.object.get("servers")) |servers| {
        if (servers == .array and servers.array.items.len > 0 and servers.array.items[0] == .object) {
            if (servers.array.items[0].object.get("address")) |a| {
                if (a == .string) return a.string;
            }
        }
    }
    if (settings.object.get("address")) |a| {
        if (a == .string) return a.string;
    }
    return "";
}

fn normalizeRuntimeOutboundValue(arena: std.mem.Allocator, outbound_ptr: *std.json.Value, is_linux_26: bool) !void {
    if (outbound_ptr.* != .object) return;
    const obj = &outbound_ptr.object;
    if (is_linux_26) {
        if (obj.getPtr("sockopt")) |so| {
            if (so.* == .object) _ = so.object.orderedRemove("tcpFastOpen");
        }
        if (obj.getPtr("streamSettings")) |ss| {
            if (ss.* == .object) {
                if (ss.object.getPtr("sockopt")) |so| {
                    if (so.* == .object) _ = so.object.orderedRemove("tcpFastOpen");
                }
            }
        }
    }
    const protocol = if (obj.get("protocol")) |pv| switch (pv) {
        .string => pv.string,
        else => "",
    } else "";
    if (std.mem.eql(u8, protocol, "shadowsocks")) {
        if (obj.getPtr("settings")) |sp| {
            if (sp.* == .object) {
                _ = sp.object.orderedRemove("uot");
                _ = sp.object.orderedRemove("uotVersion");
                if (sp.object.getPtr("servers")) |srv| {
                    if (srv.* == .array) {
                        for (srv.array.items) |*s| {
                            if (s.* == .object) {
                                _ = s.object.orderedRemove("uot");
                                _ = s.object.orderedRemove("uotVersion");
                            }
                        }
                    }
                }
            }
        }
    } else if (std.mem.eql(u8, protocol, "hysteria")) {
        if (obj.getPtr("streamSettings")) |ss| {
            if (ss.* == .object) {
                if (ss.object.getPtr("finalmask")) |fm| {
                    if (fm.* == .object) {
                        var hop_ports: []const u8 = "";
                        var hop_interval: i64 = 30;
                        if (fm.object.getPtr("quicParams")) |qp| {
                            if (qp.* == .object) {
                                if (qp.object.fetchOrderedRemove("udpHop")) |removed| {
                                    if (removed.value == .object) {
                                        if (removed.value.object.get("ports")) |pv| {
                                            if (pv == .string) hop_ports = pv.string;
                                        }
                                        if (removed.value.object.get("interval")) |iv| {
                                            if (iv == .integer) hop_interval = iv.integer;
                                        }
                                    }
                                }
                            }
                        }
                        if (hop_ports.len > 0) {
                            if (obj.getPtr("settings")) |sp| {
                                if (sp.* == .object) {
                                    const cur_port: i64 = if (sp.object.get("port")) |pv| switch (pv) {
                                        .integer => pv.integer,
                                        else => 0,
                                    } else 0;
                                    if (cur_port == 0) {
                                        const first_p = hy2FirstPortSlice(hop_ports);
                                        if (std.fmt.parseInt(i64, first_p, 10)) |pnum| {
                                            try sp.object.put("port", .{ .integer = pnum });
                                        } else |_| {}
                                    }
                                }
                            }
                            if (fm.object.getPtr("udp") == null or fm.object.getPtr("udp").?.* != .array) {
                                try fm.object.put("udp", .{ .array = std.json.Array.init(arena) });
                            }
                            const udp_arr = &fm.object.getPtr("udp").?.array;
                            var has_udphop = false;
                            for (udp_arr.items) |item| {
                                if (item == .object) {
                                    if (item.object.get("type")) |tv| {
                                        if (tv == .string and std.mem.eql(u8, tv.string, "udphop")) {
                                            has_udphop = true;
                                            break;
                                        }
                                    }
                                }
                            }
                            if (!has_udphop) {
                                var hop_settings = std.json.ObjectMap.init(arena);
                                try hop_settings.put("mode", .{ .string = "intervalLocal,intervalRemote" });
                                try hop_settings.put("remotePorts", .{ .string = try arena.dupe(u8, hop_ports) });
                                try hop_settings.put("interval", .{ .integer = hop_interval });
                                var hop_entry = std.json.ObjectMap.init(arena);
                                try hop_entry.put("type", .{ .string = "udphop" });
                                try hop_entry.put("settings", .{ .object = hop_settings });
                                try udp_arr.append(.{ .object = hop_entry });
                            }
                        }
                        if (fm.object.getPtr("udp")) |up| {
                            if (up.* == .array and up.array.items.len > 1) {
                                var reordered = std.json.Array.init(arena);
                                for (up.array.items) |item| {
                                    const is_hop = item == .object and item.object.get("type") != null and item.object.get("type").? == .string and std.mem.eql(u8, item.object.get("type").?.string, "udphop");
                                    if (!is_hop) try reordered.append(item);
                                }
                                for (up.array.items) |item| {
                                    const is_hop = item == .object and item.object.get("type") != null and item.object.get("type").? == .string and std.mem.eql(u8, item.object.get("type").?.string, "udphop");
                                    if (is_hop) try reordered.append(item);
                                }
                                up.array = reordered;
                            }
                        }
                    }
                }
            }
        }
    }
}

fn allocHttpHeaderRawSettingsJson(allocator: std.mem.Allocator, host: ?[]const u8, path: ?[]const u8) ![]u8 {
    var out = std.ArrayList(u8){};
    errdefer out.deinit(allocator);
    const writer = out.writer(allocator);
    try writer.writeAll("{\"header\":{\"type\":\"http\",\"request\":{\"version\":\"1.1\",\"method\":\"GET\",\"path\":[");
    var path_count: usize = 0;
    if (path) |p_raw| {
        var it = std.mem.splitScalar(u8, p_raw, ',');
        while (it.next()) |part_raw| {
            const part = std.mem.trim(u8, part_raw, " \t\r\n");
            if (part.len == 0) continue;
            if (path_count > 0) try writer.writeByte(',');
            try writeJsonString(writer, part);
            path_count += 1;
        }
    }
    if (path_count == 0) try writer.writeAll("\"/\"");
    try writer.writeAll("],\"headers\":{\"Host\":[");
    var host_count: usize = 0;
    if (host) |h_raw| {
        var it = std.mem.splitScalar(u8, h_raw, ',');
        while (it.next()) |part_raw| {
            const part = std.mem.trim(u8, part_raw, " \t\r\n");
            if (part.len == 0) continue;
            if (host_count > 0) try writer.writeByte(',');
            try writeJsonString(writer, part);
            host_count += 1;
        }
    }
    try writer.writeAll("],\"User-Agent\":[\"Mozilla/5.0 (Windows NT 10.0; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/55.0.2883.75 Safari/537.36\"],\"Accept-Encoding\":[\"gzip, deflate\"],\"Connection\":[\"keep-alive\"],\"Pragma\":\"no-cache\"}}}}");
    return try out.toOwnedSlice(allocator);
}

fn allocJsonStringOrNull(allocator: std.mem.Allocator, value: ?[]const u8) ![]u8 {
    if (value) |inner| {
        if (inner.len > 0) return try std.fmt.allocPrint(allocator, "\"{s}\"", .{inner});
    }
    return try allocator.dupe(u8, "null");
}

fn allocJsonStringOrEmpty(allocator: std.mem.Allocator, value: ?[]const u8) ![]u8 {
    if (value) |inner| {
        if (inner.len > 0) return try std.fmt.allocPrint(allocator, "\"{s}\"", .{inner});
    }
    return try allocator.dupe(u8, "\"\"");
}

fn allocWebSocketSettingsJson(allocator: std.mem.Allocator, path: ?[]const u8, host: ?[]const u8) ![]u8 {
    const path_json = try allocJsonStringOrNull(allocator, path);
    defer allocator.free(path_json);
    const host_json = try allocJsonStringOrNull(allocator, host);
    defer allocator.free(host_json);
    return try std.fmt.allocPrint(allocator, "{{\"path\":{s},\"host\":{s}}}", .{ path_json, host_json });
}

fn allocSsHttpObfsTcpSettingsJson(allocator: std.mem.Allocator, host: ?[]const u8) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    try writer.writeAll("{\"header\":{\"type\":\"http\",\"request\":{\"version\":\"1.1\",\"method\":\"GET\",\"path\":[\"/\"],\"headers\":{\"Host\":[");
    if (host) |value| {
        if (value.len > 0) try writeJsonString(writer, value);
    }
    try writer.writeAll("],\"User-Agent\":[\"Mozilla/5.0 (Windows NT 10.0; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/55.0.2883.75 Safari/537.36\"],\"Accept-Encoding\":[\"gzip, deflate\"],\"Connection\":[\"Upgrade\"],\"Upgrade\":[\"websocket\"],\"Pragma\":[\"no-cache\"]}}}}");
    return try out.toOwnedSlice(allocator);
}

fn allocHy2Congestion(allocator: std.mem.Allocator, up: ?[]const u8, dl: ?[]const u8, cg: ?[]const u8) ![]u8 {
    const has_up = up != null and up.?.len > 0;
    const has_dl = dl != null and dl.?.len > 0;
    if (has_up and has_dl) {
        if (cg != null and cg.?.len > 0) return try allocator.dupe(u8, cg.?);
        return try allocator.dupe(u8, "brutal");
    }
    if (!has_up and !has_dl) {
        if (cg != null and std.mem.eql(u8, cg.?, "reno")) return try allocator.dupe(u8, "reno");
        return try allocator.dupe(u8, "bbr");
    }
    if (cg != null and cg.?.len > 0) return try allocator.dupe(u8, cg.?);
    return try allocator.dupe(u8, "bbr");
}

fn hy2FirstPortSlice(port_spec: []const u8) []const u8 {
    var end: usize = port_spec.len;
    if (std.mem.indexOfScalar(u8, port_spec, ',')) |idx| end = @min(end, idx);
    if (std.mem.indexOfScalar(u8, port_spec, '-')) |idx| end = @min(end, idx);
    return port_spec[0..end];
}

fn jsonMaskType(val: std.json.Value) ?[]const u8 {
    if (val != .object) return null;
    const t = val.object.get("type") orelse return null;
    if (t != .string or t.string.len == 0) return null;
    return t.string;
}

fn allocHy2FinalmaskJson(
    allocator: std.mem.Allocator,
    up: ?[]const u8,
    dl: ?[]const u8,
    cg: ?[]const u8,
    hy2_port_value: []const u8,
    hop_interval: u31,
    has_port_range: bool,
    obfs: ?[]const u8,
    obfs_pass: ?[]const u8,
    hy2_fm: ?[]const u8,
) ![]u8 {
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const has_up = up != null and up.?.len > 0;
    const has_dl = dl != null and dl.?.len > 0;
    const has_obfs = obfs != null and std.mem.eql(u8, obfs.?, "1") and obfs_pass != null and obfs_pass.?.len > 0;
    const congestion = try allocHy2Congestion(a, up, dl, cg);

    var qp = std.json.ObjectMap.init(a);
    if (congestion.len > 0) try qp.put("congestion", .{ .string = congestion });
    if (has_up) try qp.put("brutalUp", .{ .string = try std.fmt.allocPrint(a, "{s}mbps", .{up.?}) });
    if (has_dl) try qp.put("brutalDown", .{ .string = try std.fmt.allocPrint(a, "{s}mbps", .{dl.?}) });

    var base_udp = std.json.Array.init(a);
    if (has_obfs) {
        var sal_settings = std.json.ObjectMap.init(a);
        try sal_settings.put("password", .{ .string = obfs_pass.? });
        var sal_obj = std.json.ObjectMap.init(a);
        try sal_obj.put("type", .{ .string = "salamander" });
        try sal_obj.put("settings", .{ .object = sal_settings });
        try base_udp.append(.{ .object = sal_obj });
    }
    if (has_port_range) {
        var hop_settings = std.json.ObjectMap.init(a);
        try hop_settings.put("mode", .{ .string = "intervalLocal,intervalRemote" });
        try hop_settings.put("remotePorts", .{ .string = hy2_port_value });
        try hop_settings.put("interval", .{ .integer = hop_interval });
        var hop_obj = std.json.ObjectMap.init(a);
        try hop_obj.put("type", .{ .string = "udphop" });
        try hop_obj.put("settings", .{ .object = hop_settings });
        try base_udp.append(.{ .object = hop_obj });
    }

    var final_udp = base_udp;
    var other_keys = std.json.ObjectMap.init(a);

    if (hy2_fm) |raw_fm| {
        const trimmed = std.mem.trim(u8, raw_fm, " \t\r\n");
        if (trimmed.len > 0) {
            const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, trimmed, .{}) catch return error.InvalidHy2Finalmask;
            if (parsed != .object) return error.InvalidHy2Finalmask;
            var it = parsed.object.iterator();
            while (it.next()) |entry| {
                const key = entry.key_ptr.*;
                const val = entry.value_ptr.*;
                if (std.mem.eql(u8, key, "quicParams")) {
                    if (val == .null) {
                        qp.clearRetainingCapacity();
                    } else if (val == .object) {
                        var qit = val.object.iterator();
                        while (qit.next()) |qentry| {
                            if (qentry.value_ptr.* == .null) {
                                _ = qp.orderedRemove(qentry.key_ptr.*);
                            } else {
                                try qp.put(qentry.key_ptr.*, qentry.value_ptr.*);
                            }
                        }
                    } else {
                        return error.InvalidHy2Finalmask;
                    }
                } else if (std.mem.eql(u8, key, "udp")) {
                    if (val == .null) {
                        final_udp = std.json.Array.init(a);
                    } else if (val == .array) {
                        const over = val.array.items;
                        var merged_udp = std.json.Array.init(a);
                        if (over.len == 0) {
                            // explicitly cleared
                        } else if (over.len == 1 and jsonMaskType(over[0]) != null) {
                            const over_type = jsonMaskType(over[0]).?;
                            var replaced = false;
                            for (base_udp.items) |b_item| {
                                if (!replaced and jsonMaskType(b_item) != null and std.mem.eql(u8, jsonMaskType(b_item).?, over_type)) {
                                    try merged_udp.append(over[0]);
                                    replaced = true;
                                } else {
                                    try merged_udp.append(b_item);
                                }
                            }
                            if (!replaced) try merged_udp.append(over[0]);
                        } else {
                            for (base_udp.items) |b_item| {
                                var matched = false;
                                if (jsonMaskType(b_item)) |bt| {
                                    for (over) |o_item| {
                                        if (jsonMaskType(o_item)) |ot| {
                                            if (std.mem.eql(u8, bt, ot)) {
                                                matched = true;
                                                break;
                                            }
                                        }
                                    }
                                }
                                if (!matched) try merged_udp.append(b_item);
                            }
                            for (over) |o_item| try merged_udp.append(o_item);
                        }
                        final_udp = merged_udp;
                    } else {
                        return error.InvalidHy2Finalmask;
                    }
                } else if (val != .null) {
                    try other_keys.put(key, val);
                }
            }
        }
    }

    var fm_obj = std.json.ObjectMap.init(a);
    var oit = other_keys.iterator();
    while (oit.next()) |entry| {
        try fm_obj.put(entry.key_ptr.*, entry.value_ptr.*);
    }
    if (final_udp.items.len > 0) {
        var ordered_udp = std.json.Array.init(a);
        for (final_udp.items) |u_item| {
            const mt = jsonMaskType(u_item);
            if (mt == null or !std.mem.eql(u8, mt.?, "udphop")) {
                try ordered_udp.append(u_item);
            }
        }
        for (final_udp.items) |u_item| {
            const mt = jsonMaskType(u_item);
            if (mt != null and std.mem.eql(u8, mt.?, "udphop")) {
                try ordered_udp.append(u_item);
            }
        }
        try fm_obj.put("udp", .{ .array = ordered_udp });
    }
    if (qp.count() > 0) {
        try fm_obj.put("quicParams", .{ .object = qp });
    }
    if (fm_obj.count() == 0) return try allocator.dupe(u8, "");

    const rendered = try renderCompactJsonAlloc(a, .{ .object = fm_obj });
    return try std.fmt.allocPrint(allocator, ",\n    \"finalmask\": {s}", .{rendered});
}

fn isIpLiteral(host: []const u8) bool {
    _ = std.net.Address.parseIp(host, 0) catch return false;
    return true;
}

fn importNodeDocument(allocator: std.mem.Allocator, state: *SchemaState, raw_doc: []const u8, query: QueryOptions, position: []const u8, reuse_pool: ?[]const NodeRecord) !ImportResult {
    var hints = try extractImportHints(allocator, raw_doc);
    defer hints.deinit(allocator);

    var existing_idx: ?usize = null;
    var assigned_id: []u8 = undefined;
    const match_nodes = reuse_pool orelse state.nodes;

    if (query.reuse_ids) {
        existing_idx = resolveReusableNodeIndex(match_nodes, hints);
    }

    if (existing_idx) |idx| {
        assigned_id = try allocator.dupe(u8, match_nodes[idx].id);
    } else if (query.reuse_ids and hints.preferred_id != null and hints.preferred_id.?.len > 0 and findNodeIndexById(match_nodes, hints.preferred_id.?) == null) {
        assigned_id = try allocator.dupe(u8, hints.preferred_id.?);
    } else if (!query.reuse_ids and hints.preferred_id != null and hints.preferred_id.?.len > 0) {
        if (findNodeIndexById(state.nodes, hints.preferred_id.?) != null) return error.NodeIdConflict;
        assigned_id = try allocator.dupe(u8, hints.preferred_id.?);
    } else {
        while (true) {
            const candidate = try std.fmt.allocPrint(allocator, "{d}", .{state.next_id});
            state.next_id += 1;
            if (findNodeIndexById(state.nodes, candidate) == null and findNodeIndexById(match_nodes, candidate) == null) {
                assigned_id = candidate;
                break;
            }
            allocator.free(candidate);
        }
    }
    defer allocator.free(assigned_id);

    const existing_state_idx = findNodeIndexById(state.nodes, assigned_id);
    const existing_node = if (existing_state_idx) |idx| &state.nodes[idx] else if (existing_idx) |idx| &match_nodes[idx] else null;
    const normalized = try normalizeNodeJsonForWriteAlloc(allocator, raw_doc, assigned_id, query.source, existing_node);
    defer allocator.free(normalized);
    var new_record = try parseNodeRecordFromRawJson(allocator, normalized);

    if (existing_state_idx) |idx| {
        if (std.mem.eql(u8, state.nodes[idx].raw_json, new_record.raw_json)) {
            new_record.deinit(allocator);
            return .skipped;
        }
    } else {
        if (findNodeIndexByIdentity(state.nodes, new_record.identity)) |identity_idx| {
            if (query.reuse_ids and !std.mem.eql(u8, state.nodes[identity_idx].raw_json, new_record.raw_json)) {
                state.nodes[identity_idx].deinit(allocator);
                state.nodes[identity_idx] = new_record;
                return .updated;
            }
            new_record.deinit(allocator);
            return .skipped;
        }
        if (findNodeIndexByRawJson(state.nodes, new_record.raw_json)) |_| {
            new_record.deinit(allocator);
            return .skipped;
        }
    }

    if (existing_state_idx) |idx| {
        state.nodes[idx].deinit(allocator);
        state.nodes[idx] = new_record;
        return .updated;
    }

    try insertNodeAtPosition(allocator, &state.nodes, new_record, position);
    return .added;
}

fn deleteMatchingNodes(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions, single_only: bool) !usize {
    if (!query.all and !query.all_subscribe and query.ids_csv == null and query.source == null and query.source_tag == null and query.profile_id == null and query.airport_identity == null and query.group == null and query.protocol == null and query.name == null and query.identity == null) {
        return error.InvalidArguments;
    }

    var kept = std.ArrayList(NodeRecord){};
    errdefer kept.deinit(allocator);
    var removed: usize = 0;

    for (state.nodes) |*node| {
        const matched = if (query.all)
            true
        else if (query.all_subscribe)
            std.mem.eql(u8, node.source, "subscribe")
        else
            matchCsv(query.ids_csv orelse "", node.id) and
                matchSource(query.source orelse "", node.source) and
                matchOptionalExact(query.source_tag orelse "", node.source_tag) and
                matchOptionalExact(query.profile_id orelse "", node.profile_id) and
                matchOptionalExact(query.airport_identity orelse "", node.airport_identity) and
                matchOptionalExact(query.group orelse "", node.group) and
                matchOptionalExactCaseFold(query.protocol orelse "", node.protocol) and
                matchOptionalExact(query.identity orelse "", node.identity) and
                matchOptionalSubstringCaseFold(query.name orelse "", node.name);

        if (matched and (!single_only or removed == 0)) {
            removed += 1;
            node.deinit(allocator);
        } else {
            try kept.append(allocator, node.*);
        }
    }

    allocator.free(state.nodes);
    state.nodes = try kept.toOwnedSlice(allocator);
    return removed;
}

fn insertNodeAtPosition(allocator: std.mem.Allocator, nodes: *[]NodeRecord, node: NodeRecord, position: []const u8) !void {
    var list = std.ArrayList(NodeRecord){};
    defer list.deinit(allocator);
    for (nodes.*) |existing| try list.append(allocator, existing);

    if (std.ascii.eqlIgnoreCase(position, "tail")) {
        try list.append(allocator, node);
    } else if (std.ascii.eqlIgnoreCase(position, "head")) {
        try list.insert(allocator, 0, node);
    } else if (std.mem.startsWith(u8, position, "before:")) {
        const target = position["before:".len..];
        const idx = findNodeIndexById(list.items, target) orelse list.items.len;
        try list.insert(allocator, idx, node);
    } else if (std.mem.startsWith(u8, position, "after:")) {
        const target = position["after:".len..];
        const idx = if (findNodeIndexById(list.items, target)) |value| value + 1 else list.items.len;
        try list.insert(allocator, idx, node);
    } else {
        return error.InvalidArguments;
    }

    allocator.free(nodes.*);
    nodes.* = try list.toOwnedSlice(allocator);
}

fn printMutationSummary(command_name: []const u8, added: usize, updated: usize, removed: usize, skipped: usize, final_count: usize, dry_run: bool) !void {
    const stdout = std.fs.File.stdout().deprecatedWriter();
    try stdout.print("command: {s}\n", .{command_name});
    try stdout.print("dry_run: {s}\n", .{if (dry_run) "1" else "0"});
    try stdout.print("added: {d}\n", .{added});
    try stdout.print("updated: {d}\n", .{updated});
    try stdout.print("removed: {d}\n", .{removed});
    try stdout.print("skipped: {d}\n", .{skipped});
    try stdout.print("final_count: {d}\n", .{final_count});
}

fn reorderByIds(allocator: std.mem.Allocator, nodes: *[]NodeRecord, ids_csv: []const u8) !void {
    var ordered = std.ArrayList(NodeRecord){};
    defer ordered.deinit(allocator);
    var used = try allocator.alloc(bool, nodes.*.len);
    defer allocator.free(used);
    @memset(used, false);

    var matched: usize = 0;
    var it = std.mem.splitScalar(u8, ids_csv, ',');
    while (it.next()) |raw| {
        const id = std.mem.trim(u8, raw, " \t\r\n");
        if (id.len == 0) continue;
        if (findNodeIndexById(nodes.*, id)) |idx| {
            if (used[idx]) continue;
            try ordered.append(allocator, nodes.*[idx]);
            used[idx] = true;
            matched += 1;
        }
    }
    if (matched == 0) return error.InvalidArguments;
    for (nodes.*, 0..) |node, idx| {
        if (used[idx]) continue;
        try ordered.append(allocator, node);
    }
    allocator.free(nodes.*);
    nodes.* = try ordered.toOwnedSlice(allocator);
}

fn reorderBySort(allocator: std.mem.Allocator, nodes: *[]NodeRecord, query: QueryOptions, sort_key: []const u8) !void {
    const has_filter = query.source != null or query.source_tag != null or query.profile_id != null or query.airport_identity != null or query.group != null or query.protocol != null or query.name != null or query.identity != null;
    if (!has_filter) {
        std.mem.sort(NodeRecord, nodes.*, SortContext{ .key = sort_key }, lessThanNodeRecord);
        return;
    }

    var positions = std.ArrayList(usize){};
    defer positions.deinit(allocator);
    var selected = std.ArrayList(NodeRecord){};
    defer selected.deinit(allocator);

    for (nodes.*, 0..) |node, idx| {
        if (!matchSource(query.source orelse "", node.source)) continue;
        if (!matchOptionalExact(query.source_tag orelse "", node.source_tag)) continue;
        if (!matchOptionalExact(query.profile_id orelse "", node.profile_id)) continue;
        if (!matchOptionalExact(query.airport_identity orelse "", node.airport_identity)) continue;
        if (!matchOptionalExact(query.group orelse "", node.group)) continue;
        if (!matchOptionalExactCaseFold(query.protocol orelse "", node.protocol)) continue;
        if (!matchOptionalExact(query.identity orelse "", node.identity)) continue;
        if (!matchOptionalSubstringCaseFold(query.name orelse "", node.name)) continue;
        try positions.append(allocator, idx);
        try selected.append(allocator, node);
    }
    if (selected.items.len == 0) return error.InvalidArguments;

    std.mem.sort(NodeRecord, selected.items, SortContext{ .key = sort_key }, lessThanNodeRecord);
    const out = try allocator.alloc(NodeRecord, nodes.*.len);
    for (nodes.*, 0..) |node, idx| out[idx] = node;
    for (positions.items, 0..) |pos, idx| out[pos] = selected.items[idx];
    allocator.free(nodes.*);
    nodes.* = out;
}

const SortContext = struct {
    key: []const u8,
};

fn lessThanNodeRecord(ctx: SortContext, lhs: NodeRecord, rhs: NodeRecord) bool {
    if (std.ascii.eqlIgnoreCase(ctx.key, "created")) return lhs.created_at < rhs.created_at;
    if (std.ascii.eqlIgnoreCase(ctx.key, "updated")) return lhs.updated_at < rhs.updated_at;
    if (std.ascii.eqlIgnoreCase(ctx.key, "id")) return std.fmt.parseInt(usize, lhs.id, 10) catch 0 < (std.fmt.parseInt(usize, rhs.id, 10) catch 0);
    if (std.ascii.eqlIgnoreCase(ctx.key, "protocol")) return std.mem.order(u8, lhs.protocol, rhs.protocol) == .lt;
    return std.ascii.orderIgnoreCase(lhs.name, rhs.name) == .lt;
}

fn buildPlanSummary(allocator: std.mem.Allocator, old_state: *const SchemaState, old_nodes: []const NodeRecord, new_state: *const SchemaState, new_nodes: []const NodeRecord) !PlanSummary {
    var added = std.ArrayList(PlanItem){};
    errdefer {
        for (added.items) |*item| item.deinit(allocator);
        added.deinit(allocator);
    }
    var updated = std.ArrayList(PlanItem){};
    errdefer {
        for (updated.items) |*item| item.deinit(allocator);
        updated.deinit(allocator);
    }
    var removed = std.ArrayList(PlanItem){};
    errdefer {
        for (removed.items) |*item| item.deinit(allocator);
        removed.deinit(allocator);
    }
    var moved = std.ArrayList(PlanItem){};
    errdefer {
        for (moved.items) |*item| item.deinit(allocator);
        moved.deinit(allocator);
    }
    var mappings = std.ArrayList(ReconcileMapItem){};
    errdefer {
        for (mappings.items) |*item| item.deinit(allocator);
        mappings.deinit(allocator);
    }
    var unmapped = std.ArrayList(ReconcileMapItem){};
    errdefer {
        for (unmapped.items) |*item| item.deinit(allocator);
        unmapped.deinit(allocator);
    }

    for (new_nodes) |node| {
        if (findNodeIndexById(old_nodes, node.id)) |idx| {
            if (!std.mem.eql(u8, old_nodes[idx].raw_json, node.raw_json)) {
                try updated.append(allocator, try makePlanItemWithChanges(allocator, old_nodes[idx], node));
            }
        } else {
            try added.append(allocator, try makePlanItem(allocator, node));
        }
    }

    for (old_nodes) |node| {
        if (findNodeIndexById(new_nodes, node.id) == null) {
            try removed.append(allocator, try makePlanItem(allocator, node));
        }
    }

    for (new_nodes, 0..) |node, new_idx| {
        if (findNodeIndexById(old_nodes, node.id)) |old_idx| {
            if (old_idx != new_idx) {
                try moved.append(allocator, try makePlanItem(allocator, node));
            }
        }
    }

    const final_order = try joinNodeOrderCsvAlloc(allocator, new_nodes);
    const old_order = try joinNodeOrderCsvAlloc(allocator, old_nodes);
    defer allocator.free(old_order);
    try buildReferenceMappings(allocator, old_nodes, new_nodes, &mappings, &unmapped);

    return .{
        .added = added,
        .updated = updated,
        .removed = removed,
        .moved = moved,
        .mappings = mappings,
        .unmapped = unmapped,
        .current_before_id = try allocator.dupe(u8, old_state.current_id),
        .current_before_identity = try allocator.dupe(u8, old_state.current_identity),
        .current_after_id = try allocator.dupe(u8, new_state.current_id),
        .current_after_identity = try allocator.dupe(u8, new_state.current_identity),
        .failover_before_id = try allocator.dupe(u8, old_state.failover_id),
        .failover_before_identity = try allocator.dupe(u8, old_state.failover_identity),
        .failover_after_id = try allocator.dupe(u8, new_state.failover_id),
        .failover_after_identity = try allocator.dupe(u8, new_state.failover_identity),
        .final_order = final_order,
        .final_count = new_nodes.len,
        .order_changed = !std.mem.eql(u8, old_order, final_order),
    };
}

fn makePlanItem(allocator: std.mem.Allocator, node: NodeRecord) !PlanItem {
    return .{
        .id = try allocator.dupe(u8, node.id),
        .name = try allocator.dupe(u8, node.name),
        .protocol = try allocator.dupe(u8, node.protocol),
        .identity = try allocator.dupe(u8, node.identity),
        .changes = std.ArrayList(PlanFieldChange){},
    };
}

fn makePlanItemWithChanges(allocator: std.mem.Allocator, old_node: NodeRecord, new_node: NodeRecord) !PlanItem {
    var item = try makePlanItem(allocator, new_node);
    errdefer item.deinit(allocator);

    for (tracked_plan_fields) |field| {
        const old_value = try extractStringFieldAlloc(allocator, old_node.raw_json, field);
        defer if (old_value) |value| allocator.free(value);
        const new_value = try extractStringFieldAlloc(allocator, new_node.raw_json, field);
        defer if (new_value) |value| allocator.free(value);

        const lhs = if (old_value) |value| value else "";
        const rhs = if (new_value) |value| value else "";
        if (std.mem.eql(u8, lhs, rhs)) continue;
        try item.changes.append(allocator, .{
            .field = try allocator.dupe(u8, field),
            .old_value = try allocator.dupe(u8, lhs),
            .new_value = try allocator.dupe(u8, rhs),
        });
    }
    return item;
}

fn makeReconcileMapItem(allocator: std.mem.Allocator, reason: []const u8, old_node: NodeRecord, new_node: ?NodeRecord) !ReconcileMapItem {
    return .{
        .match_reason = try allocator.dupe(u8, reason),
        .old_id = try allocator.dupe(u8, old_node.id),
        .old_identity = try allocator.dupe(u8, old_node.identity),
        .old_name = try allocator.dupe(u8, old_node.name),
        .new_id = try allocator.dupe(u8, if (new_node) |node| node.id else ""),
        .new_identity = try allocator.dupe(u8, if (new_node) |node| node.identity else ""),
        .new_name = try allocator.dupe(u8, if (new_node) |node| node.name else ""),
    };
}

fn findFirstUnusedByIdentity(nodes: []const NodeRecord, used: []bool, identity: []const u8) ?usize {
    if (identity.len == 0) return null;
    for (nodes, 0..) |node, idx| {
        if (used[idx]) continue;
        if (std.mem.eql(u8, node.identity, identity)) return idx;
    }
    return null;
}

fn findUniqueUnusedByPrimary(nodes: []const NodeRecord, used: []bool, primary: []const u8) ?usize {
    if (primary.len == 0) return null;
    var found: ?usize = null;
    for (nodes, 0..) |node, idx| {
        if (used[idx]) continue;
        if (!std.mem.eql(u8, node.identity_primary, primary)) continue;
        if (found != null) return null;
        found = idx;
    }
    return found;
}

fn findUniqueUnusedByScopeSecondary(nodes: []const NodeRecord, used: []bool, source_scope: []const u8, secondary: []const u8) ?usize {
    if (source_scope.len == 0 or secondary.len == 0) return null;
    var found: ?usize = null;
    for (nodes, 0..) |node, idx| {
        if (used[idx]) continue;
        if (!std.mem.eql(u8, node.source_scope, source_scope)) continue;
        if (!std.mem.eql(u8, node.identity_secondary, secondary)) continue;
        if (found != null) return null;
        found = idx;
    }
    return found;
}

fn findUniqueUnusedByProfileSecondary(nodes: []const NodeRecord, used: []bool, profile_id: []const u8, secondary: []const u8) ?usize {
    if (profile_id.len == 0 or secondary.len == 0) return null;
    var found: ?usize = null;
    for (nodes, 0..) |node, idx| {
        if (used[idx]) continue;
        if (!std.mem.eql(u8, node.profile_id, profile_id)) continue;
        if (!std.mem.eql(u8, node.identity_secondary, secondary)) continue;
        if (found != null) return null;
        found = idx;
    }
    return found;
}

fn findUniqueUnusedByProfileName(nodes: []const NodeRecord, used: []bool, profile_id: []const u8, name: []const u8) ?usize {
    if (profile_id.len == 0 or name.len == 0) return null;
    var found: ?usize = null;
    for (nodes, 0..) |node, idx| {
        if (used[idx]) continue;
        if (!std.mem.eql(u8, node.profile_id, profile_id)) continue;
        if (!std.mem.eql(u8, node.name, name)) continue;
        if (found != null) return null;
        found = idx;
    }
    return found;
}

fn buildReferenceMappings(allocator: std.mem.Allocator, old_nodes: []const NodeRecord, new_nodes: []const NodeRecord, mappings: *std.ArrayList(ReconcileMapItem), unmapped: *std.ArrayList(ReconcileMapItem)) !void {
    var old_used = try allocator.alloc(bool, old_nodes.len);
    defer allocator.free(old_used);
    @memset(old_used, false);
    var new_used = try allocator.alloc(bool, new_nodes.len);
    defer allocator.free(new_used);
    @memset(new_used, false);

    for (old_nodes, 0..) |old_node, old_idx| {
        if (findFirstUnusedByIdentity(new_nodes, new_used, old_node.identity)) |new_idx| {
            try mappings.append(allocator, try makeReconcileMapItem(allocator, "identity", old_node, new_nodes[new_idx]));
            old_used[old_idx] = true;
            new_used[new_idx] = true;
        }
    }

    for (old_nodes, 0..) |old_node, old_idx| {
        if (old_used[old_idx]) continue;
        if (findUniqueUnusedByPrimary(new_nodes, new_used, old_node.identity_primary)) |new_idx| {
            try mappings.append(allocator, try makeReconcileMapItem(allocator, "primary", old_node, new_nodes[new_idx]));
            old_used[old_idx] = true;
            new_used[new_idx] = true;
        }
    }

    for (old_nodes, 0..) |old_node, old_idx| {
        if (old_used[old_idx]) continue;
        if (findUniqueUnusedByProfileName(new_nodes, new_used, old_node.profile_id, old_node.name)) |new_idx| {
            try mappings.append(allocator, try makeReconcileMapItem(allocator, "profile_name", old_node, new_nodes[new_idx]));
            old_used[old_idx] = true;
            new_used[new_idx] = true;
        }
    }

    for (old_nodes, 0..) |old_node, old_idx| {
        if (old_used[old_idx]) continue;
        if (findUniqueUnusedByProfileSecondary(new_nodes, new_used, old_node.profile_id, old_node.identity_secondary)) |new_idx| {
            try mappings.append(allocator, try makeReconcileMapItem(allocator, "profile_secondary", old_node, new_nodes[new_idx]));
            old_used[old_idx] = true;
            new_used[new_idx] = true;
        }
    }

    for (old_nodes, 0..) |old_node, old_idx| {
        if (old_used[old_idx]) continue;
        if (findUniqueUnusedByScopeSecondary(new_nodes, new_used, old_node.source_scope, old_node.identity_secondary)) |new_idx| {
            try mappings.append(allocator, try makeReconcileMapItem(allocator, "scope_secondary", old_node, new_nodes[new_idx]));
            old_used[old_idx] = true;
            new_used[new_idx] = true;
        }
    }

    for (old_nodes, 0..) |old_node, old_idx| {
        if (old_used[old_idx]) continue;
        try unmapped.append(allocator, try makeReconcileMapItem(allocator, "missing", old_node, null));
    }
}

fn writePlanText(writer: anytype, plan: *PlanSummary) !void {
    try writer.print("added: {d}\n", .{plan.added.items.len});
    for (plan.added.items) |item| try writer.print("  + {s}\t{s}\t{s}\n", .{ item.id, item.protocol, item.name });
    try writer.print("updated: {d}\n", .{plan.updated.items.len});
    for (plan.updated.items) |item| {
        try writer.print("  ~ {s}\t{s}\t{s}\n", .{ item.id, item.protocol, item.name });
        for (item.changes.items) |change| {
            try writer.print("    · {s}: {s} -> {s}\n", .{ change.field, change.old_value, change.new_value });
        }
    }
    try writer.print("removed: {d}\n", .{plan.removed.items.len});
    for (plan.removed.items) |item| try writer.print("  - {s}\t{s}\t{s}\n", .{ item.id, item.protocol, item.name });
    try writer.print("moved: {d}\n", .{plan.moved.items.len});
    for (plan.moved.items) |item| try writer.print("  > {s}\t{s}\t{s}\n", .{ item.id, item.protocol, item.name });
    try writer.print("mappings: {d}\n", .{plan.mappings.items.len});
    for (plan.mappings.items) |item| try writer.print("  = {s}\t{s}\t{s}\t{s}\t{s}\n", .{ item.match_reason, item.old_id, item.old_name, item.new_id, item.new_name });
    try writer.print("unmapped: {d}\n", .{plan.unmapped.items.len});
    for (plan.unmapped.items) |item| try writer.print("  ! {s}\t{s}\t{s}\n", .{ item.old_id, item.old_identity, item.old_name });
    try writer.print("final_count: {d}\n", .{plan.final_count});
    try writer.print("order_changed: {s}\n", .{if (plan.order_changed) "1" else "0"});
    try writer.print("current_before: {s} {s}\n", .{ plan.current_before_id, plan.current_before_identity });
    try writer.print("current_after: {s} {s}\n", .{ plan.current_after_id, plan.current_after_identity });
    try writer.print("failover_before: {s} {s}\n", .{ plan.failover_before_id, plan.failover_before_identity });
    try writer.print("failover_after: {s} {s}\n", .{ plan.failover_after_id, plan.failover_after_identity });
    try writer.print("final_order: {s}\n", .{plan.final_order});
}

fn writePlanJson(allocator: std.mem.Allocator, writer: anytype, plan: *PlanSummary) !void {
    try writer.writeAll("{\"added\":[");
    for (plan.added.items, 0..) |item, idx| {
        if (idx > 0) try writer.writeAll(",");
        const rendered = try renderPlanItemJsonAlloc(allocator, item);
        defer allocator.free(rendered);
        try writer.writeAll(rendered);
    }
    try writer.writeAll("],\"updated\":[");
    for (plan.updated.items, 0..) |item, idx| {
        if (idx > 0) try writer.writeAll(",");
        const rendered = try renderPlanItemJsonAlloc(allocator, item);
        defer allocator.free(rendered);
        try writer.writeAll(rendered);
    }
    try writer.writeAll("],\"removed\":[");
    for (plan.removed.items, 0..) |item, idx| {
        if (idx > 0) try writer.writeAll(",");
        const rendered = try renderPlanItemJsonAlloc(allocator, item);
        defer allocator.free(rendered);
        try writer.writeAll(rendered);
    }
    try writer.writeAll("],\"moved\":[");
    for (plan.moved.items, 0..) |item, idx| {
        if (idx > 0) try writer.writeAll(",");
        const rendered = try renderPlanItemJsonAlloc(allocator, item);
        defer allocator.free(rendered);
        try writer.writeAll(rendered);
    }
    try writer.writeAll("],\"mappings\":[");
    for (plan.mappings.items, 0..) |item, idx| {
        if (idx > 0) try writer.writeAll(",");
        try writeReconcileMapItemJson(writer, item);
    }
    try writer.writeAll("],\"unmapped\":[");
    for (plan.unmapped.items, 0..) |item, idx| {
        if (idx > 0) try writer.writeAll(",");
        try writeReconcileMapItemJson(writer, item);
    }
    try writer.print("],\"final_count\":{d},\"order_changed\":{s},\"current_before\":{{\"id\":", .{
        plan.final_count,
        if (plan.order_changed) "true" else "false",
    });
    try writeJsonString(writer, plan.current_before_id);
    try writer.writeAll(",\"identity\":");
    try writeJsonString(writer, plan.current_before_identity);
    try writer.writeAll("},\"current_after\":{\"id\":");
    try writeJsonString(writer, plan.current_after_id);
    try writer.writeAll(",\"identity\":");
    try writeJsonString(writer, plan.current_after_identity);
    try writer.writeAll("},\"failover_before\":{\"id\":");
    try writeJsonString(writer, plan.failover_before_id);
    try writer.writeAll(",\"identity\":");
    try writeJsonString(writer, plan.failover_before_identity);
    try writer.writeAll("},\"failover_after\":{\"id\":");
    try writeJsonString(writer, plan.failover_after_id);
    try writer.writeAll(",\"identity\":");
    try writeJsonString(writer, plan.failover_after_identity);
    try writer.writeAll("},\"final_order\":");
    try writeJsonString(writer, plan.final_order);
    try writer.writeAll("}\n");
}

fn writePlanShell(writer: anytype, plan: *PlanSummary) !void {
    try writer.print("summary\t{d}\t{d}\t{d}\t{d}\t{d}\t{s}\n", .{
        plan.added.items.len,
        plan.updated.items.len,
        plan.removed.items.len,
        plan.moved.items.len,
        plan.final_count,
        if (plan.order_changed) "1" else "0",
    });
    for (plan.added.items) |item| {
        try writer.print("add\t{s}\t{s}\t{s}\t{s}\n", .{ item.id, item.protocol, item.identity, item.name });
    }
    for (plan.updated.items) |item| {
        try writer.print("update\t{s}\t{s}\t{s}\t{s}\n", .{ item.id, item.protocol, item.identity, item.name });
        for (item.changes.items) |change| {
            try writer.print("field\t{s}\t{s}\t{s}\t{s}\n", .{ item.id, change.field, change.old_value, change.new_value });
        }
    }
    for (plan.removed.items) |item| {
        try writer.print("remove\t{s}\t{s}\t{s}\t{s}\n", .{ item.id, item.protocol, item.identity, item.name });
    }
    for (plan.moved.items) |item| {
        try writer.print("move\t{s}\t{s}\t{s}\t{s}\n", .{ item.id, item.protocol, item.identity, item.name });
    }
    for (plan.mappings.items) |item| {
        try writer.print("map\t{s}\t{s}\t{s}\t{s}\t{s}\t{s}\t{s}\n", .{
            item.match_reason,
            item.old_id,
            item.old_identity,
            item.new_id,
            item.new_identity,
            item.old_name,
            item.new_name,
        });
    }
    for (plan.unmapped.items) |item| {
        try writer.print("unmapped\t{s}\t{s}\t{s}\n", .{
            item.old_id,
            item.old_identity,
            item.old_name,
        });
    }
    try writer.print("current\t{s}\t{s}\t{s}\t{s}\n", .{
        plan.current_before_id,
        plan.current_before_identity,
        plan.current_after_id,
        plan.current_after_identity,
    });
    try writer.print("failover\t{s}\t{s}\t{s}\t{s}\n", .{
        plan.failover_before_id,
        plan.failover_before_identity,
        plan.failover_after_id,
        plan.failover_after_identity,
    });
    try writer.print("final_order\t{s}\n", .{plan.final_order});
}

fn writeReconcileMapItemJson(writer: anytype, item: ReconcileMapItem) !void {
    try writer.writeAll("{\"reason\":");
    try writeJsonString(writer, item.match_reason);
    try writer.writeAll(",\"old_id\":");
    try writeJsonString(writer, item.old_id);
    try writer.writeAll(",\"old_identity\":");
    try writeJsonString(writer, item.old_identity);
    try writer.writeAll(",\"old_name\":");
    try writeJsonString(writer, item.old_name);
    try writer.writeAll(",\"new_id\":");
    try writeJsonString(writer, item.new_id);
    try writer.writeAll(",\"new_identity\":");
    try writeJsonString(writer, item.new_identity);
    try writer.writeAll(",\"new_name\":");
    try writeJsonString(writer, item.new_name);
    try writer.writeAll("}");
}

fn renderPlanItemJsonAlloc(allocator: std.mem.Allocator, item: PlanItem) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    try writer.writeAll("{\"id\":");
    try writeJsonString(writer, item.id);
    try writer.writeAll(",\"protocol\":");
    try writeJsonString(writer, item.protocol);
    try writer.writeAll(",\"name\":");
    try writeJsonString(writer, item.name);
    try writer.writeAll(",\"identity\":");
    try writeJsonString(writer, item.identity);
    try writer.writeAll(",\"changes\":[");
    for (item.changes.items, 0..) |change, idx| {
        if (idx > 0) try writer.writeAll(",");
        try writer.writeAll("{\"field\":");
        try writeJsonString(writer, change.field);
        try writer.writeAll(",\"old\":");
        try writeJsonString(writer, change.old_value);
        try writer.writeAll(",\"new\":");
        try writeJsonString(writer, change.new_value);
        try writer.writeAll("}");
    }
    try writer.writeAll("]");
    try writer.writeAll("}");
    return try out.toOwnedSlice(allocator);
}

fn findDuplicates(allocator: std.mem.Allocator, nodes: []const NodeRecord, match_raw: ?[]const u8) !DuplicateSummary {
    var items = std.ArrayList(DuplicateItem){};
    errdefer {
        for (items.items) |*item| item.deinit(allocator);
        items.deinit(allocator);
    }

    const do_identity = match_raw == null or std.ascii.eqlIgnoreCase(match_raw.?, "identity") or std.ascii.eqlIgnoreCase(match_raw.?, "all");
    const do_config = match_raw == null or std.ascii.eqlIgnoreCase(match_raw.?, "config") or std.ascii.eqlIgnoreCase(match_raw.?, "all");
    if (!do_identity and !do_config) return error.InvalidArguments;

    var removed = try allocator.alloc(bool, nodes.len);
    defer allocator.free(removed);
    @memset(removed, false);

    if (do_identity) {
        var keep_idx: usize = 0;
        while (keep_idx < nodes.len) : (keep_idx += 1) {
            const keep_node = nodes[keep_idx];
            if (removed[keep_idx]) continue;
            if (keep_node.identity.len == 0) continue;
            var remove_idx = keep_idx + 1;
            while (remove_idx < nodes.len) : (remove_idx += 1) {
                const remove_node = nodes[remove_idx];
                if (removed[remove_idx]) continue;
                if (!std.mem.eql(u8, keep_node.identity, remove_node.identity)) continue;
                try items.append(allocator, try makeDuplicateItem(allocator, .identity, keep_node, remove_node, keep_node.identity));
                removed[remove_idx] = true;
            }
        }
    }

    if (do_config) {
        var keep_idx: usize = 0;
        while (keep_idx < nodes.len) : (keep_idx += 1) {
            const keep_node = nodes[keep_idx];
            if (removed[keep_idx]) continue;
            if (keep_node.identity_secondary.len == 0) continue;
            var remove_idx = keep_idx + 1;
            while (remove_idx < nodes.len) : (remove_idx += 1) {
                const remove_node = nodes[remove_idx];
                if (removed[remove_idx]) continue;
                if (!std.mem.eql(u8, keep_node.identity_secondary, remove_node.identity_secondary)) continue;
                try items.append(allocator, try makeDuplicateItem(allocator, .config, keep_node, remove_node, keep_node.identity_secondary));
                removed[remove_idx] = true;
            }
        }
    }

    return .{ .items = items };
}

fn makeDuplicateItem(allocator: std.mem.Allocator, kind: DuplicateKind, keep_node: NodeRecord, remove_node: NodeRecord, signature: []const u8) !DuplicateItem {
    return .{
        .kind = kind,
        .keep_id = try allocator.dupe(u8, keep_node.id),
        .keep_name = try allocator.dupe(u8, keep_node.name),
        .remove_id = try allocator.dupe(u8, remove_node.id),
        .remove_name = try allocator.dupe(u8, remove_node.name),
        .signature = try allocator.dupe(u8, signature),
    };
}

fn duplicateKindLabel(kind: DuplicateKind) []const u8 {
    return switch (kind) {
        .identity => "identity",
        .config => "config",
    };
}

fn writeDuplicateText(writer: anytype, dupes: *DuplicateSummary) !void {
    try writer.print("duplicates: {d}\n", .{dupes.items.items.len});
    for (dupes.items.items) |item| {
        try writer.print("- {s}\tkeep={s}:{s}\tremove={s}:{s}\tsig={s}\n", .{
            duplicateKindLabel(item.kind),
            item.keep_id,
            item.keep_name,
            item.remove_id,
            item.remove_name,
            item.signature,
        });
    }
}

fn writeDuplicateShell(writer: anytype, dupes: *DuplicateSummary) !void {
    try writer.print("summary\t{d}\n", .{dupes.items.items.len});
    for (dupes.items.items) |item| {
        try writer.print("duplicate\t{s}\t{s}\t{s}\t{s}\t{s}\t{s}\n", .{
            duplicateKindLabel(item.kind),
            item.keep_id,
            item.keep_name,
            item.remove_id,
            item.remove_name,
            item.signature,
        });
    }
}

fn writeDuplicateJson(allocator: std.mem.Allocator, writer: anytype, dupes: *DuplicateSummary) !void {
    try writer.writeAll("{\"duplicates\":[");
    for (dupes.items.items, 0..) |item, idx| {
        if (idx > 0) try writer.writeAll(",");
        var out = std.ArrayList(u8){};
        defer out.deinit(allocator);
        const w = out.writer(allocator);
        try w.writeAll("{\"kind\":");
        try writeJsonString(w, duplicateKindLabel(item.kind));
        try w.writeAll(",\"keep_id\":");
        try writeJsonString(w, item.keep_id);
        try w.writeAll(",\"keep_name\":");
        try writeJsonString(w, item.keep_name);
        try w.writeAll(",\"remove_id\":");
        try writeJsonString(w, item.remove_id);
        try w.writeAll(",\"remove_name\":");
        try writeJsonString(w, item.remove_name);
        try w.writeAll(",\"signature\":");
        try writeJsonString(w, item.signature);
        try w.writeAll("}");
        try writer.writeAll(out.items);
    }
    try writer.writeAll("]}\n");
}

fn deleteByExactId(allocator: std.mem.Allocator, state: *SchemaState, id: []const u8) !usize {
    if (findNodeIndexById(state.nodes, id)) |idx| {
        var kept = std.ArrayList(NodeRecord){};
        errdefer kept.deinit(allocator);
        for (state.nodes, 0..) |*node, cur_idx| {
            if (cur_idx == idx) {
                node.deinit(allocator);
            } else {
                try kept.append(allocator, node.*);
            }
        }
        allocator.free(state.nodes);
        state.nodes = try kept.toOwnedSlice(allocator);
        return 1;
    }
    return 0;
}

fn readSkipdTimestampOrNow(allocator: std.mem.Allocator, socket_path: []const u8, key: []const u8) u64 {
    var client = SkipdClient.connect(socket_path) catch return nowMs();
    defer client.deinit();
    const raw = client.getAlloc(allocator, key) catch return nowMs();
    if (raw) |val| {
        defer allocator.free(val);
        const trimmed = std.mem.trim(u8, val, " \t\r\n");
        if (trimmed.len > 0) {
            const parsed = std.fmt.parseInt(u64, trimmed, 10) catch 0;
            if (parsed > 0) return parsed;
        }
    }
    return nowMs();
}

fn isJsonCacheFresh(allocator: std.mem.Allocator, index_file: []const u8, meta_file: []const u8, expected_ts: u64, expected_count: usize) bool {
    if (expected_ts == 0) return false;
    const cached_ts = readMetaValueAlloc(allocator, meta_file, "config_ts") catch return false;
    defer allocator.free(cached_ts);
    const expected_str = std.fmt.allocPrint(allocator, "{d}", .{expected_ts}) catch return false;
    defer allocator.free(expected_str);
    if (!std.mem.eql(u8, cached_ts, expected_str)) return false;
    const idx_content = readFileAllocCompat(allocator, index_file, 4 * 1024 * 1024) catch return false;
    defer allocator.free(idx_content);
    var count: usize = 0;
    var lines = std.mem.splitScalar(u8, idx_content, '\n');
    while (lines.next()) |line| {
        if (std.mem.trim(u8, line, " \t\r").len > 0) count += 1;
    }
    return count == expected_count;
}

fn warmJsonCache(allocator: std.mem.Allocator, socket_path: []const u8, nodes: []const NodeRecord, skip_if_fresh: bool) !usize {
    const cache_dir = "/koolshare/configs/fancyss/node_json_cache";
    const tmp_dir = "/koolshare/configs/fancyss/node_json_cache.tmp.node_tool";
    const old_dir = "/koolshare/configs/fancyss/node_json_cache.old.node_tool";
    const meta_file = "/koolshare/configs/fancyss/node_json_cache.meta";
    const index_file = "/koolshare/configs/fancyss/node_json_cache/nodes_index.txt";
    const config_ts = readSkipdTimestampOrNow(allocator, socket_path, "fss_node_config_ts");

    if (skip_if_fresh and isJsonCacheFresh(allocator, index_file, meta_file, config_ts, nodes.len)) {
        return nodes.len;
    }

    try ensureCleanDir(tmp_dir);
    for (nodes) |node| {
        const file_path = try std.fmt.allocPrint(allocator, "{s}/{s}.json", .{ tmp_dir, node.id });
        defer allocator.free(file_path);
        try writeFileAtomic(file_path, node.raw_json);
    }
    try writeJsonIndexFile(allocator, tmp_dir, nodes);
    try replaceDirAtomic(cache_dir, tmp_dir, old_dir);
    try writeSimpleMeta(meta_file, "config_ts", config_ts);
    return nodes.len;
}

fn warmEnvCache(allocator: std.mem.Allocator, socket_path: []const u8, nodes: []const NodeRecord) !usize {
    const cache_dir = "/koolshare/configs/fancyss/node_env_cache";
    const tmp_dir = "/koolshare/configs/fancyss/node_env_cache.tmp.node_tool";
    const old_dir = "/koolshare/configs/fancyss/node_env_cache.old.node_tool";
    const meta_file = "/koolshare/configs/fancyss/node_env_cache.meta";
    const obfs_file = "/koolshare/configs/fancyss/node_env_cache/ss_obfs_ids.txt";
    const config_ts = readSkipdTimestampOrNow(allocator, socket_path, "fss_node_config_ts");

    try ensureCleanDir(tmp_dir);
    var obfs_ids = std.ArrayList(u8){};
    defer obfs_ids.deinit(allocator);

    for (nodes) |node| {
        const env_path = try std.fmt.allocPrint(allocator, "{s}/{s}.env", .{ tmp_dir, node.id });
        defer allocator.free(env_path);
        const env_content = try renderNodeEnvAlloc(allocator, node.raw_json);
        defer allocator.free(env_content);
        try writeFileAtomic(env_path, env_content);

        if (std.mem.eql(u8, node.type_id, "0")) {
            if (containsSsObfs(node.raw_json)) {
                if (obfs_ids.items.len > 0) try obfs_ids.append(allocator, '\n');
                try obfs_ids.appendSlice(allocator, node.id);
            }
        }
    }

    const obfs_path = try allocator.dupe(u8, try std.fmt.allocPrint(allocator, "{s}/ss_obfs_ids.txt", .{tmp_dir}));
    defer allocator.free(obfs_path);
    try writeFileAtomic(obfs_path, obfs_ids.items);
    try replaceDirAtomic(cache_dir, tmp_dir, old_dir);
    try writeSimpleMeta(meta_file, "config_ts", config_ts);
    _ = obfs_file;
    return nodes.len;
}

fn warmDirectDomainsCache(allocator: std.mem.Allocator, socket_path: []const u8, nodes: []const NodeRecord) !usize {
    const cache_file = "/koolshare/configs/fancyss/node_direct_domains.txt";
    const meta_file = "/koolshare/configs/fancyss/node_direct_domains.meta";
    const catalog_ts = readSkipdTimestampOrNow(allocator, socket_path, "fss_node_catalog_ts");
    var domain_arena = std.heap.ArenaAllocator.init(allocator);
    defer domain_arena.deinit();
    const arena = domain_arena.allocator();

    var domains = std.ArrayList([]const u8){};
    defer domains.deinit(arena);

    for (nodes) |node| {
        try collectNodeDirectDomains(arena, node, &domains);
    }

    std.mem.sort([]const u8, domains.items, {}, lessThanString);
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    for (domains.items, 0..) |domain, idx| {
        if (idx > 0) try writer.writeByte('\n');
        try writer.writeAll(domain);
    }
    if (out.items.len > 0) try writer.writeByte('\n');
    try writeFileAtomic(cache_file, out.items);
    try writeSimpleMeta(meta_file, "catalog_ts", catalog_ts);
    return domains.items.len;
}

fn ensureCleanDir(path: []const u8) !void {
    std.fs.cwd().deleteTree(path) catch {};
    try ensureDirExistsCompat(path);
}

fn ensureDirExistsCompat(path: []const u8) !void {
    std.fs.cwd().makePath(path) catch |err| {
        if (std.fs.cwd().openDir(path, .{})) |opened_dir| {
            var dir = opened_dir;
            dir.close();
        } else |_| {
            return err;
        }
    };
}

fn replaceDirAtomic(target: []const u8, tmp_dir: []const u8, old_dir: []const u8) !void {
    std.fs.cwd().deleteTree(old_dir) catch {};
    std.fs.cwd().rename(target, old_dir) catch {};
    try std.fs.cwd().rename(tmp_dir, target);
    std.fs.cwd().deleteTree(old_dir) catch {};
}

fn writeFileAtomic(path: []const u8, content: []const u8) !void {
    var file = try std.fs.cwd().createFile(path, .{ .truncate = true });
    defer file.close();
    try file.writeAll(content);
}

fn writeExecutableFileAtomic(path: []const u8, content: []const u8) !void {
    var file = try std.fs.cwd().createFile(path, .{ .truncate = true, .mode = 0o755 });
    defer file.close();
    try file.writeAll(content);
}

fn upsertMetaValue(path: []const u8, key: []const u8, value: []const u8) !void {
    const content = try readFileAllocCompat(std.heap.c_allocator, path, max_skipd_frame);
    defer std.heap.c_allocator.free(content);

    var out = std.ArrayList(u8){};
    defer out.deinit(std.heap.c_allocator);
    const writer = out.writer(std.heap.c_allocator);
    var replaced = false;
    var lines = std.mem.splitScalar(u8, content, '\n');
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        if (std.mem.startsWith(u8, line, key) and line.len > key.len and line[key.len] == '=') {
            try writer.print("{s}={s}\n", .{ key, value });
            replaced = true;
        } else {
            try writer.writeAll(line);
            try writer.writeByte('\n');
        }
    }
    if (!replaced) {
        try writer.print("{s}={s}\n", .{ key, value });
    }
    try writeFileAtomic(path, out.items);
}

fn writeSimpleMeta(path: []const u8, key: []const u8, value: u64) !void {
    const content = try std.fmt.allocPrint(std.heap.c_allocator, "{s}={d}\n", .{ key, value });
    defer std.heap.c_allocator.free(content);
    try writeFileAtomic(path, content);
}

fn writeJsonIndexFile(allocator: std.mem.Allocator, dir_path: []const u8, nodes: []const NodeRecord) !void {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    for (nodes) |node| {
        const method = try extractStringFieldAlloc(allocator, node.raw_json, "method");
        defer if (method) |value| allocator.free(value);
        const ss_obfs = try extractStringFieldAlloc(allocator, node.raw_json, "ss_obfs");
        defer if (ss_obfs) |value| allocator.free(value);
        const type_padded = if (node.type_id.len == 1)
            try std.fmt.allocPrint(allocator, "0{s}", .{node.type_id})
        else
            try allocator.dupe(u8, node.type_id);
        defer allocator.free(type_padded);
        try writer.print("{s}|{s}|{s}|{s}{s}\n", .{
            node.id,
            type_padded,
            if (ss_obfs) |value| value else "",
            if (method) |value| value else "",
            if (node.retired_transport) "|retired" else "",
        });
    }
    const path = try std.fmt.allocPrint(allocator, "{s}/nodes_index.txt", .{dir_path});
    defer allocator.free(path);
    try writeFileAtomic(path, out.items);
}

fn renderNodeEnvAlloc(allocator: std.mem.Allocator, raw_json: []const u8) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, raw_json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidArguments;

    var keys = std.ArrayList([]const u8){};
    defer keys.deinit(allocator);
    var it = parsed.value.object.iterator();
    while (it.next()) |entry| {
        if (entry.key_ptr.*.len == 0) continue;
        if (entry.key_ptr.*[0] == '_') continue;
        if (entry.value_ptr.* == .null) continue;
        const rendered = try jsonValueToPlainStringAlloc(allocator, entry.value_ptr.*);
        defer allocator.free(rendered);
        if (rendered.len == 0) continue;
        try keys.append(allocator, try allocator.dupe(u8, entry.key_ptr.*));
    }
    defer for (keys.items) |key| allocator.free(key);
    std.mem.sort([]const u8, keys.items, {}, lessThanString);

    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    try writer.writeAll("WT_NODE_ENV_FIELDS=");
    for (keys.items, 0..) |key, idx| {
        if (idx > 0) try writer.writeByte(' ');
        try writer.writeAll(key);
    }
    try writer.writeByte('\n');

    for (keys.items) |key| {
        const value = parsed.value.object.get(key).?;
        const plain = try jsonValueToPlainStringAlloc(allocator, value);
        defer allocator.free(plain);
        const quoted = try shellQuoteAlloc(allocator, plain);
        defer allocator.free(quoted);
        try writer.print("WTN_{s}={s}\n", .{ key, quoted });
    }
    return try out.toOwnedSlice(allocator);
}

const FancyssEnvField = struct {
    export_name: []const u8,
    store_name: []const u8,
};

fn renderFancyssNodeEnvAlloc(allocator: std.mem.Allocator, node_id: []const u8, raw_json: []const u8, fields_csv: ?[]const u8) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, raw_json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidArguments;

    const source = if (parsed.value.object.get("_source")) |value|
        try jsonValueToPlainStringAlloc(allocator, value)
    else
        try allocator.dupe(u8, "");
    defer allocator.free(source);
    const b64_mode = if (parsed.value.object.get("_b64_mode")) |value|
        try jsonValueToPlainStringAlloc(allocator, value)
    else
        try allocator.dupe(u8, "");
    defer allocator.free(b64_mode);

    var fields = std.ArrayList(FancyssEnvField){};
    defer fields.deinit(allocator);

    if (fields_csv) |csv| {
        var it = std.mem.tokenizeAny(u8, csv, ", \t\r\n");
        while (it.next()) |field| {
            try fields.append(allocator, .{
                .export_name = try allocator.dupe(u8, field),
                .store_name = try allocator.dupe(u8, fancyssResolveStoreField(field)),
            });
        }
    } else {
        var it = parsed.value.object.iterator();
        while (it.next()) |entry| {
            if (entry.key_ptr.*.len == 0) continue;
            if (entry.key_ptr.*[0] == '_') continue;
            if (entry.value_ptr.* == .null) continue;
            try fields.append(allocator, .{
                .export_name = try allocator.dupe(u8, entry.key_ptr.*),
                .store_name = try allocator.dupe(u8, fancyssResolveStoreField(entry.key_ptr.*)),
            });
        }
        std.mem.sort(FancyssEnvField, fields.items, {}, lessThanFancyssEnvField);
    }
    defer for (fields.items) |field| {
        allocator.free(field.export_name);
        allocator.free(field.store_name);
    };

    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);

    const node_id_quoted = try shellQuoteAlloc(allocator, node_id);
    defer allocator.free(node_id_quoted);
    try writer.print("export FSS_NODE_CURRENT_ID={s}\n", .{node_id_quoted});
    try writer.print("export ssconf_basic_node={s}\n", .{node_id_quoted});

    for (fields.items) |field| {
        const raw_value = parsed.value.object.get(field.store_name) orelse continue;
        if (raw_value == .null) continue;

        var plain = try jsonValueToPlainStringAlloc(allocator, raw_value);
        defer allocator.free(plain);
        if (plain.len == 0) continue;

        if (fancyssIsB64Field(field.store_name)) {
            if (!std.mem.eql(u8, b64_mode, "raw") and std.mem.eql(u8, source, "subscribe")) {
                const decoded = try base64DecodeOrDupAlloc(allocator, plain);
                allocator.free(plain);
                plain = decoded;
            }
            if (fancyssNeedsCompactJson(field.store_name)) {
                const compacted = try compactJsonStringOrDupAlloc(allocator, plain);
                defer allocator.free(compacted);
                const encoded = try base64EncodeAlloc(allocator, compacted);
                allocator.free(plain);
                plain = encoded;
            }
        }

        const quoted = try shellQuoteAlloc(allocator, plain);
        defer allocator.free(quoted);
        try writer.print("export ss_basic_{s}={s}\n", .{ field.export_name, quoted });
    }

    return try out.toOwnedSlice(allocator);
}

fn lessThanFancyssEnvField(_: void, lhs: FancyssEnvField, rhs: FancyssEnvField) bool {
    return std.mem.lessThan(u8, lhs.export_name, rhs.export_name);
}

fn fancyssResolveStoreField(field: []const u8) []const u8 {
    if (std.mem.eql(u8, field, "xray_svn")) return "xray_vcn";
    if (std.mem.eql(u8, field, "hy2_svn")) return "hy2_vcn";
    return field;
}

fn fancyssIsB64Field(field: []const u8) bool {
    return std.mem.eql(u8, field, "password") or
        std.mem.eql(u8, field, "naive_pass") or
        std.mem.eql(u8, field, "v2ray_json") or
        std.mem.eql(u8, field, "xray_json") or
        std.mem.eql(u8, field, "tuic_json");
}

fn fancyssNeedsCompactJson(field: []const u8) bool {
    return std.mem.eql(u8, field, "v2ray_json") or
        std.mem.eql(u8, field, "xray_json") or
        std.mem.eql(u8, field, "tuic_json");
}

fn base64DecodeOrDupAlloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    const size = std.base64.standard.Decoder.calcSizeForSlice(input) catch return allocator.dupe(u8, input);
    const out = try allocator.alloc(u8, size);
    errdefer allocator.free(out);
    std.base64.standard.Decoder.decode(out, input) catch {
        allocator.free(out);
        return allocator.dupe(u8, input);
    };
    return out;
}

fn base64EncodeAlloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    const size = std.base64.standard.Encoder.calcSize(input.len);
    const out = try allocator.alloc(u8, size);
    _ = std.base64.standard.Encoder.encode(out, input);
    return out;
}

fn compactJsonStringOrDupAlloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    var parsed = std.json.parseFromSlice(std.json.Value, allocator, input, .{}) catch return allocator.dupe(u8, input);
    defer parsed.deinit();
    return renderCompactJsonAlloc(allocator, parsed.value);
}

fn jsonValueToPlainStringAlloc(allocator: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return switch (value) {
        .string => try allocator.dupe(u8, value.string),
        .integer => try std.fmt.allocPrint(allocator, "{d}", .{value.integer}),
        .float => try std.fmt.allocPrint(allocator, "{d}", .{value.float}),
        .bool => try allocator.dupe(u8, if (value.bool) "1" else "0"),
        .number_string => try allocator.dupe(u8, value.number_string),
        .null => try allocator.dupe(u8, ""),
        else => try renderCompactJsonAlloc(allocator, value),
    };
}

fn shellQuoteAlloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    try writer.writeByte('\'');
    for (input) |ch| {
        if (ch == '\'') {
            try writer.writeAll("'\\''");
        } else {
            try writer.writeByte(ch);
        }
    }
    try writer.writeByte('\'');
    return try out.toOwnedSlice(allocator);
}

fn containsSsObfs(raw_json: []const u8) bool {
    var parsed = std.json.parseFromSlice(std.json.Value, std.heap.c_allocator, raw_json, .{}) catch return false;
    defer parsed.deinit();
    if (parsed.value != .object) return false;
    const value = parsed.value.object.get("ss_obfs") orelse return false;
    if (value != .string) return false;
    return std.mem.eql(u8, value.string, "http") or std.mem.eql(u8, value.string, "tls");
}

fn containsSsTlsObfs(raw_json: []const u8) bool {
    var parsed = std.json.parseFromSlice(std.json.Value, std.heap.c_allocator, raw_json, .{}) catch return false;
    defer parsed.deinit();
    if (parsed.value != .object) return false;
    const value = parsed.value.object.get("ss_obfs") orelse return false;
    if (value != .string) return false;
    return std.mem.eql(u8, value.string, "tls");
}

fn shuntSupportsSsObfs(raw_json: []const u8) bool {
    var parsed = std.json.parseFromSlice(std.json.Value, std.heap.c_allocator, raw_json, .{}) catch return true;
    defer parsed.deinit();
    if (parsed.value != .object) return true;
    const value = parsed.value.object.get("ss_obfs") orelse return true;
    if (value != .string) return true;
    return value.string.len == 0 or std.mem.eql(u8, value.string, "0") or std.mem.eql(u8, value.string, "http");
}

fn looksLikeDomain(host: []const u8) bool {
    if (host.len == 0) return false;
    if (host[0] == '.' or host[host.len - 1] == '.' or host[0] == '-' or host[host.len - 1] == '-') return false;
    if (std.mem.indexOfScalar(u8, host, ':') != null) return false;
    if (std.mem.indexOfScalar(u8, host, '.') == null) return false;
    var all_numeric_or_dot = true;
    for (host) |ch| {
        const is_digit = ch >= '0' and ch <= '9';
        const is_alpha = (ch >= 'a' and ch <= 'z') or (ch >= 'A' and ch <= 'Z');
        if (!is_digit and !is_alpha and ch != '.' and ch != '-') return false;
        if (!is_digit and ch != '.') {
            all_numeric_or_dot = false;
        }
    }
    return !all_numeric_or_dot;
}

fn containsSlice(items: []const []const u8, value: []const u8) bool {
    for (items) |item| {
        if (std.mem.eql(u8, item, value)) return true;
    }
    return false;
}

fn parsePortU16(text: []const u8) ?u16 {
    const trimmed = std.mem.trim(u8, text, " \t\r\n");
    if (trimmed.len == 0) return null;
    for (trimmed) |ch| {
        if (ch < '0' or ch > '9') return null;
    }
    return std.fmt.parseInt(u16, trimmed, 10) catch null;
}

fn reservePortText(used: *std.AutoHashMap(u16, void), text: []const u8) !void {
    if (parsePortU16(text)) |port| {
        try used.put(port, {});
    }
}

fn reservePortsFromNetstat(allocator: std.mem.Allocator, used: *std.AutoHashMap(u16, void)) !void {
    const result = try std.process.Child.run(.{
        .allocator = allocator,
        .argv = &.{
            "sh",
            "-c",
            "netstat -an 2>/dev/null | awk '/^(tcp|udp|raw)/ { n = split($4, parts, \":\"); port = parts[n]; if (port ~ /^[0-9]+$/) print port }'",
        },
        .max_output_bytes = 256 * 1024,
    });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);

    if (result.term != .Exited or result.term.Exited != 0) return;

    var lines = std.mem.splitScalar(u8, result.stdout, '\n');
    while (lines.next()) |line| {
        try reservePortText(used, line);
    }
}

fn reservePortsFromMaterializeIndex(allocator: std.mem.Allocator, used: *std.AutoHashMap(u16, void), index_file: []const u8) !void {
    if (!fileExists(index_file)) return;
    const content = try readFileAllocCompat(allocator, index_file, max_skipd_frame);
    defer allocator.free(content);

    var lines = std.mem.splitScalar(u8, content, '\n');
    while (lines.next()) |line| {
        const trimmed = std.mem.trim(u8, line, " \t\r\n");
        if (trimmed.len == 0) continue;
        var parts = std.mem.splitScalar(u8, trimmed, '|');
        _ = parts.next();
        const port_text = parts.next() orelse "";
        try reservePortText(used, port_text);
    }
}

fn buildWebtestObfsStartPortMap(allocator: std.mem.Allocator, ids_file: []const u8, nodes: []const NodeRecord, index_file: []const u8) !std.StringHashMap(u16) {
    var port_map = std.StringHashMap(u16).init(allocator);
    errdefer port_map.deinit();

    const ids_content = try readFileAllocCompat(allocator, ids_file, max_skipd_frame);
    defer allocator.free(ids_content);

    var obfs_ids = std.ArrayList([]const u8){};
    defer obfs_ids.deinit(allocator);

    var lines = std.mem.splitScalar(u8, ids_content, '\n');
    while (lines.next()) |raw_line| {
        const node_id = std.mem.trim(u8, raw_line, " \t\r\n");
        if (node_id.len == 0) continue;
        const idx = findNodeIndexById(nodes, node_id) orelse continue;
        const node = nodes[idx];
        if (std.mem.eql(u8, node.type_id, "0")) {
            if (!containsSsTlsObfs(node.raw_json)) continue;
        } else if (!std.mem.eql(u8, node.type_id, "1") and
            !std.mem.eql(u8, node.type_id, "7") and
            !std.mem.eql(u8, node.type_id, "9"))
        {
            continue;
        }
        try obfs_ids.append(allocator, node.id);
    }

    if (obfs_ids.items.len == 0) return port_map;

    var used = std.AutoHashMap(u16, void).init(allocator);
    defer used.deinit();
    try reservePortsFromMaterializeIndex(allocator, &used, index_file);
    try reservePortsFromNetstat(allocator, &used);

    const min_port: u32 = 12000;
    const max_port: u32 = 31999;
    const range: u32 = max_port - min_port + 1;
    var prng = std.Random.DefaultPrng.init(@as(u64, @intCast(std.time.microTimestamp())));
    const random = prng.random();
    var next_offset = random.uintLessThan(u32, range);

    for (obfs_ids.items) |node_id| {
        var assigned: ?u16 = null;
        var offset: u32 = 0;
        while (offset < range) : (offset += 1) {
            const candidate_u32 = min_port + ((next_offset + offset) % range);
            const candidate: u16 = @intCast(candidate_u32);
            if (used.contains(candidate)) continue;
            try used.put(candidate, {});
            try port_map.put(node_id, candidate);
            assigned = candidate;
            next_offset = (candidate_u32 - min_port + 1) % range;
            break;
        }
        if (assigned == null) return error.NoSpaceLeft;
    }

    return port_map;
}

const RuntimeArtifactPaths = struct {
    root_dir: []u8,
    node_dir: []u8,
    meta_dir: []u8,
    index_file: []u8,
    agg_file: []u8,
    global_meta_file: []u8,

    fn deinit(self: *RuntimeArtifactPaths, allocator: std.mem.Allocator) void {
        allocator.free(self.root_dir);
        allocator.free(self.node_dir);
        allocator.free(self.meta_dir);
        allocator.free(self.index_file);
        allocator.free(self.agg_file);
        allocator.free(self.global_meta_file);
    }
};

fn initRuntimeArtifactPaths(allocator: std.mem.Allocator, output_dir: []const u8) !RuntimeArtifactPaths {
    return .{
        .root_dir = try allocator.dupe(u8, output_dir),
        .node_dir = try std.fmt.allocPrint(allocator, "{s}/nodes", .{output_dir}),
        .meta_dir = try std.fmt.allocPrint(allocator, "{s}/meta", .{output_dir}),
        .index_file = try std.fmt.allocPrint(allocator, "{s}/materialize_index.txt", .{output_dir}),
        .agg_file = try std.fmt.allocPrint(allocator, "{s}/all_outbounds.json", .{output_dir}),
        .global_meta_file = try std.fmt.allocPrint(allocator, "{s}/cache.meta", .{output_dir}),
    };
}

fn resetRuntimeArtifactOutput(paths: RuntimeArtifactPaths) !void {
    std.fs.cwd().deleteTree(paths.node_dir) catch {};
    std.fs.cwd().deleteTree(paths.meta_dir) catch {};
    std.fs.cwd().deleteFile(paths.index_file) catch {};
    std.fs.cwd().deleteFile(paths.agg_file) catch {};
    std.fs.cwd().deleteFile(paths.global_meta_file) catch {};
    try ensureDirExistsCompat(paths.root_dir);
    try ensureDirExistsCompat(paths.node_dir);
    try ensureDirExistsCompat(paths.meta_dir);
}

fn writeRuntimeArtifactIndexAndAggregate(allocator: std.mem.Allocator, paths: RuntimeArtifactPaths, ids: []const []const u8) !void {
    var index = std.ArrayList(u8){};
    defer index.deinit(allocator);
    var aggregate = std.ArrayList(u8){};
    defer aggregate.deinit(allocator);
    const agg_writer = aggregate.writer(allocator);
    try agg_writer.writeAll("{\n  \"outbounds\": [\n");
    var first_out = true;

    for (ids) |node_id| {
        const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ paths.meta_dir, node_id });
        defer allocator.free(meta_path);
        const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ paths.node_dir, node_id });
        defer allocator.free(out_path);
        if (!fileExists(meta_path) or !fileExists(out_path)) continue;

        const start_port = try readMetaValueAlloc(allocator, meta_path, "start_port");
        defer allocator.free(start_port);
        if (index.items.len > 0) try index.append(allocator, '\n');
        try index.appendSlice(allocator, node_id);
        try index.append(allocator, '|');
        try index.appendSlice(allocator, start_port);

        const out_json = try readFileAllocCompat(allocator, out_path, max_skipd_frame);
        defer allocator.free(out_json);
        if (!first_out) try agg_writer.writeAll(",\n");
        first_out = false;
        try agg_writer.writeAll(out_json);
    }
    try agg_writer.writeAll("\n  ]\n}\n");

    if (index.items.len > 0) {
        try writeFileAtomic(paths.index_file, index.items);
        try writeFileAtomic(paths.agg_file, aggregate.items);
    } else {
        std.fs.cwd().deleteFile(paths.index_file) catch {};
        std.fs.cwd().deleteFile(paths.agg_file) catch {};
    }
}

fn collectRuntimeArtifactSummary(allocator: std.mem.Allocator, meta_dir: []const u8, nodes: []const NodeRecord, profile: RuntimeArtifactProfile) !RuntimeArtifactSummary {
    var summary = RuntimeArtifactSummary.init();
    errdefer summary.deinit(allocator);

    for (nodes) |node| {
        if (!runtimeArtifactProfileAcceptsNode(profile, node)) continue;
        const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
        defer allocator.free(meta_path);
        if (!fileExists(meta_path)) {
            summary.missing_count += 1;
            continue;
        }

        const builder = try readMetaValueAlloc(allocator, meta_path, "builder");
        defer allocator.free(builder);
        const reason = try readMetaValueAlloc(allocator, meta_path, "builder_reason");
        defer allocator.free(reason);

        if (std.mem.eql(u8, builder, "native")) {
            summary.native_count += 1;
        } else if (std.mem.eql(u8, builder, "shell")) {
            summary.shell_count += 1;
            try bumpStatItem(allocator, &summary.shell_reasons, if (reason.len > 0) reason else "unknown");
        } else {
            summary.other_count += 1;
        }
    }

    return summary;
}

fn writeRuntimeArtifactSummary(writer: anytype, summary: RuntimeArtifactSummary) !void {
    try writer.print("builder_native: {d}\n", .{summary.native_count});
    try writer.print("builder_shell: {d}\n", .{summary.shell_count});
    if (summary.missing_count > 0) try writer.print("builder_missing: {d}\n", .{summary.missing_count});
    if (summary.other_count > 0) try writer.print("builder_other: {d}\n", .{summary.other_count});
    for (summary.shell_reasons.items) |item| {
        try writer.print("shell_reason: {s}={d}\n", .{ item.key, item.count });
    }
}

fn persistRuntimeArtifactSummaryMeta(allocator: std.mem.Allocator, meta_path: []const u8, summary: RuntimeArtifactSummary) !void {
    const native_text = try std.fmt.allocPrint(allocator, "{d}", .{summary.native_count});
    defer allocator.free(native_text);
    const shell_text = try std.fmt.allocPrint(allocator, "{d}", .{summary.shell_count});
    defer allocator.free(shell_text);
    const missing_text = try std.fmt.allocPrint(allocator, "{d}", .{summary.missing_count});
    defer allocator.free(missing_text);
    const other_text = try std.fmt.allocPrint(allocator, "{d}", .{summary.other_count});
    defer allocator.free(other_text);

    try upsertMetaValue(meta_path, "builder_native", native_text);
    try upsertMetaValue(meta_path, "builder_shell", shell_text);
    try upsertMetaValue(meta_path, "builder_missing", missing_text);
    try upsertMetaValue(meta_path, "builder_other", other_text);

    var reasons = std.ArrayList(u8){};
    defer reasons.deinit(allocator);
    const writer = reasons.writer(allocator);
    for (summary.shell_reasons.items, 0..) |item, idx| {
        if (idx > 0) try writer.writeByte(',');
        try writer.print("{s}={d}", .{ item.key, item.count });
    }
    try upsertMetaValue(meta_path, "builder_shell_reasons", reasons.items);
}

fn materializeRuntimeArtifactsFresh(allocator: std.mem.Allocator, socket_path: []const u8, all_nodes: []const NodeRecord, selected_nodes: []const NodeRecord, output_dir: []const u8, profile: RuntimeArtifactProfile) !usize {
    var paths = try initRuntimeArtifactPaths(allocator, output_dir);
    defer paths.deinit(allocator);

    try resetRuntimeArtifactOutput(paths);
    _ = try warmJsonCache(allocator, socket_path, all_nodes, true);

    var ids = std.ArrayList([]const u8){};
    defer ids.deinit(allocator);
    for (selected_nodes) |node| {
        if (!runtimeArtifactProfileAcceptsNode(profile, node)) continue;
        if (!containsSliceConst(ids.items, node.id)) {
            try ids.append(allocator, node.id);
        }
        if (std.mem.eql(u8, node.type_id, "10")) {
            if (try resolveChainEndpoints(allocator, node, all_nodes)) |pair| {
                if (!containsSliceConst(ids.items, pair.relay.id)) {
                    try ids.append(allocator, pair.relay.id);
                }
            }
        }
    }
    std.mem.sort([]const u8, ids.items, {}, lessThanNumericString);

    if (ids.items.len == 0) {
        return 0;
    }

    const ids_file = try std.fmt.allocPrint(allocator, "/tmp/node_tool_runtime_ids_{d}.txt", .{std.time.microTimestamp()});
    defer {
        std.fs.cwd().deleteFile(ids_file) catch {};
        allocator.free(ids_file);
    }
    const ids_blob = try joinIdsWithNewlineAlloc(allocator, ids.items);
    defer allocator.free(ids_blob);
    try writeFileAtomic(ids_file, ids_blob);

    var runtime_cfg = try loadWebtestRuntimeConfig(allocator, socket_path);
    defer runtime_cfg.deinit(allocator);
    runtime_cfg.profile = profile;
    var obfs_start_ports = try buildWebtestObfsStartPortMap(allocator, ids_file, all_nodes, paths.index_file);
    defer obfs_start_ports.deinit();
    try buildWebtestNodeArtifactsWithShell(allocator, ids_file, all_nodes, paths.root_dir, paths.node_dir, paths.meta_dir, runtime_cfg, &obfs_start_ports);
    try writeRuntimeArtifactIndexAndAggregate(allocator, paths, ids.items);
    try writeWebtestGlobalMeta(allocator, socket_path, paths.global_meta_file, ids.items, runtimeArtifactProfileLabel(profile));
    var summary = try collectRuntimeArtifactSummary(allocator, paths.meta_dir, selected_nodes, profile);
    defer summary.deinit(allocator);
    try persistRuntimeArtifactSummaryMeta(allocator, paths.global_meta_file, summary);
    return ids.items.len;
}

fn warmWebtestArtifacts(allocator: std.mem.Allocator, socket_path: []const u8, nodes: []const NodeRecord) !usize {
    const cache_dir = "/koolshare/configs/fancyss/webtest_cache";
    const node_dir = "/koolshare/configs/fancyss/webtest_cache/nodes";
    const meta_dir = "/koolshare/configs/fancyss/webtest_cache/meta";
    const index_file = "/koolshare/configs/fancyss/webtest_cache/materialize_index.txt";
    const agg_file = "/koolshare/configs/fancyss/webtest_cache/all_outbounds.json";
    const global_meta_file = "/koolshare/configs/fancyss/webtest_cache/cache.meta";

    try ensureDirExistsCompat(cache_dir);
    try ensureDirExistsCompat(node_dir);
    try ensureDirExistsCompat(meta_dir);

    var ids = std.ArrayList([]const u8){};
    defer ids.deinit(allocator);
    for (nodes) |node| {
        if (!isWebtestXrayLike(node)) continue;
        if (!containsSliceConst(ids.items, node.id)) {
            try ids.append(allocator, node.id);
        }
        if (std.mem.eql(u8, node.type_id, "10")) {
            if (try resolveChainEndpoints(allocator, node, nodes)) |pair| {
                if (!containsSliceConst(ids.items, pair.relay.id)) {
                    try ids.append(allocator, pair.relay.id);
                }
            }
        }
    }
    std.mem.sort([]const u8, ids.items, {}, lessThanNumericString);

    if (ids.items.len == 0) {
        std.fs.cwd().deleteFile(index_file) catch {};
        std.fs.cwd().deleteFile(agg_file) catch {};
        std.fs.cwd().deleteFile(global_meta_file) catch {};
        return 0;
    }

    const ids_file = try std.fmt.allocPrint(allocator, "/tmp/node_tool_webtest_ids_{d}.txt", .{std.time.microTimestamp()});
    defer {
        std.fs.cwd().deleteFile(ids_file) catch {};
        allocator.free(ids_file);
    }
    const ids_blob = try joinIdsWithNewlineAlloc(allocator, ids.items);
    defer allocator.free(ids_blob);
    try writeFileAtomic(ids_file, ids_blob);
    const build_ids_file = try std.fmt.allocPrint(allocator, "/tmp/node_tool_webtest_build_ids_{d}.txt", .{std.time.microTimestamp()});
    defer {
        std.fs.cwd().deleteFile(build_ids_file) catch {};
        allocator.free(build_ids_file);
    }
    if (try webtestGlobalMetaMatches(allocator, socket_path, global_meta_file, ids.items)) {
        try collectMissingWebtestIds(allocator, node_dir, meta_dir, nodes, ids.items, build_ids_file);
    } else {
        try writeFileAtomic(build_ids_file, ids_blob);
    }

    const build_content = try readFileAllocCompat(allocator, build_ids_file, max_skipd_frame);
    defer allocator.free(build_content);
    if (std.mem.trim(u8, build_content, " \t\r\n").len > 0) {
        var runtime_cfg = try loadWebtestRuntimeConfig(allocator, socket_path);
        defer runtime_cfg.deinit(allocator);
        var obfs_start_ports = try buildWebtestObfsStartPortMap(allocator, build_ids_file, nodes, index_file);
        defer obfs_start_ports.deinit();
        try buildWebtestNodeArtifactsWithShell(allocator, build_ids_file, nodes, cache_dir, node_dir, meta_dir, runtime_cfg, &obfs_start_ports);
    }

    var index = std.ArrayList(u8){};
    defer index.deinit(allocator);
    var aggregate = std.ArrayList(u8){};
    defer aggregate.deinit(allocator);
    const agg_writer = aggregate.writer(allocator);
    try agg_writer.writeAll("{\n  \"outbounds\": [\n");
    var first_out = true;

    for (ids.items) |node_id| {
        const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node_id });
        defer allocator.free(meta_path);
        const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node_id });
        defer allocator.free(out_path);
        if (!fileExists(meta_path) or !fileExists(out_path)) continue;

        const start_port = try readMetaValueAlloc(allocator, meta_path, "start_port");
        defer allocator.free(start_port);
        if (index.items.len > 0) try index.append(allocator, '\n');
        try index.appendSlice(allocator, node_id);
        try index.append(allocator, '|');
        try index.appendSlice(allocator, start_port);

        const out_json = try readFileAllocCompat(allocator, out_path, max_skipd_frame);
        defer allocator.free(out_json);
        if (!first_out) try agg_writer.writeAll(",\n");
        first_out = false;
        try agg_writer.writeAll(out_json);
    }
    try agg_writer.writeAll("\n  ]\n}\n");

    if (index.items.len > 0) {
        try writeFileAtomic(index_file, index.items);
        try writeFileAtomic(agg_file, aggregate.items);
    } else {
        std.fs.cwd().deleteFile(index_file) catch {};
        std.fs.cwd().deleteFile(agg_file) catch {};
    }

    try writeWebtestGlobalMeta(allocator, socket_path, global_meta_file, ids.items, "webtest");
    var summary = try collectRuntimeArtifactSummary(allocator, meta_dir, nodes, .webtest);
    defer summary.deinit(allocator);
    try persistRuntimeArtifactSummaryMeta(allocator, global_meta_file, summary);
    return ids.items.len;
}

fn webtestGlobalMetaMatches(allocator: std.mem.Allocator, socket_path: []const u8, path: []const u8, ids: []const []const u8) !bool {
    if (!fileExists(path)) return false;

    const cache_rev = try readMetaValueAlloc(allocator, path, "cache_rev");
    defer allocator.free(cache_rev);
    const gen_rev = try readMetaValueAlloc(allocator, path, "gen_rev");
    defer allocator.free(gen_rev);
    const linux_ver = try readMetaValueAlloc(allocator, path, "linux_ver");
    defer allocator.free(linux_ver);
    const cache_resolv_mode = try readMetaValueAlloc(allocator, path, "server_resolv_mode");
    defer allocator.free(cache_resolv_mode);
    const cache_resolver = try readMetaValueAlloc(allocator, path, "server_resolver");
    defer allocator.free(cache_resolver);
    const cache_node_config_ts = try readMetaValueAlloc(allocator, path, "node_config_ts");
    defer allocator.free(cache_node_config_ts);
    const cache_xray_count = try readMetaValueAlloc(allocator, path, "xray_count");
    defer allocator.free(cache_xray_count);
    const cache_xray_ids_md5 = try readMetaValueAlloc(allocator, path, "xray_ids_md5");
    defer allocator.free(cache_xray_ids_md5);

    var client = try SkipdClient.connect(socket_path);
    defer client.deinit();
    const server_resolver = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_server_resolv"));
    defer allocator.free(server_resolver);
    const resolv_mode_raw = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_server_resolv_mode"));
    defer allocator.free(resolv_mode_raw);
    const node_config_ts = try dupOrEmpty(allocator, try client.getAlloc(allocator, "fss_node_config_ts"));
    defer allocator.free(node_config_ts);

    const ids_blob = try joinIdsWithNewlineAlloc(allocator, ids);
    defer allocator.free(ids_blob);
    const ids_md5 = try md5Hex32Alloc(allocator, ids_blob);
    defer allocator.free(ids_md5);
    const current_linux_ver = try linuxVerStringAlloc(allocator);
    defer allocator.free(current_linux_ver);
    const expected_resolv_mode = if (std.mem.eql(u8, resolv_mode_raw, "2")) "2" else "1";
    const expected_resolver = if (server_resolver.len > 0) server_resolver else "-1";
    const expected_node_config_ts = if (node_config_ts.len > 0) node_config_ts else "0";
    const expected_count = try std.fmt.allocPrint(allocator, "{d}", .{ids.len});
    defer allocator.free(expected_count);

    return std.mem.eql(u8, cache_rev, "1") and
        std.mem.eql(u8, gen_rev, webtest_cache_gen_rev) and
        std.mem.eql(u8, linux_ver, current_linux_ver) and
        std.mem.eql(u8, cache_resolv_mode, expected_resolv_mode) and
        std.mem.eql(u8, cache_resolver, expected_resolver) and
        std.mem.eql(u8, cache_node_config_ts, expected_node_config_ts) and
        std.mem.eql(u8, cache_xray_count, expected_count) and
        std.mem.eql(u8, cache_xray_ids_md5, ids_md5);
}

fn collectMissingWebtestIds(allocator: std.mem.Allocator, node_dir: []const u8, meta_dir: []const u8, nodes: []const NodeRecord, ids: []const []const u8, out_path: []const u8) !void {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);

    for (ids) |node_id| {
        const idx = findNodeIndexById(nodes, node_id) orelse continue;
        const node = nodes[idx];
        const out_json_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node_id });
        defer allocator.free(out_json_path);
        const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node_id });
        defer allocator.free(meta_path);
        if (std.mem.eql(u8, node.type_id, "10")) {
            const chain_pair = try resolveChainEndpoints(allocator, node, nodes);
            if (chain_pair == null) {
                std.fs.cwd().deleteFile(out_json_path) catch {};
                std.fs.cwd().deleteFile(meta_path) catch {};
                continue;
            }
        }
        if (fileExists(out_json_path) and fileExists(meta_path)) {
            const cached_rev = try readMetaValueAlloc(allocator, meta_path, "node_rev");
            defer allocator.free(cached_rev);
            const current_rev = try std.fmt.allocPrint(allocator, "{d}", .{node.rev});
            defer allocator.free(current_rev);
            if (std.mem.eql(u8, cached_rev, current_rev)) {
                if (!std.mem.eql(u8, node.type_id, "10")) continue;
                if (try resolveChainEndpoints(allocator, node, nodes)) |pair| {
                    const cached_r_id = try readMetaValueAlloc(allocator, meta_path, "chain_relay_id");
                    defer allocator.free(cached_r_id);
                    const cached_l_id = try readMetaValueAlloc(allocator, meta_path, "chain_landing_id");
                    defer allocator.free(cached_l_id);
                    const cached_r_rev = try readMetaValueAlloc(allocator, meta_path, "chain_relay_rev");
                    defer allocator.free(cached_r_rev);
                    const cached_l_rev = try readMetaValueAlloc(allocator, meta_path, "chain_landing_rev");
                    defer allocator.free(cached_l_rev);
                    const cur_r_rev = try std.fmt.allocPrint(allocator, "{d}", .{pair.relay.rev});
                    defer allocator.free(cur_r_rev);
                    const cur_l_rev = try std.fmt.allocPrint(allocator, "{d}", .{pair.landing.rev});
                    defer allocator.free(cur_l_rev);
                    if (std.mem.eql(u8, cached_r_id, pair.relay.id) and
                        std.mem.eql(u8, cached_l_id, pair.landing.id) and
                        std.mem.eql(u8, cached_r_rev, cur_r_rev) and
                        std.mem.eql(u8, cached_l_rev, cur_l_rev))
                    {
                        continue;
                    }
                }
            }
        }
        try writer.writeAll(node_id);
        try writer.writeByte('\n');
    }
    try writeFileAtomic(out_path, out.items);
}

fn buildWebtestNodeArtifactsWithShell(allocator: std.mem.Allocator, ids_file: []const u8, nodes: []const NodeRecord, cache_dir: []const u8, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig, obfs_start_ports: *const std.StringHashMap(u16)) !void {
    _ = cache_dir;
    const ids_content = try readFileAllocCompat(allocator, ids_file, max_skipd_frame);
    defer allocator.free(ids_content);
    var lines = std.mem.splitScalar(u8, ids_content, '\n');
    while (lines.next()) |raw_line| {
        const node_id = std.mem.trim(u8, raw_line, " \t\r\n");
        if (node_id.len == 0) continue;
        if (findNodeIndexById(nodes, node_id)) |idx| {
            if (std.mem.eql(u8, nodes[idx].type_id, "10")) {
                if ((try resolveChainEndpoints(allocator, nodes[idx], nodes)) == null) {
                    continue;
                }
            }
            if (try buildWebtestNodeArtifactNative(allocator, nodes[idx], nodes, node_dir, meta_dir, runtime_cfg, obfs_start_ports)) {
                continue;
            }
        }
        // Native node-tool covers all supported protocols; drop stale artifacts for invalid/unsupported nodes.
        const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node_id });
        defer allocator.free(out_path);
        const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node_id });
        defer allocator.free(meta_path);
        std.fs.cwd().deleteFile(out_path) catch {};
        std.fs.cwd().deleteFile(meta_path) catch {};
    }
}

fn loadWebtestRuntimeConfig(allocator: std.mem.Allocator, socket_path: []const u8) !WebtestRuntimeConfig {
    var client = try SkipdClient.connect(socket_path);
    defer client.deinit();
    const server_resolver = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_server_resolv"));
    defer if (server_resolver.len == 0) allocator.free(server_resolver);
    const resolv_mode_raw = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_server_resolv_mode"));
    defer allocator.free(resolv_mode_raw);
    const linux_ver = try linuxVerStringAlloc(allocator);
    return .{
        .linux_ver = linux_ver,
        .resolv_mode = if (std.mem.eql(u8, resolv_mode_raw, "2")) try allocator.dupe(u8, "2") else try allocator.dupe(u8, "1"),
        .resolver = if (server_resolver.len > 0) server_resolver else try allocator.dupe(u8, "-1"),
    };
}

fn buildWebtestLeafNodeArtifactNative(allocator: std.mem.Allocator, node: NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig, obfs_start_ports: *const std.StringHashMap(u16)) !bool {
    if (std.mem.eql(u8, node.type_id, "0")) {
        return try buildWebtestSsNative(allocator, node, node_dir, meta_dir, runtime_cfg, obfs_start_ports.get(node.id));
    }
    if (std.mem.eql(u8, node.type_id, "1")) {
        return try buildWebtestSsrNative(allocator, node, node_dir, meta_dir, runtime_cfg, obfs_start_ports.get(node.id));
    }
    if (std.mem.eql(u8, node.type_id, "3")) {
        return try buildWebtestVmessNative(allocator, node, node_dir, meta_dir, runtime_cfg);
    }
    if (std.mem.eql(u8, node.type_id, "4")) {
        return try buildWebtestXrayNative(allocator, node, node_dir, meta_dir, runtime_cfg);
    }
    if (std.mem.eql(u8, node.type_id, "5")) {
        return try buildWebtestTrojanNative(allocator, node, node_dir, meta_dir, runtime_cfg);
    }
    if (std.mem.eql(u8, node.type_id, "7")) {
        return try buildWebtestTuicNative(allocator, node, node_dir, meta_dir, runtime_cfg, obfs_start_ports.get(node.id));
    }
    if (std.mem.eql(u8, node.type_id, "8")) {
        return try buildWebtestHy2Native(allocator, node, node_dir, meta_dir, runtime_cfg);
    }
    if (std.mem.eql(u8, node.type_id, "9")) {
        return try buildWebtestAnyTlsNative(allocator, node, node_dir, meta_dir, runtime_cfg, obfs_start_ports.get(node.id));
    }
    return false;
}

fn percentEncodeAlloc(a: std.mem.Allocator, text: []const u8) ![]u8 {
    var out = std.ArrayList(u8){};
    const hex = "0123456789ABCDEF";
    for (text) |c| {
        const unreserved = std.ascii.isAlphanumeric(c) or c == '-' or c == '_' or c == '.' or c == '~';
        if (unreserved) {
            try out.append(a, c);
        } else {
            try out.append(a, '%');
            try out.append(a, hex[c >> 4]);
            try out.append(a, hex[c & 0x0f]);
        }
    }
    return try out.toOwnedSlice(a);
}

pub fn naiveStandaloneJson(a: std.mem.Allocator, raw: std.json.Value, port: u16) !std.json.Value {
    if (raw != .object) return error.InvalidMaterial;
    var row = try raw.object.cloneWithAllocator(a);
    try normalizeLegacyB64Fields(a, &row, jsonScalarToText(a, row.get("_source")));
    const prot_raw = jsonScalarToText(a, row.get("naive_prot"));
    const prot = if (prot_raw.len == 0) "https" else prot_raw;
    if (!std.mem.eql(u8, prot, "https") and !std.mem.eql(u8, prot, "quic")) return error.InvalidMaterial;
    const host_1 = jsonScalarToText(a, row.get("naive_server"));
    const host_raw = if (host_1.len != 0) host_1 else jsonScalarToText(a, row.get("server"));
    const port_1 = jsonScalarToText(a, row.get("naive_port"));
    const port_2 = if (port_1.len != 0) port_1 else jsonScalarToText(a, row.get("port"));
    const port_raw = if (port_2.len != 0) port_2 else "443";
    const user_raw = jsonScalarToText(a, row.get("naive_user"));
    const pass_raw = jsonScalarToText(a, row.get("naive_pass"));
    if (host_raw.len == 0 or port_raw.len == 0) return error.InvalidMaterial;
    for (host_raw) |c| if (c <= 0x20 or c == '@' or c == '/' or c == '?' or c == '#') return error.InvalidMaterial;
    for (user_raw) |c| if (c < 0x20 or c == 0x7f or c == ':') return error.InvalidMaterial;
    for (pass_raw) |c| if (c < 0x20 or c == 0x7f) return error.InvalidMaterial;
    const pnum = std.fmt.parseInt(u16, port_raw, 10) catch return error.InvalidMaterial;
    if (pnum == 0) return error.InvalidMaterial;
    const host = if (std.mem.indexOfScalar(u8, host_raw, ':') != null and host_raw[0] != '[')
        try std.fmt.allocPrint(a, "[{s}]", .{host_raw})
    else
        host_raw;
    const enc_user = try percentEncodeAlloc(a, user_raw);
    const enc_pass = try percentEncodeAlloc(a, pass_raw);
    const listen = try std.fmt.allocPrint(a, "socks://127.0.0.1:{d}", .{port});
    const proxy = try std.fmt.allocPrint(a, "{s}://{s}:{s}@{s}:{d}", .{ prot, enc_user, enc_pass, host, pnum });
    var obj = std.json.ObjectMap.init(a);
    try obj.put("listen", .{ .string = listen });
    try obj.put("proxy", .{ .string = proxy });
    return .{ .object = obj };
}

pub fn shuntLeaf(a: std.mem.Allocator, raw: std.json.Value, port: ?u16) !ShuntMaterial {
    var row = try raw.object.cloneWithAllocator(a);
    const kind = shunt_profile.number(raw.object.get("type").?).?;
    // The compact plan catalog can also carry the canonical endpoint.
    // Prefer protocol-specific fields already present in a Schema 2 record.
    if (kind == 8 or kind == 9) {
        const prefix: []const u8 = if (kind == 8) "hy2_" else "anytls_";
        for ([_][]const u8{ "server", "port" }) |field| {
            const name = try std.mem.concat(a, u8, &.{ prefix, field });
            if (!row.contains(name)) try row.put(name, row.get(field) orelse return error.InvalidMaterial);
        }
    }
    try row.put("_id", raw.object.get("id").?);
    try row.put("_identity", raw.object.get("identity") orelse .{ .string = "" });
    try row.put("type", .{ .string = try std.fmt.allocPrint(a, "{d}", .{kind}) });
    var node = try parseNodeRecordFromRawJson(a, try std.json.Stringify.valueAlloc(a, std.json.Value{ .object = row }, .{}));
    defer node.deinit(a);
    var ports = std.StringHashMap(u16).init(a);
    defer ports.deinit();
    if (port) |p| try ports.put(node.id, p);
    var result = ShuntMaterial{};
    const cfg = WebtestRuntimeConfig{ .linux_ver = &.{}, .resolv_mode = &.{}, .resolver = &.{}, .capture = &result, .profile = .shunt };
    if (node.retired_transport or node.server.len == 0 or node.port.len == 0 or
        !try buildWebtestLeafNodeArtifactNative(a, node, "", "", cfg, &ports)) return error.InvalidMaterial;
    if (result.outbound == null or (result.helper != null) != (port != null)) return error.InvalidMaterial;
    return result;
}

fn buildWebtestNodeArtifactNative(allocator: std.mem.Allocator, node: NodeRecord, all_nodes: []const NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig, obfs_start_ports: *const std.StringHashMap(u16)) !bool {
    if (std.mem.eql(u8, node.type_id, "10")) {
        return try buildWebtestChainNative(allocator, node, all_nodes, node_dir, meta_dir, runtime_cfg, obfs_start_ports);
    }
    return try buildWebtestLeafNodeArtifactNative(allocator, node, node_dir, meta_dir, runtime_cfg, obfs_start_ports);
}

fn webtestNativeFallbackReason(allocator: std.mem.Allocator, node: NodeRecord, all_nodes: []const NodeRecord, obfs_start_port: ?u16) ![]const u8 {
    if (std.mem.eql(u8, node.type_id, "0")) {
        const method = try extractStringFieldAlloc(allocator, node.raw_json, "method");
        defer if (method) |value| allocator.free(value);
        const password = try extractStringFieldAlloc(allocator, node.raw_json, "password");
        defer if (password) |value| allocator.free(value);
        if (method == null or method.?.len == 0 or password == null or password.?.len == 0) return "ss_missing_method_or_password";
        const ss_obfs = try extractStringFieldAlloc(allocator, node.raw_json, "ss_obfs");
        defer if (ss_obfs) |value| allocator.free(value);
        if (ss_obfs) |value| {
            if (value.len > 0 and !std.mem.eql(u8, value, "0")) {
                if (!std.mem.eql(u8, value, "http") and !std.mem.eql(u8, value, "tls")) return "ss_obfs_mode_unsupported";
                if (std.mem.eql(u8, value, "tls") and obfs_start_port == null) return "ss_obfs_port_unavailable";
            }
        }
        return "native_supported";
    }
    if (std.mem.eql(u8, node.type_id, "3")) {
        const use_json = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_use_json");
        defer if (use_json) |value| allocator.free(value);
        if (use_json != null and std.mem.eql(u8, use_json.?, "1")) {
            const user_json = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_json");
            defer if (user_json) |value| allocator.free(value);
            if (user_json == null or user_json.?.len == 0) return "vmess_user_json_missing";
            const wrapped = try wrapUserOutboundJsonAlloc(allocator, user_json.?, node.server, "probe");
            if (wrapped == null) return "vmess_user_json_structure_unsupported";
            allocator.free(wrapped.?);
            return "native_supported";
        }
        const network = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network");
        defer if (network) |value| allocator.free(value);
        const net = if (network) |value| value else "tcp";
        if (!std.mem.eql(u8, net, "tcp") and !std.mem.eql(u8, net, "raw") and !std.mem.eql(u8, net, "ws") and !std.mem.eql(u8, net, "grpc") and !std.mem.eql(u8, net, "h2") and !std.mem.eql(u8, net, "quic") and !std.mem.eql(u8, net, "kcp")) return "vmess_network_unsupported";
        const security = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network_security");
        defer if (security) |value| allocator.free(value);
        const sec = if (security) |value| value else "none";
        if (!std.mem.eql(u8, sec, "none") and !std.mem.eql(u8, sec, "tls")) return "vmess_security_unsupported";
        const uuid = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_uuid");
        defer if (uuid) |value| allocator.free(value);
        if (uuid == null or uuid.?.len == 0) return "vmess_uuid_missing";
        const headtype_tcp = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_headtype_tcp");
        defer if (headtype_tcp) |value| allocator.free(value);
        if (std.mem.eql(u8, net, "tcp") and headtype_tcp != null and std.mem.eql(u8, headtype_tcp.?, "http")) return "vmess_tcp_http_header_unsupported";
        return "native_supported";
    }
    if (std.mem.eql(u8, node.type_id, "4")) {
        const use_json = try extractStringFieldAlloc(allocator, node.raw_json, "xray_use_json");
        defer if (use_json) |value| allocator.free(value);
        if (use_json != null and std.mem.eql(u8, use_json.?, "1")) {
            const user_json = try extractStringFieldAlloc(allocator, node.raw_json, "xray_json");
            defer if (user_json) |value| allocator.free(value);
            if (user_json == null or user_json.?.len == 0) return "xray_user_json_missing";
            const wrapped = try wrapUserOutboundJsonAlloc(allocator, user_json.?, node.server, "probe");
            if (wrapped == null) return "xray_user_json_structure_unsupported";
            allocator.free(wrapped.?);
            return "native_supported";
        }
        const xray_prot = try extractStringFieldAlloc(allocator, node.raw_json, "xray_prot");
        defer if (xray_prot) |value| allocator.free(value);
        const prot = if (xray_prot) |value| value else "vless";
        if (!std.mem.eql(u8, prot, "vless") and !std.mem.eql(u8, prot, "vmess")) return "xray_protocol_unsupported";
        const network = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network");
        defer if (network) |value| allocator.free(value);
        const net = if (network) |value| value else "tcp";
        if (!std.mem.eql(u8, net, "tcp") and !std.mem.eql(u8, net, "raw") and !std.mem.eql(u8, net, "ws") and !std.mem.eql(u8, net, "grpc") and !std.mem.eql(u8, net, "xhttp") and !std.mem.eql(u8, net, "httpupgrade")) return "xray_network_unsupported";
        const headtype_tcp = try extractStringFieldAlloc(allocator, node.raw_json, "xray_headtype_tcp");
        defer if (headtype_tcp) |value| allocator.free(value);
        if ((std.mem.eql(u8, net, "tcp") or std.mem.eql(u8, net, "raw")) and headtype_tcp != null and std.mem.eql(u8, headtype_tcp.?, "http")) return "xray_tcp_http_header_unsupported";
        const security = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network_security");
        defer if (security) |value| allocator.free(value);
        const sec = if (security) |value| value else "none";
        if (!std.mem.eql(u8, sec, "none") and !std.mem.eql(u8, sec, "tls") and !std.mem.eql(u8, sec, "reality")) return "xray_security_unsupported";
        const uuid = try extractStringFieldAlloc(allocator, node.raw_json, "xray_uuid");
        defer if (uuid) |value| allocator.free(value);
        if (uuid == null or uuid.?.len == 0) return "xray_uuid_missing";
        return "native_supported";
    }
    if (std.mem.eql(u8, node.type_id, "5")) {
        const password = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_uuid");
        defer if (password) |value| allocator.free(value);
        if (password == null or password.?.len == 0) return "trojan_password_missing";
        return "native_supported";
    }
    if (std.mem.eql(u8, node.type_id, "1")) {
        const method = try extractStringFieldAlloc(allocator, node.raw_json, "method");
        defer if (method) |value| allocator.free(value);
        const password = try extractStringFieldAlloc(allocator, node.raw_json, "password");
        defer if (password) |value| allocator.free(value);
        if (node.server.len == 0 or node.port.len == 0) return "ssr_missing_server_or_port";
        if (method == null or method.?.len == 0 or password == null or password.?.len == 0) return "ssr_missing_method_or_password";
        if (obfs_start_port == null) return "ssr_port_unavailable";
        return "native_supported";
    }
    if (std.mem.eql(u8, node.type_id, "7")) {
        const tuic_raw = try extractTuicConfigJsonAlloc(allocator, node.raw_json);
        defer if (tuic_raw) |value| allocator.free(value);
        if (tuic_raw == null or tuic_raw.?.len == 0) return "tuic_json_missing";
        if (obfs_start_port == null) return "tuic_port_unavailable";
        const listen_probe = try std.fmt.allocPrint(allocator, "127.0.0.1:{d}", .{obfs_start_port.?});
        defer allocator.free(listen_probe);
        const normalized = buildTuicRuntimeJsonAlloc(allocator, tuic_raw.?, listen_probe, .webtest) catch return "tuic_json_invalid";
        if (normalized == null) return "tuic_json_invalid";
        allocator.free(normalized.?);
        return "native_supported";
    }
    if (std.mem.eql(u8, node.type_id, "8")) {
        const pass = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_pass");
        defer if (pass) |value| allocator.free(value);
        if (pass == null or pass.?.len == 0) return "hy2_password_missing";
        return "native_supported";
    }
    if (std.mem.eql(u8, node.type_id, "9")) {
        const pass = try extractStringFieldAlloc(allocator, node.raw_json, "anytls_pass");
        defer if (pass) |value| allocator.free(value);
        if (pass == null or pass.?.len == 0) return "anytls_password_missing";
        if (obfs_start_port == null) return "anytls_port_unavailable";
        return "native_supported";
    }
    if (std.mem.eql(u8, node.type_id, "10")) {
        const pair = (try resolveChainEndpoints(allocator, node, all_nodes)) orelse return "chain_endpoint_missing";
        if (try validateChainPairAlloc(allocator, pair.relay, pair.landing, false, false)) |err_msg| {
            allocator.free(err_msg);
            return "chain_pair_invalid";
        }
        return "native_supported";
    }
    return "protocol_not_supported";
}

fn buildWebtestSsNative(allocator: std.mem.Allocator, node: NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig, obfs_start_port: ?u16) !bool {
    const ss_obfs = try extractStringFieldAlloc(allocator, node.raw_json, "ss_obfs");
    defer if (ss_obfs) |value| allocator.free(value);
    const ss_obfs_host = try extractStringFieldAlloc(allocator, node.raw_json, "ss_obfs_host");
    defer if (ss_obfs_host) |value| allocator.free(value);
    const method = try extractStringFieldAlloc(allocator, node.raw_json, "method");
    defer if (method) |value| allocator.free(value);
    const password = try extractStringFieldAlloc(allocator, node.raw_json, "password");
    defer if (password) |value| allocator.free(value);
    if (method == null or password == null) return false;

    const obfs_mode = if (ss_obfs) |value|
        if (value.len > 0 and !std.mem.eql(u8, value, "0")) value else null
    else
        null;
    if (obfs_mode) |value| {
        if (!std.mem.eql(u8, value, "http") and !std.mem.eql(u8, value, "tls")) return false;
        if (std.mem.eql(u8, value, "tls") and obfs_start_port == null) return false;
    }

    const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
    defer allocator.free(out_path);
    const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
    defer allocator.free(meta_path);
    const start_path = try std.fmt.allocPrint(allocator, "{s}/{s}_start.sh", .{ node_dir, node.id });
    defer allocator.free(start_path);
    const stop_path = try std.fmt.allocPrint(allocator, "{s}/{s}_stop.sh", .{ node_dir, node.id });
    defer allocator.free(stop_path);

    const obfs_is_http = obfs_mode != null and std.mem.eql(u8, obfs_mode.?, "http");
    const obfs_is_tls = obfs_mode != null and std.mem.eql(u8, obfs_mode.?, "tls");
    const target_addr = if (obfs_is_tls) "127.0.0.1" else node.server;
    const target_port = if (obfs_is_tls)
        try std.fmt.allocPrint(allocator, "{d}", .{obfs_start_port.?})
    else
        try allocator.dupe(u8, node.port);
    defer allocator.free(target_port);
    const network = "raw";
    const tcp_settings = if (obfs_is_http)
        try allocSsHttpObfsTcpSettingsJson(allocator, ss_obfs_host)
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(tcp_settings);
    const tcp_settings_line = if (obfs_is_http)
        try std.fmt.allocPrint(allocator, ",\n    \"rawSettings\": {s}\n", .{tcp_settings})
    else
        try allocator.dupe(u8, "\n");
    defer allocator.free(tcp_settings_line);

    const out_json = try std.fmt.allocPrint(allocator, "{{\n" ++
        "  \"tag\": \"proxy{s}\",\n" ++
        "  \"protocol\": \"shadowsocks\",\n" ++
        "  \"settings\": {{\n" ++
        "    \"servers\": [{{\n" ++
        "      \"address\": \"{s}\",\n" ++
        "      \"port\": {s},\n" ++
        "      \"password\": \"{s}\",\n" ++
        "      \"method\": \"{s}\"\n" ++
        "    }}]\n" ++
        "  }},\n" ++
        "  \"streamSettings\": {{\n" ++
        "    \"network\": \"{s}\"{s}" ++
        "  }}\n" ++
        "}}\n", .{
        node.id,
        target_addr,
        target_port,
        password.?,
        method.?,
        network,
        tcp_settings_line,
    });
    defer allocator.free(out_json);
    try runtime_cfg.emit(allocator, out_path, out_json);
    if (runtime_cfg.capture != null) return true;

    if (obfs_is_tls) {
        const value = obfs_mode.?;
        const server_quoted = try shellQuoteAlloc(allocator, node.server);
        defer allocator.free(server_quoted);
        const remote_port_quoted = try shellQuoteAlloc(allocator, node.port);
        defer allocator.free(remote_port_quoted);
        const obfs_quoted = try shellQuoteAlloc(allocator, value);
        defer allocator.free(obfs_quoted);
        const obfs_host_quoted = if (ss_obfs_host) |host|
            if (host.len > 0)
                try shellQuoteAlloc(allocator, host)
            else
                null
        else
            null;
        defer if (obfs_host_quoted) |host| allocator.free(host);
        const obfs_host_segment = if (obfs_host_quoted) |host|
            try std.fmt.allocPrint(allocator, " --obfs-host {s}", .{host})
        else
            try allocator.dupe(u8, "");
        defer allocator.free(obfs_host_segment);

        const start_script = try std.fmt.allocPrint(allocator, "#!/bin/sh\n" ++
            "_wt_root=${{WT_RUNTIME_ROOT:-$(cd \"$(dirname \"$0\")/..\" && pwd)}}\n" ++
            "\"${{_wt_root}}/wt-obfs\" -s {s} -p {s} -l {d} --obfs {s}{s} >/dev/null 2>&1 &\n" ++
            "_i=20\n" ++
            "while [ ${{_i}} -gt 0 ]; do\n" ++
            "    netstat -nl 2>/dev/null | awk '{{print $4}}' | grep -E \"[:\\\\.]{d}$\" >/dev/null 2>&1 && break\n" ++
            "    usleep 100000\n" ++
            "    _i=$((_i - 1))\n" ++
            "done\n", .{
            server_quoted,
            remote_port_quoted,
            obfs_start_port.?,
            obfs_quoted,
            obfs_host_segment,
            obfs_start_port.?,
        });
        defer allocator.free(start_script);
        try writeExecutableFileAtomic(start_path, start_script);

        const stop_script = try std.fmt.allocPrint(allocator, "#!/bin/sh\n" ++
            "_pid=$(ps -w | grep \"wt-obfs\" | grep -w {s} | grep -w {s} | grep -w {d} | awk '{{print $1}}' | sed -n '1p')\n" ++
            "if [ -n \"${{_pid}}\" ]; then\n" ++
            "    kill -9 ${{_pid}}\n" ++
            "fi\n", .{
            server_quoted,
            remote_port_quoted,
            obfs_start_port.?,
        });
        defer allocator.free(stop_script);
        try writeExecutableFileAtomic(stop_path, stop_script);
    } else {
        std.fs.cwd().deleteFile(start_path) catch {};
        std.fs.cwd().deleteFile(stop_path) catch {};
    }

    const meta = try std.fmt.allocPrint(allocator, "node_type=0\n" ++
        "node_rev={d}\n" ++
        "linux_ver={s}\n" ++
        "server_resolv_mode={s}\n" ++
        "server_resolver={s}\n" ++
        "builder=native\n" ++
        "builder_reason=native\n" ++
        "has_start={s}\n" ++
        "has_stop={s}\n" ++
        "start_port={s}\n" ++
        "built_at={d}\n", .{
        node.rev,
        runtime_cfg.linux_ver,
        runtime_cfg.resolv_mode,
        runtime_cfg.resolver,
        if (obfs_is_tls) "1" else "0",
        if (obfs_is_tls) "1" else "0",
        if (obfs_is_tls) target_port else "",
        std.time.timestamp(),
    });
    defer allocator.free(meta);
    try writeFileAtomic(meta_path, meta);
    return true;
}

fn buildWebtestVmessNative(allocator: std.mem.Allocator, node: NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig) !bool {
    const use_json = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_use_json");
    defer if (use_json) |value| allocator.free(value);
    if (use_json != null and std.mem.eql(u8, use_json.?, "1")) {
        const user_json = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_json");
        defer if (user_json) |value| allocator.free(value);
        if (user_json == null or user_json.?.len == 0) return false;
        const tag_name = try std.fmt.allocPrint(allocator, "proxy{s}", .{node.id});
        defer allocator.free(tag_name);

        const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
        defer allocator.free(out_path);
        const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
        defer allocator.free(meta_path);

        const wrapped = try wrapUserOutboundJsonAlloc(allocator, user_json.?, node.server, tag_name);
        if (wrapped == null) return false;
        defer allocator.free(wrapped.?);
        try runtime_cfg.emit(allocator, out_path, wrapped.?);
        if (runtime_cfg.capture != null) return true;

        const meta = try std.fmt.allocPrint(
            allocator,
            "node_type=3\nnode_rev={d}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=0\nhas_stop=0\nstart_port=\nbuilt_at={d}\n",
            .{ node.rev, runtime_cfg.linux_ver, runtime_cfg.resolv_mode, runtime_cfg.resolver, std.time.timestamp() },
        );
        defer allocator.free(meta);
        try writeFileAtomic(meta_path, meta);
        return true;
    }

    const network = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network");
    defer if (network) |value| allocator.free(value);
    const net = if (network) |value| value else "tcp";
    if (!std.mem.eql(u8, net, "tcp") and !std.mem.eql(u8, net, "raw") and !std.mem.eql(u8, net, "ws") and !std.mem.eql(u8, net, "grpc") and !std.mem.eql(u8, net, "h2") and !std.mem.eql(u8, net, "quic") and !std.mem.eql(u8, net, "kcp")) return false;

    const security = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network_security");
    defer if (security) |value| allocator.free(value);
    const sec = if (security) |value| value else "none";
    if (!std.mem.eql(u8, sec, "none") and !std.mem.eql(u8, sec, "tls")) return false;

    const uuid = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_uuid");
    defer if (uuid) |value| allocator.free(value);
    if (uuid == null or uuid.?.len == 0) return false;
    const alterid = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_alterid");
    defer if (alterid) |value| allocator.free(value);
    const security_user = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_security");
    defer if (security_user) |value| allocator.free(value);
    const host = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network_host");
    defer if (host) |value| allocator.free(value);
    const path = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network_path");
    defer if (path) |value| allocator.free(value);
    const grpc_authority = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_grpc_authority");
    defer if (grpc_authority) |value| allocator.free(value);
    const grpc_mode = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_grpc_mode");
    defer if (grpc_mode) |value| allocator.free(value);
    const security_sni = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network_security_sni");
    defer if (security_sni) |value| allocator.free(value);
    const alpn_h3 = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network_security_alpn_h3");
    defer if (alpn_h3) |value| allocator.free(value);
    const alpn_h2 = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network_security_alpn_h2");
    defer if (alpn_h2) |value| allocator.free(value);
    const alpn_http = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_network_security_alpn_http");
    defer if (alpn_http) |value| allocator.free(value);
    const mux_enable = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_mux_enable");
    defer if (mux_enable) |value| allocator.free(value);
    const mux_concurrency = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_mux_concurrency");
    defer if (mux_concurrency) |value| allocator.free(value);
    const headtype_tcp = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_headtype_tcp");
    defer if (headtype_tcp) |value| allocator.free(value);
    const headtype_kcp = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_headtype_kcp");
    defer if (headtype_kcp) |value| allocator.free(value);
    const kcp_seed = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_kcp_seed");
    defer if (kcp_seed) |value| allocator.free(value);
    const headtype_quic = try extractStringFieldAlloc(allocator, node.raw_json, "v2ray_headtype_quic");
    defer if (headtype_quic) |value| allocator.free(value);

    const is_tcp_http = (std.mem.eql(u8, net, "tcp") or std.mem.eql(u8, net, "raw")) and headtype_tcp != null and std.mem.eql(u8, headtype_tcp.?, "http");

    const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
    defer allocator.free(out_path);
    const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
    defer allocator.free(meta_path);

    const effective_sni = if (security_sni != null and security_sni.?.len > 0)
        security_sni.?
    else if (host != null and host.?.len > 0)
        host.?
    else if (!isIpLiteral(node.server))
        node.server
    else
        "";
    const sni_json = try allocJsonStringOrNull(allocator, if (effective_sni.len > 0) effective_sni else null);
    defer allocator.free(sni_json);

    const alpn_json = try buildAlpnJsonAlloc(allocator, alpn_h3, alpn_h2, alpn_http);
    defer allocator.free(alpn_json);

    const tls_json = if (std.mem.eql(u8, sec, "tls"))
        try std.fmt.allocPrint(
            allocator,
            "{{\"alpn\":{s},\"serverName\":{s}}}",
            .{
                alpn_json,
                sni_json,
            },
        )
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(tls_json);

    const ws_json = if (std.mem.eql(u8, net, "ws")) ws: {
        break :ws try allocWebSocketSettingsJson(allocator, path, host);
    } else try allocator.dupe(u8, "null");
    defer allocator.free(ws_json);

    const grpc_json = if (std.mem.eql(u8, net, "grpc")) grpc: {
        const service_json = try allocJsonStringOrEmpty(allocator, path);
        defer allocator.free(service_json);
        const authority_json = try allocJsonStringOrEmpty(allocator, grpc_authority);
        defer allocator.free(authority_json);
        break :grpc try std.fmt.allocPrint(allocator, "{{\"serviceName\":{s},\"authority\":{s},\"multiMode\":{s}}}", .{
            service_json,
            authority_json,
            if (grpc_mode != null and std.mem.eql(u8, grpc_mode.?, "multi")) "true" else "false",
        });
    } else try allocator.dupe(u8, "null");
    defer allocator.free(grpc_json);

    const http_json = if (std.mem.eql(u8, net, "h2")) h2: {
        var host_json = std.ArrayList(u8){};
        defer host_json.deinit(allocator);
        const writer = host_json.writer(allocator);
        if (host != null and host.?.len > 0) {
            try writer.writeByte('[');
            var parts = std.mem.splitScalar(u8, host.?, ',');
            var idx: usize = 0;
            while (parts.next()) |part_raw| {
                const part = std.mem.trim(u8, part_raw, " \t\r\n");
                if (part.len == 0) continue;
                if (idx > 0) try writer.writeByte(',');
                try writeJsonString(writer, part);
                idx += 1;
            }
            try writer.writeByte(']');
        } else {
            try writer.writeAll("null");
        }
        const path_json = try allocJsonStringOrEmpty(allocator, path);
        defer allocator.free(path_json);
        break :h2 try std.fmt.allocPrint(allocator, "{{\"path\":{s},\"host\":{s}}}", .{ path_json, host_json.items });
    } else try allocator.dupe(u8, "null");
    defer allocator.free(http_json);

    const quic_json = if (std.mem.eql(u8, net, "quic")) quic: {
        const security_json = try allocJsonStringOrEmpty(allocator, host);
        defer allocator.free(security_json);
        const key_json = try allocJsonStringOrEmpty(allocator, path);
        defer allocator.free(key_json);
        const header_type_json = try allocJsonStringOrEmpty(allocator, headtype_quic);
        defer allocator.free(header_type_json);
        break :quic try std.fmt.allocPrint(allocator, "{{\"security\":{s},\"key\":{s},\"header\":{{\"type\":{s}}}}}", .{
            security_json,
            key_json,
            header_type_json,
        });
    } else try allocator.dupe(u8, "null");
    defer allocator.free(quic_json);

    const kcp_json = if (std.mem.eql(u8, net, "kcp")) kcp: {
        const header_type_json = try allocJsonStringOrEmpty(allocator, headtype_kcp);
        defer allocator.free(header_type_json);
        const seed_json = try allocJsonStringOrNull(allocator, kcp_seed);
        defer allocator.free(seed_json);
        break :kcp try std.fmt.allocPrint(
            allocator,
            "{{\"mtu\":1350,\"tti\":50,\"uplinkCapacity\":12,\"downlinkCapacity\":100,\"congestion\":false,\"readBufferSize\":2,\"writeBufferSize\":2,\"header\":{{\"type\":{s}}},\"seed\":{s}}}",
            .{ header_type_json, seed_json },
        );
    } else try allocator.dupe(u8, "null");
    defer allocator.free(kcp_json);

    const tcp_json = if (is_tcp_http)
        try allocHttpHeaderRawSettingsJson(allocator, host, path)
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(tcp_json);

    const user_security = if (security_user != null and security_user.?.len > 0) security_user.? else "auto";
    const alterid_value = if (alterid != null and alterid.?.len > 0) alterid.? else "0";
    const mux_enabled = mux_enable != null and std.mem.eql(u8, mux_enable.?, "1");
    const mux_value = if (mux_enabled and mux_concurrency != null and mux_concurrency.?.len > 0) mux_concurrency.? else if (mux_enabled) "8" else "-1";

    const out_net = if (std.mem.eql(u8, net, "tcp")) "raw" else net;
    const out_json = try std.fmt.allocPrint(
        allocator,
        "{{\n" ++
            "  \"tag\": \"proxy{s}\",\n" ++
            "  \"protocol\": \"vmess\",\n" ++
            "  \"settings\": {{\"vnext\": [{{\"address\": \"{s}\", \"port\": {s}, \"users\": [{{\"id\": \"{s}\", \"alterId\": {s}, \"security\": \"{s}\"}}]}}]}},\n" ++
            "  \"streamSettings\": {{\"network\": \"{s}\", \"security\": \"{s}\", \"tlsSettings\": {s}, \"rawSettings\": {s}, \"kcpSettings\": {s}, \"wsSettings\": {s}, \"httpSettings\": {s}, \"quicSettings\": {s}, \"grpcSettings\": {s}}},\n" ++
            "  \"mux\": {{\"enabled\": {s}, \"concurrency\": {s}}}\n" ++
            "}}\n",
        .{
            node.id,
            node.server,
            node.port,
            uuid.?,
            alterid_value,
            user_security,
            out_net,
            sec,
            tls_json,
            tcp_json,
            kcp_json,
            ws_json,
            http_json,
            quic_json,
            grpc_json,
            if (mux_enabled) "true" else "false",
            mux_value,
        },
    );
    defer allocator.free(out_json);
    try writePrettyJsonStripNullsFile(runtime_cfg, allocator, out_path, out_json);
    if (runtime_cfg.capture != null) return true;

    const meta = try std.fmt.allocPrint(
        allocator,
        "node_type=3\nnode_rev={d}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=0\nhas_stop=0\nstart_port=\nbuilt_at={d}\n",
        .{ node.rev, runtime_cfg.linux_ver, runtime_cfg.resolv_mode, runtime_cfg.resolver, std.time.timestamp() },
    );
    defer allocator.free(meta);
    try writeFileAtomic(meta_path, meta);
    return true;
}

fn buildWebtestXrayNative(allocator: std.mem.Allocator, node: NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig) !bool {
    const use_json = try extractStringFieldAlloc(allocator, node.raw_json, "xray_use_json");
    defer if (use_json) |value| allocator.free(value);
    if (use_json != null and std.mem.eql(u8, use_json.?, "1")) {
        const user_json = try extractStringFieldAlloc(allocator, node.raw_json, "xray_json");
        defer if (user_json) |value| allocator.free(value);
        if (user_json == null or user_json.?.len == 0) return false;
        const tag_name = try std.fmt.allocPrint(allocator, "proxy{s}", .{node.id});
        defer allocator.free(tag_name);

        const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
        defer allocator.free(out_path);
        const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
        defer allocator.free(meta_path);

        const wrapped = try wrapUserOutboundJsonAlloc(allocator, user_json.?, node.server, tag_name);
        if (wrapped == null) return false;
        defer allocator.free(wrapped.?);
        try runtime_cfg.emit(allocator, out_path, wrapped.?);
        if (runtime_cfg.capture != null) return true;

        const meta = try std.fmt.allocPrint(
            allocator,
            "node_type=4\nnode_rev={d}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=0\nhas_stop=0\nstart_port=\nbuilt_at={d}\n",
            .{ node.rev, runtime_cfg.linux_ver, runtime_cfg.resolv_mode, runtime_cfg.resolver, std.time.timestamp() },
        );
        defer allocator.free(meta);
        try writeFileAtomic(meta_path, meta);
        return true;
    }

    const xray_prot = try extractStringFieldAlloc(allocator, node.raw_json, "xray_prot");
    defer if (xray_prot) |value| allocator.free(value);
    const prot = if (xray_prot) |value| value else "vless";
    if (!std.mem.eql(u8, prot, "vless") and !std.mem.eql(u8, prot, "vmess")) return false;

    const network = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network");
    defer if (network) |value| allocator.free(value);
    const net = if (network) |value| value else "tcp";
    if (!std.mem.eql(u8, net, "tcp") and !std.mem.eql(u8, net, "raw") and !std.mem.eql(u8, net, "ws") and !std.mem.eql(u8, net, "grpc") and !std.mem.eql(u8, net, "xhttp") and !std.mem.eql(u8, net, "httpupgrade")) return false;
    const headtype_tcp = try extractStringFieldAlloc(allocator, node.raw_json, "xray_headtype_tcp");
    defer if (headtype_tcp) |value| allocator.free(value);
    const is_tcp_http = (std.mem.eql(u8, net, "tcp") or std.mem.eql(u8, net, "raw")) and headtype_tcp != null and std.mem.eql(u8, headtype_tcp.?, "http");

    const security = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network_security");
    defer if (security) |value| allocator.free(value);
    const sec = if (security) |value| value else "none";
    if (!std.mem.eql(u8, sec, "none") and !std.mem.eql(u8, sec, "tls") and !std.mem.eql(u8, sec, "reality")) return false;

    const uuid = try extractStringFieldAlloc(allocator, node.raw_json, "xray_uuid");
    defer if (uuid) |value| allocator.free(value);
    if (uuid == null or uuid.?.len == 0) return false;
    const encryption = try extractStringFieldAlloc(allocator, node.raw_json, "xray_encryption");
    defer if (encryption) |value| allocator.free(value);
    const flow = try extractStringFieldAlloc(allocator, node.raw_json, "xray_flow");
    defer if (flow) |value| allocator.free(value);
    const host = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network_host");
    defer if (host) |value| allocator.free(value);
    const path = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network_path");
    defer if (path) |value| allocator.free(value);
    const grpc_authority = try extractStringFieldAlloc(allocator, node.raw_json, "xray_grpc_authority");
    defer if (grpc_authority) |value| allocator.free(value);
    const grpc_mode = try extractStringFieldAlloc(allocator, node.raw_json, "xray_grpc_mode");
    defer if (grpc_mode) |value| allocator.free(value);
    const security_sni = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network_security_sni");
    defer if (security_sni) |value| allocator.free(value);
    const alpn_h3 = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network_security_alpn_h3");
    defer if (alpn_h3) |value| allocator.free(value);
    const alpn_h2 = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network_security_alpn_h2");
    defer if (alpn_h2) |value| allocator.free(value);
    const alpn_http = try extractStringFieldAlloc(allocator, node.raw_json, "xray_network_security_alpn_http");
    defer if (alpn_http) |value| allocator.free(value);
    const fingerprint = try extractStringFieldAlloc(allocator, node.raw_json, "xray_fingerprint");
    defer if (fingerprint) |value| allocator.free(value);
    const pcs = try extractStringFieldAlloc(allocator, node.raw_json, "xray_pcs");
    defer if (pcs) |value| allocator.free(value);
    const vcn = try extractStringFieldAlloc(allocator, node.raw_json, "xray_vcn");
    defer if (vcn) |value| allocator.free(value);
    const publickey = try extractStringFieldAlloc(allocator, node.raw_json, "xray_publickey");
    defer if (publickey) |value| allocator.free(value);
    const shortid = try extractStringFieldAlloc(allocator, node.raw_json, "xray_shortid");
    defer if (shortid) |value| allocator.free(value);
    const spiderx = try extractStringFieldAlloc(allocator, node.raw_json, "xray_spiderx");
    defer if (spiderx) |value| allocator.free(value);
    const show = try extractStringFieldAlloc(allocator, node.raw_json, "xray_show");
    defer if (show) |value| allocator.free(value);
    const xhttp_mode = try extractStringFieldAlloc(allocator, node.raw_json, "xray_xhttp_mode");
    defer if (xhttp_mode) |value| allocator.free(value);

    const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
    defer allocator.free(out_path);
    const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
    defer allocator.free(meta_path);

    const effective_sni = if (security_sni != null and security_sni.?.len > 0)
        security_sni.?
    else if (host != null and host.?.len > 0)
        host.?
    else if (!isIpLiteral(node.server))
        node.server
    else
        "";
    const sni_json = try allocJsonStringOrNull(allocator, if (effective_sni.len > 0) effective_sni else null);
    defer allocator.free(sni_json);
    const fingerprint_json = try allocJsonStringOrEmpty(allocator, if (fingerprint != null and fingerprint.?.len > 0) fingerprint.? else "chrome");
    defer allocator.free(fingerprint_json);
    const pcs_json = try allocJsonStringOrEmpty(allocator, pcs);
    defer allocator.free(pcs_json);
    const vcn_json = try allocJsonStringOrEmpty(allocator, vcn);
    defer allocator.free(vcn_json);
    const publickey_json = try allocJsonStringOrNull(allocator, publickey);
    defer allocator.free(publickey_json);
    const shortid_json = try allocJsonStringOrEmpty(allocator, shortid);
    defer allocator.free(shortid_json);
    const spiderx_json = try allocJsonStringOrEmpty(allocator, spiderx);
    defer allocator.free(spiderx_json);

    const encryption_value = if (encryption != null and encryption.?.len > 0) encryption.? else "none";
    const flow_enabled = !(std.mem.eql(u8, sec, "none") and (!std.mem.eql(u8, prot, "vless") or std.mem.eql(u8, encryption_value, "none")));
    const flow_json = if (flow_enabled and flow != null and flow.?.len > 0)
        try allocJsonStringOrNull(allocator, flow.?)
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(flow_json);
    const user_json = if (std.mem.eql(u8, prot, "vless"))
        try std.fmt.allocPrint(
            allocator,
            "{{\"id\":\"{s}\",\"encryption\":\"{s}\",\"flow\":{s}}}",
            .{
                uuid.?,
                encryption_value,
                flow_json,
            },
        )
    else
        try std.fmt.allocPrint(
            allocator,
            "{{\"id\":\"{s}\",\"security\":\"{s}\"}}",
            .{
                uuid.?,
                if (encryption != null and encryption.?.len > 0 and !std.mem.eql(u8, encryption.?, "none")) encryption.? else "auto",
            },
        );
    defer allocator.free(user_json);

    const alpn_json = try buildAlpnJsonAlloc(allocator, alpn_h3, alpn_h2, alpn_http);
    defer allocator.free(alpn_json);

    const tls_json = if (std.mem.eql(u8, sec, "tls"))
        try std.fmt.allocPrint(
            allocator,
            "{{\"alpn\":{s},\"serverName\":{s},\"fingerprint\":{s},\"pinnedPeerCertSha256\":{s},\"verifyPeerCertByName\":{s}}}",
            .{
                alpn_json,
                sni_json,
                fingerprint_json,
                pcs_json,
                vcn_json,
            },
        )
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(tls_json);

    const reality_json = if (std.mem.eql(u8, sec, "reality"))
        try std.fmt.allocPrint(
            allocator,
            "{{\"show\":{s},\"fingerprint\":{s},\"serverName\":{s},\"publicKey\":{s},\"shortId\":{s},\"spiderX\":{s}}}",
            .{
                if (show != null and std.mem.eql(u8, show.?, "1")) "true" else "false",
                fingerprint_json,
                sni_json,
                publickey_json,
                shortid_json,
                spiderx_json,
            },
        )
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(reality_json);

    const ws_json = if (std.mem.eql(u8, net, "ws")) ws: {
        break :ws try allocWebSocketSettingsJson(allocator, path, host);
    } else try allocator.dupe(u8, "null");
    defer allocator.free(ws_json);
    const grpc_json = if (std.mem.eql(u8, net, "grpc")) grpc: {
        const service_json = try allocJsonStringOrEmpty(allocator, path);
        defer allocator.free(service_json);
        const authority_json = try allocJsonStringOrEmpty(allocator, grpc_authority);
        defer allocator.free(authority_json);
        break :grpc try std.fmt.allocPrint(allocator, "{{\"serviceName\":{s},\"authority\":{s},\"multiMode\":{s}}}", .{
            service_json,
            authority_json,
            if (grpc_mode != null and std.mem.eql(u8, grpc_mode.?, "multi")) "true" else "false",
        });
    } else try allocator.dupe(u8, "null");
    defer allocator.free(grpc_json);
    const xhttp_json = if (std.mem.eql(u8, net, "xhttp")) xhttp: {
        const path_json = try allocJsonStringOrEmpty(allocator, path);
        defer allocator.free(path_json);
        const host_json = try allocJsonStringOrEmpty(allocator, host);
        defer allocator.free(host_json);
        break :xhttp try std.fmt.allocPrint(allocator, "{{\"path\":{s},\"host\":{s},\"mode\":\"{s}\"}}", .{
            path_json,
            host_json,
            if (xhttp_mode) |value| value else "auto",
        });
    } else try allocator.dupe(u8, "null");
    defer allocator.free(xhttp_json);
    const httpupgrade_json = if (std.mem.eql(u8, net, "httpupgrade")) httpupgrade: {
        const path_json = try allocJsonStringOrEmpty(allocator, path);
        defer allocator.free(path_json);
        const host_json = try allocJsonStringOrEmpty(allocator, host);
        defer allocator.free(host_json);
        break :httpupgrade try std.fmt.allocPrint(allocator, "{{\"path\":{s},\"host\":{s}}}", .{ path_json, host_json });
    } else try allocator.dupe(u8, "null");
    defer allocator.free(httpupgrade_json);
    const tcp_json = if (is_tcp_http)
        try allocHttpHeaderRawSettingsJson(allocator, host, path)
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(tcp_json);

    const out_net = if (std.mem.eql(u8, net, "tcp")) "raw" else net;
    const out_json = try std.fmt.allocPrint(
        allocator,
        "{{\n" ++
            "  \"tag\": \"proxy{s}\",\n" ++
            "  \"protocol\": \"{s}\",\n" ++
            "  \"settings\": {{\"vnext\": [{{\"address\": \"{s}\", \"port\": {s}, \"users\": [{s}]}}]}},\n" ++
            "  \"streamSettings\": {{\"network\": \"{s}\", \"security\": \"{s}\", \"tlsSettings\": {s}, \"xtlsSettings\": null, \"realitySettings\": {s}, \"rawSettings\": {s}, \"kcpSettings\": null, \"wsSettings\": {s}, \"httpSettings\": null, \"quicSettings\": null, \"grpcSettings\": {s}, \"httpupgradeSettings\": {s}, \"xhttpSettings\": {s}}},\n" ++
            "  \"mux\": {{\"enabled\": false}}\n" ++
            "}}\n",
        .{
            node.id,
            prot,
            node.server,
            node.port,
            user_json,
            out_net,
            sec,
            tls_json,
            reality_json,
            tcp_json,
            ws_json,
            grpc_json,
            httpupgrade_json,
            xhttp_json,
        },
    );
    defer allocator.free(out_json);
    const extra = try extractStringFieldAlloc(allocator, node.raw_json, "xray_xhttp_extra");
    defer if (extra) |v| allocator.free(v);
    const fm = try extractStringFieldAlloc(allocator, node.raw_json, "xray_fm");
    defer if (fm) |v| allocator.free(v);
    if ((extra orelse "").len == 0 and (fm orelse "").len == 0) {
        try writePrettyJsonStripNullsFile(runtime_cfg, allocator, out_path, out_json);
        if (runtime_cfg.capture != null) return true;
    } else {
        var arena_state = std.heap.ArenaAllocator.init(allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var doc = try std.json.parseFromSliceLeaky(std.json.Value, arena, out_json, .{});
        try stripNullJsonValue(arena, &doc);
        const stream = doc.object.getPtr("streamSettings").?;
        if (stream.object.getPtr("xhttpSettings")) |settings| {
            try putXrayFormObject(arena, settings, "extra", extra);
        }
        try putXrayFormObject(arena, stream, "finalmask", fm);
        try runtime_cfg.emit(allocator, out_path, try std.json.Stringify.valueAlloc(arena, doc, .{ .whitespace = .indent_2 }));
        if (runtime_cfg.capture != null) return true;
    }

    const meta = try std.fmt.allocPrint(
        allocator,
        "node_type=4\nnode_rev={d}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=0\nhas_stop=0\nstart_port=\nbuilt_at={d}\n",
        .{ node.rev, runtime_cfg.linux_ver, runtime_cfg.resolv_mode, runtime_cfg.resolver, std.time.timestamp() },
    );
    defer allocator.free(meta);
    try writeFileAtomic(meta_path, meta);
    return true;
}

fn buildWebtestTrojanNative(allocator: std.mem.Allocator, node: NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig) !bool {
    const password = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_uuid");
    defer if (password) |value| allocator.free(value);
    if (password == null or password.?.len == 0) return false;
    const sni = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_sni");
    defer if (sni) |value| allocator.free(value);
    const alpn_h3 = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_alpn_h3");
    defer if (alpn_h3) |value| allocator.free(value);
    const alpn_h2 = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_alpn_h2");
    defer if (alpn_h2) |value| allocator.free(value);
    const alpn_http = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_alpn_http");
    defer if (alpn_http) |value| allocator.free(value);
    const pcs = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_pcs");
    defer if (pcs) |value| allocator.free(value);
    const vcn = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_vcn");
    defer if (vcn) |value| allocator.free(value);
    const tfo = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_tfo");
    defer if (tfo) |value| allocator.free(value);
    const plugin = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_plugin");
    defer if (plugin) |value| allocator.free(value);
    const obfs = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_obfs");
    defer if (obfs) |value| allocator.free(value);
    const obfsuri = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_obfsuri");
    defer if (obfsuri) |value| allocator.free(value);
    const obfshost = try extractStringFieldAlloc(allocator, node.raw_json, "trojan_obfshost");
    defer if (obfshost) |value| allocator.free(value);

    const is_ws = plugin != null and obfs != null and std.mem.eql(u8, plugin.?, "obfs-local") and std.mem.eql(u8, obfs.?, "websocket");
    const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
    defer allocator.free(out_path);
    const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
    defer allocator.free(meta_path);
    const tcp_fast_open = !std.mem.eql(u8, runtime_cfg.linux_ver, "26") and tfo != null and std.mem.eql(u8, tfo.?, "1");
    const alpn_json = try buildAlpnJsonAlloc(allocator, alpn_h3, alpn_h2, alpn_http);
    defer allocator.free(alpn_json);
    const ws_json = if (is_ws)
        try std.fmt.allocPrint(allocator, "{{\"path\":\"{s}\",\"host\":\"{s}\"}}", .{ if (obfsuri) |value| value else "", if (obfshost) |value| value else "" })
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(ws_json);
    const out_json = try std.fmt.allocPrint(
        allocator,
        "{{\n" ++
            "  \"tag\": \"proxy{s}\",\n" ++
            "  \"protocol\": \"trojan\",\n" ++
            "  \"settings\": {{\n" ++
            "    \"servers\": [{{\"address\": \"{s}\", \"port\": {s}, \"password\": \"{s}\"}}]\n" ++
            "  }},\n" ++
            "  \"streamSettings\": {{\n" ++
            "    \"network\": \"{s}\",\n" ++
            "    \"security\": \"tls\",\n" ++
            "    \"tlsSettings\": {{\n" ++
            "      \"alpn\": {s},\n" ++
            "      \"serverName\": \"{s}\",\n" ++
            "      \"pinnedPeerCertSha256\": \"{s}\",\n" ++
            "      \"verifyPeerCertByName\": \"{s}\"\n" ++
            "    }},\n" ++
            "    \"wsSettings\": {s},\n" ++
            "    \"sockopt\": {{\"tcpFastOpen\": {s}}}\n" ++
            "  }}\n" ++
            "}}\n",
        .{
            node.id,
            node.server,
            node.port,
            password.?,
            if (is_ws) "ws" else "raw",
            alpn_json,
            if (sni) |value| value else "",
            if (pcs) |value| value else "",
            if (vcn) |value| value else "",
            ws_json,
            if (tcp_fast_open) "true" else "false",
        },
    );
    defer allocator.free(out_json);
    try writePrettyJsonStripNullsFile(runtime_cfg, allocator, out_path, out_json);
    if (runtime_cfg.capture != null) return true;

    const meta = try std.fmt.allocPrint(
        allocator,
        "node_type=5\nnode_rev={d}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=0\nhas_stop=0\nstart_port=\nbuilt_at={d}\n",
        .{ node.rev, runtime_cfg.linux_ver, runtime_cfg.resolv_mode, runtime_cfg.resolver, std.time.timestamp() },
    );
    defer allocator.free(meta);
    try writeFileAtomic(meta_path, meta);
    return true;
}

fn buildAlpnJsonAlloc(allocator: std.mem.Allocator, alpn_h3: ?[]const u8, alpn_h2: ?[]const u8, alpn_http: ?[]const u8) ![]u8 {
    const has_h3 = alpn_h3 != null and std.mem.eql(u8, alpn_h3.?, "1");
    const has_h2 = alpn_h2 != null and std.mem.eql(u8, alpn_h2.?, "1");
    const has_http = alpn_http != null and std.mem.eql(u8, alpn_http.?, "1");
    if (!has_h3 and !has_h2 and !has_http) return try allocator.dupe(u8, "null");
    var buf = std.ArrayList(u8){};
    errdefer buf.deinit(allocator);
    const writer = buf.writer(allocator);
    try writer.writeByte('[');
    var first = true;
    if (has_h3) {
        try writer.writeAll("\"h3\"");
        first = false;
    }
    if (has_h2) {
        if (!first) try writer.writeByte(',');
        try writer.writeAll("\"h2\"");
        first = false;
    }
    if (has_http) {
        if (!first) try writer.writeByte(',');
        try writer.writeAll("\"http/1.1\"");
    }
    try writer.writeByte(']');
    return try buf.toOwnedSlice(allocator);
}

fn buildWebtestHy2Native(allocator: std.mem.Allocator, node: NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig) !bool {
    const pass = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_pass");
    defer if (pass) |value| allocator.free(value);
    if (pass == null or pass.?.len == 0) return false;
    const hy2_port = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_port");
    defer if (hy2_port) |value| allocator.free(value);
    const up = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_up");
    defer if (up) |value| allocator.free(value);
    const dl = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_dl");
    defer if (dl) |value| allocator.free(value);
    const obfs = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_obfs");
    defer if (obfs) |value| allocator.free(value);
    const obfs_pass = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_obfs_pass");
    defer if (obfs_pass) |value| allocator.free(value);
    const sni = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_sni");
    defer if (sni) |value| allocator.free(value);
    const pcs = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_pcs");
    defer if (pcs) |value| allocator.free(value);
    const vcn = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_vcn");
    defer if (vcn) |value| allocator.free(value);
    const tfo = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_tfo");
    defer if (tfo) |value| allocator.free(value);
    const cg = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_cg");
    defer if (cg) |value| allocator.free(value);
    const hy2_fm = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_fm");
    defer if (hy2_fm) |value| allocator.free(value);
    const tcp_fast_open = !std.mem.eql(u8, runtime_cfg.linux_ver, "26") and tfo != null and std.mem.eql(u8, tfo.?, "1");
    const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
    defer allocator.free(out_path);
    const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
    defer allocator.free(meta_path);
    const raw_hy2_port_value = if (hy2_port != null and hy2_port.?.len > 0) hy2_port.? else node.port;
    var hy2_port_buf: std.ArrayList(u8) = .empty;
    defer hy2_port_buf.deinit(allocator);
    for (raw_hy2_port_value) |ch| {
        if (ch == ' ' or ch == '\t' or ch == '\r' or ch == '\n') continue;
        try hy2_port_buf.append(allocator, switch (ch) {
            '/' => ',',
            ':' => '-',
            else => ch,
        });
    }
    const hy2_port_value = hy2_port_buf.items;
    const has_port_range = std.mem.indexOfScalar(u8, hy2_port_value, ',') != null or std.mem.indexOfScalar(u8, hy2_port_value, '-') != null;
    const settings_port_literal = try allocator.dupe(u8, hy2FirstPortSlice(hy2_port_value));
    defer allocator.free(settings_port_literal);
    const interval_text = try extractStringFieldAlloc(allocator, node.raw_json, "hy2_hop_interval");
    defer if (interval_text) |value| allocator.free(value);
    const seconds = interval_text orelse "";
    const interval: u31 = if (seconds.len == 0) 30 else try std.fmt.parseInt(u31, seconds, 10);
    if (interval < 5) return error.InvalidHopInterval;
    const finalmask_value = try allocHy2FinalmaskJson(allocator, up, dl, cg, hy2_port_value, interval, has_port_range, obfs, obfs_pass, hy2_fm);
    defer allocator.free(finalmask_value);
    const effective_sni = if (sni != null and sni.?.len > 0)
        sni.?
    else if (!isIpLiteral(node.server))
        node.server
    else
        "";
    const out_json = try std.fmt.allocPrint(
        allocator,
        "{{\n" ++
            "  \"tag\": \"proxy{s}\",\n" ++
            "  \"protocol\": \"hysteria\",\n" ++
            "  \"settings\": {{\"version\": 2, \"address\": \"{s}\", \"port\": {s}}},\n" ++
            "  \"streamSettings\": {{\n" ++
            "    \"network\": \"hysteria\",\n" ++
            "    \"hysteriaSettings\": {{\"version\": 2, \"auth\": \"{s}\"}},\n" ++
            "    \"security\": \"tls\",\n" ++
            "    \"tlsSettings\": {{\"serverName\": \"{s}\", \"pinnedPeerCertSha256\": \"{s}\", \"verifyPeerCertByName\": \"{s}\", \"alpn\": [\"h3\"]}},\n" ++
            "    \"sockopt\": {{\"tcpFastOpen\": {s}}}{s}\n" ++
            "  }}\n" ++
            "}}\n",
        .{
            node.id,
            node.server,
            settings_port_literal,
            pass.?,
            effective_sni,
            if (pcs) |value| value else "",
            if (vcn) |value| value else "",
            if (tcp_fast_open) "true" else "false",
            finalmask_value,
        },
    );
    defer allocator.free(out_json);
    try runtime_cfg.emit(allocator, out_path, out_json);
    if (runtime_cfg.capture != null) return true;

    const meta = try std.fmt.allocPrint(
        allocator,
        "node_type=8\nnode_rev={d}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=0\nhas_stop=0\nstart_port=\nbuilt_at={d}\n",
        .{ node.rev, runtime_cfg.linux_ver, runtime_cfg.resolv_mode, runtime_cfg.resolver, std.time.timestamp() },
    );
    defer allocator.free(meta);
    try writeFileAtomic(meta_path, meta);
    return true;
}

fn anytlsExtraArgs(a: std.mem.Allocator, raw: []const u8) ![]u8 {
    var args: std.ArrayList(u8) = .empty;
    errdefer args.deinit(a);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer parsed.deinit();
    inline for ([_]struct { field: []const u8, flag: []const u8, min: u32, max: u32 }{
        .{ .field = "anytls_no_reuse", .flag = "no-reuse", .min = 0, .max = 1 },
        .{ .field = "anytls_dial_timeout", .flag = "dial-timeout", .min = 1, .max = 3600 },
        .{ .field = "anytls_idle_check", .flag = "idle-session-check-interval", .min = 6, .max = 86400 },
        .{ .field = "anytls_idle_timeout", .flag = "idle-session-timeout", .min = 6, .max = 86400 },
        .{ .field = "anytls_min_idle", .flag = "min-idle-session", .min = 0, .max = 32 },
    }) |opt| {
        if (parsed.value.object.get(opt.field)) |val| {
            if (val != .string) return error.InvalidAnyTlsOption;
            if (val.string.len > 0) {
                for (val.string) |c| if (!std.ascii.isDigit(c)) return error.InvalidAnyTlsOption;
                const n = std.fmt.parseUnsigned(u32, val.string, 10) catch return error.InvalidAnyTlsOption;
                if (n < opt.min or n > opt.max) return error.InvalidAnyTlsOption;
                if (comptime std.mem.eql(u8, opt.flag, "no-reuse")) {
                    if (n == 1) try args.appendSlice(a, " --no-reuse");
                } else try args.writer(a).print(" --{s} {d}", .{ opt.flag, n });
            }
        }
    }
    return args.toOwnedSlice(a);
}

fn anytlsServerAddrAlloc(allocator: std.mem.Allocator, server: []const u8, port: []const u8) ![]u8 {
    if (std.mem.indexOfScalar(u8, server, ':') != null and !(std.mem.startsWith(u8, server, "[") and std.mem.endsWith(u8, server, "]"))) {
        return try std.fmt.allocPrint(allocator, "[{s}]:{s}", .{ server, port });
    }
    return try std.fmt.allocPrint(allocator, "{s}:{s}", .{ server, port });
}

fn buildWebtestAnyTlsNative(allocator: std.mem.Allocator, node: NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig, start_port_opt: ?u16) !bool {
    const start_port = start_port_opt orelse return false;
    const anytls_pass = try extractStringFieldAlloc(allocator, node.raw_json, "anytls_pass");
    defer if (anytls_pass) |value| allocator.free(value);
    if (anytls_pass == null or anytls_pass.?.len == 0) return false;
    const anytls_sni = try extractStringFieldAlloc(allocator, node.raw_json, "anytls_sni");
    defer if (anytls_sni) |value| allocator.free(value);
    const anytls_ai = try extractStringFieldAlloc(allocator, node.raw_json, "anytls_ai");
    defer if (anytls_ai) |value| allocator.free(value);
    const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
    defer allocator.free(out_path);
    const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
    defer allocator.free(meta_path);
    const start_path = try std.fmt.allocPrint(allocator, "{s}/{s}_start.sh", .{ node_dir, node.id });
    defer allocator.free(start_path);
    const stop_path = try std.fmt.allocPrint(allocator, "{s}/{s}_stop.sh", .{ node_dir, node.id });
    defer allocator.free(stop_path);
    const pass_path = try std.fmt.allocPrint(allocator, "{s}/{s}_anytls.pass", .{ node_dir, node.id });
    defer allocator.free(pass_path);
    const pid_path = try std.fmt.allocPrint(allocator, "{s}/{s}_anytls.pid", .{ node_dir, node.id });
    defer allocator.free(pid_path);
    const port_text = try std.fmt.allocPrint(allocator, "{d}", .{start_port});
    defer allocator.free(port_text);
    const server_addr = try anytlsServerAddrAlloc(allocator, node.server, node.port);
    defer allocator.free(server_addr);
    const server_addr_q = try shellQuoteAlloc(allocator, server_addr);
    defer allocator.free(server_addr_q);
    const pass_path_q = try shellQuoteAlloc(allocator, pass_path);
    defer allocator.free(pass_path_q);
    const pid_path_q = try shellQuoteAlloc(allocator, pid_path);
    defer allocator.free(pid_path_q);
    const listen_addr = try std.fmt.allocPrint(allocator, "127.0.0.1:{s}", .{port_text});
    defer allocator.free(listen_addr);
    const listen_q = try shellQuoteAlloc(allocator, listen_addr);
    defer allocator.free(listen_q);
    const sni_arg = blk: {
        const sni_value = if (anytls_sni) |value| value else "";
        if (sni_value.len == 0) break :blk try allocator.dupe(u8, "");
        const sni_q = try shellQuoteAlloc(allocator, sni_value);
        defer allocator.free(sni_q);
        break :blk try std.fmt.allocPrint(allocator, " -sni {s}", .{sni_q});
    };
    defer allocator.free(sni_arg);
    const verify_arg = if (anytls_ai != null and std.mem.eql(u8, anytls_ai.?, "1"))
        try allocator.dupe(u8, " --insecure")
    else
        try allocator.dupe(u8, " --verify");
    defer allocator.free(verify_arg);

    const out_json = try std.fmt.allocPrint(
        allocator,
        "{{\n" ++
            "  \"tag\": \"proxy{s}\",\n" ++
            "  \"protocol\": \"socks\",\n" ++
            "  \"settings\": {{\"servers\": [{{\"address\": \"127.0.0.1\", \"port\": {s}}}]}},\n" ++
            "  \"streamSettings\": {{\"network\": \"raw\"}}\n" ++
            "}}\n",
        .{ node.id, port_text },
    );
    defer allocator.free(out_json);
    try runtime_cfg.emit(allocator, out_path, out_json);
    if (runtime_cfg.capture == null) try writeFileAtomic(pass_path, anytls_pass.?);

    const endpoint_path = try std.fmt.allocPrint(allocator, "{s}/{s}_anytls_endpoint.json", .{ node_dir, node.id });
    defer allocator.free(endpoint_path);
    const listen_json = try allocJsonStringOrEmpty(allocator, listen_addr);
    defer allocator.free(listen_json);
    const server_json = try allocJsonStringOrEmpty(allocator, server_addr);
    defer allocator.free(server_json);
    const pass_json = try allocJsonStringOrEmpty(allocator, anytls_pass.?);
    defer allocator.free(pass_json);
    const sni_json = try allocJsonStringOrEmpty(allocator, anytls_sni);
    defer allocator.free(sni_json);
    const insecure_bool = anytls_ai != null and std.mem.eql(u8, anytls_ai.?, "1");
    const no_reuse_raw = try extractStringFieldAlloc(allocator, node.raw_json, "anytls_no_reuse");
    defer if (no_reuse_raw) |v| allocator.free(v);
    const reuse_bool = !(no_reuse_raw != null and std.mem.eql(u8, no_reuse_raw.?, "1"));
    const dial_to_raw = try extractStringFieldAlloc(allocator, node.raw_json, "anytls_dial_timeout");
    defer if (dial_to_raw) |v| allocator.free(v);
    const dial_to = if (dial_to_raw) |v| (std.fmt.parseInt(u32, v, 10) catch 10) else 10;
    const idle_to_raw = try extractStringFieldAlloc(allocator, node.raw_json, "anytls_idle_timeout");
    defer if (idle_to_raw) |v| allocator.free(v);
    const idle_to = if (idle_to_raw) |v| (std.fmt.parseInt(u32, v, 10) catch 30) else 30;
    const idle_chk_raw = try extractStringFieldAlloc(allocator, node.raw_json, "anytls_idle_check");
    defer if (idle_chk_raw) |v| allocator.free(v);
    const idle_chk = if (idle_chk_raw) |v| (std.fmt.parseInt(u32, v, 10) catch 6) else 6;
    const min_idle_raw = try extractStringFieldAlloc(allocator, node.raw_json, "anytls_min_idle");
    defer if (min_idle_raw) |v| allocator.free(v);
    const min_idle = if (min_idle_raw) |v| (std.fmt.parseInt(u32, v, 10) catch 0) else 0;
    const endpoint_json = try std.fmt.allocPrint(
        allocator,
        "{{\"listen\":{s},\"server\":{s},\"password\":{s},\"sni\":{s},\"insecure\":{},\"reuse\":{},\"dial_timeout\":{d},\"idle_session_timeout\":{d},\"idle_session_check_interval\":{d},\"min_idle_session\":{d}}}\n",
        .{ listen_json, server_json, pass_json, sni_json, insecure_bool, reuse_bool, dial_to, idle_to, idle_chk, min_idle },
    );
    defer allocator.free(endpoint_json);
    try runtime_cfg.emit(allocator, endpoint_path, endpoint_json);
    if (runtime_cfg.capture != null) return true;

    const extra_args = try anytlsExtraArgs(allocator, node.raw_json);
    defer allocator.free(extra_args);
    const start_script = try std.fmt.allocPrint(
        allocator,
        "#!/bin/sh\n" ++
            "pid_file={s}\n" ++
            "if [ -s \"$pid_file\" ]; then kill \"$(cat \"$pid_file\")\" >/dev/null 2>&1 || true; rm -f \"$pid_file\"; fi\n" ++
            "\"/koolshare/bin/anytls-zig\" -server {s} --password-file {s} -l {s}{s}{s}{s} >/dev/null 2>&1 &\n" ++
            "echo $! > \"$pid_file\"\n",
        .{ pid_path_q, server_addr_q, pass_path_q, listen_q, sni_arg, verify_arg, extra_args },
    );
    defer allocator.free(start_script);
    try writeExecutableFileAtomic(start_path, start_script);

    const stop_script = try std.fmt.allocPrint(
        allocator,
        "#!/bin/sh\n" ++
            "pid_file={s}\n" ++
            "if [ -s \"$pid_file\" ]; then kill \"$(cat \"$pid_file\")\" >/dev/null 2>&1 || true; rm -f \"$pid_file\"; fi\n",
        .{pid_path_q},
    );
    defer allocator.free(stop_script);
    try writeExecutableFileAtomic(stop_path, stop_script);

    const meta = try std.fmt.allocPrint(
        allocator,
        "node_type=9\nnode_rev={d}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=1\nhas_stop=1\nstart_port={s}\nbuilt_at={d}\n",
        .{ node.rev, runtime_cfg.linux_ver, runtime_cfg.resolv_mode, runtime_cfg.resolver, port_text, std.time.timestamp() },
    );
    defer allocator.free(meta);
    try writeFileAtomic(meta_path, meta);
    return true;
}

fn buildWebtestSsrNative(allocator: std.mem.Allocator, node: NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig, start_port_opt: ?u16) !bool {
    const start_port = start_port_opt orelse return false;
    if (node.server.len == 0 or node.port.len == 0) return false;
    const server_port_num = std.fmt.parseUnsigned(u16, node.port, 10) catch return false;
    if (server_port_num == 0) return false;
    const method = try extractStringFieldAlloc(allocator, node.raw_json, "method");
    defer if (method) |value| allocator.free(value);
    const password = try extractStringFieldAlloc(allocator, node.raw_json, "password");
    defer if (password) |value| allocator.free(value);
    if (method == null or method.?.len == 0 or password == null or password.?.len == 0) return false;

    const rss_protocol = try extractStringFieldAlloc(allocator, node.raw_json, "rss_protocol");
    defer if (rss_protocol) |value| allocator.free(value);
    const rss_protocol_param = try extractStringFieldAlloc(allocator, node.raw_json, "rss_protocol_param");
    defer if (rss_protocol_param) |value| allocator.free(value);
    const rss_obfs = try extractStringFieldAlloc(allocator, node.raw_json, "rss_obfs");
    defer if (rss_obfs) |value| allocator.free(value);
    const rss_obfs_param = try extractStringFieldAlloc(allocator, node.raw_json, "rss_obfs_param");
    defer if (rss_obfs_param) |value| allocator.free(value);

    const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
    defer allocator.free(out_path);
    const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
    defer allocator.free(meta_path);
    const start_path = try std.fmt.allocPrint(allocator, "{s}/{s}_start.sh", .{ node_dir, node.id });
    defer allocator.free(start_path);
    const stop_path = try std.fmt.allocPrint(allocator, "{s}/{s}_stop.sh", .{ node_dir, node.id });
    defer allocator.free(stop_path);
    const conf_path = try std.fmt.allocPrint(allocator, "{s}/{s}_ssr.json", .{ node_dir, node.id });
    defer allocator.free(conf_path);
    const pid_path = try std.fmt.allocPrint(allocator, "{s}/{s}_ssr.pid", .{ node_dir, node.id });
    defer allocator.free(pid_path);
    const port_text = try std.fmt.allocPrint(allocator, "{d}", .{start_port});
    defer allocator.free(port_text);

    const out_json = try std.fmt.allocPrint(
        allocator,
        "{{\n" ++
            "  \"tag\": \"proxy{s}\",\n" ++
            "  \"protocol\": \"socks\",\n" ++
            "  \"settings\": {{\"servers\": [{{\"address\": \"127.0.0.1\", \"port\": {s}}}]}}\n" ++
            "}}\n",
        .{ node.id, port_text },
    );
    defer allocator.free(out_json);
    try runtime_cfg.emit(allocator, out_path, out_json);

    const server_json = try allocJsonStringOrEmpty(allocator, node.server);
    defer allocator.free(server_json);
    const pass_json = try allocJsonStringOrEmpty(allocator, password.?);
    defer allocator.free(pass_json);
    const method_json = try allocJsonStringOrEmpty(allocator, method.?);
    defer allocator.free(method_json);
    const proto_val = if (rss_protocol) |v| (if (v.len > 0) v else "origin") else "origin";
    const proto_json = try allocJsonStringOrEmpty(allocator, proto_val);
    defer allocator.free(proto_json);
    const proto_param_json = try allocJsonStringOrEmpty(allocator, rss_protocol_param);
    defer allocator.free(proto_param_json);
    const obfs_val = if (rss_obfs) |v| (if (v.len > 0) v else "plain") else "plain";
    const obfs_json = try allocJsonStringOrEmpty(allocator, obfs_val);
    defer allocator.free(obfs_json);
    const obfs_param_json = try allocJsonStringOrEmpty(allocator, rss_obfs_param);
    defer allocator.free(obfs_param_json);

    const ssr_conf = try std.fmt.allocPrint(
        allocator,
        "{{\n" ++
            "  \"server\": {s},\n" ++
            "  \"server_port\": {d},\n" ++
            "  \"local_address\": \"127.0.0.1\",\n" ++
            "  \"local_port\": {d},\n" ++
            "  \"password\": {s},\n" ++
            "  \"timeout\": 600,\n" ++
            "  \"protocol\": {s},\n" ++
            "  \"protocol_param\": {s},\n" ++
            "  \"obfs\": {s},\n" ++
            "  \"obfs_param\": {s},\n" ++
            "  \"method\": {s}\n" ++
            "}}\n",
        .{ server_json, server_port_num, start_port, pass_json, proto_json, proto_param_json, obfs_json, obfs_param_json, method_json },
    );
    defer allocator.free(ssr_conf);
    try runtime_cfg.emit(allocator, conf_path, ssr_conf);
    if (runtime_cfg.capture != null) return true;

    const conf_q = try shellQuoteAlloc(allocator, conf_path);
    defer allocator.free(conf_q);
    const pid_q = try shellQuoteAlloc(allocator, pid_path);
    defer allocator.free(pid_q);
    const start_script = try std.fmt.allocPrint(
        allocator,
        "#!/bin/sh\n" ++
            "pid_file={s}\n" ++
            "if [ -s \"$pid_file\" ]; then kill \"$(cat \"$pid_file\")\" >/dev/null 2>&1 || true; rm -f \"$pid_file\"; fi\n" ++
            "\"/koolshare/bin/rss-local\" -b 127.0.0.1 -l {s} -c {s} -u -f \"$pid_file\" >/dev/null 2>&1\n",
        .{ pid_q, port_text, conf_q },
    );
    defer allocator.free(start_script);
    try writeExecutableFileAtomic(start_path, start_script);

    const stop_script = try std.fmt.allocPrint(
        allocator,
        "#!/bin/sh\n" ++
            "pid_file={s}\n" ++
            "if [ -s \"$pid_file\" ]; then kill \"$(cat \"$pid_file\")\" >/dev/null 2>&1 || true; rm -f \"$pid_file\"; fi\n",
        .{pid_q},
    );
    defer allocator.free(stop_script);
    try writeExecutableFileAtomic(stop_path, stop_script);

    const meta = try std.fmt.allocPrint(
        allocator,
        "node_type=1\nnode_rev={d}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=1\nhas_stop=1\nstart_port={s}\nbuilt_at={d}\n",
        .{ node.rev, runtime_cfg.linux_ver, runtime_cfg.resolv_mode, runtime_cfg.resolver, port_text, std.time.timestamp() },
    );
    defer allocator.free(meta);
    try writeFileAtomic(meta_path, meta);
    return true;
}

fn extractTuicConfigJsonAlloc(allocator: std.mem.Allocator, raw_json: []const u8) !?[]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, raw_json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return null;
    const field = parsed.value.object.get("tuic_json") orelse return null;
    switch (field) {
        .object => return try renderCompactJsonAlloc(allocator, field),
        .string => {
            const trimmed = std.mem.trim(u8, field.string, " \r\t\n");
            if (trimmed.len == 0) return null;
            if (trimmed[0] == '{') return try allocator.dupe(u8, trimmed);
            return decodeBase64SmartAlloc(allocator, trimmed) catch return null;
        },
        else => return null,
    }
}

fn buildTuicRuntimeJsonAlloc(allocator: std.mem.Allocator, tuic_raw: []const u8, listen_addr: []const u8, profile: RuntimeArtifactProfile) !?[]u8 {
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, tuic_raw, .{}) catch return null;
    if (parsed != .object) return null;

    var out_obj = std.json.ObjectMap.init(arena);
    const has_relay = parsed.object.get("relay") != null;
    const allowed_legacy_keys = [_][]const u8{
        "relay",                     "server",           "uuid",                      "password",
        "ip",                        "ipstack_prefer",   "udp_relay_mode",            "zero_rtt_handshake",
        "timeout",                   "heartbeat",        "gc_interval",               "gc_lifetime",
        "proxy",                     "reconnect",        "reconnect_initial_backoff", "reconnect_max_backoff",
        "tls",                       "backend",          "log_level",
    };

    var it = parsed.object.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (has_relay and !stringIn(key, &allowed_legacy_keys)) continue;
        try out_obj.put(key, entry.value_ptr.*);
    }

    var has_server = false;
    if (out_obj.get("server")) |v| {
        if (v == .string and v.string.len > 0) has_server = true;
    }
    if (out_obj.getPtr("relay")) |relay_ptr| {
        if (relay_ptr.* == .object) {
            _ = relay_ptr.object.swapRemove("startup_mode");
            _ = relay_ptr.object.swapRemove("lazy");
            if (relay_ptr.object.get("server")) |rs| {
                if (rs == .string and rs.string.len > 0) has_server = true;
            }
            if (relay_ptr.object.get("ip")) |rip| {
                if (rip == .string and rip.string.len == 0) _ = relay_ptr.object.swapRemove("ip");
            }
            if (relay_ptr.object.getPtr("skip_cert_verify")) |scv| {
                if (scv.* == .string) {
                    if (std.mem.eql(u8, scv.string, "true")) {
                        scv.* = .{ .bool = true };
                    } else if (std.mem.eql(u8, scv.string, "false")) {
                        scv.* = .{ .bool = false };
                    }
                }
            }
        }
    }
    if (!has_server) return null;

    if (out_obj.get("ip")) |ip_val| {
        if (ip_val == .string and ip_val.string.len == 0) _ = out_obj.swapRemove("ip");
    }

    var local_obj = std.json.ObjectMap.init(arena);
    try local_obj.put("server", .{ .string = try arena.dupe(u8, listen_addr) });
    try out_obj.put("local", .{ .object = local_obj });
    try out_obj.put("log_level", .{ .string = "warn" });
    // Persistent sidecars must finish initial connection setup before the
    // host publishes their SOCKS listener. Batch probes stay demand-driven.
    try out_obj.put("lazy", .{ .bool = profile == .webtest });

    const compact = try renderCompactJsonAlloc(allocator, .{ .object = out_obj });
    return compact;
}

fn buildWebtestTuicNative(allocator: std.mem.Allocator, node: NodeRecord, node_dir: []const u8, meta_dir: []const u8, runtime_cfg: WebtestRuntimeConfig, start_port_opt: ?u16) !bool {
    const start_port = start_port_opt orelse return false;
    const tuic_raw = try extractTuicConfigJsonAlloc(allocator, node.raw_json);
    defer if (tuic_raw) |value| allocator.free(value);
    if (tuic_raw == null or tuic_raw.?.len == 0) return false;

    const port_text = try std.fmt.allocPrint(allocator, "{d}", .{start_port});
    defer allocator.free(port_text);
    const listen_addr = try std.fmt.allocPrint(allocator, "127.0.0.1:{s}", .{port_text});
    defer allocator.free(listen_addr);

    const tuic_conf = (try buildTuicRuntimeJsonAlloc(allocator, tuic_raw.?, listen_addr, runtime_cfg.profile)) orelse return false;
    defer allocator.free(tuic_conf);

    const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
    defer allocator.free(out_path);
    const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
    defer allocator.free(meta_path);
    const start_path = try std.fmt.allocPrint(allocator, "{s}/{s}_start.sh", .{ node_dir, node.id });
    defer allocator.free(start_path);
    const stop_path = try std.fmt.allocPrint(allocator, "{s}/{s}_stop.sh", .{ node_dir, node.id });
    defer allocator.free(stop_path);
    const conf_path = try std.fmt.allocPrint(allocator, "{s}/{s}_tuic.json", .{ node_dir, node.id });
    defer allocator.free(conf_path);
    const pid_path = try std.fmt.allocPrint(allocator, "{s}/{s}_tuic.pid", .{ node_dir, node.id });
    defer allocator.free(pid_path);

    const out_json = try std.fmt.allocPrint(
        allocator,
        "{{\n" ++
            "  \"tag\": \"proxy{s}\",\n" ++
            "  \"protocol\": \"socks\",\n" ++
            "  \"settings\": {{\"servers\": [{{\"address\": \"127.0.0.1\", \"port\": {s}}}]}}\n" ++
            "}}\n",
        .{ node.id, port_text },
    );
    defer allocator.free(out_json);
    try runtime_cfg.emit(allocator, out_path, out_json);
    try runtime_cfg.emit(allocator, conf_path, tuic_conf);
    if (runtime_cfg.capture != null) return true;

    const conf_q = try shellQuoteAlloc(allocator, conf_path);
    defer allocator.free(conf_q);
    const pid_q = try shellQuoteAlloc(allocator, pid_path);
    defer allocator.free(pid_q);
    const start_script = try std.fmt.allocPrint(
        allocator,
        "#!/bin/sh\n" ++
            "pid_file={s}\n" ++
            "if [ -s \"$pid_file\" ]; then kill \"$(cat \"$pid_file\")\" >/dev/null 2>&1 || true; rm -f \"$pid_file\"; fi\n" ++
            "\"/koolshare/bin/tuic-client\" -c {s} >/dev/null 2>&1 &\n" ++
            "echo $! > \"$pid_file\"\n",
        .{ pid_q, conf_q },
    );
    defer allocator.free(start_script);
    try writeExecutableFileAtomic(start_path, start_script);

    const stop_script = try std.fmt.allocPrint(
        allocator,
        "#!/bin/sh\n" ++
            "pid_file={s}\n" ++
            "if [ -s \"$pid_file\" ]; then kill \"$(cat \"$pid_file\")\" >/dev/null 2>&1 || true; rm -f \"$pid_file\"; fi\n",
        .{pid_q},
    );
    defer allocator.free(stop_script);
    try writeExecutableFileAtomic(stop_path, stop_script);

    const meta = try std.fmt.allocPrint(
        allocator,
        "node_type=7\nnode_rev={d}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=1\nhas_stop=1\nstart_port={s}\nbuilt_at={d}\n",
        .{ node.rev, runtime_cfg.linux_ver, runtime_cfg.resolv_mode, runtime_cfg.resolver, port_text, std.time.timestamp() },
    );
    defer allocator.free(meta);
    try writeFileAtomic(meta_path, meta);
    return true;
}

const ChainEndpointPair = struct {
    relay: NodeRecord,
    landing: NodeRecord,
};

const normalizeHostAlloc = @import("chain_source.zig").normalizeHostAlloc;
const sameAirportNodes = @import("chain_source.zig").sameAirportNodes;

fn isChainRelayTypeAllowed(node: NodeRecord, require_bins: bool) bool {
    if (node.retired_transport) return false;
    if (std.mem.eql(u8, node.type_id, "0") or
        std.mem.eql(u8, node.type_id, "3") or
        std.mem.eql(u8, node.type_id, "4") or
        std.mem.eql(u8, node.type_id, "5") or
        std.mem.eql(u8, node.type_id, "8"))
    {
        return true;
    }
    if (std.mem.eql(u8, node.type_id, "1")) return !require_bins or fileExists("/koolshare/bin/rss-local");
    if (std.mem.eql(u8, node.type_id, "7")) return !require_bins or fileExists("/koolshare/bin/tuic-client");
    if (std.mem.eql(u8, node.type_id, "9")) return !require_bins or fileExists("/koolshare/bin/anytls-zig");
    return false;
}

fn isChainLandingTypeAllowed(node: NodeRecord) bool {
    if (node.retired_transport) return false;
    if (std.mem.eql(u8, node.type_id, "0")) {
        return !containsSsTlsObfs(node.raw_json);
    }
    return std.mem.eql(u8, node.type_id, "3") or
        std.mem.eql(u8, node.type_id, "4") or
        std.mem.eql(u8, node.type_id, "5") or
        std.mem.eql(u8, node.type_id, "8");
}

fn formatAddressIpAlloc(allocator: std.mem.Allocator, addr: std.net.Address) ![]u8 {
    var buf = std.ArrayList(u8){};
    errdefer buf.deinit(allocator);
    const writer = buf.writer(allocator);
    switch (addr.any.family) {
        std.posix.AF.INET => {
            const bytes: *const [4]u8 = @ptrCast(&addr.in.sa.addr);
            try writer.print("{d}.{d}.{d}.{d}", .{ bytes[0], bytes[1], bytes[2], bytes[3] });
        },
        std.posix.AF.INET6 => {
            var tmp: [64]u8 = undefined;
            const full = std.fmt.bufPrint(&tmp, "{f}", .{addr}) catch return error.FormatFailed;
            // Format for IPv6 Address is "[addr]:port"
            const trimmed = if (std.mem.startsWith(u8, full, "[")) blk: {
                const close = std.mem.indexOfScalar(u8, full, ']') orelse full.len;
                break :blk full[1..close];
            } else full;
            try writer.writeAll(trimmed);
        },
        else => return error.UnsupportedAddressFamily,
    }
    return try buf.toOwnedSlice(allocator);
}

fn resolveHostIpsAlloc(allocator: std.mem.Allocator, host: []const u8) !std.ArrayList([]u8) {
    var ips = std.ArrayList([]u8){};
    errdefer {
        for (ips.items) |ip| allocator.free(ip);
        ips.deinit(allocator);
    }
    if (host.len == 0) return ips;
    if (std.net.Address.parseIp(host, 0)) |parsed| {
        const s = try formatAddressIpAlloc(allocator, parsed);
        try ips.append(allocator, s);
        return ips;
    } else |_| {}

    const list = std.net.getAddressList(allocator, host, 80) catch return ips;
    defer list.deinit();
    for (list.addrs) |addr| {
        const s = formatAddressIpAlloc(allocator, addr) catch continue;
        var dup = false;
        for (ips.items) |existing| {
            if (std.ascii.eqlIgnoreCase(existing, s)) {
                dup = true;
                break;
            }
        }
        if (dup) {
            allocator.free(s);
        } else {
            try ips.append(allocator, s);
        }
    }
    return ips;
}

fn validateChainPairAlloc(allocator: std.mem.Allocator, relay: NodeRecord, landing: NodeRecord, resolve_dns: bool, require_bins: bool) !?[]u8 {
    if (std.mem.eql(u8, relay.id, landing.id)) {
        return try allocator.dupe(u8, "前置节点与落地节点不能为同一节点");
    }
    if (relay.identity.len > 0 and std.mem.eql(u8, relay.identity, landing.identity)) {
        return try allocator.dupe(u8, "前置节点与落地节点不能为同一节点");
    }
    if (!isChainRelayTypeAllowed(relay, require_bins)) {
        return try allocator.dupe(u8, "该前置节点协议不支持作为链式前置（或缺少对应客户端二进制）");
    }
    if (!isChainLandingTypeAllowed(landing)) {
        return try allocator.dupe(u8, "该落地节点协议不支持作为链式落地（落地仅支持 Xray 原生协议）");
    }
    if (sameAirportNodes(relay, landing)) {
        return try allocator.dupe(u8, "同一机场的节点不能互为链式代理");
    }
    const r_host = try normalizeHostAlloc(allocator, relay.server);
    defer allocator.free(r_host);
    const l_host = try normalizeHostAlloc(allocator, landing.server);
    defer allocator.free(l_host);
    if (r_host.len > 0 and l_host.len > 0 and std.mem.eql(u8, r_host, l_host)) {
        return try std.fmt.allocPrint(allocator, "前置节点与落地节点服务器地址相同（{s}），禁止互链", .{r_host});
    }
    if (resolve_dns and r_host.len > 0 and l_host.len > 0) {
        var r_ips = try resolveHostIpsAlloc(allocator, r_host);
        defer {
            for (r_ips.items) |ip| allocator.free(ip);
            r_ips.deinit(allocator);
        }
        var l_ips = try resolveHostIpsAlloc(allocator, l_host);
        defer {
            for (l_ips.items) |ip| allocator.free(ip);
            l_ips.deinit(allocator);
        }
        for (r_ips.items) |rip| {
            for (l_ips.items) |lip| {
                if (std.ascii.eqlIgnoreCase(rip, lip)) {
                    return try std.fmt.allocPrint(allocator, "前置节点与落地节点解析到相同服务器 IP（{s}），禁止互链", .{rip});
                }
            }
        }
    }
    return null;
}

fn findNodeByIdOrIdentity(all_nodes: []const NodeRecord, target_id: ?[]const u8, target_identity: ?[]const u8) ?NodeRecord {
    const idx = boundIndex(all_nodes, target_id orelse "", target_identity orelse "") orelse return null;
    return all_nodes[idx];
}

fn resolveChainEndpoints(allocator: std.mem.Allocator, chain_node: NodeRecord, all_nodes: []const NodeRecord) !?ChainEndpointPair {
    const r_id = try extractStringFieldAlloc(allocator, chain_node.raw_json, "chain_relay_id");
    defer if (r_id) |v| allocator.free(v);
    const r_ident = try extractStringFieldAlloc(allocator, chain_node.raw_json, "chain_relay_identity");
    defer if (r_ident) |v| allocator.free(v);
    const l_id = try extractStringFieldAlloc(allocator, chain_node.raw_json, "chain_landing_id");
    defer if (l_id) |v| allocator.free(v);
    const l_ident = try extractStringFieldAlloc(allocator, chain_node.raw_json, "chain_landing_identity");
    defer if (l_ident) |v| allocator.free(v);

    const relay = findNodeByIdOrIdentity(all_nodes, r_id, r_ident) orelse return null;
    const landing = findNodeByIdOrIdentity(all_nodes, l_id, l_ident) orelse return null;
    return .{ .relay = relay, .landing = landing };
}

fn buildWebtestChainNative(
    allocator: std.mem.Allocator,
    node: NodeRecord,
    all_nodes: []const NodeRecord,
    node_dir: []const u8,
    meta_dir: []const u8,
    runtime_cfg: WebtestRuntimeConfig,
    obfs_start_ports: *const std.StringHashMap(u16),
) !bool {
    const pair = (try resolveChainEndpoints(allocator, node, all_nodes)) orelse return false;
    if (try validateChainPairAlloc(allocator, pair.relay, pair.landing, false, false)) |err_msg| {
        allocator.free(err_msg);
        return false;
    }

    // Ensure relay outbound artifact exists and matches current relay rev in node_dir
    const relay_out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, pair.relay.id });
    defer allocator.free(relay_out_path);
    const relay_meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, pair.relay.id });
    defer allocator.free(relay_meta_path);
    var relay_needs_build = !fileExists(relay_out_path) or !fileExists(relay_meta_path);
    if (!relay_needs_build) {
        const cached_relay_rev = try readMetaValueAlloc(allocator, relay_meta_path, "node_rev");
        defer allocator.free(cached_relay_rev);
        const cur_relay_rev = try std.fmt.allocPrint(allocator, "{d}", .{pair.relay.rev});
        defer allocator.free(cur_relay_rev);
        if (!std.mem.eql(u8, cached_relay_rev, cur_relay_rev)) {
            relay_needs_build = true;
        }
    }
    if (relay_needs_build) {
        const relay_ok = try buildWebtestLeafNodeArtifactNative(allocator, pair.relay, node_dir, meta_dir, runtime_cfg, obfs_start_ports);
        if (!relay_ok) return false;
    }

    // Build landing outbound into a temporary directory, then rewrite tag & inject dialerProxy
    const tmp_root = try std.fmt.allocPrint(allocator, "{s}/.chain_tmp_{s}_{d}", .{ node_dir, node.id, std.time.microTimestamp() });
    defer {
        std.fs.cwd().deleteTree(tmp_root) catch {};
        allocator.free(tmp_root);
    }
    const tmp_nodes = try std.fmt.allocPrint(allocator, "{s}/nodes", .{tmp_root});
    defer allocator.free(tmp_nodes);
    const tmp_meta = try std.fmt.allocPrint(allocator, "{s}/meta", .{tmp_root});
    defer allocator.free(tmp_meta);
    try ensureDirExistsCompat(tmp_nodes);
    try ensureDirExistsCompat(tmp_meta);

    const empty_ports = std.StringHashMap(u16).init(allocator);
    const landing_ok = try buildWebtestLeafNodeArtifactNative(allocator, pair.landing, tmp_nodes, tmp_meta, runtime_cfg, &empty_ports);
    if (!landing_ok) return false;

    const tmp_landing_out = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ tmp_nodes, pair.landing.id });
    defer allocator.free(tmp_landing_out);
    const landing_bytes = try readFileAllocCompat(allocator, tmp_landing_out, max_skipd_frame);
    defer allocator.free(landing_bytes);

    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var doc = try std.json.parseFromSliceLeaky(std.json.Value, arena, landing_bytes, .{});
    if (doc != .object) return false;

    const chain_tag = try std.fmt.allocPrint(arena, "proxy{s}", .{node.id});
    const relay_tag = try std.fmt.allocPrint(arena, "proxy{s}", .{pair.relay.id});
    try doc.object.put("tag", .{ .string = chain_tag });
    _ = doc.object.orderedRemove("sockopt");

    if (doc.object.getPtr("streamSettings") == null or doc.object.getPtr("streamSettings").?.* != .object) {
        try doc.object.put("streamSettings", .{ .object = std.json.ObjectMap.init(arena) });
    }
    const stream = doc.object.getPtr("streamSettings").?;
    if (stream.object.getPtr("sockopt") == null or stream.object.getPtr("sockopt").?.* != .object) {
        try stream.object.put("sockopt", .{ .object = std.json.ObjectMap.init(arena) });
    }
    const sockopt = stream.object.getPtr("sockopt").?;
    _ = sockopt.object.orderedRemove("tcpFastOpen");
    try sockopt.object.put("dialerProxy", .{ .string = relay_tag });

    const rendered = try std.json.Stringify.valueAlloc(arena, doc, .{ .whitespace = .indent_2 });
    const out_path = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ node_dir, node.id });
    defer allocator.free(out_path);
    const meta_path = try std.fmt.allocPrint(allocator, "{s}/{s}.meta", .{ meta_dir, node.id });
    defer allocator.free(meta_path);
    try writeFileAtomic(out_path, rendered);

    const meta = try std.fmt.allocPrint(
        allocator,
        "node_type=10\nnode_rev={d}\nchain_relay_id={s}\nchain_relay_rev={d}\nchain_relay_type={s}\nchain_landing_id={s}\nchain_landing_rev={d}\nchain_landing_type={s}\nlinux_ver={s}\nserver_resolv_mode={s}\nserver_resolver={s}\nbuilder=native\nbuilder_reason=native\nhas_start=0\nhas_stop=0\nstart_port=\nbuilt_at={d}\n",
        .{
            node.rev,
            pair.relay.id,
            pair.relay.rev,
            pair.relay.type_id,
            pair.landing.id,
            pair.landing.rev,
            pair.landing.type_id,
            runtime_cfg.linux_ver,
            runtime_cfg.resolv_mode,
            runtime_cfg.resolver,
            std.time.timestamp(),
        },
    );
    defer allocator.free(meta);
    try writeFileAtomic(meta_path, meta);
    return true;
}

fn isWebtestXrayLike(node: NodeRecord) bool {
    if (node.retired_transport) return false;
    return std.mem.eql(u8, node.type_id, "0") or
        std.mem.eql(u8, node.type_id, "3") or
        std.mem.eql(u8, node.type_id, "4") or
        std.mem.eql(u8, node.type_id, "5") or
        std.mem.eql(u8, node.type_id, "8") or
        std.mem.eql(u8, node.type_id, "10");
}

fn isShuntRuntimeSupported(node: NodeRecord) bool {
    if (node.retired_transport) return false;
    if (std.mem.eql(u8, node.type_id, "0")) {
        return shuntSupportsSsObfs(node.raw_json);
    }
    return std.mem.eql(u8, node.type_id, "3") or
        std.mem.eql(u8, node.type_id, "4") or
        std.mem.eql(u8, node.type_id, "5") or
        std.mem.eql(u8, node.type_id, "8") or
        std.mem.eql(u8, node.type_id, "10") or
        (std.mem.eql(u8, node.type_id, "9") and fileExists("/koolshare/bin/anytls-zig")) or
        (std.mem.eql(u8, node.type_id, "1") and fileExists("/koolshare/bin/rss-local")) or
        (std.mem.eql(u8, node.type_id, "7") and fileExists("/koolshare/bin/tuic-client"));
}

fn runtimeArtifactProfileLabel(profile: RuntimeArtifactProfile) []const u8 {
    return switch (profile) {
        .webtest => "webtest",
        .shunt => "shunt",
    };
}

fn resolveRuntimeArtifactProfile(value: ?[]const u8) !RuntimeArtifactProfile {
    const profile = value orelse return error.InvalidArguments;
    if (std.ascii.eqlIgnoreCase(profile, "webtest")) return .webtest;
    if (std.ascii.eqlIgnoreCase(profile, "shunt")) return .shunt;
    return error.InvalidArguments;
}

fn runtimeArtifactProfileAcceptsNode(profile: RuntimeArtifactProfile, node: NodeRecord) bool {
    return switch (profile) {
        .webtest => isWebtestXrayLike(node) or (std.mem.eql(u8, node.type_id, "9") and fileExists("/koolshare/bin/anytls-zig")),
        .shunt => isShuntRuntimeSupported(node),
    };
}

fn lessThanNumericString(_: void, lhs: []const u8, rhs: []const u8) bool {
    return (std.fmt.parseInt(usize, lhs, 10) catch 0) < (std.fmt.parseInt(usize, rhs, 10) catch 0);
}

fn fileExists(path: []const u8) bool {
    std.fs.cwd().access(path, .{}) catch return false;
    return true;
}

fn readFileAllocCompat(allocator: std.mem.Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    const file = try std.fs.cwd().openFile(path, .{});
    defer file.close();
    return try readStreamCompatAlloc(allocator, file, max_bytes);
}

fn readMetaValueAlloc(allocator: std.mem.Allocator, path: []const u8, key: []const u8) ![]u8 {
    const content = try readFileAllocCompat(allocator, path, 1024 * 1024);
    defer allocator.free(content);
    var lines = std.mem.splitScalar(u8, content, '\n');
    while (lines.next()) |line_raw| {
        const line = std.mem.trim(u8, line_raw, " \t\r\n");
        if (!std.mem.startsWith(u8, line, key)) continue;
        if (line.len <= key.len or line[key.len] != '=') continue;
        return try allocator.dupe(u8, line[key.len + 1 ..]);
    }
    return try allocator.dupe(u8, "");
}

fn writeWebtestGlobalMeta(allocator: std.mem.Allocator, socket_path: []const u8, path: []const u8, ids: []const []const u8, profile: []const u8) !void {
    var client = try SkipdClient.connect(socket_path);
    defer client.deinit();

    const server_resolver = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_server_resolv"));
    defer allocator.free(server_resolver);
    const resolv_mode_raw = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_server_resolv_mode"));
    defer allocator.free(resolv_mode_raw);
    const node_config_ts = try dupOrEmpty(allocator, try client.getAlloc(allocator, "fss_node_config_ts"));
    defer allocator.free(node_config_ts);

    const ids_blob = try joinIdsWithNewlineAlloc(allocator, ids);
    defer allocator.free(ids_blob);
    const ids_md5 = try md5Hex32Alloc(allocator, ids_blob);
    defer allocator.free(ids_md5);
    const linux_ver = try linuxVerStringAlloc(allocator);
    defer allocator.free(linux_ver);

    const content = try std.fmt.allocPrint(allocator, "cache_rev=1\n" ++
        "gen_rev={s}\n" ++
        "profile={s}\n" ++
        "linux_ver={s}\n" ++
        "server_resolv_mode={s}\n" ++
        "server_resolver={s}\n" ++
        "node_config_ts={s}\n" ++
        "xray_count={d}\n" ++
        "xray_ids_md5={s}\n" ++
        "built_at={d}\n", .{
        if (std.mem.eql(u8, profile, "shunt")) shunt_cache_gen_rev else webtest_cache_gen_rev,
        profile,
        linux_ver,
        if (std.mem.eql(u8, resolv_mode_raw, "2")) "2" else "1",
        if (server_resolver.len > 0) server_resolver else "-1",
        if (node_config_ts.len > 0) node_config_ts else "0",
        ids.len,
        ids_md5,
        std.time.timestamp(),
    });
    defer allocator.free(content);
    try writeFileAtomic(path, content);
}

fn joinIdsWithNewlineAlloc(allocator: std.mem.Allocator, ids: []const []const u8) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    for (ids, 0..) |id, idx| {
        if (idx > 0) try out.append(allocator, '\n');
        try out.appendSlice(allocator, id);
    }
    if (ids.len > 0) try out.append(allocator, '\n');
    return try out.toOwnedSlice(allocator);
}

fn md5Hex32Alloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    var digest: [16]u8 = undefined;
    std.crypto.hash.Md5.hash(input, &digest, .{});
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    for (digest) |byte| try writer.print("{x:0>2}", .{byte});
    return try out.toOwnedSlice(allocator);
}

fn linuxVerStringAlloc(allocator: std.mem.Allocator) ![]u8 {
    const uts = std.posix.uname();
    const release = std.mem.sliceTo(&uts.release, 0);
    var parts = std.mem.splitScalar(u8, release, '.');
    const p1 = parts.next() orelse "0";
    const p2 = parts.next() orelse "0";
    return try std.fmt.allocPrint(allocator, "{s}{s}", .{ p1, p2 });
}

fn reorderNodeRecordsAlloc(allocator: std.mem.Allocator, nodes: []NodeRecord, order_csv: ?[]const u8) ![]NodeRecord {
    if (nodes.len == 0) return try allocator.alloc(NodeRecord, 0);

    const out = try allocator.alloc(NodeRecord, nodes.len);
    errdefer allocator.free(out);
    const used = try allocator.alloc(bool, nodes.len);
    defer allocator.free(used);
    @memset(used, false);

    var out_idx: usize = 0;
    if (order_csv) |csv| {
        var it = std.mem.splitScalar(u8, csv, ',');
        while (it.next()) |raw_id| {
            const wanted = std.mem.trim(u8, raw_id, " \t\r\n");
            if (wanted.len == 0) continue;
            for (nodes, 0..) |node, idx| {
                if (used[idx]) continue;
                if (std.mem.eql(u8, node.id, wanted)) {
                    out[out_idx] = node;
                    used[idx] = true;
                    out_idx += 1;
                    break;
                }
            }
        }
    }

    for (nodes, 0..) |node, idx| {
        if (used[idx]) continue;
        out[out_idx] = node;
        out_idx += 1;
    }

    return out[0..out_idx];
}

fn parseNodeRecord(allocator: std.mem.Allocator, db_key: []const u8, encoded_value: []const u8) !NodeRecord {
    const decoded = try decodeBase64StandardAlloc(allocator, encoded_value);
    errdefer allocator.free(decoded);
    return try parseNodeRecordFromDecodedOwnedJson(allocator, decoded, db_key["fss_node_".len..]);
}

fn parseNodeRecordFromRawJson(allocator: std.mem.Allocator, raw_json: []const u8) !NodeRecord {
    const owned = try allocator.dupe(u8, raw_json);
    errdefer allocator.free(owned);
    return try parseNodeRecordFromDecodedOwnedJson(allocator, owned, "");
}

fn xrayFieldText(value: ?std.json.Value) []const u8 {
    const v = value orelse return "";
    return if (v == .string) v.string else "";
}

fn retiredFormTransport(node: NodeJson) bool {
    const typ = node.type orelse return false;
    const x = std.mem.eql(u8, typ, "4");
    if (!x and !std.mem.eql(u8, typ, "3")) return false;
    const custom = (if (x) node.xray_use_json else node.v2ray_use_json) orelse std.json.Value.null;
    if ((custom == .bool and custom.bool) or (custom == .integer and custom.integer == 1) or std.mem.eql(u8, xrayFieldText(custom), "1")) return false;
    const net = xrayFieldText(if (x) node.xray_network else node.v2ray_network);
    if (stringIn(net, &.{ "h2", "h3", "http", "quic" })) return true;
    if (std.mem.eql(u8, net, "kcp")) {
        const header = xrayFieldText(if (x) node.xray_headtype_kcp else node.v2ray_headtype_kcp);
        if (!stringIn(header, &.{ "", "none" }) or xrayFieldText(if (x) node.xray_kcp_seed else node.v2ray_kcp_seed).len != 0) return true;
    }
    return x and (std.mem.eql(u8, xrayFieldText(node.xray_network_security), "xtls") or !stringIn(xrayFieldText(node.xray_flow), &.{ "", "xtls-rprx-vision", "xtls-rprx-vision-udp443" }));
}

fn parseNodeRecordFromDecodedOwnedJson(allocator: std.mem.Allocator, owned_json: []u8, fallback_id: []const u8) !NodeRecord {
    var parsed = try std.json.parseFromSlice(NodeJson, allocator, owned_json, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const value = parsed.value;

    const node_id = value._id orelse fallback_id;
    const protocol_info = protocolInfo(value.type orelse "", value.xray_prot orelse "");
    const endpoint = effectiveEndpoint(parsed.arena.allocator(), value);
    const source = value._source orelse "";
    const group = value.group orelse "";
    const source_tag = deriveSourceTag(group, source);

    return .{
        .id = try allocator.dupe(u8, node_id),
        .retired_transport = retiredFormTransport(value),
        .type_id = try allocator.dupe(u8, value.type orelse ""),
        .protocol = try allocator.dupe(u8, protocol_info.short),
        .protocol_label = try allocator.dupe(u8, protocol_info.label),
        .name = try allocator.dupe(u8, value.name orelse ""),
        .group = try allocator.dupe(u8, group),
        .source = try allocator.dupe(u8, source),
        .source_tag = try allocator.dupe(u8, source_tag),
        .profile_id = try allocator.dupe(u8, value._profile_id orelse ""),
        .airport_identity = try allocator.dupe(u8, value._airport_identity orelse ""),
        .source_scope = try allocator.dupe(u8, value._source_scope orelse ""),
        .source_url_hash = try allocator.dupe(u8, value._source_url_hash orelse ""),
        .identity = try allocator.dupe(u8, value._identity orelse ""),
        .identity_primary = try allocator.dupe(u8, value._identity_primary orelse ""),
        .identity_secondary = try allocator.dupe(u8, value._identity_secondary orelse ""),
        .server = try allocator.dupe(u8, endpoint.server),
        .port = try allocator.dupe(u8, endpoint.port),
        .server_ip = try allocator.dupe(u8, value.server_ip orelse ""),
        .latency = try allocator.dupe(u8, value.latency orelse ""),
        .ping = try allocator.dupe(u8, value.ping orelse ""),
        .schema = value._schema orelse 0,
        .rev = value._rev orelse 0,
        .created_at = value._created_at orelse 0,
        .updated_at = value._updated_at orelse 0,
        .raw_json = owned_json,
    };
}

// Compare all business and ownership fields, including fields unknown to this version.
// An identity hash alone excludes name/group/mode and cannot establish equality.
fn nodeConfigBytes(arena: std.mem.Allocator, root: std.json.Value) ![]u8 {
    var fields = try root.object.clone();
    for ([_][]const u8{
        "_rev",              "_updated_at",         "_created_at", "_migrated_from", "_identity", "_identity_ver",
        "_identity_primary", "_identity_secondary", "server_ip",   "latency",        "ping",
    }) |key| _ = fields.swapRemove(key);
    var out = std.ArrayList(u8){};
    try writeCanonicalValue(arena, out.writer(arena), .{ .object = fields }, false, 0);
    return try out.toOwnedSlice(arena);
}

fn sameStoredNodeConfig(arena: std.mem.Allocator, node: *const NodeRecord, candidate: std.json.Value) !bool {
    var old = try std.json.parseFromSlice(std.json.Value, arena, node.raw_json, .{});
    try normalizeNodeDefaultFields(arena, &old.value.object);
    return std.mem.eql(u8, try nodeConfigBytes(arena, old.value), try nodeConfigBytes(arena, candidate));
}

fn normalizeNodeJsonForWriteAlloc(allocator: std.mem.Allocator, raw_json: []const u8, assigned_id: []const u8, source_override: ?[]const u8, existing_node: ?*const NodeRecord) ![]u8 {
    if (existing_node) |node| {
        if (std.mem.eql(u8, node.id, assigned_id) and source_override == null and std.mem.eql(u8, raw_json, node.raw_json)) {
            return try allocator.dupe(u8, node.raw_json);
        }
    }

    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var parsed = try std.json.parseFromSlice(std.json.Value, arena, raw_json, .{});
    const root = &parsed.value;
    if (root.* != .object) return error.InvalidArguments;
    const obj = &root.object;

    const ts = nowMs();
    const name = try jsonGetStringAlloc(arena, obj, "name");
    const group = try jsonGetStringAlloc(arena, obj, "group");
    const original_source = try jsonGetStringAlloc(arena, obj, "_source");
    var source = original_source;
    if (source_override) |override| source = override;
    if (source.len == 0) source = "user";
    try normalizeLegacyB64Fields(arena, obj, if (source_override) |override| override else original_source);
    try normalizeNodeDefaultFields(arena, obj);

    var airport_identity = try jsonGetStringAlloc(arena, obj, "_airport_identity");
    var source_scope = try jsonGetStringAlloc(arena, obj, "_source_scope");
    var source_url_hash = try jsonGetStringAlloc(arena, obj, "_source_url_hash");
    const profile_id = try jsonGetStringAlloc(arena, obj, "_profile_id");

    if (std.mem.eql(u8, source, "subscribe")) {
        if ((airport_identity.len == 0 or source_scope.len == 0) and group.len > 0) {
            if (splitGroupSuffix(group)) |parts| {
                if (airport_identity.len == 0) airport_identity = try slugifyAlloc(arena, parts.base, "sub");
                if (source_scope.len == 0) source_scope = try std.fmt.allocPrint(arena, "{s}_{s}", .{ airport_identity, parts.suffix });
                if (source_url_hash.len == 0) source_url_hash = parts.suffix;
            }
        }
        if (airport_identity.len == 0) airport_identity = try slugifyAlloc(arena, if (group.len > 0) group else "sub", "sub");
        if (profile_id.len > 0) {
            source_scope = try std.fmt.allocPrint(arena, "profile_{s}", .{profile_id});
        } else if (source_scope.len == 0) {
            source_scope = if (source_url_hash.len > 0)
                try std.fmt.allocPrint(arena, "{s}_{s}", .{ airport_identity, source_url_hash })
            else
                airport_identity;
        }
    } else {
        if (airport_identity.len == 0) airport_identity = "local";
        if (source_scope.len == 0) source_scope = "local";
        if (std.mem.eql(u8, source_scope, "local")) source_url_hash = "";
    }

    try jsonPutString(arena, obj, "_id", assigned_id);
    try jsonPutInteger(obj, "_schema", 2);
    try jsonPutString(arena, obj, "_b64_mode", "raw");
    try jsonPutString(arena, obj, "_source", source);
    try jsonPutString(arena, obj, "_profile_id", profile_id);
    try jsonPutString(arena, obj, "_airport_identity", airport_identity);
    try jsonPutString(arena, obj, "_source_scope", source_scope);
    try jsonPutString(arena, obj, "_source_url_hash", source_url_hash);

    if (existing_node) |node| {
        if (node.identity.len != 0 and try sameStoredNodeConfig(arena, node, root.*)) {
            return try allocator.dupe(u8, node.raw_json);
        }
    }

    const primary_input = try std.fmt.allocPrint(arena, "{s}\x1f{s}", .{ source_scope, name });
    const identity_primary = try hashShellStyleHex8Alloc(allocator, primary_input);
    defer allocator.free(identity_primary);

    const secondary_payload = try renderSecondaryPayloadCanonicalAlloc(arena, root.*);
    const identity_secondary = try hashShellStyleHex8Alloc(allocator, secondary_payload);
    defer allocator.free(identity_secondary);

    try jsonPutInteger(obj, "_rev", if (existing_node) |node| @as(i64, @intCast(node.rev + 1)) else @as(i64, 1));
    try jsonPutString(arena, obj, "_identity_primary", identity_primary);
    try jsonPutString(arena, obj, "_identity_secondary", identity_secondary);
    const identity = try std.fmt.allocPrint(arena, "{s}_{s}", .{ identity_primary, identity_secondary });
    try jsonPutString(arena, obj, "_identity", identity);
    try jsonPutString(arena, obj, "_identity_ver", "1");
    try jsonPutInteger(obj, "_updated_at", @as(i64, @intCast(ts)));
    try jsonPutInteger(obj, "_created_at", if (existing_node) |node| @as(i64, @intCast(node.created_at)) else @as(i64, @intCast(ts)));
    _ = obj.orderedRemove("server_ip");
    _ = obj.orderedRemove("latency");
    _ = obj.orderedRemove("ping");

    return try renderCompactJsonAlloc(allocator, root.*);
}

fn normalizeLegacyB64Fields(arena: std.mem.Allocator, obj: *std.json.ObjectMap, source_hint: []const u8) !void {
    const b64_mode = try jsonGetStringAlloc(arena, obj, "_b64_mode");
    const source = source_hint;
    const should_decode = !std.mem.eql(u8, b64_mode, "raw") and (source.len == 0 or std.mem.eql(u8, source, "subscribe"));
    if (should_decode) {
        try maybeDecodeLegacyB64Field(arena, obj, "password", false);
        try maybeDecodeLegacyB64Field(arena, obj, "naive_pass", false);
        try maybeDecodeLegacyB64Field(arena, obj, "v2ray_json", true);
        try maybeDecodeLegacyB64Field(arena, obj, "xray_json", true);
        try maybeDecodeLegacyB64Field(arena, obj, "tuic_json", true);
        return;
    }
    try maybeDecodeJsonConfigB64Field(arena, obj, "v2ray_json");
    try maybeDecodeJsonConfigB64Field(arena, obj, "xray_json");
    try maybeDecodeJsonConfigB64Field(arena, obj, "tuic_json");
}

fn maybeDecodeJsonConfigB64Field(arena: std.mem.Allocator, obj: *std.json.ObjectMap, key: []const u8) !void {
    const value = obj.get(key) orelse return;
    if (value != .string) return;
    const trimmed = std.mem.trim(u8, value.string, " \t\r\n");
    if (trimmed.len == 0 or trimmed[0] == '{' or trimmed[0] == '[') return;
    const decoded = decodeBase64SmartAlloc(arena, trimmed) catch return;
    const parsed = std.json.parseFromSlice(std.json.Value, arena, decoded, .{}) catch return;
    if (parsed.value != .object) return;
    const final_value = try renderCompactJsonAlloc(arena, parsed.value);
    try obj.put(key, .{ .string = final_value });
}

fn maybeDecodeLegacyB64Field(arena: std.mem.Allocator, obj: *std.json.ObjectMap, key: []const u8, compact_json: bool) !void {
    const value = obj.get(key) orelse return;
    if (value != .string) return;
    if (value.string.len == 0) return;

    const decoded = decodeBase64SmartAlloc(arena, value.string) catch return;
    var final_value = decoded;
    if (compact_json) {
        const parsed = std.json.parseFromSlice(std.json.Value, arena, decoded, .{}) catch {
            try obj.put(key, .{ .string = decoded });
            return;
        };
        final_value = try std.json.Stringify.valueAlloc(arena, parsed.value, .{});
    }
    try obj.put(key, .{ .string = final_value });
}

fn splitGroupSuffix(group: []const u8) ?struct { base: []const u8, suffix: []const u8 } {
    const pos = std.mem.lastIndexOfScalar(u8, group, '_') orelse return null;
    if (pos == 0 or pos + 5 != group.len) return null;
    const suffix = group[pos + 1 ..];
    for (suffix) |ch| {
        if (!std.ascii.isHex(ch)) return null;
    }
    return .{ .base = group[0..pos], .suffix = suffix };
}

fn slugifyAlloc(allocator: std.mem.Allocator, raw: []const u8, fallback: []const u8) ![]const u8 {
    var out = std.ArrayList(u8){};
    errdefer out.deinit(allocator);
    var prev_sep = false;
    for (raw) |ch| {
        const lower = std.ascii.toLower(ch);
        if (std.ascii.isAlphanumeric(lower)) {
            try out.append(allocator, lower);
            prev_sep = false;
        } else if (!prev_sep and out.items.len > 0) {
            try out.append(allocator, '_');
            prev_sep = true;
        }
    }
    while (out.items.len > 0 and out.items[out.items.len - 1] == '_') _ = out.pop();
    if (out.items.len == 0) {
        return try allocator.dupe(u8, fallback);
    }
    return try out.toOwnedSlice(allocator);
}

fn jsonGetStringAlloc(allocator: std.mem.Allocator, obj: *const std.json.ObjectMap, key: []const u8) ![]const u8 {
    const value = obj.get(key) orelse return "";
    return switch (value) {
        .string => try allocator.dupe(u8, value.string),
        .integer => try std.fmt.allocPrint(allocator, "{d}", .{value.integer}),
        .bool => try allocator.dupe(u8, if (value.bool) "1" else "0"),
        else => "",
    };
}

fn jsonPutString(allocator: std.mem.Allocator, obj: *std.json.ObjectMap, key: []const u8, value: []const u8) !void {
    try obj.put(key, .{ .string = try allocator.dupe(u8, value) });
}

fn jsonPutInteger(obj: *std.json.ObjectMap, key: []const u8, value: i64) !void {
    try obj.put(key, .{ .integer = value });
}

fn renderSecondaryPayloadCanonicalAlloc(allocator: std.mem.Allocator, root: std.json.Value) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    try writeCanonicalValue(allocator, out.writer(allocator), root, true, 0);
    return try out.toOwnedSlice(allocator);
}

fn writeCanonicalValue(allocator: std.mem.Allocator, writer: anytype, value: std.json.Value, root_mode: bool, depth: usize) !void {
    switch (value) {
        .null => try writer.writeAll("null"),
        .bool => |b| try writer.writeAll(if (b) "true" else "false"),
        .integer => |v| try writer.print("{}", .{v}),
        .float => |v| try writer.print("{d}", .{v}),
        .number_string => |v| try writer.writeAll(v),
        .string => |v| try writeJsonString(writer, v),
        .array => |arr| {
            try writer.writeByte('[');
            for (arr.items, 0..) |item, idx| {
                if (idx > 0) try writer.writeByte(',');
                try writeCanonicalValue(allocator, writer, item, false, depth + 1);
            }
            try writer.writeByte(']');
        },
        .object => |obj| {
            var keys = std.ArrayList([]const u8){};
            defer keys.deinit(allocator);
            var it = obj.iterator();
            while (it.next()) |entry| {
                if (root_mode and depth == 0 and shouldSkipSecondaryKey(entry.key_ptr.*)) continue;
                try keys.append(allocator, entry.key_ptr.*);
            }
            std.mem.sort([]const u8, keys.items, {}, lessThanString);
            try writer.writeByte('{');
            for (keys.items, 0..) |key, idx| {
                if (idx > 0) try writer.writeByte(',');
                try writeJsonString(writer, key);
                try writer.writeByte(':');
                try writeCanonicalValue(allocator, writer, obj.get(key).?, false, depth + 1);
            }
            try writer.writeByte('}');
        },
    }
}

fn lessThanString(_: void, lhs: []const u8, rhs: []const u8) bool {
    return std.mem.order(u8, lhs, rhs) == .lt;
}

fn shouldSkipSecondaryKey(key: []const u8) bool {
    return std.mem.eql(u8, key, "name") or
        std.mem.eql(u8, key, "group") or
        std.mem.eql(u8, key, "mode") or
        std.mem.eql(u8, key, "_id") or
        std.mem.eql(u8, key, "_schema") or
        std.mem.eql(u8, key, "_rev") or
        std.mem.eql(u8, key, "_source") or
        std.mem.eql(u8, key, "_updated_at") or
        std.mem.eql(u8, key, "_created_at") or
        std.mem.eql(u8, key, "_migrated_from") or
        std.mem.eql(u8, key, "_b64_mode") or
        std.mem.eql(u8, key, "_profile_id") or
        std.mem.eql(u8, key, "_airport_identity") or
        std.mem.eql(u8, key, "_source_scope") or
        std.mem.eql(u8, key, "_source_url_hash") or
        std.mem.eql(u8, key, "_identity_primary") or
        std.mem.eql(u8, key, "_identity_secondary") or
        std.mem.eql(u8, key, "_identity") or
        std.mem.eql(u8, key, "_identity_ver") or
        std.mem.eql(u8, key, "_identity_slot") or
        std.mem.eql(u8, key, "server_ip") or
        std.mem.eql(u8, key, "latency") or
        std.mem.eql(u8, key, "ping");
}

fn hashShellStyleHex8Alloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    return try std.fmt.allocPrint(allocator, "{x:0>8}", .{posixCksum(input)});
}

fn makePosixCksumTable() [256]u32 {
    const poly: u32 = 0x04C11DB7;
    var table: [256]u32 = undefined;
    for (&table, 0..) |*item, idx| {
        var crc: u32 = @as(u32, @intCast(idx)) << 24;
        var bit: usize = 0;
        while (bit < 8) : (bit += 1) {
            crc = if ((crc & 0x80000000) != 0) (crc << 1) ^ poly else crc << 1;
        }
        item.* = crc;
    }
    return table;
}

fn posixCksum(input: []const u8) u32 {
    if (posix_cksum_table == null) {
        posix_cksum_table = makePosixCksumTable();
    }
    const table = posix_cksum_table.?;
    var crc: u32 = 0;
    for (input) |byte| {
        crc = (crc << 8) ^ table[((crc >> 24) ^ @as(u32, byte)) & 0xff];
    }
    var len = input.len;
    while (len != 0) {
        const byte = len & 0xff;
        len >>= 8;
        crc = (crc << 8) ^ table[((crc >> 24) ^ @as(u32, @intCast(byte))) & 0xff];
    }
    return ~crc;
}

fn md5Hex8Alloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    var digest: [16]u8 = undefined;
    std.crypto.hash.Md5.hash(input, &digest, .{});
    return try std.fmt.allocPrint(allocator, "{x:0>2}{x:0>2}{x:0>2}{x:0>2}", .{ digest[0], digest[1], digest[2], digest[3] });
}

fn extractStringFieldAlloc(allocator: std.mem.Allocator, raw_json: []const u8, key: []const u8) !?[]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, raw_json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return null;
    const value = parsed.value.object.get(key) orelse return null;
    return switch (value) {
        .string => try allocator.dupe(u8, value.string),
        .integer => try std.fmt.allocPrint(allocator, "{d}", .{value.integer}),
        else => null,
    };
}

fn extractImportHints(allocator: std.mem.Allocator, raw_json: []const u8) !ImportHints {
    return .{
        .preferred_id = try extractStringFieldAlloc(allocator, raw_json, "_id"),
        .identity = try extractStringFieldAlloc(allocator, raw_json, "_identity"),
        .identity_primary = try extractStringFieldAlloc(allocator, raw_json, "_identity_primary"),
        .identity_secondary = try extractStringFieldAlloc(allocator, raw_json, "_identity_secondary"),
        .profile_id = (try extractStringFieldAlloc(allocator, raw_json, "_profile_id")) orelse "",
        .name = (try extractStringFieldAlloc(allocator, raw_json, "name")) orelse "",
        .source_scope = try extractStringFieldAlloc(allocator, raw_json, "_source_scope"),
    };
}

fn encodeBase64StandardAlloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    const size = std.base64.standard.Encoder.calcSize(input.len);
    const out = try allocator.alloc(u8, size);
    _ = std.base64.standard.Encoder.encode(out, input);
    return out;
}

fn freeNodeSlice(allocator: std.mem.Allocator, nodes: []NodeRecord) void {
    for (nodes) |*node| node.deinit(allocator);
    allocator.free(nodes);
}

fn freeStatItems(allocator: std.mem.Allocator, items: *std.ArrayList(StatItem)) void {
    for (items.items) |*item| item.deinit(allocator);
    items.deinit(allocator);
}

fn bumpStatItem(allocator: std.mem.Allocator, items: *std.ArrayList(StatItem), key: []const u8) !void {
    for (items.items) |*item| {
        if (std.mem.eql(u8, item.key, key)) {
            item.count += 1;
            return;
        }
    }
    try items.append(allocator, .{
        .key = try allocator.dupe(u8, key),
        .count = 1,
    });
}

fn slugifySubscriptionProfileIdentityAlloc(allocator: std.mem.Allocator, raw: []const u8, fallback: []const u8) ![]u8 {
    var buf = std.ArrayList(u8){};
    defer buf.deinit(allocator);
    var prev_underscore = false;
    for (raw) |ch| {
        const lower = std.ascii.toLower(ch);
        if ((lower >= 'a' and lower <= 'z') or (lower >= '0' and lower <= '9')) {
            try buf.append(allocator, lower);
            prev_underscore = false;
        } else if (buf.items.len > 0 and !prev_underscore) {
            try buf.append(allocator, '_');
            prev_underscore = true;
        }
    }
    while (buf.items.len > 0 and buf.items[buf.items.len - 1] == '_') {
        _ = buf.pop();
    }
    if (buf.items.len == 0) {
        return try allocator.dupe(u8, fallback);
    }
    return try buf.toOwnedSlice(allocator);
}

fn buildSubscriptionProfileScopeAlloc(allocator: std.mem.Allocator, last_group: []const u8, last_url_hash: []const u8) ![]u8 {
    const trimmed_group = std.mem.trim(u8, last_group, " \t\r\n");
    const trimmed_hash = std.mem.trim(u8, last_url_hash, " \t\r\n");
    if (trimmed_group.len == 0) return try allocator.dupe(u8, "");
    const slug = try slugifySubscriptionProfileIdentityAlloc(allocator, trimmed_group, "sub");
    defer allocator.free(slug);
    if (trimmed_hash.len > 0) {
        return try std.fmt.allocPrint(allocator, "{s}_{s}", .{ slug, trimmed_hash });
    }
    return try allocator.dupe(u8, slug);
}

fn jsonObjectStringField(obj: std.json.ObjectMap, key: []const u8) []const u8 {
    const val = obj.get(key) orelse return "";
    return switch (val) {
        .string => |s| s,
        else => "",
    };
}

fn loadProfileStatesFromSkipdAlloc(allocator: std.mem.Allocator, socket_path: []const u8) ![]ProfileState {
    var client = SkipdClient.connect(socket_path) catch return try allocator.alloc(ProfileState, 0);
    defer client.deinit();

    const ids_csv = (client.getAlloc(allocator, "ss_subprof_ids") catch return try allocator.alloc(ProfileState, 0)) orelse
        return try allocator.alloc(ProfileState, 0);
    defer allocator.free(ids_csv);

    var out = std.ArrayList(ProfileState){};
    errdefer {
        for (out.items) |*item| item.deinit(allocator);
        out.deinit(allocator);
    }

    var it = std.mem.splitScalar(u8, ids_csv, ',');
    while (it.next()) |raw_id| {
        const pid = std.mem.trim(u8, raw_id, " \t\r\n");
        if (pid.len == 0) continue;

        const key = try std.fmt.allocPrint(allocator, "ss_subprof_{s}", .{pid});
        defer allocator.free(key);
        const raw_b64 = (client.getAlloc(allocator, key) catch null) orelse continue;
        defer allocator.free(raw_b64);
        const trimmed_b64 = std.mem.trim(u8, raw_b64, " \t\r\n");
        if (trimmed_b64.len == 0) continue;
        const decoded = try base64DecodeOrDupAlloc(allocator, trimmed_b64);
        defer allocator.free(decoded);

        var parsed = std.json.parseFromSlice(std.json.Value, allocator, decoded, .{}) catch continue;
        defer parsed.deinit();
        if (parsed.value != .object) continue;
        const obj = parsed.value.object;
        const id_str = jsonObjectStringField(obj, "id");
        const final_id = if (id_str.len > 0) id_str else pid;
        const name_str = jsonObjectStringField(obj, "name");
        const enabled = if (obj.get("enabled")) |ev| switch (ev) {
            .bool => |b| b,
            else => true,
        } else true;

        var last_group_buf: []u8 = try allocator.dupe(u8, jsonObjectStringField(obj, "last_group"));
        defer allocator.free(last_group_buf);
        var last_hash_buf: []u8 = try allocator.dupe(u8, jsonObjectStringField(obj, "last_url_hash"));
        defer allocator.free(last_hash_buf);

        const state_key = try std.fmt.allocPrint(allocator, "ss_subprof_{s}_state", .{pid});
        defer allocator.free(state_key);
        if (client.getAlloc(allocator, state_key) catch null) |state_b64| {
            defer allocator.free(state_b64);
            const trimmed_state = std.mem.trim(u8, state_b64, " \t\r\n");
            if (trimmed_state.len > 0) {
                const state_decoded = try base64DecodeOrDupAlloc(allocator, trimmed_state);
                defer allocator.free(state_decoded);
                if (std.json.parseFromSlice(std.json.Value, allocator, state_decoded, .{})) |state_parsed| {
                    var sp = state_parsed;
                    defer sp.deinit();
                    if (sp.value == .object) {
                        const lg = jsonObjectStringField(sp.value.object, "last_group");
                        if (lg.len > 0) {
                            allocator.free(last_group_buf);
                            last_group_buf = try allocator.dupe(u8, lg);
                        }
                        const lh = jsonObjectStringField(sp.value.object, "last_url_hash");
                        if (lh.len > 0) {
                            allocator.free(last_hash_buf);
                            last_hash_buf = try allocator.dupe(u8, lh);
                        }
                    }
                } else |_| {}
            }
        }

        const scope = try buildSubscriptionProfileScopeAlloc(allocator, last_group_buf, last_hash_buf);
        errdefer allocator.free(scope);
        const dup_id = try allocator.dupe(u8, final_id);
        errdefer allocator.free(dup_id);
        const dup_name = try allocator.dupe(u8, name_str);
        errdefer allocator.free(dup_name);

        try out.append(allocator, .{
            .id = dup_id,
            .name = dup_name,
            .scope = scope,
            .enabled = enabled,
        });
    }
    return try out.toOwnedSlice(allocator);
}

fn loadProfileStatesAlloc(allocator: std.mem.Allocator, socket_path: []const u8) ![]ProfileState {
    const from_skipd = try loadProfileStatesFromSkipdAlloc(allocator, socket_path);
    if (from_skipd.len > 0) return from_skipd;
    allocator.free(from_skipd);

    const runtime_path = "/tmp/upload/ss_subscribe_profiles.json";
    const contents = readFileAllocCompat(allocator, runtime_path, max_skipd_frame) catch return try allocator.alloc(ProfileState, 0);
    defer allocator.free(contents);
    if (contents.len == 0) return try allocator.alloc(ProfileState, 0);

    var parsed = std.json.parseFromSlice(std.json.Value, allocator, contents, .{}) catch return try allocator.alloc(ProfileState, 0);
    defer parsed.deinit();
    if (parsed.value != .object) return try allocator.alloc(ProfileState, 0);
    const items = parsed.value.object.get("items") orelse return try allocator.alloc(ProfileState, 0);
    if (items != .array) return try allocator.alloc(ProfileState, 0);

    var out = std.ArrayList(ProfileState){};
    errdefer {
        for (out.items) |*item| item.deinit(allocator);
        out.deinit(allocator);
    }
    for (items.array.items) |item| {
        if (item != .object) continue;
        const obj = item.object;
        const id_value = obj.get("id") orelse continue;
        if (id_value != .string or id_value.string.len == 0) continue;
        const enabled = if (obj.get("enabled")) |ev| switch (ev) {
            .bool => |b| b,
            else => true,
        } else true;
        const name_str = jsonObjectStringField(obj, "name");
        const scope = try buildSubscriptionProfileScopeAlloc(
            allocator,
            jsonObjectStringField(obj, "last_group"),
            jsonObjectStringField(obj, "last_url_hash"),
        );
        errdefer allocator.free(scope);
        const dup_id = try allocator.dupe(u8, id_value.string);
        errdefer allocator.free(dup_id);
        const dup_name = try allocator.dupe(u8, name_str);
        errdefer allocator.free(dup_name);

        try out.append(allocator, .{
            .id = dup_id,
            .name = dup_name,
            .scope = scope,
            .enabled = enabled,
        });
    }
    return try out.toOwnedSlice(allocator);
}

fn loadCardOrderCsvAlloc(allocator: std.mem.Allocator, socket_path: []const u8) ![]u8 {
    var client = SkipdClient.connect(socket_path) catch return try allocator.dupe(u8, "");
    defer client.deinit();
    return (client.getAlloc(allocator, "ss_basic_node_card_order") catch null) orelse try allocator.dupe(u8, "");
}

fn findProfileForNode(profiles: []const ProfileState, node: NodeRecord) ?*const ProfileState {
    if (!std.mem.eql(u8, node.source, "subscribe")) return null;
    if (node.profile_id.len > 0) {
        for (profiles) |*p| {
            if (std.mem.eql(u8, p.id, node.profile_id)) return p;
        }
    }
    if (node.source_scope.len > 0) {
        for (profiles) |*p| {
            if (p.scope.len > 0 and std.mem.eql(u8, p.scope, node.source_scope)) return p;
        }
        if (std.mem.startsWith(u8, node.source_scope, "profile_")) {
            const suffix = node.source_scope["profile_".len..];
            for (profiles) |*p| {
                if (std.mem.eql(u8, p.id, suffix)) return p;
            }
        }
    }
    return null;
}

const DisplaySectionItem = struct {
    node_index: usize,
    card_rank: ?usize,
};

const DisplaySection = struct {
    identity: []u8,
    priority: u8,
    first_order: usize,
    items: std.ArrayList(DisplaySectionItem) = .{},

    fn deinit(self: *DisplaySection, allocator: std.mem.Allocator) void {
        allocator.free(self.identity);
        self.items.deinit(allocator);
    }
};

fn compareDisplaySectionItem(_: void, a: DisplaySectionItem, b: DisplaySectionItem) bool {
    if (a.card_rank != null and b.card_rank != null) {
        return a.card_rank.? < b.card_rank.?;
    }
    if (a.card_rank != null) return true;
    if (b.card_rank != null) return false;
    return a.node_index < b.node_index;
}

fn compareDisplaySection(_: void, a: DisplaySection, b: DisplaySection) bool {
    if (a.priority != b.priority) {
        return a.priority < b.priority;
    }
    return a.first_order < b.first_order;
}

fn computeFrontendDisplayOrderIndicesAlloc(
    allocator: std.mem.Allocator,
    nodes: []const NodeRecord,
    profiles: []const ProfileState,
    card_order_csv: []const u8,
) ![]usize {
    var card_rank = std.StringHashMap(usize).init(allocator);
    defer card_rank.deinit();

    var rank_idx: usize = 0;
    var order_it = std.mem.splitScalar(u8, card_order_csv, ',');
    while (order_it.next()) |raw_item| {
        const trimmed = std.mem.trim(u8, raw_item, " \t\r\n");
        if (trimmed.len == 0) continue;
        if (!card_rank.contains(trimmed)) {
            try card_rank.put(trimmed, rank_idx);
            rank_idx += 1;
        }
    }

    var sections = std.ArrayList(DisplaySection){};
    defer {
        for (sections.items) |*sec| sec.deinit(allocator);
        sections.deinit(allocator);
    }

    for (nodes, 0..) |node, idx| {
        const is_subscribe = std.mem.eql(u8, node.source, "subscribe");
        const priority: u8 = if (is_subscribe) 1 else 0;
        const label: []const u8 = if (is_subscribe) blk: {
            if (findProfileForNode(profiles, node)) |profile| {
                if (profile.name.len > 0) break :blk profile.name;
            }
            if (node.group.len > 0) break :blk node.group;
            break :blk "订阅节点";
        } else "本地节点";

        const identity = try std.fmt.allocPrint(allocator, "{s}{s}", .{
            if (is_subscribe) "subscribe:" else "local:",
            label,
        });
        errdefer allocator.free(identity);

        var sec_idx: ?usize = null;
        for (sections.items, 0..) |sec, s_i| {
            if (std.mem.eql(u8, sec.identity, identity)) {
                sec_idx = s_i;
                break;
            }
        }
        if (sec_idx) |found_idx| {
            allocator.free(identity);
            try sections.items[found_idx].items.append(allocator, .{
                .node_index = idx,
                .card_rank = card_rank.get(node.id),
            });
        } else {
            var new_sec = DisplaySection{
                .identity = identity,
                .priority = priority,
                .first_order = idx,
            };
            errdefer new_sec.deinit(allocator);
            try new_sec.items.append(allocator, .{
                .node_index = idx,
                .card_rank = card_rank.get(node.id),
            });
            try sections.append(allocator, new_sec);
        }
    }

    for (sections.items) |*sec| {
        std.mem.sort(DisplaySectionItem, sec.items.items, {}, compareDisplaySectionItem);
    }
    std.mem.sort(DisplaySection, sections.items, {}, compareDisplaySection);

    var ordered = try allocator.alloc(usize, nodes.len);
    var out_i: usize = 0;
    for (sections.items) |sec| {
        for (sec.items.items) |item| {
            ordered[out_i] = item.node_index;
            out_i += 1;
        }
    }
    return ordered;
}

fn freeProfileStates(allocator: std.mem.Allocator, items: []ProfileState) void {
    for (items) |*item| item.deinit(allocator);
    allocator.free(items);
}

fn profileEnabled(profile_states: []const ProfileState, profile_id: []const u8) bool {
    if (profile_id.len == 0) return true;
    for (profile_states) |item| {
        if (std.mem.eql(u8, item.id, profile_id)) return item.enabled;
    }
    return true;
}

fn filterNodeSliceInPlace(allocator: std.mem.Allocator, nodes: *[]NodeRecord, query: QueryOptions) !void {
    const source_value = query.source orelse "";
    const source_tag_value = query.source_tag orelse "";
    const profile_id_value = query.profile_id orelse "";
    const airport_value = query.airport_identity orelse "";
    const group_value = query.group orelse "";
    const protocol_value = query.protocol orelse "";
    const name_value = query.name orelse "";
    const identity_value = query.identity orelse "";
    const ids_csv_value = query.ids_csv orelse "";
    const profile_states = if (query.effective) try loadProfileStatesAlloc(allocator, query.socket_path) else try allocator.alloc(ProfileState, 0);
    defer freeProfileStates(allocator, profile_states);

    var kept = std.ArrayList(NodeRecord){};
    errdefer kept.deinit(allocator);

    for (nodes.*) |node| {
        if (!matchCsv(ids_csv_value, node.id)) continue;
        if (!matchSource(source_value, node.source)) continue;
        if (!matchOptionalExact(source_tag_value, node.source_tag)) continue;
        if (!matchOptionalExact(profile_id_value, node.profile_id)) continue;
        if (!matchOptionalExact(airport_value, node.airport_identity)) continue;
        if (!matchOptionalExact(group_value, node.group)) continue;
        if (!matchOptionalExactCaseFold(protocol_value, node.protocol)) continue;
        if (!matchOptionalExact(identity_value, node.identity)) continue;
        if (!matchOptionalSubstringCaseFold(name_value, node.name)) continue;
        if (query.effective and !profileEnabled(profile_states, node.profile_id)) continue;
        try kept.append(allocator, node);
    }

    allocator.free(nodes.*);
    nodes.* = try kept.toOwnedSlice(allocator);
}

fn matchCsv(csv: []const u8, value: []const u8) bool {
    if (csv.len == 0) return true;
    var it = std.mem.splitScalar(u8, csv, ',');
    while (it.next()) |raw| {
        const item = std.mem.trim(u8, raw, " \t\r\n");
        if (item.len == 0) continue;
        if (std.mem.eql(u8, item, value)) return true;
    }
    return false;
}

fn matchSource(filter_value: []const u8, source: []const u8) bool {
    if (filter_value.len == 0) return true;
    if (std.ascii.eqlIgnoreCase(filter_value, "subscribe")) {
        return std.mem.eql(u8, source, "subscribe");
    }
    if (std.ascii.eqlIgnoreCase(filter_value, "user")) {
        return !std.mem.eql(u8, source, "subscribe");
    }
    return std.ascii.eqlIgnoreCase(filter_value, source);
}

fn matchOptionalExact(filter_value: []const u8, value: []const u8) bool {
    if (filter_value.len == 0) return true;
    return std.mem.eql(u8, filter_value, value);
}

fn matchOptionalExactCaseFold(filter_value: []const u8, value: []const u8) bool {
    if (filter_value.len == 0) return true;
    return std.ascii.eqlIgnoreCase(filter_value, value);
}

fn matchOptionalSubstringCaseFold(filter_value: []const u8, value: []const u8) bool {
    if (filter_value.len == 0) return true;
    return containsAsciiCaseFold(value, filter_value);
}

fn containsAsciiCaseFold(haystack: []const u8, needle: []const u8) bool {
    if (needle.len == 0) return true;
    if (needle.len > haystack.len) return false;
    var idx: usize = 0;
    while (idx + needle.len <= haystack.len) : (idx += 1) {
        if (std.ascii.eqlIgnoreCase(haystack[idx .. idx + needle.len], needle)) return true;
    }
    return false;
}

fn containsSliceOwned(items: [][]u8, value: []const u8) bool {
    for (items) |item| {
        if (std.mem.eql(u8, item, value)) return true;
    }
    return false;
}

fn containsSliceConst(items: []const []const u8, value: []const u8) bool {
    for (items) |item| {
        if (std.mem.eql(u8, item, value)) return true;
    }
    return false;
}

fn isNumericNodeKey(key: []const u8) bool {
    if (!std.mem.startsWith(u8, key, "fss_node_")) return false;
    const suffix = key["fss_node_".len..];
    if (suffix.len == 0) return false;
    for (suffix) |ch| {
        if (ch < '0' or ch > '9') return false;
    }
    return true;
}

fn parseSkipdBody(body: []const u8) !SkipdBody {
    const trimmed = std.mem.trimRight(u8, body, "\r\n");
    const first_space = std.mem.indexOfScalar(u8, trimmed, ' ') orelse return error.InvalidSkipdBody;
    const second_space = std.mem.indexOfScalarPos(u8, trimmed, first_space + 1, ' ') orelse return error.InvalidSkipdBody;
    return .{
        .command = trimmed[0..first_space],
        .key = trimmed[first_space + 1 .. second_space],
        .value = trimmed[second_space + 1 ..],
    };
}

fn protocolInfo(type_id: []const u8, xray_prot: []const u8) struct { short: []const u8, label: []const u8 } {
    if (std.mem.eql(u8, type_id, "0")) return .{ .short = "ss", .label = "SS" };
    if (std.mem.eql(u8, type_id, "1")) return .{ .short = "ssr", .label = "SSR" };
    if (std.mem.eql(u8, type_id, "3")) return .{ .short = "vmess", .label = "VMess" };
    if (std.mem.eql(u8, type_id, "4")) {
        if (std.ascii.eqlIgnoreCase(xray_prot, "vmess")) return .{ .short = "vmess", .label = "VMess" };
        if (std.ascii.eqlIgnoreCase(xray_prot, "vless") or xray_prot.len == 0) return .{ .short = "vless", .label = "VLESS" };
        return .{ .short = "xray", .label = "Xray" };
    }
    if (std.mem.eql(u8, type_id, "5")) return .{ .short = "trojan", .label = "Trojan" };
    if (std.mem.eql(u8, type_id, "6")) return .{ .short = "naive", .label = "Naive" };
    if (std.mem.eql(u8, type_id, "7")) return .{ .short = "tuic", .label = "TUIC" };
    if (std.mem.eql(u8, type_id, "8")) return .{ .short = "hysteria2", .label = "Hysteria2" };
    if (std.mem.eql(u8, type_id, "9")) return .{ .short = "anytls", .label = "AnyTLS" };
    if (std.mem.eql(u8, type_id, "10")) return .{ .short = "chain", .label = "Chain" };
    return .{ .short = "unknown", .label = "Unknown" };
}

pub const NodeEndpoint = struct { server: []const u8, port: []const u8 };

// Borrow from the node parse arena until NodeRecord copies the result.
fn tuicEndpoint(arena: std.mem.Allocator, field: std.json.Value) ?NodeEndpoint {
    if (field != .string) return null;
    const text = std.mem.trim(u8, field.string, " \r\t\n");
    if (text.len == 0) return null;
    const raw = if (text[0] == '{') text else decodeBase64SmartAlloc(arena, text) catch return null;
    const Address = struct { server: ?[]const u8 = null, ip: ?[]const u8 = null };
    const Config = struct { server: ?[]const u8 = null, ip: ?[]const u8 = null, relay: Address = .{} };
    const cfg = std.json.parseFromSliceLeaky(Config, arena, raw, .{ .ignore_unknown_fields = true }) catch return null;
    const addr = cfg.server orelse cfg.relay.server orelse return null;
    const colon = std.mem.lastIndexOfScalar(u8, addr, ':') orelse return null;
    const host = std.mem.trim(u8, addr[0..colon], "[]");
    const ip = cfg.ip orelse cfg.relay.ip orelse "";
    return .{ .server = if (ip.len > 0) ip else host, .port = addr[colon + 1 ..] };
}

fn jsonFlagEnabled(value: ?std.json.Value) bool {
    const v = value orelse return false;
    return (v == .bool and v.bool) or (v == .integer and v.integer == 1) or std.mem.eql(u8, xrayFieldText(v), "1");
}

fn isLoopbackHost(host: []const u8) bool {
    return host.len == 0 or std.mem.eql(u8, host, "127.0.0.1") or std.mem.eql(u8, host, "::1") or std.ascii.eqlIgnoreCase(host, "localhost");
}

fn splitHostPortSlice(raw: []const u8) NodeEndpoint {
    const s = std.mem.trim(u8, raw, " \t\r\n");
    if (s.len == 0) return .{ .server = "", .port = "" };
    if (s[0] == '[') {
        const end_bracket = std.mem.indexOfScalar(u8, s, ']') orelse return .{ .server = "", .port = "" };
        const host = s[1..end_bracket];
        if (end_bracket + 1 < s.len and s[end_bracket + 1] == ':') {
            return .{ .server = host, .port = s[end_bracket + 2 ..] };
        }
        return .{ .server = host, .port = "" };
    }
    if (std.mem.lastIndexOfScalar(u8, s, ':')) |colon| {
        if (std.mem.indexOfScalar(u8, s, ':') == colon) {
            return .{ .server = s[0..colon], .port = s[colon + 1 ..] };
        }
        // Multiple colons without brackets => raw IPv6 literal without port.
        return .{ .server = s, .port = "" };
    }
    return .{ .server = s, .port = "" };
}

fn extractUrlHostPort(raw: []const u8) NodeEndpoint {
    const s = std.mem.trim(u8, raw, " \t\r\n");
    var rest: []const u8 = "";
    if (s.len > 8 and std.ascii.eqlIgnoreCase(s[0..8], "https://")) {
        rest = s[8..];
    } else if (s.len > 7 and std.ascii.eqlIgnoreCase(s[0..7], "http://")) {
        rest = s[7..];
    } else {
        return .{ .server = "", .port = "" };
    }
    const auth_end = std.mem.indexOfAny(u8, rest, "/?#") orelse rest.len;
    var auth = rest[0..auth_end];
    if (std.mem.lastIndexOfScalar(u8, auth, '@')) |at_pos| {
        auth = auth[at_pos + 1 ..];
    }
    return splitHostPortSlice(auth);
}

fn jsonScalarToText(arena: std.mem.Allocator, value: ?std.json.Value) []const u8 {
    const v = value orelse return "";
    return switch (v) {
        .string => |s| s,
        .integer => |i| std.fmt.allocPrint(arena, "{d}", .{i}) catch "",
        else => "",
    };
}

fn decodeEmbeddedJsonObject(arena: std.mem.Allocator, field: std.json.Value) ?std.json.ObjectMap {
    if (field == .object) return field.object;
    if (field != .string) return null;
    const text = std.mem.trim(u8, field.string, " \r\t\n");
    if (text.len == 0) return null;
    const raw = if (text[0] == '{') text else decodeBase64SmartAlloc(arena, text) catch return null;
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}) catch return null;
    if (parsed != .object) return null;
    return parsed.object;
}

fn primaryOutboundFromXrayDoc(root: std.json.ObjectMap) ?std.json.ObjectMap {
    if (root.get("outbound")) |ob| {
        if (ob == .object) return ob.object;
    }
    if (root.get("outbounds")) |obs| {
        if (obs == .array and obs.array.items.len > 0 and obs.array.items[0] == .object) {
            return obs.array.items[0].object;
        }
    }
    return null;
}

fn appendXdriveUrlEndpoints(arena: std.mem.Allocator, ob: std.json.ObjectMap, out: *std.ArrayList(NodeEndpoint)) !void {
    const stream = ob.get("streamSettings") orelse return;
    if (stream != .object) return;
    const xd_val = stream.object.get("xdriveSettings") orelse return;
    if (xd_val != .object) return;
    const xd = xd_val.object;

    if (xd.get("s3")) |s3_val| {
        if (s3_val == .object) {
            if (s3_val.object.get("endpoint")) |ep| {
                if (ep == .string) {
                    const hp = extractUrlHostPort(ep.string);
                    if (hp.server.len > 0) try out.append(arena, hp);
                }
            }
        }
    }
    if (xd.get("template")) |tmpl_val| {
        if (tmpl_val == .object) {
            for ([_][]const u8{ "put", "get", "delete", "list" }) |op_name| {
                if (tmpl_val.object.get(op_name)) |op_val| {
                    if (op_val == .object) {
                        if (op_val.object.get("url")) |url_val| {
                            if (url_val == .string) {
                                const hp = extractUrlHostPort(url_val.string);
                                if (hp.server.len > 0) try out.append(arena, hp);
                            }
                        }
                    }
                }
            }
            if (tmpl_val.object.get("auth")) |auth_val| {
                if (auth_val == .object) {
                    if (auth_val.object.get("tokenUrl")) |url_val| {
                        if (url_val == .string) {
                            const hp = extractUrlHostPort(url_val.string);
                            if (hp.server.len > 0) try out.append(arena, hp);
                        }
                    }
                }
            }
        }
    }
}

fn xrayJsonEndpoint(arena: std.mem.Allocator, field: std.json.Value) ?NodeEndpoint {
    const root = decodeEmbeddedJsonObject(arena, field) orelse return null;
    const ob = primaryOutboundFromXrayDoc(root) orelse return null;
    const protocol = xrayFieldText(ob.get("protocol"));
    const settings_val = ob.get("settings") orelse return null;
    if (settings_val != .object) return null;
    const settings = settings_val.object;

    if (std.mem.eql(u8, protocol, "vmess") or std.mem.eql(u8, protocol, "vless")) {
        var host: []const u8 = "";
        var port: []const u8 = "";
        if (settings.get("vnext")) |vnext| {
            if (vnext == .array and vnext.array.items.len > 0 and vnext.array.items[0] == .object) {
                host = jsonScalarToText(arena, vnext.array.items[0].object.get("address"));
                port = jsonScalarToText(arena, vnext.array.items[0].object.get("port"));
            }
        }
        if (isLoopbackHost(host)) {
            var xd_eps = std.ArrayList(NodeEndpoint){};
            appendXdriveUrlEndpoints(arena, ob, &xd_eps) catch {};
            for (xd_eps.items) |ep| {
                if (ep.server.len > 0 and std.mem.indexOfScalar(u8, ep.server, '{') == null) {
                    return .{
                        .server = ep.server,
                        .port = if (ep.port.len > 0) ep.port else port,
                    };
                }
            }
        }
        if (host.len > 0 or port.len > 0) return .{ .server = host, .port = port };
        return null;
    }
    if (std.mem.eql(u8, protocol, "socks") or std.mem.eql(u8, protocol, "shadowsocks") or std.mem.eql(u8, protocol, "trojan")) {
        if (settings.get("servers")) |servers| {
            if (servers == .array and servers.array.items.len > 0 and servers.array.items[0] == .object) {
                const host = jsonScalarToText(arena, servers.array.items[0].object.get("address"));
                const port = jsonScalarToText(arena, servers.array.items[0].object.get("port"));
                if (host.len > 0 or port.len > 0) return .{ .server = host, .port = port };
            }
        }
        return null;
    }
    if (std.mem.eql(u8, protocol, "hysteria")) {
        const host = jsonScalarToText(arena, settings.get("address"));
        const port = jsonScalarToText(arena, settings.get("port"));
        if (host.len > 0 or port.len > 0) return .{ .server = host, .port = port };
        return null;
    }
    if (std.mem.eql(u8, protocol, "wireguard")) {
        if (settings.get("peers")) |peers| {
            if (peers == .array and peers.array.items.len > 0 and peers.array.items[0] == .object) {
                const ep_str = jsonScalarToText(arena, peers.array.items[0].object.get("endpoint"));
                const hp = splitHostPortSlice(ep_str);
                if (hp.server.len > 0 or hp.port.len > 0) return hp;
            }
        }
        return null;
    }
    return null;
}

fn appendUniqueDomain(arena: std.mem.Allocator, out: *std.ArrayList([]const u8), host: []const u8) !void {
    if (!looksLikeDomain(host)) return;
    if (containsSlice(out.items, host)) return;
    try out.append(arena, try arena.dupe(u8, host));
}

fn collectXrayJsonDomains(arena: std.mem.Allocator, field: std.json.Value, out: *std.ArrayList([]const u8)) !void {
    const root = decodeEmbeddedJsonObject(arena, field) orelse return;
    const ob = primaryOutboundFromXrayDoc(root) orelse return;
    const protocol = xrayFieldText(ob.get("protocol"));
    if (ob.get("settings")) |settings_val| {
        if (settings_val == .object) {
            const settings = settings_val.object;
            if (std.mem.eql(u8, protocol, "vmess") or std.mem.eql(u8, protocol, "vless")) {
                if (settings.get("vnext")) |vnext| {
                    if (vnext == .array and vnext.array.items.len > 0 and vnext.array.items[0] == .object) {
                        try appendUniqueDomain(arena, out, jsonScalarToText(arena, vnext.array.items[0].object.get("address")));
                    }
                }
            } else if (std.mem.eql(u8, protocol, "socks") or std.mem.eql(u8, protocol, "shadowsocks") or std.mem.eql(u8, protocol, "trojan")) {
                if (settings.get("servers")) |servers| {
                    if (servers == .array and servers.array.items.len > 0 and servers.array.items[0] == .object) {
                        try appendUniqueDomain(arena, out, jsonScalarToText(arena, servers.array.items[0].object.get("address")));
                    }
                }
            } else if (std.mem.eql(u8, protocol, "hysteria")) {
                try appendUniqueDomain(arena, out, jsonScalarToText(arena, settings.get("address")));
            } else if (std.mem.eql(u8, protocol, "wireguard")) {
                if (settings.get("peers")) |peers| {
                    if (peers == .array) {
                        for (peers.array.items) |peer| {
                            if (peer != .object) continue;
                            const hp = splitHostPortSlice(jsonScalarToText(arena, peer.object.get("endpoint")));
                            try appendUniqueDomain(arena, out, hp.server);
                        }
                    }
                }
            }
        }
    }
    var xd_eps = std.ArrayList(NodeEndpoint){};
    try appendXdriveUrlEndpoints(arena, ob, &xd_eps);
    for (xd_eps.items) |ep| {
        try appendUniqueDomain(arena, out, ep.server);
    }
    if (ob.get("streamSettings")) |ss_val| {
        if (ss_val == .object) {
            if (ss_val.object.get("xhttpSettings")) |xh_val| {
                if (xh_val == .object) {
                    if (xh_val.object.get("extra")) |ex_val| {
                        if (ex_val == .object) {
                            try collectXhttpExtraObjectDomains(arena, ex_val.object, out);
                        }
                    }
                }
            }
        }
    }
}

fn collectXhttpExtraObjectDomains(arena: std.mem.Allocator, extra_obj: std.json.ObjectMap, out: *std.ArrayList([]const u8)) !void {
    if (extra_obj.get("downloadSettings")) |dl_val| {
        if (dl_val == .object) {
            try appendUniqueDomain(arena, out, jsonScalarToText(arena, dl_val.object.get("address")));
        }
    }
}

fn collectNodeDirectDomains(arena: std.mem.Allocator, node: NodeRecord, out: *std.ArrayList([]const u8)) !void {
    if (node.server.len > 0) {
        try appendUniqueDomain(arena, out, node.server);
    }
    const is_v2 = std.mem.eql(u8, node.type_id, "3");
    const is_xray = std.mem.eql(u8, node.type_id, "4");
    if (!is_v2 and !is_xray) return;
    if (node.raw_json.len == 0) return;

    const parsed = std.json.parseFromSliceLeaky(NodeJson, arena, node.raw_json, .{ .ignore_unknown_fields = true }) catch return;
    if (is_v2 and jsonFlagEnabled(parsed.v2ray_use_json)) {
        if (parsed.v2ray_json) |field| {
            try collectXrayJsonDomains(arena, field, out);
        }
    } else if (is_xray and jsonFlagEnabled(parsed.xray_use_json)) {
        if (parsed.xray_json) |field| {
            try collectXrayJsonDomains(arena, field, out);
        }
    } else if (is_xray) {
        if (parsed.xray_xhttp_extra) |extra_field| {
            if (decodeEmbeddedJsonObject(arena, extra_field)) |extra_obj| {
                try collectXhttpExtraObjectDomains(arena, extra_obj, out);
            }
        }
    }
}

fn effectiveEndpoint(arena: std.mem.Allocator, value: NodeJson) NodeEndpoint {
    if (value.type) |type_id| {
        if (std.mem.eql(u8, type_id, "3") and jsonFlagEnabled(value.v2ray_use_json)) {
            if (value.v2ray_json) |field| {
                if (xrayJsonEndpoint(arena, field)) |endpoint| return endpoint;
            }
        }
        if (std.mem.eql(u8, type_id, "4") and jsonFlagEnabled(value.xray_use_json)) {
            if (value.xray_json) |field| {
                if (xrayJsonEndpoint(arena, field)) |endpoint| return endpoint;
            }
        }
        if (std.mem.eql(u8, type_id, "6")) {
            return .{ .server = value.naive_server orelse "", .port = value.naive_port orelse "" };
        }
        if (std.mem.eql(u8, type_id, "7")) {
            if (value.tuic_json) |field| {
                if (tuicEndpoint(arena, field)) |endpoint| return endpoint;
            }
        }
        if (std.mem.eql(u8, type_id, "8")) {
            return .{ .server = value.hy2_server orelse "", .port = value.hy2_port orelse "" };
        }
        if (std.mem.eql(u8, type_id, "9")) {
            return .{ .server = value.anytls_server orelse "", .port = value.anytls_port orelse "" };
        }
    }
    return .{ .server = value.server orelse "", .port = value.port orelse "" };
}

pub fn effectiveEndpointValue(arena: std.mem.Allocator, row: std.json.Value) NodeEndpoint {
    if (row != .object) return .{ .server = "", .port = "" };
    const obj = row.object;
    const fallback_server = jsonScalarToText(arena, obj.get("server"));
    const fallback_port = jsonScalarToText(arena, obj.get("port"));
    const kind: ?i64 = if (obj.get("type")) |t| switch (t) {
        .integer => t.integer,
        .string => std.fmt.parseInt(i64, std.mem.trim(u8, t.string, " \t\r\n"), 10) catch null,
        else => shunt_profile.number(t),
    } else null;
    if (kind) |k| {
        if (k == 3 and jsonFlagEnabled(obj.get("v2ray_use_json"))) {
            if (obj.get("v2ray_json")) |field| {
                if (xrayJsonEndpoint(arena, field)) |ep| {
                    if (ep.server.len > 0 or ep.port.len > 0) return ep;
                }
            }
        }
        if (k == 4 and jsonFlagEnabled(obj.get("xray_use_json"))) {
            if (obj.get("xray_json")) |field| {
                if (xrayJsonEndpoint(arena, field)) |ep| {
                    if (ep.server.len > 0 or ep.port.len > 0) return ep;
                }
            }
        }
        if (k == 6) {
            const s = jsonScalarToText(arena, obj.get("naive_server"));
            const p = jsonScalarToText(arena, obj.get("naive_port"));
            return .{ .server = if (s.len > 0) s else fallback_server, .port = if (p.len > 0) p else fallback_port };
        }
        if (k == 7) {
            if (obj.get("tuic_json")) |field| {
                if (tuicEndpoint(arena, field)) |ep| {
                    if (ep.server.len > 0 or ep.port.len > 0) return ep;
                }
            }
        }
        if (k == 8) {
            const s = jsonScalarToText(arena, obj.get("hy2_server"));
            const p = jsonScalarToText(arena, obj.get("hy2_port"));
            return .{ .server = if (s.len > 0) s else fallback_server, .port = if (p.len > 0) p else fallback_port };
        }
        if (k == 9) {
            const s = jsonScalarToText(arena, obj.get("anytls_server"));
            const p = jsonScalarToText(arena, obj.get("anytls_port"));
            return .{ .server = if (s.len > 0) s else fallback_server, .port = if (p.len > 0) p else fallback_port };
        }
    }
    return .{ .server = fallback_server, .port = fallback_port };
}

fn deriveSourceTag(group: []const u8, source: []const u8) []const u8 {
    if (!std.mem.eql(u8, source, "subscribe")) return "";
    const pos = std.mem.lastIndexOfScalar(u8, group, '_') orelse return "";
    if (pos + 1 >= group.len) return "";
    return group[pos + 1 ..];
}

fn decodeBase64StandardAlloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    const Decoder = std.base64.standard.Decoder;
    const size = try Decoder.calcSizeForSlice(input);
    const out = try allocator.alloc(u8, size);
    errdefer allocator.free(out);
    try Decoder.decode(out, input);
    return out;
}

fn decodeBase64SmartAlloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    const cleaned = try stripWhitespaceAlloc(allocator, input);
    defer allocator.free(cleaned);
    if (cleaned.len == 0) return error.InvalidBase64;

    if (std.mem.indexOfAny(u8, cleaned, "-_")) |_| {
        return decodeBase64Alloc(allocator, cleaned, true);
    }
    return decodeBase64Alloc(allocator, cleaned, false);
}

fn decodeBase64Alloc(allocator: std.mem.Allocator, input: []const u8, url_safe: bool) ![]u8 {
    const padded = try padBase64Alloc(allocator, input);
    defer allocator.free(padded);

    if (url_safe) {
        const converted = try allocator.dupe(u8, padded);
        defer allocator.free(converted);
        for (converted) |*ch| {
            if (ch.* == '-') ch.* = '+';
            if (ch.* == '_') ch.* = '/';
        }
        return decodeBase64StandardAlloc(allocator, converted);
    }
    return decodeBase64StandardAlloc(allocator, padded);
}

fn padBase64Alloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    const pad_len = (4 - (input.len % 4)) % 4;
    var out = try allocator.alloc(u8, input.len + pad_len);
    @memcpy(out[0..input.len], input);
    for (out[input.len..]) |*ch| ch.* = '=';
    return out;
}

fn stripWhitespaceAlloc(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    var list = std.ArrayList(u8){};
    defer list.deinit(allocator);
    for (input) |ch| {
        if (ch == ' ' or ch == '\t' or ch == '\r' or ch == '\n') continue;
        try list.append(allocator, ch);
    }
    return try list.toOwnedSlice(allocator);
}

fn writeListTable(writer: anytype, nodes: []const NodeRecord) !void {
    try writer.writeAll("ID\tPROTO\tSOURCE\tTAG\tPROFILE\tAIRPORT\tNAME\n");
    for (nodes) |node| {
        try writer.print("{s}\t{s}\t{s}\t{s}\t{s}\t{s}\t{s}\n", .{
            node.id,
            node.protocol,
            if (node.source.len > 0) node.source else "user",
            node.source_tag,
            node.profile_id,
            if (node.airport_identity.len > 0) node.airport_identity else "local",
            node.name,
        });
    }
}

fn writeListJson(allocator: std.mem.Allocator, writer: anytype, nodes: []const NodeRecord, jsonl: bool) !void {
    if (!jsonl) try writer.writeAll("[\n");
    for (nodes, 0..) |node, idx| {
        const rendered = try renderNodeViewJsonAlloc(allocator, node);
        defer allocator.free(rendered);
        if (jsonl) {
            try writer.writeAll(rendered);
            try writer.writeAll("\n");
        } else {
            if (idx > 0) try writer.writeAll(",\n");
            try writer.writeAll(rendered);
        }
    }
    if (!jsonl) try writer.writeAll("\n]\n");
}

fn writeCanonicalJson(allocator: std.mem.Allocator, writer: anytype, nodes: []const NodeRecord, jsonl: bool) !void {
    if (!jsonl) try writer.writeAll("[\n");
    for (nodes, 0..) |node, idx| {
        const rendered = try renderCanonicalNodeJsonAlloc(allocator, node);
        defer allocator.free(rendered);
        if (jsonl) {
            try writer.writeAll(rendered);
            try writer.writeAll("\n");
        } else {
            if (idx > 0) try writer.writeAll(",\n");
            try writer.writeAll(rendered);
        }
    }
    if (!jsonl) try writer.writeAll("\n]\n");
}

fn writeStatArray(writer: anytype, items: []const StatItem) !void {
    for (items, 0..) |item, idx| {
        if (idx > 0) try writer.writeAll(",");
        try writer.writeAll("{\"key\":");
        try writeJsonString(writer, item.key);
        try writer.print(",\"count\":{d}}}", .{item.count});
    }
}

fn normalizeGroupLabelAlloc(allocator: std.mem.Allocator, raw_group: []const u8) ![]u8 {
    const trimmed = std.mem.trim(u8, raw_group, " \t\r\n");
    if (trimmed.len == 0) return try allocator.dupe(u8, "");
    if (std.mem.eql(u8, trimmed, "null") or std.mem.eql(u8, trimmed, "_")) {
        return try allocator.dupe(u8, "");
    }
    if (std.mem.lastIndexOfScalar(u8, trimmed, '_')) |pos| {
        if (pos > 0) return try allocator.dupe(u8, trimmed[0..pos]);
    }
    return try allocator.dupe(u8, trimmed);
}

fn sourceBucketKind(node: NodeRecord) []const u8 {
    return if (std.mem.eql(u8, node.source, "subscribe")) "subscribe" else "user";
}

fn sourceBucketKeyAlloc(allocator: std.mem.Allocator, node: NodeRecord) ![]u8 {
    if (!std.mem.eql(u8, node.source, "subscribe")) return try allocator.dupe(u8, "user");
    if (node.source_tag.len > 0) return try allocator.dupe(u8, node.source_tag);
    if (node.source_url_hash.len > 0) return try allocator.dupe(u8, node.source_url_hash);
    if (node.airport_identity.len > 0) return try allocator.dupe(u8, node.airport_identity);
    return try allocator.dupe(u8, "unknown");
}

fn sourceBucketLabelAlloc(allocator: std.mem.Allocator, node: NodeRecord) ![]u8 {
    if (!std.mem.eql(u8, node.source, "subscribe")) return try allocator.dupe(u8, "");
    const label = try normalizeGroupLabelAlloc(allocator, node.group);
    if (label.len > 0) return label;
    allocator.free(label);
    if (node.airport_identity.len > 0) return try allocator.dupe(u8, node.airport_identity);
    if (node.source_tag.len > 0) return try allocator.dupe(u8, node.source_tag);
    return try allocator.dupe(u8, "subscribe");
}

fn findOrCreateSourceBucket(allocator: std.mem.Allocator, buckets: *std.ArrayList(SourceExportBucket), output_dir: []const u8, node: NodeRecord, next_sub_idx: *usize) !usize {
    const source_kind = sourceBucketKind(node);
    const bucket_key = try sourceBucketKeyAlloc(allocator, node);
    defer allocator.free(bucket_key);

    for (buckets.items, 0..) |bucket, idx| {
        if (std.mem.eql(u8, bucket.source, source_kind) and std.mem.eql(u8, bucket.key, bucket_key)) {
            return idx;
        }
    }

    const label = try sourceBucketLabelAlloc(allocator, node);
    errdefer allocator.free(label);
    const key = try allocator.dupe(u8, bucket_key);
    errdefer allocator.free(key);
    const source = try allocator.dupe(u8, source_kind);
    errdefer allocator.free(source);

    const path = if (std.mem.eql(u8, source_kind, "user"))
        try std.fmt.allocPrint(allocator, "{s}/local_0_user.txt", .{output_dir})
    else blk: {
        next_sub_idx.* += 1;
        break :blk try std.fmt.allocPrint(allocator, "{s}/local_{d}_{s}.txt", .{ output_dir, next_sub_idx.*, key });
    };
    errdefer allocator.free(path);

    try buckets.append(allocator, .{
        .source = source,
        .key = key,
        .label = label,
        .path = path,
        .count = 0,
        .content = std.ArrayList(u8){},
    });
    return buckets.items.len - 1;
}

fn findOrCreateWebtestGroup(allocator: std.mem.Allocator, groups: *std.ArrayList(WebtestGroupBucket), output_dir: []const u8, tag: []const u8) !usize {
    for (groups.items, 0..) |group, idx| {
        if (std.mem.eql(u8, group.tag, tag)) return idx;
    }
    const path = try std.fmt.allocPrint(allocator, "{s}/wt_{d}_{s}.txt", .{ output_dir, groups.items.len + 1, tag });
    errdefer allocator.free(path);
    try groups.append(allocator, .{
        .tag = try allocator.dupe(u8, tag),
        .path = path,
        .content = std.ArrayList(u8){},
    });
    return groups.items.len - 1;
}

fn webtestGroupTagAlloc(allocator: std.mem.Allocator, node: NodeRecord) ![]u8 {
    if (node.retired_transport) return allocator.dupe(u8, "retired");
    if (std.mem.eql(u8, node.type_id, "0")) {
        const ss_obfs = try extractStringFieldAlloc(allocator, node.raw_json, "ss_obfs");
        defer if (ss_obfs) |value| allocator.free(value);
        const method = try extractStringFieldAlloc(allocator, node.raw_json, "method");
        defer if (method) |value| allocator.free(value);
        const obfs_enable = if (ss_obfs) |value| value.len > 0 and !std.mem.eql(u8, value, "0") else false;
        const is_2022 = if (method) |value| std.mem.indexOf(u8, value, "2022-blake") != null else false;
        if (is_2022) {
            return try allocator.dupe(u8, if (obfs_enable) "00_05" else "00_04");
        }
        return try allocator.dupe(u8, if (obfs_enable) "00_02" else "00_01");
    }
    if (node.type_id.len == 1) return try std.fmt.allocPrint(allocator, "0{s}", .{node.type_id});
    return try allocator.dupe(u8, node.type_id);
}

fn isWebtestXrayLikeTag(tag: []const u8) bool {
    return std.mem.eql(u8, tag, "00_01") or
        std.mem.eql(u8, tag, "00_02") or
        std.mem.eql(u8, tag, "00_04") or
        std.mem.eql(u8, tag, "00_05") or
        std.mem.eql(u8, tag, "03") or
        std.mem.eql(u8, tag, "04") or
        std.mem.eql(u8, tag, "05") or
        std.mem.eql(u8, tag, "08") or
        std.mem.eql(u8, tag, "10");
}

fn writeSourceBuckets(allocator: std.mem.Allocator, buckets: *std.ArrayList(SourceExportBucket)) !void {
    for (buckets.items) |bucket| {
        try writeFileAtomic(bucket.path, bucket.content.items);
    }
    _ = allocator;
}

fn writeSourceMetaFile(allocator: std.mem.Allocator, meta_path: []const u8, buckets: []const SourceExportBucket) !void {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    for (buckets) |bucket| {
        try writer.print("{s}\t{d}\t{s}\t{s}\n", .{
            bucket.path,
            bucket.count,
            bucket.key,
            bucket.label,
        });
    }
    try writeFileAtomic(meta_path, out.items);
}

fn writeSourceExportText(writer: anytype, buckets: []const SourceExportBucket, total: usize) !void {
    try writer.print("command: export-sources\n", .{});
    try writer.print("total: {d}\n", .{total});
    try writer.print("files: {d}\n", .{buckets.len});
    for (buckets) |bucket| {
        try writer.print("item: {s}\t{s}\t{d}\t{s}\t{s}\n", .{
            bucket.source,
            bucket.path,
            bucket.count,
            bucket.key,
            bucket.label,
        });
    }
}

fn writeSourceExportShell(writer: anytype, buckets: []const SourceExportBucket, total: usize) !void {
    try writer.print("summary\t{d}\t{d}\n", .{ total, buckets.len });
    for (buckets) |bucket| {
        try writer.print("item\t{s}\t{s}\t{d}\t{s}\t{s}\n", .{
            bucket.source,
            bucket.path,
            bucket.count,
            bucket.key,
            bucket.label,
        });
    }
}

fn writeSourceExportJson(allocator: std.mem.Allocator, writer: anytype, buckets: []const SourceExportBucket, total: usize) !void {
    try writer.print("{{\"command\":\"export-sources\",\"total\":{d},\"files\":[", .{total});
    for (buckets, 0..) |bucket, idx| {
        if (idx > 0) try writer.writeAll(",");
        var out = std.ArrayList(u8){};
        defer out.deinit(allocator);
        const w = out.writer(allocator);
        try w.writeAll("{\"source\":");
        try writeJsonString(w, bucket.source);
        try w.writeAll(",\"path\":");
        try writeJsonString(w, bucket.path);
        try w.print(",\"count\":{d},\"key\":", .{bucket.count});
        try writeJsonString(w, bucket.key);
        try w.writeAll(",\"label\":");
        try writeJsonString(w, bucket.label);
        try w.writeAll("}");
        try writer.writeAll(out.items);
    }
    try writer.writeAll("]}\n");
}

fn writePruneExportText(writer: anytype, kept_count: usize, removed: []const SourceExportBucket) !void {
    try writer.print("command: prune-export-sources\n", .{});
    try writer.print("kept: {d}\n", .{kept_count});
    try writer.print("removed: {d}\n", .{removed.len});
    for (removed) |item| {
        try writer.print("remove: {s}\t{s}\t{d}\t{s}\n", .{
            item.key,
            item.label,
            item.count,
            item.path,
        });
    }
}

fn writePruneExportShell(writer: anytype, kept_count: usize, removed: []const SourceExportBucket) !void {
    try writer.print("summary\t{d}\t{d}\n", .{ kept_count, removed.len });
    for (removed) |item| {
        try writer.print("remove\t{s}\t{s}\t{d}\t{s}\n", .{
            item.key,
            item.label,
            item.count,
            item.path,
        });
    }
}

fn writePruneExportJson(allocator: std.mem.Allocator, writer: anytype, kept_count: usize, removed: []const SourceExportBucket) !void {
    try writer.print("{{\"command\":\"prune-export-sources\",\"kept\":{d},\"removed\":[", .{kept_count});
    for (removed, 0..) |item, idx| {
        if (idx > 0) try writer.writeAll(",");
        var out = std.ArrayList(u8){};
        defer out.deinit(allocator);
        const w = out.writer(allocator);
        try w.writeAll("{\"key\":");
        try writeJsonString(w, item.key);
        try w.writeAll(",\"label\":");
        try writeJsonString(w, item.label);
        try w.print(",\"count\":{d},\"path\":", .{item.count});
        try writeJsonString(w, item.path);
        try w.writeAll("}");
        try writer.writeAll(out.items);
    }
    try writer.writeAll("]}\n");
}

fn renderNodeViewJsonAlloc(allocator: std.mem.Allocator, node: NodeRecord) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    try writer.writeAll("{");
    try writer.writeAll("\"id\":");
    try writeJsonString(writer, node.id);
    try writer.writeAll(",\"protocol\":");
    try writeJsonString(writer, node.protocol);
    try writer.writeAll(",\"protocol_label\":");
    try writeJsonString(writer, node.protocol_label);
    try writer.writeAll(",\"source\":");
    try writeJsonString(writer, if (node.source.len > 0) node.source else "user");
    try writer.writeAll(",\"source_tag\":");
    try writeJsonString(writer, node.source_tag);
    try writer.writeAll(",\"profile_id\":");
    try writeJsonString(writer, node.profile_id);
    try writer.writeAll(",\"airport_identity\":");
    try writeJsonString(writer, if (node.airport_identity.len > 0) node.airport_identity else "local");
    try writer.writeAll(",\"group\":");
    try writeJsonString(writer, node.group);
    try writer.writeAll(",\"name\":");
    try writeJsonString(writer, node.name);
    try writer.writeAll(",\"server\":");
    try writeJsonString(writer, node.server);
    try writer.writeAll(",\"port\":");
    try writeJsonString(writer, node.port);
    try writer.writeAll(",\"server_ip\":");
    try writeJsonString(writer, node.server_ip);
    try writer.writeAll(",\"latency\":");
    try writeJsonString(writer, node.latency);
    try writer.writeAll(",\"ping\":");
    try writeJsonString(writer, node.ping);
    try writer.writeAll(",\"identity\":");
    try writeJsonString(writer, node.identity);
    try writer.writeAll("}");
    return try out.toOwnedSlice(allocator);
}

fn renderCanonicalNodeJsonAlloc(allocator: std.mem.Allocator, node: NodeRecord) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const writer = out.writer(allocator);
    try writer.writeAll("{");
    try writer.writeAll("\"id\":");
    try writeJsonString(writer, node.id);
    try writer.writeAll(",\"protocol\":");
    try writeJsonString(writer, node.protocol);
    try writer.writeAll(",\"type\":");
    try writeJsonString(writer, node.type_id);
    try writer.writeAll(",\"name\":");
    try writeJsonString(writer, node.name);
    try writer.writeAll(",\"group\":");
    try writeJsonString(writer, node.group);
    try writer.writeAll(",\"source\":");
    try writeJsonString(writer, if (node.source.len > 0) node.source else "user");
    try writer.writeAll(",\"source_tag\":");
    try writeJsonString(writer, node.source_tag);
    try writer.writeAll(",\"profile_id\":");
    try writeJsonString(writer, node.profile_id);
    try writer.writeAll(",\"airport_identity\":");
    try writeJsonString(writer, if (node.airport_identity.len > 0) node.airport_identity else "local");
    try writer.writeAll(",\"source_scope\":");
    try writeJsonString(writer, node.source_scope);
    try writer.writeAll(",\"source_url_hash\":");
    try writeJsonString(writer, node.source_url_hash);
    try writer.writeAll(",\"identity\":");
    try writeJsonString(writer, node.identity);
    try writer.writeAll(",\"identity_primary\":");
    try writeJsonString(writer, node.identity_primary);
    try writer.writeAll(",\"identity_secondary\":");
    try writeJsonString(writer, node.identity_secondary);
    try writer.writeAll(",\"server\":");
    try writeJsonString(writer, node.server);
    try writer.writeAll(",\"port\":");
    try writeJsonString(writer, node.port);
    try writer.print(",\"schema\":{d},\"rev\":{d},\"created_at\":{d},\"updated_at\":{d}", .{
        node.schema,
        node.rev,
        node.created_at,
        node.updated_at,
    });
    try writer.writeAll("}");
    return try out.toOwnedSlice(allocator);
}

fn writeJsonString(writer: anytype, input: []const u8) !void {
    try writer.writeByte('"');
    for (input) |c| {
        switch (c) {
            '"' => try writer.writeAll("\\\""),
            '\\' => try writer.writeAll("\\\\"),
            '\n' => try writer.writeAll("\\n"),
            '\r' => try writer.writeAll("\\r"),
            '\t' => try writer.writeAll("\\t"),
            else => {
                if (c < 0x20) {
                    try writer.print("\\u{X:0>4}", .{@as(u16, c)});
                } else {
                    try writer.writeByte(c);
                }
            },
        }
    }
    try writer.writeByte('"');
}

fn printUsage(writer: anytype) !void {
    try writer.writeAll(
        "Usage:\n" ++
            "  node-tool list [options]\n" ++
            "  node-tool stat [options]\n" ++
            "  node-tool find [options]\n" ++
            "  node-tool current-env [options]\n" ++
            "  node-tool airport-domains [options]\n" ++
            "  node-tool find-duplicates [options]\n" ++
            "  node-tool export-sources [options]\n" ++
            "  node-tool prune-export-sources [options]\n" ++
            "  node-tool sync-refs [options]\n" ++
            "  node-tool dedup-offline [options]\n" ++
            "  node-tool bind-ids [options]\n" ++
            "  node-tool validate-jsonl [options]\n" ++
            "  node-tool webtest-groups [options]\n" ++
            "  node-tool node2json [options]\n" ++
            "  node-tool sync-source [options]\n" ++
            "  node-tool json2node [options]\n" ++
            "  node-tool add-node [options]\n" ++
            "  node-tool delete-node [options]\n" ++
            "  node-tool delete-nodes [options]\n" ++
            "  node-tool dedupe [options]\n" ++
            "  node-tool compact-ids [options]\n" ++
            "  node-tool warm-cache [options]\n" ++
            "  node-tool runtime-artifact [options]\n" ++
            "  node-tool build-config [options]\n" ++
            "  node-tool validate-chain [options]\n" ++
            "  node-tool reorder [options]\n" ++
            "  node-tool plan [options]\n" ++
            "  node-tool migrate-legacy [options]\n" ++
            "  node-tool normalize-secrets [options]\n" ++
            "  node-tool node-stamp [options]\n" ++
            "  node-tool airport-dns-runtime [options]\n" ++
            "  node-tool build-shunt-config [options]\n" ++
            "  node-tool shunt-profile-validate [--file path | --stdin]\n" ++
            "  node-tool shunt-profile-resolve [--file path | --stdin]\n" ++
            "  node-tool shunt-legacy-acl [--file path | --stdin]\n" ++
            "  node-tool shunt-journal --output-dir <private>/shunt-ledger --stdin\n" ++
            "  node-tool shunt-plan [--file path | --stdin]\n" ++
            "  node-tool shunt-tcp4 --output-dir /tmp/private/tcp4 [--file path | --stdin]\n" ++
            "  node-tool shunt-udp4 --output-dir /tmp/private/udp4 [--file path | --stdin]\n" ++
            "  node-tool shunt-dual --output-dir /tmp/private/dual [--file path | --stdin]\n" ++
            "  node-tool shunt-ondemand --output-dir /tmp/private/ondemand [--bin-dir dir] [--dat-dir dir] [--file path | --stdin]\n" ++
            "  node-tool shunt-bundle --output-dir /tmp/private/material [--bin-dir path] [--dat-dir path] [--file path | --stdin]\n" ++
            "  node-tool shunt-runtime --output-dir /tmp/private/runtime [--bin-dir path] [--file path | --stdin]\n" ++
            "  node-tool shunt-xray --output-dir /tmp/private/candidate [--file path | --stdin]\n" ++
            "  node-tool shunt-cold --output-dir /tmp/private/candidate [--file path | --stdin]\n" ++
            "  node-tool shunt-preview [--file path | --stdin]\n" ++
            "  node-tool shunt-confirm [--file path | --stdin]\n" ++
            "  node-tool shunt-trace [--file path | --stdin]\n" ++
            "  node-tool shunt-profile-migrate --output-dir /tmp/directory [--file path | --stdin]\n" ++
            "  node-tool version\n",
    );
}

fn printCommandUsage(command: Command, writer: anytype) !void {
    switch (command) {
        .list => try writer.writeAll("Usage: node-tool list [--ids 1,2,3] [--source user|subscribe] [--source-tag tag] [--profile-id value] [--effective] [--airport-identity value] [--protocol type] [--name keyword] [--identity value] [--format table|json|jsonl] [--socket path]\n"),
        .stat => try writer.writeAll("Usage: node-tool stat [--ids 1,2,3] [--source user|subscribe] [--source-tag tag] [--profile-id value] [--effective] [--airport-identity value] [--protocol type] [--name keyword] [--identity value] [--format text|json|summary] [--socket path]\n"),
        .find => try writer.writeAll("Usage: node-tool find [--name keyword] [--identity value] [--source-tag tag] [--profile-id value] [--airport-identity value] [--protocol type] [--format table|json|jsonl] [--socket path]\n"),
        .current_env => try writer.writeAll("Usage: node-tool current-env [--ids 23 | --identity xxx_yyy] [--fields name,type,server] [--socket path]\n"),
        .airport_domains => try writer.writeAll("Usage: node-tool airport-domains [--ids 1,2,3] [--source user|subscribe] [--source-tag tag] [--profile-id value] [--airport-identity value] [--group name] [--protocol type] [--name keyword] [--identity value] [--format text|json] [--socket path]\n"),
        .find_duplicates => try writer.writeAll("Usage: node-tool find-duplicates [--match identity|config|all] [--format text|json|shell] [--socket path]\n"),
        .export_sources => try writer.writeAll("Usage: node-tool export-sources --output-dir /tmp/fancyss_subs --meta /tmp/fancyss_subs/local_split_meta.tsv [--accounts /tmp/fancyss_subs/accounts.json] [--all-jsonl /tmp/fancyss_subs/ss_nodes_spl.txt] [--source user|subscribe] [--source-tag tag] [--profile-id value] [--airport-identity value] [--group name] [--protocol type] [--name keyword] [--identity value] [--format text|json|shell] [--socket path]\n"),
        .prune_export_sources => try writer.writeAll("Usage: node-tool prune-export-sources --meta /tmp/fancyss_subs/local_split_meta.tsv --active-source-tags /tmp/fancyss_subs/active_source_tags.txt [--format text|json|shell]\n"),
        .sync_refs => try writer.writeAll("Usage: node-tool sync-refs [--plan /tmp/plan.tsv] [--old-current-id id] [--old-current-name name] [--old-failover-id id] [--old-failover-name name] [--format shell|text] [--socket path]\n"),
        .dedup_offline => try writer.writeAll("Usage: node-tool dedup-offline --input in.jsonl --output out.jsonl [--renamed-output renamed.txt] [--socket path]\n"),
        .bind_ids => try writer.writeAll("Usage: node-tool bind-ids --input in.jsonl --output out.jsonl --from source.jsonl [--profile-id id]\n"),
        .validate_jsonl => try writer.writeAll("Usage: node-tool validate-jsonl --input in.jsonl [--check-fast-append] [--meta local_split_meta.tsv] [--socket path]\n"),
        .webtest_groups => try writer.writeAll("Usage: node-tool webtest-groups --output-dir /tmp/fancyss_webtest [--ids 1,2,3 | --ids-file /tmp/ids.txt | --source user|subscribe | --source-tag tag | --profile-id value | --effective | --airport-identity value | --group name | --protocol type | --name keyword | --identity value] [--socket path]\n"),
        .node2json => try writer.writeAll("Usage: node-tool node2json [--schema2] [--ids 1,2,3] [--source user|subscribe] [--source-tag tag] [--profile-id value] [--airport-identity value] [--name keyword] [--identity value] [--format json|jsonl] [--canonical] [--socket path]\n"),
        .sync_source => try writer.writeAll("Usage: node-tool sync-source --source-tag tag [--input nodes.jsonl | --stdin] [--reuse-ids] [--normalized-output file] [--plan-output file] [--plan-format shell|json|text] [--dry-run] [--socket path]\n"),
        .json2node => try writer.writeAll("Usage: node-tool json2node [--input nodes.jsonl | --stdin] [--mode append|replace] [--reuse-ids] [--source user|subscribe] [--normalized-output file] [--plan-output file] [--plan-format shell|json|text] [--dry-run] [--socket path]\n"),
        .add_node => try writer.writeAll("Usage: node-tool add-node [--input node.json | --stdin] [--position tail|head|before:<id>|after:<id>] [--source user|subscribe] [--dry-run] [--socket path]\n"),
        .delete_node => try writer.writeAll("Usage: node-tool delete-node [--ids 23 | --identity xxx_yyy | --name keyword] [--dry-run] [--socket path]\n"),
        .delete_nodes => try writer.writeAll("Usage: node-tool delete-nodes [--ids 1,2,3 | --identity xxx_yyy | --name keyword | --source-tag tag | --profile-id value | --source user|subscribe | --group name | --airport-identity value | --protocol type | --all-subscribe | --all] [--dry-run] [--socket path]\n"),
        .dedupe => try writer.writeAll("Usage: node-tool dedupe [--match identity|config|all] [--dry-run] [--socket path]\n"),
        .compact_ids => try writer.writeAll("Usage: node-tool compact-ids [--dry-run] [--socket path]\n"),
        .warm_cache => try writer.writeAll("Usage: node-tool warm-cache [--env] [--json] [--direct-domains] [--webtest] [--ids 1,2,3 | --ids-file /tmp/ids.txt] [--source user|subscribe] [--source-tag tag] [--profile-id value] [--effective] [--airport-identity value] [--group name] [--protocol type] [--name keyword] [--identity value] [--socket path]\n"),
        .runtime_artifact => try writer.writeAll("Usage: node-tool runtime-artifact --profile webtest|shunt --output-dir /tmp/fancyss_runtime [--ids 1,2,3 | --ids-file /tmp/ids.txt] [--source user|subscribe] [--source-tag tag] [--profile-id value] [--effective] [--airport-identity value] [--group name] [--protocol type] [--name keyword] [--identity value] [--socket path]\n"),
        .build_config => try writer.writeAll("Usage: node-tool build-config --id <node_id> --output /koolshare/ss/xray.json [--obfs-port <port>] [--chain-dir <dir>] [--node-json-file <path>] [--socket path]\n"),
        .validate_chain => try writer.writeAll("Usage: node-tool validate-chain --relay-id <id> --landing-id <id> [--resolve-dns] [--socket path]\n"),
        .reorder => try writer.writeAll("Usage: node-tool reorder [--ids 5,3,1 | --sort name|created|updated|id|protocol] [--source user|subscribe] [--source-tag tag] [--profile-id value] [--airport-identity value] [--group name] [--protocol type] [--name keyword] [--identity value] [--dry-run] [--socket path]\n"),
        .plan => try writer.writeAll("Usage: node-tool plan [--input nodes.jsonl | --stdin] [--mode append|replace] [--reuse-ids] [--source user|subscribe] [--format json|text|shell] [--socket path]\n"),
        .migrate_legacy => try writer.writeAll("Usage: node-tool migrate-legacy [--meta /tmp/legacy_subscribe_sources.tsv] [--dry-run] [--socket path]\n"),
        .normalize_secrets => try writer.writeAll("Usage: node-tool normalize-secrets [--force] [--anytls-only] [--dry-run] [--socket path]\n"),
        .node_stamp => try writer.writeAll("Usage: node-tool node-stamp [--id <id> | --ids 1,2,3] [--socket path]\n"),
        .airport_dns_runtime => try writer.writeAll("Usage: node-tool airport-dns-runtime [--conf-dir /koolshare/configs/fancyss] [--airport-domains path] [--output-dir /tmp] [--current-airport id]\n"),
        .shunt_profile_validate => try writer.writeAll("Usage: node-tool shunt-profile-validate [--file path | --input path | --stdin] (default: stdin)\n"),
        .shunt_profile_resolve => try writer.writeAll("Usage: node-tool shunt-profile-resolve [--file path | --input path | --stdin] (default: stdin)\n"),
        .shunt_legacy_acl => try writer.writeAll("Usage: node-tool shunt-legacy-acl [--file path | --input path | --stdin] (default: stdin)\n"),
        .shunt_tcp => try writer.writeAll("Usage: node-tool shunt-tcp4 --output-dir /tmp/private/tcp4 [--file path | --stdin]\n"),
        .shunt_udp => try writer.writeAll("Usage: node-tool shunt-udp4 --output-dir /tmp/private/udp4 [--file path | --stdin]\n"),
        .shunt_dual => try writer.writeAll("Usage: node-tool shunt-dual --output-dir /tmp/private/dual [--file path | --stdin]\n"),
        .shunt_request => try writer.writeAll("Usage: node-tool shunt-request --stdin\n"),
        .shunt_digest => try writer.writeAll("Usage: node-tool shunt-digest --stdin\n"),
        .shunt_journal => try writer.writeAll("Usage: node-tool shunt-journal --output-dir <private>/shunt-ledger --stdin\nArchive operations: archive-install, archive-info, archive-load, archive-boot, archive-save, archive-discard, archive-normalize, archive-export, archive-restore\n"),
        .shunt_ondemand => try writer.writeAll("Usage: node-tool shunt-ondemand --output-dir /tmp/private/ondemand [--bin-dir dir] [--dat-dir dir] [--file path | --stdin]\n"),
        .shunt_bundle => try writer.writeAll("Usage: node-tool shunt-bundle --output-dir /tmp/private/material [--bin-dir dir] [--dat-dir dir] [--file path | --stdin]\n"),
        .shunt_runtime => try writer.writeAll("Usage: node-tool shunt-runtime --output-dir /tmp/private/runtime [--bin-dir path] [--file path | --stdin]\n"),
        .shunt_xray => try writer.writeAll("Usage: node-tool shunt-xray --output-dir /tmp/private/candidate [--file path | --input path | --stdin]\n"),
        .shunt_cold => try writer.writeAll("Usage: node-tool shunt-cold --output-dir /tmp/private/candidate [--file path | --input path | --stdin]\n"),
        .shunt_plan => try writer.writeAll("Usage: node-tool shunt-plan [--file path | --input path | --stdin] (default: stdin)\n"),
        .shunt_preview => try writer.writeAll("Usage: node-tool shunt-preview [--file path | --input path | --stdin] (default: stdin)\n"),
        .shunt_confirm => try writer.writeAll("Usage: node-tool shunt-confirm [--file path | --input path | --stdin] (default: stdin)\n"),
        .shunt_trace => try writer.writeAll("Usage: node-tool shunt-trace [--file path | --input path | --stdin] (default: stdin)\n"),
        .shunt_profile_migrate => try writer.writeAll("Usage: node-tool shunt-profile-migrate --output-dir /tmp/directory [--file path | --input path | --stdin] (default: stdin)\n"),
        .build_shunt_config => try writer.writeAll("Usage: node-tool build-shunt-config --id <node_id> --output /koolshare/ss/xray.json [--default-target id|DIRECT] [--runtime-dir /tmp/fancyss_shunt] [--backend geodata|plain] [--presets-file path] [--anytls-conf path] [--tuic-limit n] [--ssr-limit n] [--arch-label str] [--node-json-file path] [--socket path]\n"),
        .version => try writer.writeAll("Usage: node-tool version\n"),
    }
}

test "parse version command" {
    const args = [_][]const u8{ "node-tool", "version" };
    const options = try parseArgs(&args);
    try std.testing.expect(options.command == .version);
}

test "posix cksum matches shell cksum" {
    try std.testing.expectEqual(@as(u32, 0xffffffff), posixCksum(""));
    try std.testing.expectEqual(@as(u32, 1219131554), posixCksum("abc"));
    try std.testing.expectEqual(@as(u32, 3287646509), posixCksum("hello"));
    try std.testing.expectEqual(@as(u32, 930766865), posixCksum("123456789"));
}

test "parse export-sources command" {
    const args = [_][]const u8{
        "node-tool",
        "export-sources",
        "--output-dir",
        "/tmp/fancyss_subs",
        "--meta",
        "/tmp/fancyss_subs/local_split_meta.tsv",
        "--all-jsonl",
        "/tmp/fancyss_subs/ss_nodes_spl.txt",
    };
    const options = try parseArgs(&args);
    try std.testing.expect(options.command == .export_sources);
    try std.testing.expect(std.mem.eql(u8, options.query.output_dir.?, "/tmp/fancyss_subs"));
    try std.testing.expect(std.mem.eql(u8, options.query.meta_path.?, "/tmp/fancyss_subs/local_split_meta.tsv"));
    try std.testing.expect(std.mem.eql(u8, options.query.all_jsonl_path.?, "/tmp/fancyss_subs/ss_nodes_spl.txt"));
}

test "parse current-env args" {
    const args = [_][]const u8{
        "node-tool",
        "current-env",
        "--ids",
        "23",
        "--fields",
        "name,type,server",
    };
    const options = try parseArgs(&args);
    try std.testing.expect(options.command == .current_env);
    try std.testing.expect(std.mem.eql(u8, options.query.ids_csv.?, "23"));
    try std.testing.expect(std.mem.eql(u8, options.query.fields.?, "name,type,server"));
}

test "parse runtime artifact args" {
    const args = [_][]const u8{
        "node-tool",
        "runtime-artifact",
        "--profile",
        "shunt",
        "--output-dir",
        "/tmp/fancyss_runtime",
        "--ids-file",
        "/tmp/runtime_ids.txt",
    };
    const options = try parseArgs(&args);
    try std.testing.expect(options.command == .runtime_artifact);
    try std.testing.expect(std.mem.eql(u8, options.query.profile.?, "shunt"));
    try std.testing.expect(std.mem.eql(u8, options.query.output_dir.?, "/tmp/fancyss_runtime"));
    try std.testing.expect(std.mem.eql(u8, options.query.ids_file.?, "/tmp/runtime_ids.txt"));
}

test "parse json2node plan output args" {
    const args = [_][]const u8{
        "node-tool",
        "json2node",
        "--input",
        "/tmp/nodes.jsonl",
        "--mode",
        "replace",
        "--reuse-ids",
        "--normalized-output",
        "/tmp/nodes.normalized.jsonl",
        "--plan-output",
        "/tmp/plan.tsv",
        "--plan-format",
        "shell",
        "--dry-run",
    };
    const options = try parseArgs(&args);
    try std.testing.expect(options.command == .json2node);
    try std.testing.expect(std.mem.eql(u8, options.query.normalized_output.?, "/tmp/nodes.normalized.jsonl"));
    try std.testing.expect(std.mem.eql(u8, options.query.plan_output.?, "/tmp/plan.tsv"));
    try std.testing.expect(std.mem.eql(u8, options.query.plan_format.?, "shell"));
}

test "parse prune export sources args" {
    const args = [_][]const u8{
        "node-tool",
        "prune-export-sources",
        "--meta",
        "/tmp/fancyss_subs/local_split_meta.tsv",
        "--active-source-tags",
        "/tmp/fancyss_subs/active_source_tags.txt",
        "--format",
        "shell",
    };
    const options = try parseArgs(&args);
    try std.testing.expect(options.command == .prune_export_sources);
    try std.testing.expect(std.mem.eql(u8, options.query.meta_path.?, "/tmp/fancyss_subs/local_split_meta.tsv"));
    try std.testing.expect(std.mem.eql(u8, options.query.active_source_tags_path.?, "/tmp/fancyss_subs/active_source_tags.txt"));
}

test "legacy source meta matches exact group label" {
    const rows = [_]SourceMetaRow{
        .{
            .tag = "94cb",
            .profile_id = "prof_a",
            .airport_identity = "sslinks",
            .source_scope = "sslinks_94cb",
            .url_hash = "94cb",
            .group_label = "ssLinks",
        },
    };

    const exact = findSourceMetaForGroup("ssLinks", &rows) orelse return error.TestExpectedEqual;
    try std.testing.expect(std.mem.eql(u8, exact.profile_id, "prof_a"));

    const suffixed = findSourceMetaForGroup("ssLinks_94cb", &rows) orelse return error.TestExpectedEqual;
    try std.testing.expect(std.mem.eql(u8, suffixed.profile_id, "prof_a"));
}

test "legacy migration fills empty enum defaults" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var draft = LegacyNodeDraft{
        .id = "1",
        .numeric_id = 1,
        .fields = std.json.ObjectMap.init(arena),
        .has_name = true,
    };

    try jsonPutString(arena, &draft.fields, "type", "0");
    try jsonPutString(arena, &draft.fields, "name", "legacy ss");
    try jsonPutString(arena, &draft.fields, "server", "example.com");
    try jsonPutString(arena, &draft.fields, "port", "8388");
    try jsonPutString(arena, &draft.fields, "method", "aes-256-gcm");
    try jsonPutString(arena, &draft.fields, "password", "secret");

    var stats = LegacyMigrationStats{};
    const json = try buildLegacyNodeJsonAlloc(std.testing.allocator, arena, &draft, &.{}, nowMs(), &stats);
    defer std.testing.allocator.free(json);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});

    defer parsed.deinit();
    const obj = parsed.value.object;
    try std.testing.expect(std.mem.eql(u8, obj.get("ss_obfs").?.string, "0"));
    try std.testing.expect(std.mem.eql(u8, obj.get("mode").?.string, "7"));
}

test "parse skipd list body" {
    const body = "list fss_node_order 1,2,3\n";
    const parsed = try parseSkipdBody(body);
    try std.testing.expect(std.mem.eql(u8, parsed.command, "list"));
    try std.testing.expect(std.mem.eql(u8, parsed.key, "fss_node_order"));
    try std.testing.expect(std.mem.eql(u8, parsed.value, "1,2,3"));
}

test "TUIC endpoint cache handles legacy, native and pinned addresses" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const old = "{\"relay\":{\"server\":\"legacy.example:443\"}}";
    const encoded = try base64EncodeAlloc(a, old);
    const cases = [_]struct { raw: []const u8, host: []const u8, port: []const u8 }{
        .{ .raw = old, .host = "legacy.example", .port = "443" },
        .{ .raw = encoded, .host = "legacy.example", .port = "443" },
        .{ .raw = "{\"server\":\"native.example:8443\"}", .host = "native.example", .port = "8443" },
        .{ .raw = "{\"server\":\"[2001:db8::1]:443\"}", .host = "2001:db8::1", .port = "443" },
        .{ .raw = "{\"relay\":{\"server\":\"old.example:443\"},\"server\":\"new.example:8443\",\"ip\":\"192.0.2.1\"}", .host = "192.0.2.1", .port = "8443" },
    };
    for (cases) |case| {
        const endpoint = effectiveEndpoint(a, .{ .type = "7", .tuic_json = .{ .string = case.raw } });
        try std.testing.expectEqualStrings(case.host, endpoint.server);
        try std.testing.expectEqualStrings(case.port, endpoint.port);
    }
}

test "webtest excludes obsolete form transports without filtering Xray JSON or TLS ALPN" {
    try std.testing.expect(retiredFormTransport(.{ .type = "4", .xray_network = .{ .string = "quic" } }));
    try std.testing.expect(retiredFormTransport(.{ .type = "3", .v2ray_network = .{ .string = "http" } }));
    try std.testing.expect(!retiredFormTransport(.{ .type = "4", .xray_network = .{ .string = "h2" }, .xray_use_json = .{ .string = "1" } }));
    try std.testing.expect(!retiredFormTransport(.{ .type = "4", .xray_network = .{ .string = "grpc" } }));
    try std.testing.expect(retiredFormTransport(.{ .type = "4", .xray_network = .{ .string = "kcp" }, .xray_kcp_seed = .{ .string = "old" } }));
}

test "Xray webtest objects preserve nested null and integer values" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var parent: std.json.Value = .{ .object = std.json.ObjectMap.init(arena) };
    try putXrayFormObject(arena, &parent, "extra", "{\"n\":9007199254740993,\"nested\":{\"nil\":null}}");
    const extra = parent.object.get("extra").?.object;
    try std.testing.expectEqual(@as(i64, 9007199254740993), extra.get("n").?.integer);
    try std.testing.expect(extra.get("nested").?.object.get("nil").? == .null);
    try std.testing.expectError(error.InvalidXrayFormObject, putXrayFormObject(arena, &parent, "finalmask", "[]"));
}

test "unchanged subscription reuses original bytes and meaningful edits advance the revision" {
    const a = std.testing.allocator;
    const input =
        \\{"type":"4","name":"one","_profile_id":"p","group":"g","extension":{"b":2,"a":1}}
    ;
    const stored = try normalizeNodeJsonForWriteAlloc(a, input, "17", "subscribe", null);
    defer a.free(stored);
    var record = try parseNodeRecordFromRawJson(a, stored);
    defer record.deinit(a);
    const reordered =
        \\{"extension":{"a":1,"b":2},"_profile_id":"p","type":"4","name":"one","group":"g","xray_grpc_mode":"gun","latency":"42","_rev":100}
    ;
    const same = try normalizeNodeJsonForWriteAlloc(a, reordered, "17", "subscribe", &record);
    defer a.free(same);
    try std.testing.expectEqualStrings(stored, same);
    for ([_][]const u8{ "name", "mode", "group", "_profile_id", "extension", "xray_network_security_sni" }) |field| {
        var parsed = try std.json.parseFromSlice(std.json.Value, a, input, .{});
        defer parsed.deinit();
        try parsed.value.object.put(field, .{ .string = "changed" });
        const raw = try renderCompactJsonAlloc(a, parsed.value);
        defer a.free(raw);
        const changed = try normalizeNodeJsonForWriteAlloc(a, raw, "17", "subscribe", &record);
        defer a.free(changed);
        var next = try parseNodeRecordFromRawJson(a, changed);
        defer next.deinit(a);
        try std.testing.expectEqual(record.rev + 1, next.rev);
    }
}

test "AnyTLS native hooks validate and canonicalize optional parameters" {
    const a = std.testing.allocator;
    const defaults = try anytlsExtraArgs(a, "{}");
    defer a.free(defaults);
    try std.testing.expectEqualStrings("", defaults);
    const custom = try anytlsExtraArgs(a,
        \\{"anytls_no_reuse":"1","anytls_dial_timeout":"07","anytls_min_idle":"0"}
    );
    defer a.free(custom);
    try std.testing.expectEqualStrings(" --no-reuse --dial-timeout 7 --min-idle-session 0", custom);
    try std.testing.expectError(error.InvalidAnyTlsOption, anytlsExtraArgs(a,
        \\{"anytls_idle_timeout":"3"}
    ));
}

test "SS HTTP obfs emits the simple-obfs upgrade headers with optional Host" {
    const a = std.testing.allocator;
    for ([_]?[]const u8{ null, "example.test" }) |host| {
        const settings = try allocSsHttpObfsTcpSettingsJson(a, host);
        defer a.free(settings);
        const json = try std.json.parseFromSlice(std.json.Value, a, settings, .{});
        defer json.deinit();
        const headers = json.value.object.get("header").?.object.get("request").?.object.get("headers").?.object;
        try std.testing.expectEqualStrings("Upgrade", headers.get("Connection").?.array.items[0].string);
        try std.testing.expectEqualStrings("websocket", headers.get("Upgrade").?.array.items[0].string);
        const hosts = headers.get("Host").?.array.items;
        if (host) |value| {
            try std.testing.expectEqualStrings(value, hosts[0].string);
        } else {
            try std.testing.expectEqual(@as(usize, 0), hosts.len);
        }
    }
}

test "TUIC shunt connects eagerly while webtest keeps lazy startup for both input formats" {
    const a = std.testing.allocator;
    const legacy =
        \\{"relay":{"server":"dc9.sadog.me:28443","uuid":"u","password":"p","skip_cert_verify":"true","startup_mode":"eager","ip":""},"extra":"drop"}
    ;
    const out1 = (try buildTuicRuntimeJsonAlloc(a, legacy, "127.0.0.1:24567", .shunt)).?;
    defer a.free(out1);
    const p1 = try std.json.parseFromSlice(std.json.Value, a, out1, .{});
    defer p1.deinit();
    try std.testing.expect(p1.value.object.get("extra") == null);
    try std.testing.expectEqualStrings("127.0.0.1:24567", p1.value.object.get("local").?.object.get("server").?.string);
    try std.testing.expect(!p1.value.object.get("lazy").?.bool);
    const r1 = p1.value.object.get("relay").?.object;
    try std.testing.expect(r1.get("skip_cert_verify").?.bool);
    try std.testing.expect(r1.get("startup_mode") == null);
    try std.testing.expect(r1.get("ip") == null);

    const native =
        \\{"server":"dc9.sadog.me:28443","uuid":"u","password":"p","ip":"","tls":{"sni":"dc9.sadog.me","alpn":["h3"]},"backend":{"mode":"quinn"}}
    ;
    const out2 = (try buildTuicRuntimeJsonAlloc(a, native, "127.0.0.1:24568", .shunt)).?;
    defer a.free(out2);
    const p2 = try std.json.parseFromSlice(std.json.Value, a, out2, .{});
    defer p2.deinit();
    try std.testing.expect(p2.value.object.get("ip") == null);
    try std.testing.expectEqualStrings("127.0.0.1:24568", p2.value.object.get("local").?.object.get("server").?.string);
    try std.testing.expect(!p2.value.object.get("lazy").?.bool);
    for ([_][]const u8{ legacy, native }) |raw| {
        const webtest = (try buildTuicRuntimeJsonAlloc(a, raw, "127.0.0.1:24569", .webtest)).?;
        defer a.free(webtest);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, webtest, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.object.get("lazy").?.bool);
    }
}

test "Hysteria2 finalmask emits modern udphop and merges optional hy2_fm overlay" {
    const a = std.testing.allocator;
    // 1. Base form with port range + salamander + brutal up/down
    const base_raw = try allocHy2FinalmaskJson(a, "50", "200", "brutal", "20000-30000", 25, true, "1", "obfspw", null);
    defer a.free(base_raw);
    const base_doc = try std.fmt.allocPrint(a, "{{{s}}}", .{base_raw[1..]});
    defer a.free(base_doc);
    const p1 = try std.json.parseFromSlice(std.json.Value, a, base_doc, .{});
    defer p1.deinit();
    const fm1 = p1.value.object.get("finalmask").?.object;
    const udp1 = fm1.get("udp").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), udp1.len);
    try std.testing.expectEqualStrings("salamander", udp1[0].object.get("type").?.string);
    try std.testing.expectEqualStrings("udphop", udp1[1].object.get("type").?.string);
    try std.testing.expectEqualStrings("20000-30000", udp1[1].object.get("settings").?.object.get("remotePorts").?.string);
    try std.testing.expectEqual(@as(i64, 25), udp1[1].object.get("settings").?.object.get("interval").?.integer);
    const qp1 = fm1.get("quicParams").?.object;
    try std.testing.expectEqualStrings("brutal", qp1.get("congestion").?.string);
    try std.testing.expectEqualStrings("50mbps", qp1.get("brutalUp").?.string);
    try std.testing.expect(qp1.get("udpHop") == null);

    // 2. Overlay adds bbrProfile + keepAlivePeriod and replaces udphop while keeping udphop last
    const over_raw = try allocHy2FinalmaskJson(
        a,
        "50",
        "200",
        "brutal",
        "20000-30000",
        25,
        true,
        "1",
        "obfspw",
        \\{"quicParams":{"bbrProfile":"aggressive","keepAlivePeriod":15},"udp":[{"type":"udphop","settings":{"mode":"perConnRemote","remotePorts":"20000-30000","interval":"10-30"}}]}
    );
    defer a.free(over_raw);
    const over_doc = try std.fmt.allocPrint(a, "{{{s}}}", .{over_raw[1..]});
    defer a.free(over_doc);
    const p2 = try std.json.parseFromSlice(std.json.Value, a, over_doc, .{});
    defer p2.deinit();
    const fm2 = p2.value.object.get("finalmask").?.object;
    const udp2 = fm2.get("udp").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), udp2.len);
    try std.testing.expectEqualStrings("salamander", udp2[0].object.get("type").?.string);
    try std.testing.expectEqualStrings("udphop", udp2[1].object.get("type").?.string);
    try std.testing.expectEqualStrings("perConnRemote", udp2[1].object.get("settings").?.object.get("mode").?.string);
    const qp2 = fm2.get("quicParams").?.object;
    try std.testing.expectEqualStrings("50mbps", qp2.get("brutalUp").?.string);
    try std.testing.expectEqualStrings("aggressive", qp2.get("bbrProfile").?.string);
    try std.testing.expectEqual(@as(i64, 15), qp2.get("keepAlivePeriod").?.integer);

    // 3. Overlay appends noise mask (placed before udphop) and deletes brutalDown via null
    const extra_raw = try allocHy2FinalmaskJson(
        a,
        "50",
        "200",
        "brutal",
        "20000-30000",
        25,
        true,
        "1",
        "obfspw",
        \\{"quicParams":{"brutalDown":null},"udp":[{"type":"noise","settings":{"reset":0}}]}
    );
    defer a.free(extra_raw);
    const extra_doc = try std.fmt.allocPrint(a, "{{{s}}}", .{extra_raw[1..]});
    defer a.free(extra_doc);
    const p3 = try std.json.parseFromSlice(std.json.Value, a, extra_doc, .{});
    defer p3.deinit();
    const fm3 = p3.value.object.get("finalmask").?.object;
    const udp3 = fm3.get("udp").?.array.items;
    try std.testing.expectEqual(@as(usize, 3), udp3.len);
    try std.testing.expectEqualStrings("salamander", udp3[0].object.get("type").?.string);
    try std.testing.expectEqualStrings("noise", udp3[1].object.get("type").?.string);
    try std.testing.expectEqualStrings("udphop", udp3[2].object.get("type").?.string);
    try std.testing.expect(fm3.get("quicParams").?.object.get("brutalDown") == null);

    try std.testing.expectEqualStrings("20000", hy2FirstPortSlice("20000-30000"));
    try std.testing.expectEqualStrings("443", hy2FirstPortSlice("443,20000-30000"));
}

test "buildAlpnJsonAlloc formats h3, h2, http/1.1 in canonical order" {
    const a = std.testing.allocator;
    const cases = [_]struct {
        h3: ?[]const u8,
        h2: ?[]const u8,
        http: ?[]const u8,
        expected: []const u8,
    }{
        .{ .h3 = null, .h2 = null, .http = null, .expected = "null" },
        .{ .h3 = "0", .h2 = "0", .http = "0", .expected = "null" },
        .{ .h3 = "1", .h2 = "0", .http = "0", .expected = "[\"h3\"]" },
        .{ .h3 = "1", .h2 = "1", .http = "0", .expected = "[\"h3\",\"h2\"]" },
        .{ .h3 = "1", .h2 = "0", .http = "1", .expected = "[\"h3\",\"http/1.1\"]" },
        .{ .h3 = "1", .h2 = "1", .http = "1", .expected = "[\"h3\",\"h2\",\"http/1.1\"]" },
        .{ .h3 = "0", .h2 = "1", .http = "1", .expected = "[\"h2\",\"http/1.1\"]" },
    };
    for (cases) |c| {
        const got = try buildAlpnJsonAlloc(a, c.h3, c.h2, c.http);
        defer a.free(got);
        try std.testing.expectEqualStrings(c.expected, got);
    }
}

test "webtest native builders emit ALPN h3 for XHTTP VLESS, VMess, and Trojan" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_path = try tmp.dir.realpathAlloc(a, ".");
    defer a.free(root_path);
    const node_dir = try std.fmt.allocPrint(a, "{s}/nodes", .{root_path});
    defer a.free(node_dir);
    const meta_dir = try std.fmt.allocPrint(a, "{s}/meta", .{root_path});
    defer a.free(meta_dir);
    try std.fs.cwd().makePath(node_dir);
    try std.fs.cwd().makePath(meta_dir);
    const runtime_cfg = WebtestRuntimeConfig{
        .linux_ver = @constCast("54"),
        .resolv_mode = @constCast("0"),
        .resolver = @constCast(""),
    };

    // 1. VLESS + XHTTP + TLS + ALPN h3 only (HTTP/3)
    const vless_raw =
        \\{"_id":"1","type":"4","server":"xhttp.example.com","port":"443","xray_prot":"vless","xray_uuid":"11111111-1111-1111-1111-111111111111","xray_network":"xhttp","xray_xhttp_mode":"auto","xray_network_path":"/xh","xray_network_security":"tls","xray_network_security_sni":"xhttp.example.com","xray_network_security_alpn_h3":"1"}
    ;
    var vless_rec = try parseNodeRecordFromRawJson(a, vless_raw);
    defer vless_rec.deinit(a);
    try std.testing.expect(try buildWebtestXrayNative(a, vless_rec, node_dir, meta_dir, runtime_cfg));
    const vless_out_path = try std.fmt.allocPrint(a, "{s}/1_outbounds.json", .{node_dir});
    defer a.free(vless_out_path);
    const vless_bytes = try std.fs.cwd().readFileAlloc(a, vless_out_path, 65536);
    defer a.free(vless_bytes);
    const vless_doc = try std.json.parseFromSlice(std.json.Value, a, vless_bytes, .{});
    defer vless_doc.deinit();
    const vless_alpn = vless_doc.value.object.get("streamSettings").?.object.get("tlsSettings").?.object.get("alpn").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), vless_alpn.len);
    try std.testing.expectEqualStrings("h3", vless_alpn[0].string);

    // 2. VMess + WS + TLS + ALPN h3,h2
    const vmess_raw =
        \\{"_id":"2","type":"3","server":"vmess.example.com","port":"443","v2ray_uuid":"22222222-2222-2222-2222-222222222222","v2ray_network":"ws","v2ray_network_security":"tls","v2ray_network_security_sni":"vmess.example.com","v2ray_network_security_alpn_h3":"1","v2ray_network_security_alpn_h2":"1"}
    ;
    var vmess_rec = try parseNodeRecordFromRawJson(a, vmess_raw);
    defer vmess_rec.deinit(a);
    try std.testing.expect(try buildWebtestVmessNative(a, vmess_rec, node_dir, meta_dir, runtime_cfg));
    const vmess_out_path = try std.fmt.allocPrint(a, "{s}/2_outbounds.json", .{node_dir});
    defer a.free(vmess_out_path);
    const vmess_bytes = try std.fs.cwd().readFileAlloc(a, vmess_out_path, 65536);
    defer a.free(vmess_bytes);
    const vmess_doc = try std.json.parseFromSlice(std.json.Value, a, vmess_bytes, .{});
    defer vmess_doc.deinit();
    const vmess_alpn = vmess_doc.value.object.get("streamSettings").?.object.get("tlsSettings").?.object.get("alpn").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), vmess_alpn.len);
    try std.testing.expectEqualStrings("h3", vmess_alpn[0].string);
    try std.testing.expectEqualStrings("h2", vmess_alpn[1].string);

    // 3. Trojan + TLS + ALPN h3,http/1.1
    const trojan_raw =
        \\{"_id":"3","type":"5","server":"trojan.example.com","port":"443","trojan_uuid":"secret-pw","trojan_sni":"trojan.example.com","trojan_alpn_h3":"1","trojan_alpn_http":"1"}
    ;
    var trojan_rec = try parseNodeRecordFromRawJson(a, trojan_raw);
    defer trojan_rec.deinit(a);
    try std.testing.expect(try buildWebtestTrojanNative(a, trojan_rec, node_dir, meta_dir, runtime_cfg));
    const trojan_out_path = try std.fmt.allocPrint(a, "{s}/3_outbounds.json", .{node_dir});
    defer a.free(trojan_out_path);
    const trojan_bytes = try std.fs.cwd().readFileAlloc(a, trojan_out_path, 65536);
    defer a.free(trojan_bytes);
    const trojan_doc = try std.json.parseFromSlice(std.json.Value, a, trojan_bytes, .{});
    defer trojan_doc.deinit();
    const trojan_alpn = trojan_doc.value.object.get("streamSettings").?.object.get("tlsSettings").?.object.get("alpn").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), trojan_alpn.len);
    try std.testing.expectEqualStrings("h3", trojan_alpn[0].string);
    try std.testing.expectEqualStrings("http/1.1", trojan_alpn[1].string);
}

test "chain validation enforces same-airport, same-server, same-IP, and role restrictions" {
    const a = std.testing.allocator;

    var sub_a1 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"10","type":"9","_source":"subscribe","_profile_id":"prof_a","_airport_identity":"airport_a","anytls_server":"hk1.a.test","anytls_port":"443","anytls_pass":"pw"}
    );
    defer sub_a1.deinit(a);
    var sub_a2 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"11","type":"4","_source":"subscribe","_profile_id":"prof_a","_airport_identity":"airport_a","server":"us1.a.test","port":"443","xray_prot":"vless","xray_uuid":"11111111-1111-1111-1111-111111111111"}
    );
    defer sub_a2.deinit(a);
    var sub_b1 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"12","type":"4","_source":"subscribe","_profile_id":"prof_b","_airport_identity":"airport_b","server":"us1.b.test","port":"443","xray_prot":"vless","xray_uuid":"11111111-1111-1111-1111-111111111111"}
    );
    defer sub_b1.deinit(a);
    var local_1 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"20","type":"5","_source":"user","_airport_identity":"local","server":"127.0.0.1","port":"443","trojan_uuid":"pw"}
    );
    defer local_1.deinit(a);
    var local_2 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"21","type":"4","_source":"user","_airport_identity":"local","server":"localhost","port":"8443","xray_prot":"vless","xray_uuid":"11111111-1111-1111-1111-111111111111"}
    );
    defer local_2.deinit(a);
    var local_3 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"22","type":"4","_source":"user","_airport_identity":"local","server":"dc9.example.test","port":"29443","xray_prot":"vless","xray_uuid":"11111111-1111-1111-1111-111111111111","xray_network":"xhttp","xray_network_security":"tls","xray_network_security_alpn_h3":"1"}
    );
    defer local_3.deinit(a);

    // Same airport rejected
    const err_same_airport = (try validateChainPairAlloc(a, sub_a1, sub_a2, false, false)).?;
    defer a.free(err_same_airport);
    try std.testing.expect(std.mem.indexOf(u8, err_same_airport, "同一机场") != null);

    // Cross airport allowed (AnyTLS relay -> VLESS landing)
    try std.testing.expect((try validateChainPairAlloc(a, sub_a1, sub_b1, false, false)) == null);

    // AnyTLS as landing rejected
    const err_role = (try validateChainPairAlloc(a, sub_b1, sub_a1, false, false)).?;
    defer a.free(err_role);
    try std.testing.expect(std.mem.indexOf(u8, err_role, "落地") != null);

    // Local + Local different servers allowed (without DNS), rejected with DNS when localhost == 127.0.0.1!
    try std.testing.expect((try validateChainPairAlloc(a, local_1, local_3, false, false)) == null);
    const err_same_ip = (try validateChainPairAlloc(a, local_1, local_2, true, false)).?;
    defer a.free(err_same_ip);
    try std.testing.expect(std.mem.indexOf(u8, err_same_ip, "127.0.0.1") != null);

    // Same node rejected
    const err_self = (try validateChainPairAlloc(a, local_3, local_3, false, false)).?;
    defer a.free(err_self);
    try std.testing.expect(std.mem.indexOf(u8, err_self, "同一节点") != null);
}

test "buildWebtestChainNative generates relay outbound and dialerProxy landing outbound" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_path = try tmp.dir.realpathAlloc(a, ".");
    defer a.free(root_path);
    const node_dir = try std.fmt.allocPrint(a, "{s}/nodes", .{root_path});
    defer a.free(node_dir);
    const meta_dir = try std.fmt.allocPrint(a, "{s}/meta", .{root_path});
    defer a.free(meta_dir);
    try std.fs.cwd().makePath(node_dir);
    try std.fs.cwd().makePath(meta_dir);
    const runtime_cfg = WebtestRuntimeConfig{
        .linux_ver = @constCast("54"),
        .resolv_mode = @constCast("0"),
        .resolver = @constCast(""),
    };

    var relay = try parseNodeRecordFromRawJson(a,
        \\{"_id":"10","type":"9","_source":"subscribe","_profile_id":"prof_a","_airport_identity":"airport_a","anytls_server":"hk.a.test","anytls_port":"443","anytls_pass":"secret"}
    );
    defer relay.deinit(a);
    var landing = try parseNodeRecordFromRawJson(a,
        \\{"_id":"22","type":"4","_source":"user","_airport_identity":"local","server":"dc9.example.test","port":"29443","xray_prot":"vless","xray_uuid":"11111111-1111-1111-1111-111111111111","xray_network":"xhttp","xray_network_path":"/xh","xray_network_security":"tls","xray_network_security_sni":"dc9.example.test","xray_network_security_alpn_h3":"1"}
    );
    defer landing.deinit(a);
    var chain = try parseNodeRecordFromRawJson(a,
        \\{"_id":"99","type":"10","_source":"user","_airport_identity":"local","name":"HK->LA","chain_relay_id":"10","chain_landing_id":"22"}
    );
    defer chain.deinit(a);

    const all_nodes = [_]NodeRecord{ relay, landing, chain };
    var ports = std.StringHashMap(u16).init(a);
    defer ports.deinit();
    try ports.put(relay.id, 34567);

    try std.testing.expect(try buildWebtestChainNative(a, chain, &all_nodes, node_dir, meta_dir, runtime_cfg, &ports));

    // Verify relay outbound exists
    const relay_out_path = try std.fmt.allocPrint(a, "{s}/10_outbounds.json", .{node_dir});
    defer a.free(relay_out_path);
    try std.testing.expect(fileExists(relay_out_path));

    // Verify chain outbound has tag proxy99, dialerProxy proxy10, no tcpFastOpen, and keeps alpn=["h3"]
    const chain_out_path = try std.fmt.allocPrint(a, "{s}/99_outbounds.json", .{node_dir});
    defer a.free(chain_out_path);
    const chain_bytes = try std.fs.cwd().readFileAlloc(a, chain_out_path, 65536);
    defer a.free(chain_bytes);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, chain_bytes, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("proxy99", parsed.value.object.get("tag").?.string);
    const stream = parsed.value.object.get("streamSettings").?.object;
    const sockopt = stream.get("sockopt").?.object;
    try std.testing.expectEqualStrings("proxy10", sockopt.get("dialerProxy").?.string);
    try std.testing.expect(sockopt.get("tcpFastOpen") == null);
    try std.testing.expectEqualStrings("h3", stream.get("tlsSettings").?.object.get("alpn").?.array.items[0].string);
}

test "computeFrontendDisplayOrderIndicesAlloc matches local-first sections and card order" {
    const a = std.testing.allocator;
    var n_local_old = try parseNodeRecordFromRawJson(a,
        \\{"_id":"2","type":"8","_source":"manual","name":"la-hy2"}
    );
    defer n_local_old.deinit(a);
    var n_sub_a1 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"586","type":"3","_source":"subscribe","_profile_id":"p_a","group":"raw_a","name":"A-vmess"}
    );
    defer n_sub_a1.deinit(a);
    var n_sub_a2 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"538","type":"9","_source":"subscribe","_source_scope":"sub_a_1639","group":"raw_a","name":"A-anytls"}
    );
    defer n_sub_a2.deinit(a);
    var n_sub_b1 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"201","type":"0","_source":"subscribe","_profile_id":"p_b","group":"raw_b","name":"B-ss"}
    );
    defer n_sub_b1.deinit(a);
    var n_sub_a3 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"540","type":"9","_source":"subscribe","_profile_id":"p_a","group":"raw_a","name":"A-anytls-2"}
    );
    defer n_sub_a3.deinit(a);
    var n_local_new = try parseNodeRecordFromRawJson(a,
        \\{"_id":"611","type":"10","_source":"user","name":"chain-new"}
    );
    defer n_local_new.deinit(a);

    const nodes = [_]NodeRecord{ n_local_old, n_sub_a1, n_sub_a2, n_sub_b1, n_sub_a3, n_local_new };

    const scope_a = try buildSubscriptionProfileScopeAlloc(a, "Sub.A", "1639");
    defer a.free(scope_a);
    try std.testing.expectEqualStrings("sub_a_1639", scope_a);

    const profiles = [_]ProfileState{
        .{
            .id = @constCast("p_a"),
            .name = @constCast("精灵"),
            .scope = scope_a,
            .enabled = true,
        },
        .{
            .id = @constCast("p_b"),
            .name = @constCast("ssLinks"),
            .scope = @constCast(""),
            .enabled = true,
        },
    };

    // Without card order: local (2, 611), then 精灵 (586, 538, 540), then ssLinks (201)
    const ord_default = try computeFrontendDisplayOrderIndicesAlloc(a, &nodes, &profiles, "");
    defer a.free(ord_default);
    try std.testing.expectEqual(@as(usize, 6), ord_default.len);
    try std.testing.expectEqualStrings("2", nodes[ord_default[0]].id);
    try std.testing.expectEqualStrings("611", nodes[ord_default[1]].id);
    try std.testing.expectEqualStrings("586", nodes[ord_default[2]].id);
    try std.testing.expectEqualStrings("538", nodes[ord_default[3]].id);
    try std.testing.expectEqualStrings("540", nodes[ord_default[4]].id);
    try std.testing.expectEqualStrings("201", nodes[ord_default[5]].id);

    // With card order moving 611 ahead of 2 and 540 ahead of 538 (without crossing sections!)
    const ord_custom = try computeFrontendDisplayOrderIndicesAlloc(a, &nodes, &profiles, "201,611,540,538");
    defer a.free(ord_custom);
    try std.testing.expectEqualStrings("611", nodes[ord_custom[0]].id);
    try std.testing.expectEqualStrings("2", nodes[ord_custom[1]].id);
    try std.testing.expectEqualStrings("540", nodes[ord_custom[2]].id);
    try std.testing.expectEqualStrings("538", nodes[ord_custom[3]].id);
    try std.testing.expectEqualStrings("586", nodes[ord_custom[4]].id);
    try std.testing.expectEqualStrings("201", nodes[ord_custom[5]].id);
}

test "xray json direct domain extraction covers xdrive, hysteria, and wireguard" {
    const a = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(a);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // 1. XDRIVE S3 with loopback vnext + external S3 domain endpoint
    var xdrive_s3 = try parseNodeRecordFromRawJson(a,
        \\{"_id":"101","type":"4","xray_use_json":"1","server":"","xray_json":"{\"outbounds\":[{\"protocol\":\"vless\",\"settings\":{\"vnext\":[{\"address\":\"127.0.0.1\",\"port\":443,\"users\":[{\"id\":\"u\"}]}]},\"streamSettings\":{\"network\":\"xdrive\",\"xdriveSettings\":{\"service\":\"s3\",\"s3\":{\"endpoint\":\"https://s3.us-west-004.backblazeb2.com:8443/path\"}}}}]}"}
    );
    defer xdrive_s3.deinit(a);
    try std.testing.expectEqualStrings("s3.us-west-004.backblazeb2.com", xdrive_s3.server);
    try std.testing.expectEqualStrings("8443", xdrive_s3.port);
    var d1 = std.ArrayList([]const u8){};
    try collectNodeDirectDomains(arena, xdrive_s3, &d1);
    try std.testing.expectEqual(@as(usize, 1), d1.items.len);
    try std.testing.expectEqualStrings("s3.us-west-004.backblazeb2.com", d1.items[0]);

    // 2. XDRIVE template with distinct vnext domain + template URL + unresolved placeholder URL
    var xdrive_tmpl = try parseNodeRecordFromRawJson(a,
        \\{"_id":"102","type":"4","xray_use_json":"1","xray_json":"{\"outbounds\":[{\"protocol\":\"vless\",\"settings\":{\"vnext\":[{\"address\":\"vnext.example.com\",\"port\":443}]},\"streamSettings\":{\"network\":\"xdrive\",\"xdriveSettings\":{\"service\":\"template\",\"template\":{\"put\":{\"url\":\"https://dav.example.net/put/{name}\"},\"get\":{\"url\":\"https://{secret0}.bad.example/get/{name}\"},\"auth\":{\"tokenUrl\":\"https://auth.example.org/token\"}}}}}]}"}
    );
    defer xdrive_tmpl.deinit(a);
    try std.testing.expectEqualStrings("vnext.example.com", xdrive_tmpl.server);
    var d2 = std.ArrayList([]const u8){};
    try collectNodeDirectDomains(arena, xdrive_tmpl, &d2);
    try std.testing.expectEqual(@as(usize, 3), d2.items.len);
    try std.testing.expect(containsSlice(d2.items, "vnext.example.com"));
    try std.testing.expect(containsSlice(d2.items, "dav.example.net"));
    try std.testing.expect(containsSlice(d2.items, "auth.example.org"));

    // 3. Xray JSON hysteria
    var hy_json = try parseNodeRecordFromRawJson(a,
        \\{"_id":"103","type":"4","xray_use_json":"1","xray_json":"{\"outbounds\":[{\"protocol\":\"hysteria\",\"settings\":{\"version\":2,\"address\":\"hy2.example.io\",\"port\":443}}]}"}
    );
    defer hy_json.deinit(a);
    try std.testing.expectEqualStrings("hy2.example.io", hy_json.server);
    try std.testing.expectEqualStrings("443", hy_json.port);
    var d3 = std.ArrayList([]const u8){};
    try collectNodeDirectDomains(arena, hy_json, &d3);
    try std.testing.expectEqual(@as(usize, 1), d3.items.len);
    try std.testing.expectEqualStrings("hy2.example.io", d3.items[0]);

    // 4. Xray JSON wireguard with multiple peers
    var wg_json = try parseNodeRecordFromRawJson(a,
        \\{"_id":"104","type":"4","xray_use_json":"1","xray_json":"{\"outbounds\":[{\"protocol\":\"wireguard\",\"settings\":{\"peers\":[{\"endpoint\":\"wg1.example.com:51820\"},{\"endpoint\":\"wg2.example.com:51821\"}]}}]}"}
    );
    defer wg_json.deinit(a);
    try std.testing.expectEqualStrings("wg1.example.com", wg_json.server);
    try std.testing.expectEqualStrings("51820", wg_json.port);
    var d4 = std.ArrayList([]const u8){};
    try collectNodeDirectDomains(arena, wg_json, &d4);
    try std.testing.expectEqual(@as(usize, 2), d4.items.len);
    try std.testing.expect(containsSlice(d4.items, "wg1.example.com"));
    try std.testing.expect(containsSlice(d4.items, "wg2.example.com"));
}

// ============================================================================
// Account-bucketed export-sources (--accounts accounts.json)
// ============================================================================

const AccountEntry = struct {
    id: []u8,
    hash: []u8,
    domain: []u8,
    legacy: []u8,
    name: []u8,
    url_host: []u8,

    fn deinit(self: *AccountEntry, allocator: std.mem.Allocator) void {
        allocator.free(self.id);
        allocator.free(self.hash);
        allocator.free(self.domain);
        allocator.free(self.legacy);
        allocator.free(self.name);
        allocator.free(self.url_host);
    }
};

fn sanitizeDisplayLabelAlloc(allocator: std.mem.Allocator, raw: []const u8) ![]u8 {
    const trimmed = std.mem.trim(u8, raw, " \t\r\n");
    if (trimmed.len == 0) return try allocator.dupe(u8, "");
    var out = try allocator.alloc(u8, trimmed.len);
    for (trimmed, 0..) |ch, i| {
        out[i] = if (ch < 0x20 or ch == 0x7f) ' ' else ch;
    }
    return out;
}

fn resolveBucketDisplayLabelAlloc(
    allocator: std.mem.Allocator,
    bucket_key: []const u8,
    node: NodeRecord,
    group_label: []const u8,
    accounts: []const AccountEntry,
) ![]u8 {
    if (std.mem.eql(u8, bucket_key, "user")) return try allocator.dupe(u8, "");

    var matched_acc: ?*const AccountEntry = null;
    if (std.mem.startsWith(u8, bucket_key, "acct-")) {
        const h = bucket_key[5..];
        for (accounts) |*acc| {
            if (std.mem.eql(u8, acc.hash, h)) {
                if (matched_acc == null or (matched_acc.?.name.len == 0 and acc.name.len > 0)) {
                    matched_acc = acc;
                }
            }
        }
    }
    if (matched_acc == null and node.profile_id.len > 0) {
        for (accounts) |*acc| {
            if (acc.id.len > 0 and std.mem.eql(u8, acc.id, node.profile_id)) {
                matched_acc = acc;
                break;
            }
        }
    }

    // Priority 1: subscription profile alias (name)
    if (matched_acc) |acc| {
        if (acc.name.len > 0) return try sanitizeDisplayLabelAlloc(allocator, acc.name);
    }
    // Priority 2: node group label (without _xxxx suffix)
    if (group_label.len > 0) return try allocator.dupe(u8, group_label);
    // Priority 3: profile URL host / URL fallback
    if (matched_acc) |acc| {
        if (acc.url_host.len > 0) return try sanitizeDisplayLabelAlloc(allocator, acc.url_host);
    }
    return try allocator.dupe(u8, "");
}

fn parseAccountsJsonAlloc(allocator: std.mem.Allocator, content: []const u8) ![]AccountEntry {
    var list = std.ArrayList(AccountEntry){};
    errdefer {
        for (list.items) |*item| item.deinit(allocator);
        list.deinit(allocator);
    }
    const trimmed = std.mem.trim(u8, content, " \t\r\n");
    if (trimmed.len == 0) return try list.toOwnedSlice(allocator);

    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, trimmed, .{});
    defer parsed.deinit();
    if (parsed.value != .array) return error.InvalidArguments;

    for (parsed.value.array.items) |val| {
        if (val != .object) continue;
        const obj = val.object;
        const id_s = if (obj.get("id")) |v| (if (v == .string) v.string else "") else "";
        const hash_s = if (obj.get("hash")) |v| (if (v == .string) v.string else "") else "";
        const dom_s = if (obj.get("domain")) |v| (if (v == .string) v.string else "") else "";
        const leg_s = if (obj.get("legacy")) |v| (if (v == .string) v.string else "") else "";
        const name_s = if (obj.get("name")) |v| (if (v == .string) v.string else "") else "";
        const url_s = if (obj.get("url")) |v| (if (v == .string) v.string else "") else "";
        const url_host_s = if (url_s.len > 0) blk: {
            const d = extractDomainFromUrl(url_s);
            break :blk if (d.len > 0) d else url_s;
        } else "";
        try list.append(allocator, .{
            .id = try allocator.dupe(u8, id_s),
            .hash = try allocator.dupe(u8, hash_s),
            .domain = try allocator.dupe(u8, dom_s),
            .legacy = try allocator.dupe(u8, leg_s),
            .name = try sanitizeDisplayLabelAlloc(allocator, name_s),
            .url_host = try sanitizeDisplayLabelAlloc(allocator, url_host_s),
        });
    }
    return try list.toOwnedSlice(allocator);
}

fn sanitizeGroupLabelAlloc(allocator: std.mem.Allocator, raw_group: []const u8) ![]u8 {
    const trimmed = std.mem.trim(u8, raw_group, " \t\r\n");
    if (trimmed.len == 0 or std.mem.eql(u8, trimmed, "null") or std.mem.eql(u8, trimmed, "_")) {
        return try allocator.dupe(u8, "");
    }
    const base = if (std.mem.lastIndexOfScalar(u8, trimmed, '_')) |idx|
        if (idx + 1 < trimmed.len) trimmed[0..idx] else trimmed
    else
        trimmed;
    var out = try allocator.alloc(u8, base.len);
    for (base, 0..) |ch, i| {
        out[i] = if (ch < 0x20 or ch == 0x7f) ' ' else ch;
    }
    return out;
}

fn extractPhysicalGroupHash(raw_group: []const u8, group_label: []const u8) []const u8 {
    if (group_label.len == 0) return "user";
    if (std.mem.lastIndexOfScalar(u8, raw_group, '_')) |idx| {
        return raw_group[idx + 1 ..];
    }
    return raw_group;
}

fn resolveNodeAccountBucketAlloc(
    allocator: std.mem.Allocator,
    node: NodeRecord,
    accounts: []const AccountEntry,
    group_hash: []const u8,
) ![]u8 {
    const p = node.profile_id;
    const url = node.source_url_hash;
    if ((node.source.len > 0 and !std.mem.eql(u8, node.source, "subscribe")) or
        (std.mem.eql(u8, group_hash, "user") and p.len == 0 and url.len == 0))
    {
        return try allocator.dupe(u8, "user");
    }

    var matches = std.ArrayList(usize){};
    defer matches.deinit(allocator);

    const addUniqueByHash = struct {
        fn call(alloc: std.mem.Allocator, list: *std.ArrayList(usize), accs: []const AccountEntry, idx: usize) !void {
            for (list.items) |existing_idx| {
                if (std.mem.eql(u8, accs[existing_idx].hash, accs[idx].hash)) return;
            }
            try list.append(alloc, idx);
        }
    }.call;

    const matchDomainKey = struct {
        fn call(acc: AccountEntry, key: []const u8) bool {
            if (key.len == 0) return false;
            if (std.mem.eql(u8, acc.domain, key)) return true;
            if (acc.legacy.len > 0 and std.mem.eql(u8, acc.legacy, key)) return true;
            const prefix = acc.hash[0..@min(acc.hash.len, 4)];
            if (prefix.len > 0 and std.mem.eql(u8, prefix, key)) return true;
            return false;
        }
    }.call;

    if (p.len > 0) {
        for (accounts, 0..) |acc, idx| {
            if (std.mem.eql(u8, acc.id, p)) try addUniqueByHash(allocator, &matches, accounts, idx);
        }
    } else if (std.mem.startsWith(u8, node.source_scope, "profile_")) {
        const pid = node.source_scope[8..];
        for (accounts, 0..) |acc, idx| {
            if (std.mem.eql(u8, acc.id, pid)) try addUniqueByHash(allocator, &matches, accounts, idx);
        }
    } else if (url.len > 0) {
        for (accounts, 0..) |acc, idx| {
            const prefix = acc.hash[0..@min(acc.hash.len, 4)];
            if (std.mem.eql(u8, acc.hash, url) or (prefix.len > 0 and std.mem.eql(u8, prefix, url))) {
                try addUniqueByHash(allocator, &matches, accounts, idx);
            }
        }
        if (matches.items.len == 0 and std.mem.eql(u8, url, group_hash)) {
            for (accounts, 0..) |acc, idx| {
                if (matchDomainKey(acc, group_hash)) try addUniqueByHash(allocator, &matches, accounts, idx);
            }
        }
        if (matches.items.len > 1) {
            var narrowed = std.ArrayList(usize){};
            defer narrowed.deinit(allocator);
            for (matches.items) |idx| {
                const acc = accounts[idx];
                if (std.mem.eql(u8, acc.domain, group_hash) or (acc.legacy.len > 0 and std.mem.eql(u8, acc.legacy, group_hash))) {
                    try narrowed.append(allocator, idx);
                }
            }
            if (narrowed.items.len == 1) {
                matches.clearRetainingCapacity();
                try matches.append(allocator, narrowed.items[0]);
            } else {
                return error.AmbiguousLegacyAccount;
            }
        }
    } else {
        for (accounts, 0..) |acc, idx| {
            if (matchDomainKey(acc, group_hash)) try addUniqueByHash(allocator, &matches, accounts, idx);
        }
    }

    if (matches.items.len == 0) return try allocator.dupe(u8, "inactive");
    if (matches.items.len == 1) return try std.fmt.allocPrint(allocator, "acct-{s}", .{accounts[matches.items[0]].hash});
    return error.AmbiguousLegacyAccount;
}

fn md5HexLower(input: []const u8) [32]u8 {
    var hasher = std.crypto.hash.Md5.init(.{});
    hasher.update(input);
    var digest: [16]u8 = undefined;
    hasher.final(&digest);
    return std.fmt.bytesToHex(digest, .lower);
}

fn replacePercent20Alloc(allocator: std.mem.Allocator, raw: []const u8) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    var i: usize = 0;
    while (i < raw.len) {
        if (i + 3 <= raw.len and std.mem.eql(u8, raw[i .. i + 3], "%20")) {
            try out.append(allocator, ' ');
            i += 3;
        } else {
            try out.append(allocator, raw[i]);
            i += 1;
        }
    }
    return try out.toOwnedSlice(allocator);
}

fn extractDomainFromUrl(url: []const u8) []const u8 {
    var s = url;
    if (std.mem.indexOf(u8, s, "//")) |idx| {
        s = s[idx + 2 ..];
    }
    if (std.mem.indexOfScalar(u8, s, '/')) |idx| {
        s = s[0..idx];
    }
    if (std.mem.indexOfScalar(u8, s, ':')) |idx| {
        s = s[0..idx];
    }
    return s;
}

fn loadAccountsFromProfilesAlloc(
    allocator: std.mem.Allocator,
    socket_path: []const u8,
    output_dir: []const u8,
) ![]AccountEntry {
    var client = try SkipdClient.connect(socket_path);
    defer client.deinit();

    var list = std.ArrayList(AccountEntry){};
    errdefer {
        for (list.items) |*a| a.deinit(allocator);
        list.deinit(allocator);
    }

    const RawRow = struct { id: []u8, url: []u8, name: []u8 };
    var raw_rows = std.ArrayList(RawRow){};
    defer {
        for (raw_rows.items) |r| {
            allocator.free(r.id);
            allocator.free(r.url);
            allocator.free(r.name);
        }
        raw_rows.deinit(allocator);
    }

    const ids_val = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_subprof_ids"));
    defer allocator.free(ids_val);
    if (ids_val.len > 0) {
        var it = std.mem.splitScalar(u8, ids_val, ',');
        while (it.next()) |raw_id| {
            const pid = std.mem.trim(u8, raw_id, " \t\r\n");
            if (pid.len == 0) continue;
            const key = try std.fmt.allocPrint(allocator, "ss_subprof_{s}", .{pid});
            defer allocator.free(key);
            const val_opt = try client.getAlloc(allocator, key);
            if (val_opt == null) continue;
            defer allocator.free(val_opt.?);
            const decoded = try base64DecodeOrDupAlloc(allocator, val_opt.?);
            defer allocator.free(decoded);
            var parsed = std.json.parseFromSlice(std.json.Value, allocator, decoded, .{}) catch continue;
            defer parsed.deinit();
            if (parsed.value != .object) continue;
            const obj = parsed.value.object;
            if (obj.get("enabled")) |en| {
                if (en == .bool and !en.bool) continue;
            }
            const url_str = jsonObjStrField(obj, "url");
            if (url_str.len == 0) continue;
            const id_str = blk: {
                const s = jsonObjStrField(obj, "id");
                break :blk if (s.len > 0) s else pid;
            };
            const name_str = blk: {
                const n1 = std.mem.trim(u8, jsonObjStrField(obj, "name"), " \t\r\n");
                if (n1.len > 0) break :blk n1;
                break :blk std.mem.trim(u8, jsonObjStrField(obj, "alias"), " \t\r\n");
            };
            try raw_rows.append(allocator, .{
                .id = try allocator.dupe(u8, id_str),
                .url = try allocator.dupe(u8, url_str),
                .name = try sanitizeDisplayLabelAlloc(allocator, name_str),
            });
        }
    } else {
        const links_b64 = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_online_links"));
        defer allocator.free(links_b64);
        if (links_b64.len > 0) {
            const links_raw = try base64DecodeOrDupAlloc(allocator, links_b64);
            defer allocator.free(links_raw);
            var lit = std.mem.tokenizeAny(u8, links_raw, "\r\n");
            while (lit.next()) |line_raw| {
                const line = std.mem.trim(u8, line_raw, " \t");
                if (line.len == 0 or line[0] == '#') continue;
                if (!std.mem.startsWith(u8, line, "http://") and !std.mem.startsWith(u8, line, "https://")) continue;
                try raw_rows.append(allocator, .{
                    .id = try allocator.dupe(u8, ""),
                    .url = try allocator.dupe(u8, line),
                    .name = try allocator.dupe(u8, ""),
                });
            }
        }
    }

    var tsv_buf = std.ArrayList(u8){};
    defer tsv_buf.deinit(allocator);
    const tsv_w = tsv_buf.writer(allocator);

    var seen_id_hash = std.StringHashMap(void).init(allocator);
    defer {
        var it = seen_id_hash.keyIterator();
        while (it.next()) |k| allocator.free(k.*);
        seen_id_hash.deinit();
    }
    var seen_full_hash = std.StringHashMap(void).init(allocator);
    defer {
        var it = seen_full_hash.keyIterator();
        while (it.next()) |k| allocator.free(k.*);
        seen_full_hash.deinit();
    }
    var prefix_counts = std.StringHashMap(usize).init(allocator);
    defer {
        var it = prefix_counts.keyIterator();
        while (it.next()) |k| allocator.free(k.*);
        prefix_counts.deinit();
    }

    for (raw_rows.items) |row| {
        const url_nl = try std.fmt.allocPrint(allocator, "{s}\n", .{row.url});
        defer allocator.free(url_nl);
        const full_hash = md5HexLower(url_nl);

        const url_clean = try replacePercent20Alloc(allocator, row.url);
        defer allocator.free(url_clean);
        const legacy_hash = md5HexLower(url_clean);
        const legacy_tag = legacy_hash[0..4];

        const domain_name = extractDomainFromUrl(url_clean);
        var domain_tag_owned: []u8 = undefined;
        if (domain_name.len > 0) {
            const d_md5 = md5HexLower(domain_name);
            const raw_tag = d_md5[0..4];
            const alias_key = try std.fmt.allocPrint(allocator, "ss_online_hash_{s}", .{raw_tag});
            defer allocator.free(alias_key);
            const alias_val = try dupOrEmpty(allocator, try client.getAlloc(allocator, alias_key));
            defer allocator.free(alias_val);
            domain_tag_owned = try allocator.dupe(u8, if (alias_val.len > 0) alias_val else raw_tag);
        } else {
            domain_tag_owned = try allocator.dupe(u8, "");
        }
        defer allocator.free(domain_tag_owned);

        try tsv_w.print("{s}\t{s}\t{s}\t{s}\n", .{ row.id, full_hash, domain_tag_owned, legacy_tag });

        if (!seen_full_hash.contains(&full_hash)) {
            try seen_full_hash.put(try allocator.dupe(u8, &full_hash), {});
            const p4 = full_hash[0..4];
            if (prefix_counts.getPtr(p4)) |ptr| {
                ptr.* += 1;
            } else {
                try prefix_counts.put(try allocator.dupe(u8, p4), 1);
            }
        }

        const dedup_key = try std.fmt.allocPrint(allocator, "{s}\x1f{s}", .{ row.id, full_hash });
        if (!seen_id_hash.contains(dedup_key)) {
            try seen_id_hash.put(dedup_key, {});
            const url_host_raw = if (domain_name.len > 0) domain_name else url_clean;
            try list.append(allocator, .{
                .id = try allocator.dupe(u8, row.id),
                .hash = try allocator.dupe(u8, &full_hash),
                .domain = try allocator.dupe(u8, domain_tag_owned),
                .legacy = try allocator.dupe(u8, legacy_tag),
                .name = try allocator.dupe(u8, row.name),
                .url_host = try sanitizeDisplayLabelAlloc(allocator, url_host_raw),
            });
        } else {
            allocator.free(dedup_key);
        }
    }

    const hashes_path = try std.fmt.allocPrint(allocator, "{s}/account_hashes.tsv", .{output_dir});
    defer allocator.free(hashes_path);
    try writeBytesToPath(hashes_path, tsv_buf.items);

    var shared_buf = std.ArrayList(u8){};
    defer shared_buf.deinit(allocator);
    var pit = prefix_counts.iterator();
    while (pit.next()) |e| {
        if (e.value_ptr.* > 1) {
            try shared_buf.appendSlice(allocator, e.key_ptr.*);
            try shared_buf.append(allocator, '\n');
        }
    }
    const shared_path = try std.fmt.allocPrint(allocator, "{s}/shared_url_prefixes", .{output_dir});
    defer allocator.free(shared_path);
    try writeBytesToPath(shared_path, shared_buf.items);

    return try list.toOwnedSlice(allocator);
}

fn runExportSourcesWithAccounts(
    allocator: std.mem.Allocator,
    nodes: []const NodeRecord,
    query: QueryOptions,
    accounts_path: []const u8,
) !void {
    const accounts_raw = try readFileAllocCompat(allocator, accounts_path, 4 * 1024 * 1024);
    defer allocator.free(accounts_raw);
    const accounts = try parseAccountsJsonAlloc(allocator, accounts_raw);
    defer {
        for (accounts) |*acc| acc.deinit(allocator);
        allocator.free(accounts);
    }
    try runExportSourcesWithAccountList(allocator, nodes, query, accounts);
}

fn runExportSourcesWithAccountList(
    allocator: std.mem.Allocator,
    nodes: []const NodeRecord,
    query: QueryOptions,
    accounts: []const AccountEntry,
) !void {
    const output_dir = query.output_dir orelse return error.InvalidArguments;
    const meta_path = query.meta_path orelse return error.InvalidArguments;
    const format = try resolveExportSourcesFormat(query.format);

    try ensureDirExistsCompat(output_dir);

    var buckets = std.ArrayList(SourceExportBucket){};
    defer {
        for (buckets.items) |*bucket| bucket.deinit(allocator);
        buckets.deinit(allocator);
    }
    var all_jsonl = std.ArrayList(u8){};
    defer all_jsonl.deinit(allocator);

    var account_tags_buf = std.ArrayList(u8){};
    defer account_tags_buf.deinit(allocator);
    var seen_tags = std.ArrayList([]u8){};
    defer {
        for (seen_tags.items) |v| allocator.free(v);
        seen_tags.deinit(allocator);
    }

    var unbound_buf = std.ArrayList(u8){};
    defer unbound_buf.deinit(allocator);
    var seen_unbound = std.ArrayList([]u8){};
    defer {
        for (seen_unbound.items) |v| allocator.free(v);
        seen_unbound.deinit(allocator);
    }

    var long_hash_buf = std.ArrayList(u8){};
    defer long_hash_buf.deinit(allocator);
    var seen_long_hash = std.ArrayList([]u8){};
    defer {
        for (seen_long_hash.items) |v| allocator.free(v);
        seen_long_hash.deinit(allocator);
    }

    var next_sub_idx: usize = 0;
    for (nodes) |node| {
        const raw_group = if (node.group.len > 0) node.group else "null";
        const group_label = try sanitizeGroupLabelAlloc(allocator, raw_group);
        defer allocator.free(group_label);
        const physical = extractPhysicalGroupHash(raw_group, group_label);
        const bucket_key = try resolveNodeAccountBucketAlloc(allocator, node, accounts, physical);
        defer allocator.free(bucket_key);

        // Track sidecars matching nodes2files
        if (node.profile_id.len == 0) {
            var found = false;
            for (seen_unbound.items) |s| if (std.mem.eql(u8, s, bucket_key)) {
                found = true;
                break;
            };
            if (!found) {
                try seen_unbound.append(allocator, try allocator.dupe(u8, bucket_key));
                try unbound_buf.appendSlice(allocator, bucket_key);
                try unbound_buf.append(allocator, '\n');
            }
        }
        if (node.source_url_hash.len == 32) {
            var found = false;
            for (seen_long_hash.items) |s| if (std.mem.eql(u8, s, bucket_key)) {
                found = true;
                break;
            };
            if (!found) {
                try seen_long_hash.append(allocator, try allocator.dupe(u8, bucket_key));
                try long_hash_buf.appendSlice(allocator, bucket_key);
                try long_hash_buf.append(allocator, '\n');
            }
        }
        {
            const tag_pair = try std.fmt.allocPrint(allocator, "{s}\t{s}", .{ bucket_key, physical });
            var found = false;
            for (seen_tags.items) |s| if (std.mem.eql(u8, s, tag_pair)) {
                found = true;
                break;
            };
            if (!found) {
                try seen_tags.append(allocator, tag_pair);
                try account_tags_buf.appendSlice(allocator, tag_pair);
                try account_tags_buf.append(allocator, '\n');
            } else {
                allocator.free(tag_pair);
            }
        }

        // Find or create bucket
        var bucket_idx: ?usize = null;
        for (buckets.items, 0..) |b, idx| {
            if (std.mem.eql(u8, b.key, bucket_key)) {
                bucket_idx = idx;
                break;
            }
        }
        if (bucket_idx == null) {
            const is_user = std.mem.eql(u8, bucket_key, "user");
            const path = if (is_user)
                try std.fmt.allocPrint(allocator, "{s}/local_0_user.txt", .{output_dir})
            else blk: {
                next_sub_idx += 1;
                break :blk try std.fmt.allocPrint(allocator, "{s}/local_{d}_{s}.txt", .{ output_dir, next_sub_idx, bucket_key });
            };
            errdefer allocator.free(path);
            const display_label = try resolveBucketDisplayLabelAlloc(allocator, bucket_key, node, group_label, accounts);
            errdefer allocator.free(display_label);
            try buckets.append(allocator, .{
                .source = try allocator.dupe(u8, if (is_user) "user" else "subscribe"),
                .key = try allocator.dupe(u8, bucket_key),
                .label = display_label,
                .path = path,
                .count = 0,
                .content = std.ArrayList(u8){},
            });
            bucket_idx = buckets.items.len - 1;
        }

        var bucket = &buckets.items[bucket_idx.?];
        try bucket.content.appendSlice(allocator, node.raw_json);
        try bucket.content.append(allocator, '\n');
        bucket.count += 1;

        try all_jsonl.appendSlice(allocator, node.raw_json);
        try all_jsonl.append(allocator, '\n');
    }

    if (query.all_jsonl_path) |all_jsonl_path| {
        try writeFileAtomic(all_jsonl_path, all_jsonl.items);
    }
    try writeSourceBuckets(allocator, &buckets);
    try writeSourceMetaFile(allocator, meta_path, buckets.items);

    const tags_path = try std.fmt.allocPrint(allocator, "{s}/account_tags.tsv", .{output_dir});
    defer allocator.free(tags_path);
    try writeFileAtomic(tags_path, account_tags_buf.items);

    const unbound_path = try std.fmt.allocPrint(allocator, "{s}/unbound_accounts", .{output_dir});
    defer allocator.free(unbound_path);
    if (unbound_buf.items.len > 0) {
        try writeFileAtomic(unbound_path, unbound_buf.items);
    } else {
        std.fs.cwd().deleteFile(unbound_path) catch {};
    }

    const long_hash_path = try std.fmt.allocPrint(allocator, "{s}/long_hash_accounts", .{output_dir});
    defer allocator.free(long_hash_path);
    if (long_hash_buf.items.len > 0) {
        try writeFileAtomic(long_hash_path, long_hash_buf.items);
    } else {
        std.fs.cwd().deleteFile(long_hash_path) catch {};
    }

    switch (format) {
        .text => try writeSourceExportText(std.fs.File.stdout().deprecatedWriter(), buckets.items, nodes.len),
        .shell => try writeSourceExportShell(std.fs.File.stdout().deprecatedWriter(), buckets.items, nodes.len),
        .json => try writeSourceExportJson(allocator, std.fs.File.stdout().deprecatedWriter(), buckets.items, nodes.len),
        else => unreachable,
    }
}

// ============================================================================
// sync-refs: Shunt fallback, shunt rules & current/failover reference rewrite
// ============================================================================

const PlanMapRow = struct {
    same_endpoint: bool,
    old_id: []u8,
    old_identity: []u8,
    new_id: []u8,
    new_identity: []u8,

    fn matchesEndpoint(reason: []const u8) bool {
        // "primary" only hashes the source scope and display name.
        return std.mem.eql(u8, reason, "scope_secondary") or std.mem.eql(u8, reason, "profile_secondary");
    }

    fn deinit(self: *PlanMapRow, allocator: std.mem.Allocator) void {
        allocator.free(self.old_id);
        allocator.free(self.old_identity);
        allocator.free(self.new_id);
        allocator.free(self.new_identity);
    }
};

const ParsedPlanRefs = struct {
    maps: std.ArrayList(PlanMapRow) = .{},
    restored_current: ?[]u8 = null,
    restored_failover: ?[]u8 = null,
    has_current_row: bool = false,
    has_failover_row: bool = false,

    fn deinit(self: *ParsedPlanRefs, allocator: std.mem.Allocator) void {
        for (self.maps.items) |*row| row.deinit(allocator);
        self.maps.deinit(allocator);
        if (self.restored_current) |v| allocator.free(v);
        if (self.restored_failover) |v| allocator.free(v);
    }
};

fn parsePlanRefsFileAlloc(allocator: std.mem.Allocator, plan_path: []const u8) !ParsedPlanRefs {
    var result = ParsedPlanRefs{};
    errdefer result.deinit(allocator);

    const content = readFileAllocCompat(allocator, plan_path, 8 * 1024 * 1024) catch return result;
    defer allocator.free(content);

    var it = std.mem.splitScalar(u8, content, '\n');
    while (it.next()) |raw_line| {
        const line = std.mem.trimRight(u8, raw_line, "\r");
        if (line.len == 0) continue;
        var cols: [8][]const u8 = .{ "", "", "", "", "", "", "", "" };
        var col_idx: usize = 0;
        var cit = std.mem.splitScalar(u8, line, '\t');
        while (cit.next()) |c| {
            if (col_idx < cols.len) cols[col_idx] = c;
            col_idx += 1;
        }
        if (std.mem.eql(u8, cols[0], "map")) {
            // map \t kind \t old_id \t old_identity \t new_id \t new_identity
            try result.maps.append(allocator, .{
                .same_endpoint = PlanMapRow.matchesEndpoint(cols[1]),
                .old_id = try allocator.dupe(u8, cols[2]),
                .old_identity = try allocator.dupe(u8, cols[3]),
                .new_id = try allocator.dupe(u8, cols[4]),
                .new_identity = try allocator.dupe(u8, cols[5]),
            });
        } else if (std.mem.eql(u8, cols[0], "current")) {
            result.has_current_row = true;
            if (result.restored_current) |old| allocator.free(old);
            result.restored_current = try allocator.dupe(u8, cols[3]);
        } else if (std.mem.eql(u8, cols[0], "failover")) {
            result.has_failover_row = true;
            if (result.restored_failover) |old| allocator.free(old);
            result.restored_failover = try allocator.dupe(u8, cols[3]);
        }
    }
    return result;
}

const ResolvedRef = struct {
    id: []const u8,
    identity: []const u8,
};

// Never attach a fixed reference to the current owner of a recycled number.
// A map can prove the *old* identity, not the existence of its destination.
// Matches by display name or scope alone must not rotate a stable identity.
fn resolveReferenceTarget(
    nodes: []const NodeRecord,
    plan: *const ParsedPlanRefs,
    current_id: []const u8,
    current_identity: []const u8,
) ?ResolvedRef {
    const eql = std.mem.eql;
    var source: ?PlanMapRow = null;
    var conflicting = false;
    for (plan.maps.items) |row| {
        if (current_id.len == 0 or !eql(u8, row.old_id, current_id)) continue;
        if (source != null) conflicting = true;
        source = row;
    }
    const identity = if (current_identity.len != 0) current_identity else blk: {
        if (conflicting) return null;
        break :blk (source orelse return null).old_identity;
    };
    if (identity.len == 0) return null;

    var matches: usize = 0;
    var candidate: ?ResolvedRef = null;
    var exact = false;
    for (nodes) |n| {
        if (!eql(u8, n.identity, identity)) continue;
        matches += 1;
        if (eql(u8, n.id, current_id)) exact = true;
        if (exact or matches == 1) candidate = .{ .id = n.id, .identity = n.identity };
        if (exact) break;
    }
    switch (shunt_resolver.fixedStatus(exact, matches)) {
        .exact, .rebound => return candidate,
        .ambiguous => return null,
        .missing => {},
        else => unreachable,
    }

    // The legacy format can explicitly record an identity rotation when a
    // unique endpoint survives a rename. Check both pairs against their
    // respective snapshots; never trust a stale or name-only plan entry.
    const row = source orelse return null;
    if (conflicting or !row.same_endpoint or !eql(u8, row.old_identity, identity) or
        row.new_id.len == 0 or row.new_identity.len == 0) return null;
    const old_sep = std.mem.indexOfScalar(u8, identity, '_') orelse return null;
    const new_sep = std.mem.indexOfScalar(u8, row.new_identity, '_') orelse return null;
    if (identity.len == old_sep + 1 or !eql(u8, identity[old_sep + 1 ..], row.new_identity[new_sep + 1 ..])) return null;
    for (nodes) |n| {
        if (!eql(u8, n.identity, row.new_identity)) continue;
        if (candidate != null or !eql(u8, n.id, row.new_id)) return null;
        candidate = .{ .id = n.id, .identity = n.identity };
    }
    return candidate;
}

const RefNoticeItem = struct {
    ref_type: []u8,
    title: []u8,
    message: []u8,
    old_id: []u8,
    new_id: []u8,
    reason: []u8,

    fn deinit(self: *RefNoticeItem, allocator: std.mem.Allocator) void {
        allocator.free(self.ref_type);
        allocator.free(self.title);
        allocator.free(self.message);
        allocator.free(self.old_id);
        allocator.free(self.new_id);
        allocator.free(self.reason);
    }
};

fn appendRefNotice(
    allocator: std.mem.Allocator,
    notices: *std.ArrayList(RefNoticeItem),
    ref_type: []const u8,
    title: []const u8,
    message: []const u8,
    old_id: []const u8,
    new_id: []const u8,
    reason: []const u8,
) !void {
    try notices.append(allocator, .{
        .ref_type = try allocator.dupe(u8, ref_type),
        .title = try allocator.dupe(u8, title),
        .message = try allocator.dupe(u8, message),
        .old_id = try allocator.dupe(u8, old_id),
        .new_id = try allocator.dupe(u8, new_id),
        .reason = try allocator.dupe(u8, reason),
    });
}

fn jsonValueToTextAlloc(allocator: std.mem.Allocator, val: ?std.json.Value) ![]u8 {
    const v = val orelse return try allocator.dupe(u8, "");
    return switch (v) {
        .string => |s| try allocator.dupe(u8, s),
        .integer => |n| try std.fmt.allocPrint(allocator, "{d}", .{n}),
        .float => |f| try std.fmt.allocPrint(allocator, "{d}", .{f}),
        .bool => |b| try allocator.dupe(u8, if (b) "true" else "false"),
        .null => try allocator.dupe(u8, ""),
        else => try allocator.dupe(u8, ""),
    };
}

fn serializeNoticePayloadAlloc(allocator: std.mem.Allocator, notices: []const RefNoticeItem, ts_ms: u64) ![]u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const w = out.writer(allocator);
    try w.print("{{\"version\":\"1\",\"ts\":\"{d}\",\"items\":[", .{ts_ms});
    for (notices, 0..) |item, idx| {
        if (idx > 0) try w.writeAll(",");
        try w.writeAll("{\"type\":");
        try writeJsonString(w, item.ref_type);
        try w.writeAll(",\"title\":");
        try writeJsonString(w, item.title);
        try w.writeAll(",\"message\":");
        try writeJsonString(w, item.message);
        try w.writeAll(",\"old_id\":");
        try writeJsonString(w, item.old_id);
        try w.writeAll(",\"new_id\":");
        try writeJsonString(w, item.new_id);
        try w.writeAll(",\"reason\":");
        try writeJsonString(w, item.reason);
        try w.writeAll(",\"level\":\"warn\"}");
    }
    try w.writeAll("]}");
    return try out.toOwnedSlice(allocator);
}

fn rewriteShuntRulesJsonAlloc(
    allocator: std.mem.Allocator,
    rules_json: []const u8,
    nodes: []const NodeRecord,
    plan: *const ParsedPlanRefs,
    notices: *std.ArrayList(RefNoticeItem),
    unresolved_labels: *std.ArrayList([]u8),
    changed_rules: *usize,
    synced_identities: *usize,
    unresolved: *usize,
) !?[]u8 {
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const parsed = std.json.parseFromSlice(std.json.Value, arena, rules_json, .{}) catch return null;
    if (parsed.value != .array) return null;

    var any_rule_modified = false;
    for (parsed.value.array.items) |*item| {
        if (item.* != .object) continue;
        const obj = &item.object;

        const target_id = try jsonValueToTextAlloc(arena, obj.get("target_node_id"));
        const target_identity = try jsonValueToTextAlloc(arena, obj.get("target_node_identity"));
        const rule_id = try jsonValueToTextAlloc(arena, obj.get("id"));
        const remark = try jsonValueToTextAlloc(arena, obj.get("remark"));
        const preset = try jsonValueToTextAlloc(arena, obj.get("preset"));

        const label = if (remark.len > 0) remark else if (preset.len > 0) preset else rule_id;
        var desired_target: []const u8 = target_id;
        var desired_identity: []const u8 = target_identity;
        var target_changed = false;
        var identity_changed = false;

        if (std.mem.eql(u8, target_id, "DIRECT") or std.mem.eql(u8, target_id, "REJECT")) {
            if (target_identity.len > 0) {
                desired_identity = "";
                identity_changed = true;
            }
        } else {
            if (resolveReferenceTarget(nodes, plan, target_id, target_identity)) |resolved| {
                if (!std.mem.eql(u8, resolved.id, target_id)) {
                    desired_target = resolved.id;
                    target_changed = true;
                }
                if (resolved.identity.len > 0 and !std.mem.eql(u8, resolved.identity, target_identity)) {
                    desired_identity = resolved.identity;
                    identity_changed = true;
                }
            } else if (target_id.len > 0 or target_identity.len > 0) {
                try unresolved_labels.append(allocator, try allocator.dupe(u8, label));
                const msg = try std.fmt.allocPrint(allocator, "节点分流规则【{s}】的目标节点已无法恢复，请进入节点分流页面重新选择。", .{label});
                defer allocator.free(msg);
                try appendRefNotice(allocator, notices, "shunt_rule", "分流规则目标节点已失效", msg, target_id, "", "missing");
                unresolved.* += 1;
            }
        }

        if (target_changed or identity_changed) {
            try obj.put(try arena.dupe(u8, "target_node_id"), .{ .string = try arena.dupe(u8, desired_target) });
            try obj.put(try arena.dupe(u8, "target_node_identity"), .{ .string = try arena.dupe(u8, desired_identity) });
            if (target_changed) changed_rules.* += 1;
            if (identity_changed) synced_identities.* += 1;
            any_rule_modified = true;
        }
    }

    if (!any_rule_modified) return null;
    var out = std.ArrayList(u8){};
    errdefer out.deinit(allocator);
    try out.writer(allocator).print("{f}", .{std.json.fmt(parsed.value, .{})});
    return try out.toOwnedSlice(allocator);
}

fn findNodeNameById(nodes: []const NodeRecord, id: []const u8) ?[]const u8 {
    for (nodes) |n| {
        if (std.mem.eql(u8, n.id, id)) return n.name;
    }
    return null;
}

fn managedShunt(socket: []const u8) bool {
    if (!std.mem.eql(u8, socket, skipd_socket_path_default)) return false;
    std.fs.accessAbsolute("/koolshare/configs/fancyss/shunt-ledger/state.json", .{}) catch |err| return err != error.FileNotFound;
    return true;
}

fn runSyncRefs(allocator: std.mem.Allocator, state: *SchemaState, query: QueryOptions) !void {
    if (managedShunt(query.socket_path)) return std.fs.File.stdout().writeAll("skipped\n");
    var plan = if (query.plan_input) |p| try parsePlanRefsFileAlloc(allocator, p) else ParsedPlanRefs{};
    defer plan.deinit(allocator);

    var client = try SkipdClient.connect(query.socket_path);
    defer client.deinit();

    try runSyncRefsCore(allocator, &client, state, &plan, query, std.fs.File.stdout().deprecatedWriter());
}

fn runSyncRefsCore(
    allocator: std.mem.Allocator,
    client: *SkipdClient,
    state: *const SchemaState,
    plan: *const ParsedPlanRefs,
    query: QueryOptions,
    out_writer: anytype,
) !void {

    var notices = std.ArrayList(RefNoticeItem){};
    defer {
        for (notices.items) |*item| item.deinit(allocator);
        notices.deinit(allocator);
    }
    var unresolved_labels = std.ArrayList([]u8){};
    defer {
        for (unresolved_labels.items) |v| allocator.free(v);
        unresolved_labels.deinit(allocator);
    }

    var changed_default: usize = 0;
    var changed_rules: usize = 0;
    var synced_identities: usize = 0;
    var unresolved: usize = 0;

    // 1. Shunt default fallback node
    const default_target = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_shunt_default_node"));
    defer allocator.free(default_target);
    const default_identity = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_shunt_default_node_identity"));
    defer allocator.free(default_identity);

    if (std.mem.eql(u8, default_target, "DIRECT") or std.mem.eql(u8, default_target, "REJECT")) {
        if (default_identity.len > 0) {
            try client.setValue(allocator, "ss_basic_shunt_default_node_identity", "");
            changed_default += 1;
        }
    } else if (default_target.len > 0) {
        if (resolveReferenceTarget(state.nodes, plan, default_target, default_identity)) |resolved| {
            if (!std.mem.eql(u8, resolved.id, default_target)) {
                try client.setValue(allocator, "ss_basic_shunt_default_node", resolved.id);
                changed_default += 1;
            }
            if (resolved.identity.len > 0 and !std.mem.eql(u8, resolved.identity, default_identity)) {
                try client.setValue(allocator, "ss_basic_shunt_default_node_identity", resolved.identity);
                synced_identities += 1;
            }
        } else {
            try appendRefNotice(
                allocator,
                &notices,
                "shunt_default",
                "分流兜底节点已失效",
                "节点分流的兜底目标节点已无法恢复，请进入节点分流页面重新选择兜底节点。",
                default_target,
                "",
                "missing",
            );
            unresolved += 1;
        }
    }

    // 2. Shunt rules
    const rules_b64 = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_shunt_rules"));
    defer allocator.free(rules_b64);
    if (rules_b64.len > 0) {
        const rules_json = try base64DecodeOrDupAlloc(allocator, rules_b64);
        defer allocator.free(rules_json);
        if (try rewriteShuntRulesJsonAlloc(
            allocator,
            rules_json,
            state.nodes,
            plan,
            &notices,
            &unresolved_labels,
            &changed_rules,
            &synced_identities,
            &unresolved,
        )) |new_rules_json| {
            defer allocator.free(new_rules_json);
            if (!std.mem.eql(u8, new_rules_json, rules_json)) {
                const new_b64 = try base64EncodeAlloc(allocator, new_rules_json);
                defer allocator.free(new_b64);
                try client.setValue(allocator, "ss_basic_shunt_rules", new_b64);
            }
        }
    }

    // 3. Current / failover runtime change notices
    const old_cur_id = query.old_current_id orelse "";
    const old_cur_name = query.old_current_name orelse "";
    const old_fo_id = query.old_failover_id orelse "";
    const old_fo_name = query.old_failover_name orelse "";

    const restored_cur = if (plan.has_current_row) (plan.restored_current orelse "") else state.current_id;
    const restored_fo = if (plan.has_failover_row) (plan.restored_failover orelse "") else state.failover_id;

    if (old_cur_id.len > 0 and restored_cur.len > 0 and !std.mem.eql(u8, restored_cur, old_cur_id)) {
        const old_lbl = if (old_cur_name.len > 0) old_cur_name else try std.fmt.allocPrint(allocator, "ID {s}", .{old_cur_id});
        defer if (old_cur_name.len == 0) allocator.free(old_lbl);
        const new_nm = findNodeNameById(state.nodes, restored_cur) orelse "";
        const new_lbl = if (new_nm.len > 0) new_nm else try std.fmt.allocPrint(allocator, "ID {s}", .{restored_cur});
        defer if (new_nm.len == 0) allocator.free(new_lbl);
        const msg = try std.fmt.allocPrint(allocator, "原运行节点【{s}】已无法恢复，系统已切换到【{s}】。请确认当前运行节点。", .{ old_lbl, new_lbl });
        defer allocator.free(msg);
        try appendRefNotice(allocator, &notices, "current", "运行节点已调整", msg, old_cur_id, restored_cur, "fallback");
    }

    if (old_fo_id.len > 0) {
        const old_lbl = if (old_fo_name.len > 0) old_fo_name else try std.fmt.allocPrint(allocator, "ID {s}", .{old_fo_id});
        defer if (old_fo_name.len == 0) allocator.free(old_lbl);
        if (restored_fo.len > 0 and !std.mem.eql(u8, restored_fo, old_fo_id)) {
            const new_nm = findNodeNameById(state.nodes, restored_fo) orelse "";
            const new_lbl = if (new_nm.len > 0) new_nm else try std.fmt.allocPrint(allocator, "ID {s}", .{restored_fo});
            defer if (new_nm.len == 0) allocator.free(new_lbl);
            const msg = try std.fmt.allocPrint(allocator, "原故障转移节点【{s}】已无法恢复，系统已改为【{s}】。请确认故障转移配置。", .{ old_lbl, new_lbl });
            defer allocator.free(msg);
            try appendRefNotice(allocator, &notices, "failover", "故障转移节点已调整", msg, old_fo_id, restored_fo, "fallback");
        } else if (restored_fo.len == 0) {
            const msg = try std.fmt.allocPrint(allocator, "原故障转移节点【{s}】已无法恢复，当前已清空故障转移目标，请重新选择。", .{old_lbl});
            defer allocator.free(msg);
            try appendRefNotice(allocator, &notices, "failover", "故障转移节点已失效", msg, old_fo_id, "", "missing");
        }
    }

    // 4. Commit or clear reference notices in DBus
    if (notices.items.len > 0) {
        const ts_ms = nowMs();
        const notice_json = try serializeNoticePayloadAlloc(allocator, notices.items, ts_ms);
        defer allocator.free(notice_json);
        const notice_b64 = try base64EncodeAlloc(allocator, notice_json);
        defer allocator.free(notice_b64);
        var ts_buf: [32]u8 = undefined;
        const ts_str = try std.fmt.bufPrint(&ts_buf, "{d}", .{ts_ms});
        try client.setValue(allocator, "fss_data_reference_notice", notice_b64);
        try client.setValue(allocator, "fss_data_reference_notice_ts", ts_str);
    } else {
        try client.removeKey(allocator, "fss_data_reference_notice");
        try client.removeKey(allocator, "fss_data_reference_notice_ts");
    }
    try client.removeKey(allocator, "fss_reference_notice");
    try client.removeKey(allocator, "fss_reference_notice_ts");

    // 5. Emit machine-readable shell output
    for (unresolved_labels.items) |lbl| {
        try out_writer.print("unresolved_rule\t{s}\n", .{lbl});
    }
    try out_writer.print("summary\t{d}\t{d}\t{d}\t{d}\t{d}\n", .{
        changed_default,
        changed_rules,
        synced_identities,
        unresolved,
        notices.items.len,
    });
}

fn isDigitsOnly(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| {
        if (!std.ascii.isDigit(c)) return false;
    }
    return true;
}

fn writeBytesToPath(path: []const u8, bytes: []const u8) !void {
    var f = try std.fs.cwd().createFile(path, .{ .truncate = true });
    defer f.close();
    try f.writeAll(bytes);
}

fn parsedPlanRefsFromSummaryAlloc(allocator: std.mem.Allocator, summary: *const PlanSummary) !ParsedPlanRefs {
    var out = ParsedPlanRefs{};
    errdefer out.deinit(allocator);

    for (summary.mappings.items) |m| {
        try out.maps.append(allocator, .{
            .same_endpoint = PlanMapRow.matchesEndpoint(m.match_reason),
            .old_id = try allocator.dupe(u8, m.old_id),
            .old_identity = try allocator.dupe(u8, m.old_identity),
            .new_id = try allocator.dupe(u8, m.new_id),
            .new_identity = try allocator.dupe(u8, m.new_identity),
        });
    }
    out.has_current_row = true;
    out.restored_current = try allocator.dupe(u8, summary.current_after_id);
    out.has_failover_row = true;
    out.restored_failover = try allocator.dupe(u8, summary.failover_after_id);
    return out;
}

fn planSummaryAffectsShuntTargets(allocator: std.mem.Allocator, summary: *const PlanSummary, default_target: []const u8, rules_json: []const u8) bool {
    var used = std.StringHashMap(void).init(allocator);
    defer {
        var it = used.keyIterator();
        while (it.next()) |k| allocator.free(k.*);
        used.deinit();
    }
    if (default_target.len > 0 and isDigitsOnly(default_target)) {
        const dup = allocator.dupe(u8, default_target) catch return true;
        used.put(dup, {}) catch allocator.free(dup);
    }
    if (rules_json.len > 0) {
        if (std.json.parseFromSlice(std.json.Value, allocator, rules_json, .{})) |parsed| {
            defer parsed.deinit();
            if (parsed.value == .array) {
                for (parsed.value.array.items) |item| {
                    if (item != .object) continue;
                    if (item.object.get("target_node_id")) |v| {
                        if (v == .string and v.string.len > 0 and isDigitsOnly(v.string)) {
                            if (!used.contains(v.string)) {
                                const dup = allocator.dupe(u8, v.string) catch return true;
                                used.put(dup, {}) catch allocator.free(dup);
                            }
                        }
                    }
                }
            }
        } else |_| {}
    }
    if (used.count() == 0) return false;
    for (summary.updated.items) |item| {
        if (used.contains(item.id)) return true;
    }
    for (summary.removed.items) |item| {
        if (used.contains(item.id)) return true;
    }
    for (summary.mappings.items) |m| {
        if (used.contains(m.old_id) and (!std.mem.eql(u8, m.old_id, m.new_id) or !std.mem.eql(u8, m.old_identity, m.new_identity))) {
            return true;
        }
    }
    return false;
}

fn runInlineSyncRefsAfterWrite(
    allocator: std.mem.Allocator,
    state: *const SchemaState,
    summary: *const PlanSummary,
    query: QueryOptions,
) !void {
    var client = try SkipdClient.connect(query.socket_path);
    defer client.deinit();

    var out_buf = std.ArrayList(u8){};
    defer out_buf.deinit(allocator);
    const out_w = out_buf.writer(allocator);

    const mode = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_mode"));
    defer allocator.free(mode);
    const cur_changed = !std.mem.eql(u8, summary.current_before_id, summary.current_after_id) or
        !std.mem.eql(u8, summary.current_before_identity, summary.current_after_identity);
    const fo_changed = !std.mem.eql(u8, summary.failover_before_id, summary.failover_after_id) or
        !std.mem.eql(u8, summary.failover_before_identity, summary.failover_after_identity);

    var need_sync = std.mem.eql(u8, mode, "7") or cur_changed or fo_changed;
    if (!need_sync) {
        const def_target = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_shunt_default_node"));
        defer allocator.free(def_target);
        const rules_b64 = try dupOrEmpty(allocator, try client.getAlloc(allocator, "ss_basic_shunt_rules"));
        defer allocator.free(rules_b64);
        const rules_json = if (rules_b64.len > 0) try base64DecodeOrDupAlloc(allocator, rules_b64) else try allocator.dupe(u8, "");
        defer allocator.free(rules_json);
        need_sync = planSummaryAffectsShuntTargets(allocator, summary, def_target, rules_json);
    }

    if (!need_sync or managedShunt(query.socket_path)) {
        try out_w.writeAll("skipped\n");
    } else {
        var parsed_plan = try parsedPlanRefsFromSummaryAlloc(allocator, summary);
        defer parsed_plan.deinit(allocator);
        try runSyncRefsCore(allocator, &client, state, &parsed_plan, query, out_w);
    }

    if (query.refs_output) |refs_path| {
        try writeBytesToPath(refs_path, out_buf.items);
    }
}

fn jsonObjStrField(obj: std.json.ObjectMap, key: []const u8) []const u8 {
    if (obj.get(key)) |v| {
        if (v == .string) return v.string;
    }
    return "";
}

fn jsonObjIdOrNumAlloc(allocator: std.mem.Allocator, obj: std.json.ObjectMap, key: []const u8) ![]u8 {
    if (obj.get(key)) |v| {
        return switch (v) {
            .string => |s| try allocator.dupe(u8, s),
            .integer => |n| try std.fmt.allocPrint(allocator, "{d}", .{n}),
            .number_string => |s| try allocator.dupe(u8, s),
            else => try allocator.dupe(u8, ""),
        };
    }
    return try allocator.dupe(u8, "");
}

const BindRef = struct {
    id: []u8,
    created_at: []u8,
    ambiguous: bool = false,

    fn deinit(self: *BindRef, allocator: std.mem.Allocator) void {
        allocator.free(self.id);
        allocator.free(self.created_at);
    }
};

fn addUniqueBindRef(allocator: std.mem.Allocator, map: *std.StringHashMap(BindRef), key: []const u8, id: []const u8, created: []const u8) !void {
    if (key.len == 0 or id.len == 0) return;
    if (map.getPtr(key)) |existing| {
        existing.ambiguous = true;
        return;
    }
    const owned_key = try allocator.dupe(u8, key);
    errdefer allocator.free(owned_key);
    const owned_id = try allocator.dupe(u8, id);
    errdefer allocator.free(owned_id);
    const owned_created = try allocator.dupe(u8, created);
    errdefer allocator.free(owned_created);
    try map.put(owned_key, .{ .id = owned_id, .created_at = owned_created, .ambiguous = false });
}

fn lookupUniqueBindRef(map: *const std.StringHashMap(BindRef), key: []const u8) ?BindRef {
    if (key.len == 0) return null;
    const found = map.get(key) orelse return null;
    if (found.ambiguous or found.id.len == 0) return null;
    return found;
}

fn freeBindRefMap(allocator: std.mem.Allocator, map: *std.StringHashMap(BindRef)) void {
    var it = map.iterator();
    while (it.next()) |entry| {
        allocator.free(entry.key_ptr.*);
        entry.value_ptr.deinit(allocator);
    }
    map.deinit();
}

fn bindIdsJsonlAlloc(allocator: std.mem.Allocator, input_raw: []const u8, source_raw: []const u8, profile_override: ?[]const u8) ![]u8 {
    var identity_map = std.StringHashMap(BindRef).init(allocator);
    defer freeBindRefMap(allocator, &identity_map);
    var primary_map = std.StringHashMap(BindRef).init(allocator);
    defer freeBindRefMap(allocator, &primary_map);
    var profile_name_map = std.StringHashMap(BindRef).init(allocator);
    defer freeBindRefMap(allocator, &profile_name_map);
    var profile_sec_map = std.StringHashMap(BindRef).init(allocator);
    defer freeBindRefMap(allocator, &profile_sec_map);
    var scope_sec_map = std.StringHashMap(BindRef).init(allocator);
    defer freeBindRefMap(allocator, &scope_sec_map);

    var src_lines = std.mem.tokenizeAny(u8, source_raw, "\r\n");
    while (src_lines.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t");
        if (line.len == 0) continue;
        var parsed = std.json.parseFromSlice(std.json.Value, allocator, line, .{}) catch continue;
        defer parsed.deinit();
        if (parsed.value != .object) continue;
        const obj = parsed.value.object;

        const id = try jsonObjIdOrNumAlloc(allocator, obj, "_id");
        defer allocator.free(id);
        if (id.len == 0) continue;
        const created = try jsonObjIdOrNumAlloc(allocator, obj, "_created_at");
        defer allocator.free(created);

        const identity = jsonObjStrField(obj, "_identity");
        const primary = jsonObjStrField(obj, "_identity_primary");
        const secondary = jsonObjStrField(obj, "_identity_secondary");
        const name = jsonObjStrField(obj, "name");
        const scope = jsonObjStrField(obj, "_source_scope");
        const prof = if (profile_override) |po| (if (po.len > 0) po else jsonObjStrField(obj, "_profile_id")) else jsonObjStrField(obj, "_profile_id");

        try addUniqueBindRef(allocator, &identity_map, identity, id, created);
        try addUniqueBindRef(allocator, &primary_map, primary, id, created);
        if (prof.len > 0 and name.len > 0) {
            const k = try std.fmt.allocPrint(allocator, "{s}\x1f{s}", .{ prof, name });
            defer allocator.free(k);
            try addUniqueBindRef(allocator, &profile_name_map, k, id, created);
        }
        if (prof.len > 0 and secondary.len > 0) {
            const k = try std.fmt.allocPrint(allocator, "{s}\x1f{s}", .{ prof, secondary });
            defer allocator.free(k);
            try addUniqueBindRef(allocator, &profile_sec_map, k, id, created);
        }
        if (scope.len > 0 and secondary.len > 0) {
            const k = try std.fmt.allocPrint(allocator, "{s}\x1f{s}", .{ scope, secondary });
            defer allocator.free(k);
            try addUniqueBindRef(allocator, &scope_sec_map, k, id, created);
        }
    }

    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const w = out.writer(allocator);

    var in_lines = std.mem.tokenizeAny(u8, input_raw, "\r\n");
    while (in_lines.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t");
        if (line.len == 0) continue;
        var parsed = std.json.parseFromSlice(std.json.Value, allocator, line, .{}) catch {
            try w.writeAll(line);
            try w.writeAll("\n");
            continue;
        };
        defer parsed.deinit();
        if (parsed.value != .object) {
            try w.writeAll(line);
            try w.writeAll("\n");
            continue;
        }
        var obj = parsed.value.object;

        const identity = jsonObjStrField(obj, "_identity");
        const primary = jsonObjStrField(obj, "_identity_primary");
        const secondary = jsonObjStrField(obj, "_identity_secondary");
        const name = jsonObjStrField(obj, "name");
        const scope = jsonObjStrField(obj, "_source_scope");
        const prof = jsonObjStrField(obj, "_profile_id");

        var matched = lookupUniqueBindRef(&identity_map, identity);
        if (matched == null) matched = lookupUniqueBindRef(&primary_map, primary);
        if (matched == null and prof.len > 0 and name.len > 0) {
            const k = try std.fmt.allocPrint(allocator, "{s}\x1f{s}", .{ prof, name });
            defer allocator.free(k);
            matched = lookupUniqueBindRef(&profile_name_map, k);
        }
        if (matched == null and prof.len > 0 and secondary.len > 0) {
            const k = try std.fmt.allocPrint(allocator, "{s}\x1f{s}", .{ prof, secondary });
            defer allocator.free(k);
            matched = lookupUniqueBindRef(&profile_sec_map, k);
        }
        if (matched == null and scope.len > 0 and secondary.len > 0) {
            const k = try std.fmt.allocPrint(allocator, "{s}\x1f{s}", .{ scope, secondary });
            defer allocator.free(k);
            matched = lookupUniqueBindRef(&scope_sec_map, k);
        }

        if (matched) |m| {
            try obj.put("_id", .{ .string = m.id });
            if (m.created_at.len > 0) {
                if (std.fmt.parseInt(i64, m.created_at, 10)) |ts_num| {
                    try obj.put("_created_at", .{ .integer = ts_num });
                } else |_| {}
            }
            const rendered = try renderCompactJsonAlloc(allocator, .{ .object = obj });
            defer allocator.free(rendered);
            try w.writeAll(rendered);
            try w.writeAll("\n");
        } else {
            try w.writeAll(line);
            try w.writeAll("\n");
        }
    }
    return try out.toOwnedSlice(allocator);
}

fn runBindIds(allocator: std.mem.Allocator, query: QueryOptions) !void {
    const in_path = query.input orelse return error.InvalidArguments;
    const from_path = query.from_path orelse return error.InvalidArguments;
    const input_raw = try readFileAllocCompat(allocator, in_path, max_skipd_frame);
    defer allocator.free(input_raw);
    const source_raw = try readFileAllocCompat(allocator, from_path, max_skipd_frame);
    defer allocator.free(source_raw);

    const out_bytes = try bindIdsJsonlAlloc(allocator, input_raw, source_raw, query.profile_id);
    defer allocator.free(out_bytes);

    if (query.output_path) |out_path| {
        try writeBytesToPath(out_path, out_bytes);
    } else {
        try std.fs.File.stdout().writeAll(out_bytes);
    }
}

fn dedupOfflineJsonlAlloc(
    allocator: std.mem.Allocator,
    existing_nodes: []const NodeRecord,
    input_raw: []const u8,
    renamed_list: *std.ArrayList([]u8),
) ![]u8 {
    var seen_pairs = std.StringHashMap(void).init(allocator);
    defer {
        var it = seen_pairs.keyIterator();
        while (it.next()) |k| allocator.free(k.*);
        seen_pairs.deinit();
    }

    for (existing_nodes) |node| {
        const pair = try std.fmt.allocPrint(allocator, "{s}\t{s}", .{ node.name, node.identity_secondary });
        if (!seen_pairs.contains(pair)) {
            try seen_pairs.put(pair, {});
        } else {
            allocator.free(pair);
        }
    }

    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const w = out.writer(allocator);

    var salt_idx: usize = 0;
    const now_ts = nowMs();

    var lines = std.mem.tokenizeAny(u8, input_raw, "\r\n");
    while (lines.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t");
        if (line.len == 0) continue;
        var parsed = std.json.parseFromSlice(std.json.Value, allocator, line, .{}) catch {
            try w.writeAll(line);
            try w.writeAll("\n");
            continue;
        };
        defer parsed.deinit();
        if (parsed.value != .object) {
            try w.writeAll(line);
            try w.writeAll("\n");
            continue;
        }
        var obj = parsed.value.object;
        const orig_name = jsonObjStrField(obj, "name");
        const secondary = jsonObjStrField(obj, "_identity_secondary");
        const scope = blk: {
            const s = jsonObjStrField(obj, "_source_scope");
            break :blk if (s.len > 0) s else "local";
        };
        const pair = try std.fmt.allocPrint(allocator, "{s}\t{s}", .{ orig_name, secondary });

        if (!seen_pairs.contains(pair)) {
            try seen_pairs.put(pair, {});
            try w.writeAll(line);
            try w.writeAll("\n");
            continue;
        }
        allocator.free(pair);

        var new_name_owned: []u8 = undefined;
        var new_pair_owned: []u8 = undefined;
        while (true) {
            salt_idx += 1;
            const seed = try std.fmt.allocPrint(allocator, "{s}_{s}_{d}_{d}", .{ orig_name, secondary, salt_idx, now_ts });
            defer allocator.free(seed);
            const hex = try std.fmt.allocPrint(allocator, "{x:0>8}", .{posixCksum(seed)});
            defer allocator.free(hex);
            new_name_owned = try std.fmt.allocPrint(allocator, "{s}-{s}", .{ orig_name, hex[0..4] });
            new_pair_owned = try std.fmt.allocPrint(allocator, "{s}\t{s}", .{ new_name_owned, secondary });
            if (!seen_pairs.contains(new_pair_owned)) break;
            allocator.free(new_name_owned);
            allocator.free(new_pair_owned);
        }
        defer allocator.free(new_name_owned);
        try seen_pairs.put(new_pair_owned, {});

        const primary_input = try std.fmt.allocPrint(allocator, "{s}\x1f{s}", .{ scope, new_name_owned });
        defer allocator.free(primary_input);
        const new_primary = try std.fmt.allocPrint(allocator, "{x:0>8}", .{posixCksum(primary_input)});
        defer allocator.free(new_primary);
        const new_identity = if (secondary.len > 0)
            try std.fmt.allocPrint(allocator, "{s}_{s}", .{ new_primary, secondary })
        else
            try allocator.dupe(u8, new_primary);
        defer allocator.free(new_identity);

        try obj.put("name", .{ .string = new_name_owned });
        try obj.put("_identity_primary", .{ .string = new_primary });
        try obj.put("_identity", .{ .string = new_identity });

        const rendered = try renderCompactJsonAlloc(allocator, .{ .object = obj });
        defer allocator.free(rendered);
        try w.writeAll(rendered);
        try w.writeAll("\n");
        try renamed_list.append(allocator, try allocator.dupe(u8, new_name_owned));
    }
    return try out.toOwnedSlice(allocator);
}

fn runDedupOffline(allocator: std.mem.Allocator, state: *const SchemaState, query: QueryOptions) !void {
    const in_path = query.input orelse return error.InvalidArguments;
    const input_raw = try readFileAllocCompat(allocator, in_path, max_skipd_frame);
    defer allocator.free(input_raw);

    var renamed = std.ArrayList([]u8){};
    defer {
        for (renamed.items) |r| allocator.free(r);
        renamed.deinit(allocator);
    }

    const out_bytes = try dedupOfflineJsonlAlloc(allocator, state.nodes, input_raw, &renamed);
    defer allocator.free(out_bytes);

    if (query.output_path) |out_path| {
        try writeBytesToPath(out_path, out_bytes);
    } else {
        try std.fs.File.stdout().writeAll(out_bytes);
    }
    if (query.renamed_output) |ren_path| {
        var ren_buf = std.ArrayList(u8){};
        defer ren_buf.deinit(allocator);
        for (renamed.items) |name| {
            try ren_buf.appendSlice(allocator, name);
            try ren_buf.append(allocator, '\n');
        }
        try writeBytesToPath(ren_path, ren_buf.items);
    }
}

fn validateJsonlCounts(allocator: std.mem.Allocator, raw: []const u8) !struct { total: usize, numeric_ids: usize } {
    var total: usize = 0;
    var numeric_ids: usize = 0;
    var lines = std.mem.tokenizeAny(u8, raw, "\r\n");
    while (lines.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t");
        if (line.len == 0) continue;
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, line, .{});
        defer parsed.deinit();
        if (parsed.value != .object) return error.InvalidJsonDocument;
        total += 1;
        if (parsed.value.object.get("_id")) |id_val| {
            switch (id_val) {
                .string => |s| if (s.len > 0 and isDigitsOnly(s)) {
                    numeric_ids += 1;
                },
                .integer => |n| if (n >= 0) {
                    numeric_ids += 1;
                },
                else => {},
            }
        }
    }
    if (total == 0) return error.EmptyJsonl;
    return .{ .total = total, .numeric_ids = numeric_ids };
}

fn runValidateJsonl(allocator: std.mem.Allocator, query: QueryOptions) !void {
    const in_path = query.input orelse return error.InvalidArguments;
    const raw = try readFileAllocCompat(allocator, in_path, max_skipd_frame);
    defer allocator.free(raw);
    const counts = try validateJsonlCounts(allocator, raw);

    var fast_append: u8 = 0;
    if (query.check_fast_append) {
        const existing_nodes = try loadSchema2Nodes(allocator, query.socket_path);
        defer freeNodeSlice(allocator, existing_nodes);
        const new_count = if (counts.total >= counts.numeric_ids) counts.total - counts.numeric_ids else 0;
        var non_user_count: usize = 1;
        if (query.meta_path) |mp| {
            if (readFileAllocCompat(allocator, mp, max_skipd_frame)) |meta_raw| {
                defer allocator.free(meta_raw);
                non_user_count = 0;
                var ml = std.mem.tokenizeAny(u8, meta_raw, "\r\n");
                while (ml.next()) |row| {
                    var cols = std.mem.splitScalar(u8, row, '\t');
                    _ = cols.next();
                    _ = cols.next();
                    const tag = cols.next() orelse "";
                    if (tag.len > 0 and !std.mem.eql(u8, tag, "null") and !std.mem.eql(u8, tag, "user")) {
                        non_user_count += 1;
                    }
                }
            } else |_| {}
        }
        if (new_count > 0 and counts.numeric_ids == existing_nodes.len and non_user_count == 0) {
            fast_append = 1;
        }
    }

    try std.fs.File.stdout().deprecatedWriter().print("valid=1 total={d} existing={d} fast_append={d}\n", .{
        counts.total,
        counts.numeric_ids,
        fast_append,
    });
}

test "export-sources account bucketing matches nodes2files rules" {
    const a = std.testing.allocator;
    const accs_json =
        \\[{"id":"p1","hash":"abcd1111222233334444555566667777","domain":"sub1","legacy":"leg1"},
        \\ {"id":"p2","hash":"ef001111222233334444555566667777","domain":"sub2","legacy":"leg2"}]
    ;
    const accs = try parseAccountsJsonAlloc(a, accs_json);
    defer {
        for (accs) |*acc| acc.deinit(a);
        a.free(accs);
    }
    try std.testing.expectEqual(@as(usize, 2), accs.len);

    var n_user = try parseNodeRecordFromRawJson(a, "{\"_id\":\"1\",\"name\":\"Manual\",\"type\":\"0\",\"_source\":\"manual\"}");
    defer n_user.deinit(a);
    const b_user = try resolveNodeAccountBucketAlloc(a, n_user, accs, "user");
    defer a.free(b_user);
    try std.testing.expectEqualStrings("user", b_user);

    var n_prof = try parseNodeRecordFromRawJson(a, "{\"_id\":\"2\",\"name\":\"P1\",\"type\":\"0\",\"group\":\"Air1_sub1\",\"_source\":\"subscribe\",\"_profile_id\":\"p1\",\"_source_url_hash\":\"abcd\"}");
    defer n_prof.deinit(a);
    const b_prof = try resolveNodeAccountBucketAlloc(a, n_prof, accs, "sub1");
    defer a.free(b_prof);
    try std.testing.expectEqualStrings("acct-abcd1111222233334444555566667777", b_prof);

    var n_url = try parseNodeRecordFromRawJson(a, "{\"_id\":\"3\",\"name\":\"LegacyHash\",\"type\":\"0\",\"group\":\"Air2_sub2\",\"_source\":\"subscribe\",\"_source_url_hash\":\"ef00\"}");
    defer n_url.deinit(a);
    const b_url = try resolveNodeAccountBucketAlloc(a, n_url, accs, "sub2");
    defer a.free(b_url);
    try std.testing.expectEqualStrings("acct-ef001111222233334444555566667777", b_url);

    var n_inact = try parseNodeRecordFromRawJson(a, "{\"_id\":\"4\",\"name\":\"Old\",\"type\":\"0\",\"group\":\"Gone_gone\",\"_source\":\"subscribe\",\"_source_url_hash\":\"9999\"}");
    defer n_inact.deinit(a);
    const b_inact = try resolveNodeAccountBucketAlloc(a, n_inact, accs, "gone");
    defer a.free(b_inact);
    try std.testing.expectEqualStrings("inactive", b_inact);

    // Verify display label priority: alias > group > url_host
    const accs_label_json =
        \\[{"id":"p1","hash":"aaaa1111222233334444555566667777","domain":"d1","legacy":"l1","name":"精灵","url":"https://api1.0443.org.uk/sub"},
        \\ {"id":"p2","hash":"bbbb1111222233334444555566667777","domain":"d2","legacy":"l2","name":"","url":"https://sub.example.com/link"}]
    ;
    const accs_label = try parseAccountsJsonAlloc(a, accs_label_json);
    defer {
        for (accs_label) |*acc| acc.deinit(a);
        a.free(accs_label);
    }
    const l1 = try resolveBucketDisplayLabelAlloc(a, "acct-aaaa1111222233334444555566667777", n_prof, "api1.0443.org.uk", accs_label);
    defer a.free(l1);
    try std.testing.expectEqualStrings("精灵", l1);

    const l2 = try resolveBucketDisplayLabelAlloc(a, "acct-bbbb1111222233334444555566667777", n_url, "MyGroup", accs_label);
    defer a.free(l2);
    try std.testing.expectEqualStrings("MyGroup", l2);

    const l3 = try resolveBucketDisplayLabelAlloc(a, "acct-bbbb1111222233334444555566667777", n_url, "", accs_label);
    defer a.free(l3);
    try std.testing.expectEqualStrings("sub.example.com", l3);
}

test "sync-refs never guesses from a reused ID, catalog order or stale mapping" {
    const a = std.testing.allocator;
    var n3 = try parseNodeRecordFromRawJson(a, "{\"_id\":\"3\",\"type\":\"4\",\"_identity\":\"reused\"}");
    defer n3.deinit(a);
    var n6 = try parseNodeRecordFromRawJson(a, "{\"_id\":\"6\",\"type\":\"5\",\"_identity\":\"ambiguous\"}");
    defer n6.deinit(a);
    var n7 = try parseNodeRecordFromRawJson(a, "{\"_id\":\"7\",\"type\":\"4\",\"_identity\":\"moved\"}");
    defer n7.deinit(a);
    var n8 = try parseNodeRecordFromRawJson(a, "{\"_id\":\"8\",\"type\":\"4\",\"_identity\":\"ambiguous\"}");
    defer n8.deinit(a);
    const nodes = [_]NodeRecord{ n3, n6, n7, n8 };
    var plan = ParsedPlanRefs{};
    defer plan.deinit(a);
    try std.testing.expect(resolveReferenceTarget(&nodes, &plan, "3", "gone") == null);
    try std.testing.expect(resolveReferenceTarget(&nodes, &plan, "3", "") == null);
    try std.testing.expect(resolveReferenceTarget(&nodes, &plan, "3", "ambiguous") == null);
    try std.testing.expectEqualStrings("8", resolveReferenceTarget(&nodes, &plan, "8", "ambiguous").?.id);
    try std.testing.expectEqualStrings("7", resolveReferenceTarget(&nodes, &plan, "3", "moved").?.id);
    try plan.maps.append(a, .{
        .same_endpoint = false,
        .old_id = try a.dupe(u8, "3"),
        .old_identity = try a.dupe(u8, "moved"),
        .new_id = try a.dupe(u8, "7"),
        .new_identity = try a.dupe(u8, "moved"),
    });
    try std.testing.expectEqualStrings("7", resolveReferenceTarget(&nodes, &plan, "3", "").?.id);
    try std.testing.expect(resolveReferenceTarget(&nodes, &plan, "3", "gone") == null);
    try std.testing.expect(resolveReferenceTarget(nodes[0..2], &plan, "3", "moved") == null);
    // Mapping points at a different owner or collides with a second source.
    try plan.maps.append(a, .{
        .same_endpoint = false,
        .old_id = try a.dupe(u8, "3"),
        .old_identity = try a.dupe(u8, "gone"),
        .new_id = try a.dupe(u8, "3"),
        .new_identity = try a.dupe(u8, "moved"),
    });
    try std.testing.expect(resolveReferenceTarget(&nodes, &plan, "3", "") == null);
    try std.testing.expect(resolveReferenceTarget(&nodes, &plan, "3", "gone") == null);
}

test "sync-refs rewrites shunt rules and collects notices" {
    const a = std.testing.allocator;
    var n1 = try parseNodeRecordFromRawJson(a, "{\"_id\":\"20\",\"name\":\"HK-01\",\"type\":\"4\",\"_identity\":\"aaa_111\"}");
    defer n1.deinit(a);
    const nodes = [_]NodeRecord{n1};

    var plan = ParsedPlanRefs{};
    defer plan.deinit(a);
    try plan.maps.append(a, .{
        .same_endpoint = true,
        .old_id = try a.dupe(u8, "10"),
        .old_identity = try a.dupe(u8, "old_111"),
        .new_id = try a.dupe(u8, "20"),
        .new_identity = try a.dupe(u8, "aaa_111"),
    });

    const rotation = &plan.maps.items[0];
    rotation.same_endpoint = PlanMapRow.matchesEndpoint("primary");
    try std.testing.expect(resolveReferenceTarget(&nodes, &plan, "10", "old_111") == null);
    rotation.same_endpoint = PlanMapRow.matchesEndpoint("profile_name");
    try std.testing.expect(resolveReferenceTarget(&nodes, &plan, "10", "old_111") == null);
    rotation.same_endpoint = PlanMapRow.matchesEndpoint("profile_secondary");
    try std.testing.expect(resolveReferenceTarget(&nodes, &plan, "11", "old_111") == null);

    const rules_in =
        \\[{"id":"r1","remark":"AI","target_node_id":"10","target_node_identity":"old_111","extra":true},
        \\ {"id":"r2","preset":"cn","target_node_id":"DIRECT","target_node_identity":"stale_id"},
        \\ {"id":"r3","remark":"Missing","target_node_id":"99","target_node_identity":"gone_999"}]
    ;

    var notices = std.ArrayList(RefNoticeItem){};
    defer {
        for (notices.items) |*item| item.deinit(a);
        notices.deinit(a);
    }
    var unresolved_labels = std.ArrayList([]u8){};
    defer {
        for (unresolved_labels.items) |v| a.free(v);
        unresolved_labels.deinit(a);
    }
    var changed_rules: usize = 0;
    var synced_identities: usize = 0;
    var unresolved: usize = 0;

    const rewritten = (try rewriteShuntRulesJsonAlloc(
        a,
        rules_in,
        &nodes,
        &plan,
        &notices,
        &unresolved_labels,
        &changed_rules,
        &synced_identities,
        &unresolved,
    )).?;
    defer a.free(rewritten);

    try std.testing.expectEqual(@as(usize, 1), changed_rules);
    try std.testing.expectEqual(@as(usize, 2), synced_identities);
    try std.testing.expectEqual(@as(usize, 1), unresolved);
    try std.testing.expectEqual(@as(usize, 1), notices.items.len);
    try std.testing.expectEqualStrings("Missing", unresolved_labels.items[0]);
    try std.testing.expect(std.mem.indexOf(u8, rewritten, "\"target_node_id\":\"20\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, rewritten, "\"target_node_identity\":\"aaa_111\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, rewritten, "\"extra\":true") != null);

    // A second sync sees the already-moved reference and the same orphan.
    // The orphan stays discoverable; neither condition justifies a DBus SET.
    const again = try rewriteShuntRulesJsonAlloc(
        a,
        rewritten,
        &nodes,
        &plan,
        &notices,
        &unresolved_labels,
        &changed_rules,
        &synced_identities,
        &unresolved,
    );
    defer if (again) |bytes| a.free(bytes);
    try std.testing.expect(again == null);
    try std.testing.expectEqual(@as(usize, 1), changed_rules);
    try std.testing.expectEqual(@as(usize, 2), synced_identities);
    try std.testing.expectEqual(@as(usize, 2), unresolved);
    try std.testing.expectEqualStrings("Missing", unresolved_labels.items[1]);
}

test "importNodeDocument skips existing node IDs when next_id is stale" {
    const a = std.testing.allocator;
    const nodes = try a.alloc(NodeRecord, 2);
    nodes[0] = try parseNodeRecordFromRawJson(a, "{\"_id\":\"563\",\"name\":\"Old563\",\"type\":\"0\",\"server\":\"10.0.0.1\",\"port\":\"8388\",\"method\":\"aes-256-gcm\",\"password\":\"pw1\"}");
    nodes[1] = try parseNodeRecordFromRawJson(a, "{\"_id\":\"564\",\"name\":\"Old564\",\"type\":\"0\",\"server\":\"10.0.0.2\",\"port\":\"8388\",\"method\":\"aes-256-gcm\",\"password\":\"pw2\"}");
    var state = SchemaState{
        .nodes = nodes,
        .current_id = try a.dupe(u8, ""),
        .current_identity = try a.dupe(u8, ""),
        .failover_id = try a.dupe(u8, ""),
        .failover_identity = try a.dupe(u8, ""),
        .next_id = 563,
    };
    defer state.deinit(a);

    const query = QueryOptions{
        .reuse_ids = false,
        .source = "manual",
    };
    const res = try importNodeDocument(
        a,
        &state,
        "{\"name\":\"NewNode\",\"type\":\"0\",\"server\":\"10.0.0.3\",\"port\":\"8389\",\"method\":\"aes-256-gcm\",\"password\":\"pw3\"}",
        query,
        "tail",
        null,
    );
    try std.testing.expect(res == .added);
    try std.testing.expectEqual(@as(usize, 3), state.nodes.len);
    try std.testing.expectEqualStrings("563", state.nodes[0].id);
    try std.testing.expectEqualStrings("Old563", state.nodes[0].name);
    try std.testing.expectEqualStrings("564", state.nodes[1].id);
    try std.testing.expectEqualStrings("565", state.nodes[2].id);
    try std.testing.expectEqualStrings("NewNode", state.nodes[2].name);
}

test "Plan A: bindIdsJsonlAlloc matches 5-tier non-ambiguous maps and skips ambiguous" {
    const a = std.testing.allocator;
    const src =
        \\{"_id":"10","_created_at":1700000001,"name":"HK-1","_profile_id":"p1","_source_scope":"s1","_identity":"id1","type":"0"}
        \\{"_id":"11","_created_at":1700000002,"name":"JP-1","_profile_id":"p1","_source_scope":"s1","_identity_secondary":"sec_jp","type":"0"}
        \\{"_id":"12","name":"Dup","_profile_id":"p1","_identity_primary":"dup_p"}
        \\{"_id":"13","name":"Dup","_profile_id":"p1","_identity_primary":"dup_p"}
    ;
    const inp =
        \\{"name":"HK-1-renamed","_identity":"id1","type":"0"}
        \\{"name":"JP-renamed","_profile_id":"p1","_identity_secondary":"sec_jp","type":"0"}
        \\{"name":"Dup","_profile_id":"p1","_identity_primary":"dup_p","type":"0"}
    ;
    const out = try bindIdsJsonlAlloc(a, inp, src, null);
    defer a.free(out);

    var lines = std.mem.tokenizeAny(u8, out, "\r\n");
    const l1 = lines.next().?;
    const l2 = lines.next().?;
    const l3 = lines.next().?;
    try std.testing.expect(std.mem.indexOf(u8, l1, "\"_id\":\"10\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, l1, "\"_created_at\":1700000001") != null);
    try std.testing.expect(std.mem.indexOf(u8, l2, "\"_id\":\"11\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, l3, "\"_id\"") == null);
}

test "Plan A: dedupOfflineJsonlAlloc renames duplicate name+secondary and updates identity" {
    const a = std.testing.allocator;
    var existing = try parseNodeRecordFromRawJson(a, "{\"_id\":\"1\",\"name\":\"MySS\",\"type\":\"0\",\"_identity_secondary\":\"deadbeef\"}");
    defer existing.deinit(a);

    const inp =
        \\{"name":"MySS","type":"0","_source_scope":"local","_identity_primary":"11111111","_identity_secondary":"deadbeef","_identity":"11111111_deadbeef"}
        \\{"name":"FreshSS","type":"0","_source_scope":"local","_identity_primary":"22222222","_identity_secondary":"cafebabe","_identity":"22222222_cafebabe"}
    ;
    var renamed = std.ArrayList([]u8){};
    defer {
        for (renamed.items) |r| a.free(r);
        renamed.deinit(a);
    }
    const out = try dedupOfflineJsonlAlloc(a, &.{existing}, inp, &renamed);
    defer a.free(out);

    try std.testing.expectEqual(@as(usize, 1), renamed.items.len);
    try std.testing.expect(std.mem.startsWith(u8, renamed.items[0], "MySS-"));
    try std.testing.expect(std.mem.indexOf(u8, out, renamed.items[0]) != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "\"name\":\"FreshSS\"") != null);
}

test "Plan A: validateJsonlCounts validates JSON objects and counts numeric IDs" {
    const a = std.testing.allocator;
    const c = try validateJsonlCounts(a, "{\"_id\":\"1\",\"name\":\"a\"}\n{\"name\":\"b\"}\n");
    try std.testing.expectEqual(@as(usize, 2), c.total);
    try std.testing.expectEqual(@as(usize, 1), c.numeric_ids);
    try std.testing.expectError(error.InvalidJsonDocument, validateJsonlCounts(a, "[1,2,3]\n"));
    try std.testing.expectError(error.EmptyJsonl, validateJsonlCounts(a, "   \n"));
}

test "P2-3: extractDomainFromUrl and md5HexLower match shell helpers" {
    const a = std.testing.allocator;
    try std.testing.expectEqualStrings("sub.example.com", extractDomainFromUrl("https://sub.example.com:8443/api/v1?token=1"));
    try std.testing.expectEqualStrings("23.106.155.137", extractDomainFromUrl("http://23.106.155.137:18769/sub/b64"));
    const clean = try replacePercent20Alloc(a, "https://a.com/x%20y");
    defer a.free(clean);
    try std.testing.expectEqualStrings("https://a.com/x y", clean);
    const h = md5HexLower("abc");
    try std.testing.expectEqualStrings("900150983cd24fb0d6963f7d28e17f72", &h);
}

test "collectNodeDirectDomains extracts xray_xhttp_extra downloadSettings.address (#33976)" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var node = std.mem.zeroes(NodeRecord);
    node.id = try arena.dupe(u8, "1");
    node.type_id = try arena.dupe(u8, "4");
    node.server = try arena.dupe(u8, "up.example");
    node.raw_json = try arena.dupe(u8, "{\"type\":\"4\",\"server\":\"up.example\",\"xray_network\":\"xhttp\",\"xray_xhttp_extra\":\"{\\\"downloadSettings\\\":{\\\"address\\\":\\\"dl.special.example\\\",\\\"port\\\":8443}}\"}");
    var out = std.ArrayList([]const u8){};
    try collectNodeDirectDomains(arena, node, &out);
    try std.testing.expectEqual(@as(usize, 2), out.items.len);
    try std.testing.expectEqualStrings("up.example", out.items[0]);
    try std.testing.expectEqualStrings("dl.special.example", out.items[1]);
}

test "single-node tags use the stored _id, not id or the position in the list" {
    const allocator = std.testing.allocator;
    var rec = try parseNodeRecordFromRawJson(allocator,
        \\{"_id":"19","id":"1","type":"0","server":"node.example","port":"8388","method":"aes-256-gcm","password":"secret"}
    );
    defer rec.deinit(allocator);
    try std.testing.expectEqualStrings("19", rec.id);
    const cfg = WebtestRuntimeConfig{
        .linux_ver = @constCast("41"),
        .resolv_mode = @constCast("2"),
        .resolver = @constCast(""),
    };
    var result = try buildSingleXrayConfigAlloc(allocator, rec, &.{rec}, cfg, null, null);
    defer result.deinit(allocator);
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, result.config_json, .{});
    defer parsed.deinit();
    const root = parsed.value.object;
    try std.testing.expectEqualStrings("proxy19", root.get("outbounds").?.array.items[0].object.get("tag").?.string);
    try std.testing.expectEqualStrings("proxy19", root.get("routing").?.object.get("rules").?.array.items[1].object.get("outboundTag").?.string);
}

test "buildSingleXrayConfigAlloc covers SS, VMess, VLESS, Trojan, Hysteria2, and Chain" {
    const allocator = std.testing.allocator;
    const runtime_cfg = WebtestRuntimeConfig{
        .linux_ver = @constCast("41"),
        .resolv_mode = @constCast("2"),
        .resolver = @constCast(""),
    };

    // 1. Shadowsocks plain + TLS obfs
    {
        var ss = try parseNodeRecordFromRawJson(allocator, "{\"_id\":\"1\",\"type\":\"0\",\"server\":\"ss.example.com\",\"port\":\"8388\",\"method\":\"aes-256-gcm\",\"password\":\"secret\",\"ss_obfs\":\"tls\",\"ss_obfs_host\":\"cdn.example.com\"}");
        defer ss.deinit(allocator);
        var res = try buildSingleXrayConfigAlloc(allocator, ss, &.{ss}, runtime_cfg, 23555, null);
        defer res.deinit(allocator);
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, res.config_json, .{});
        defer parsed.deinit();
        const out0 = parsed.value.object.get("outbounds").?.array.items[0].object;
        try std.testing.expectEqualStrings("proxy1", out0.get("tag").?.string);
        try std.testing.expectEqualStrings("shadowsocks", out0.get("protocol").?.string);
        const api_obj = parsed.value.object.get("api").?.object;
        try std.testing.expectEqualStrings("api", api_obj.get("tag").?.string);
        const rules = parsed.value.object.get("routing").?.object.get("rules").?.array.items;
        try std.testing.expectEqual(@as(usize, 2), rules.len);
        try std.testing.expectEqualStrings("fss_default", rules[1].object.get("ruleTag").?.string);
        try std.testing.expectEqualStrings("proxy1", rules[1].object.get("outboundTag").?.string);
        const srv = out0.get("settings").?.object.get("servers").?.array.items[0].object;
        try std.testing.expectEqualStrings("127.0.0.1", srv.get("address").?.string);
        try std.testing.expectEqual(@as(i64, 23555), srv.get("port").?.integer);
        try std.testing.expect(srv.get("uot") == null);
    }

    // 2. VMess TCP HTTP header disguise
    {
        var vm = try parseNodeRecordFromRawJson(allocator, "{\"_id\":\"2\",\"type\":\"3\",\"server\":\"vm.example.com\",\"port\":\"80\",\"v2ray_uuid\":\"11111111-1111-1111-1111-111111111111\",\"v2ray_network\":\"tcp\",\"v2ray_headtype_tcp\":\"http\",\"v2ray_network_host\":\"a.example.com,b.example.com\",\"v2ray_network_path\":\"/p1\"}");
        defer vm.deinit(allocator);
        var res = try buildSingleXrayConfigAlloc(allocator, vm, &.{vm}, runtime_cfg, null, null);
        defer res.deinit(allocator);
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, res.config_json, .{});
        defer parsed.deinit();
        const out0 = parsed.value.object.get("outbounds").?.array.items[0].object;
        try std.testing.expectEqualStrings("proxy2", out0.get("tag").?.string);
        const raw = out0.get("streamSettings").?.object.get("rawSettings").?.object;
        try std.testing.expectEqualStrings("http", raw.get("header").?.object.get("type").?.string);
    }

    // 3. VLESS Reality + XHTTP extra + finalmask
    {
        var vl = try parseNodeRecordFromRawJson(allocator, "{\"_id\":\"3\",\"type\":\"4\",\"server\":\"vl.example.com\",\"port\":\"443\",\"xray_prot\":\"vless\",\"xray_uuid\":\"22222222-2222-2222-2222-222222222222\",\"xray_network\":\"xhttp\",\"xray_network_path\":\"/xh\",\"xray_network_security\":\"reality\",\"xray_network_security_sni\":\"www.microsoft.com\",\"xray_publickey\":\"pubkey123\",\"xray_shortid\":\"abcd\",\"xray_xhttp_extra\":\"{\\\"noGRPCHeader\\\":true}\"}");
        defer vl.deinit(allocator);
        var res = try buildSingleXrayConfigAlloc(allocator, vl, &.{vl}, runtime_cfg, null, null);
        defer res.deinit(allocator);
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, res.config_json, .{});
        defer parsed.deinit();
        const out0 = parsed.value.object.get("outbounds").?.array.items[0].object;
        try std.testing.expectEqualStrings("vless", out0.get("protocol").?.string);
        const xh = out0.get("streamSettings").?.object.get("xhttpSettings").?.object;
        try std.testing.expect(xh.get("extra").?.object.get("noGRPCHeader").?.bool);
    }

    // 4. Trojan WS
    {
        var tr = try parseNodeRecordFromRawJson(allocator, "{\"_id\":\"4\",\"type\":\"5\",\"server\":\"tr.example.com\",\"port\":\"443\",\"trojan_uuid\":\"pw123\",\"trojan_sni\":\"tr.example.com\",\"trojan_plugin\":\"obfs-local\",\"trojan_obfs\":\"websocket\",\"trojan_obfsuri\":\"/ws\",\"trojan_obfshost\":\"tr.example.com\"}");
        defer tr.deinit(allocator);
        var res = try buildSingleXrayConfigAlloc(allocator, tr, &.{tr}, runtime_cfg, null, null);
        defer res.deinit(allocator);
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, res.config_json, .{});
        defer parsed.deinit();
        const out0 = parsed.value.object.get("outbounds").?.array.items[0].object;
        try std.testing.expectEqualStrings("trojan", out0.get("protocol").?.string);
        try std.testing.expectEqualStrings("ws", out0.get("streamSettings").?.object.get("network").?.string);
    }

    // 5. Hysteria2 IP literal server (empty SNI) + port hopping
    {
        var hy = try parseNodeRecordFromRawJson(allocator, "{\"_id\":\"5\",\"type\":\"8\",\"server\":\"1.2.3.4\",\"port\":\"443\",\"hy2_port\":\"20000-20010\",\"hy2_pass\":\"hy2pw\",\"hy2_up\":\"50\",\"hy2_dl\":\"200\"}");
        defer hy.deinit(allocator);
        var res = try buildSingleXrayConfigAlloc(allocator, hy, &.{hy}, runtime_cfg, null, null);
        defer res.deinit(allocator);
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, res.config_json, .{});
        defer parsed.deinit();
        const out0 = parsed.value.object.get("outbounds").?.array.items[0].object;
        try std.testing.expectEqualStrings("hysteria", out0.get("protocol").?.string);
        try std.testing.expectEqual(@as(i64, 20000), out0.get("settings").?.object.get("port").?.integer);
        const tls = out0.get("streamSettings").?.object.get("tlsSettings").?.object;
        try std.testing.expectEqualStrings("", tls.get("serverName").?.string);
        const udp = out0.get("streamSettings").?.object.get("finalmask").?.object.get("udp").?.array;
        try std.testing.expectEqualStrings("udphop", udp.items[udp.items.len - 1].object.get("type").?.string);
    }

    // 6. Chain (relay + landing)
    {
        var r = try parseNodeRecordFromRawJson(allocator, "{\"_id\":\"10\",\"type\":\"5\",\"server\":\"relay.example.com\",\"port\":\"443\",\"trojan_uuid\":\"rpw\",\"trojan_sni\":\"relay.example.com\"}");
        defer r.deinit(allocator);
        var l = try parseNodeRecordFromRawJson(allocator, "{\"_id\":\"11\",\"type\":\"4\",\"server\":\"land.example.com\",\"port\":\"443\",\"xray_prot\":\"vless\",\"xray_uuid\":\"33333333-3333-3333-3333-333333333333\",\"xray_network\":\"tcp\",\"xray_network_security\":\"tls\",\"xray_network_security_sni\":\"land.example.com\"}");
        defer l.deinit(allocator);
        var ch = try parseNodeRecordFromRawJson(allocator, "{\"_id\":\"12\",\"type\":\"10\",\"chain_relay_id\":\"10\",\"chain_landing_id\":\"11\"}");
        defer ch.deinit(allocator);
        var res = try buildSingleXrayConfigAlloc(allocator, ch, &.{ r, l, ch }, runtime_cfg, null, null);
        defer res.deinit(allocator);
        try std.testing.expectEqualStrings("10", res.relay_id);
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, res.config_json, .{});
        defer parsed.deinit();
        const outs = parsed.value.object.get("outbounds").?.array;
        try std.testing.expectEqual(@as(usize, 2), outs.items.len);
        try std.testing.expectEqualStrings("proxy12", outs.items[0].object.get("tag").?.string);
        try std.testing.expectEqualStrings("proxy10", outs.items[0].object.get("streamSettings").?.object.get("sockopt").?.object.get("dialerProxy").?.string);
        try std.testing.expectEqualStrings("proxy10", outs.items[1].object.get("tag").?.string);
    }
}

fn isStrictBase64Char(ch: u8) bool {
    return (ch >= 'A' and ch <= 'Z') or (ch >= 'a' and ch <= 'z') or (ch >= '0' and ch <= '9') or ch == '+' or ch == '/' or ch == '=';
}

fn isUuidFormat(s: []const u8) bool {
    if (s.len != 36) return false;
    for (s, 0..) |ch, idx| {
        if (idx == 8 or idx == 13 or idx == 18 or idx == 23) {
            if (ch != '-') return false;
        } else {
            const is_hex = (ch >= '0' and ch <= '9') or (ch >= 'a' and ch <= 'f') or (ch >= 'A' and ch <= 'F');
            if (!is_hex) return false;
        }
    }
    return true;
}

fn decodeSecretCandidateAlloc(allocator: std.mem.Allocator, value: []const u8, require_uuid: bool) !?[]u8 {
    if (value.len == 0 or (value.len % 4) != 0) return null;
    for (value) |ch| {
        if (!isStrictBase64Char(ch)) return null;
    }
    const decoded = decodeBase64StandardAlloc(allocator, value) catch return null;
    errdefer allocator.free(decoded);
    if (decoded.len == 0 or std.mem.eql(u8, decoded, value)) {
        allocator.free(decoded);
        return null;
    }
    if (!std.unicode.utf8ValidateSlice(decoded)) {
        allocator.free(decoded);
        return null;
    }
    for (decoded) |ch| {
        if (ch < 0x20 or ch == 0x7f) {
            allocator.free(decoded);
            return null;
        }
    }
    const re_encoded = try encodeBase64StandardAlloc(allocator, decoded);
    defer allocator.free(re_encoded);
    if (!std.mem.eql(u8, re_encoded, value)) {
        allocator.free(decoded);
        return null;
    }
    if (require_uuid and !isUuidFormat(decoded)) {
        allocator.free(decoded);
        return null;
    }
    return decoded;
}

fn normalizeNodeSecretsJsonAlloc(allocator: std.mem.Allocator, raw_json: []const u8, anytls_only: bool, updated_at: u64, changed_fields_out: *usize) !?[]u8 {
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var doc = std.json.parseFromSliceLeaky(std.json.Value, arena, raw_json, .{}) catch return null;
    if (doc != .object) return null;

    var changed: usize = 0;
    if (!anytls_only) {
        const fields = [_][]const u8{ "password", "naive_pass" };
        for (fields) |f| {
            if (doc.object.get(f)) |val| {
                if (val == .string and val.string.len > 0) {
                    if (try decodeSecretCandidateAlloc(arena, val.string, false)) |decoded| {
                        try doc.object.put(f, .{ .string = decoded });
                        changed += 1;
                    }
                }
            }
        }
    }

    const is_anytls = blk: {
        const t = doc.object.get("type") orelse break :blk false;
        break :blk switch (t) {
            .string => std.mem.eql(u8, t.string, "9"),
            .integer => t.integer == 9,
            else => false,
        };
    };
    if (is_anytls) {
        if (doc.object.get("anytls_pass")) |val| {
            if (val == .string and val.string.len > 0) {
                if (try decodeSecretCandidateAlloc(arena, val.string, true)) |decoded| {
                    try doc.object.put("anytls_pass", .{ .string = decoded });
                    changed += 1;
                }
            }
        }
    }

    if (changed == 0) return null;
    changed_fields_out.* += changed;
    try doc.object.put("_b64_mode", .{ .string = "raw" });
    var cur_rev: i64 = 0;
    if (doc.object.get("_rev")) |rv| {
        cur_rev = switch (rv) {
            .integer => rv.integer,
            .string => std.fmt.parseInt(i64, rv.string, 10) catch 0,
            else => 0,
        };
    }
    try doc.object.put("_rev", .{ .integer = cur_rev + 1 });
    try doc.object.put("_updated_at", .{ .integer = @as(i64, @intCast(updated_at)) });
    return try renderCompactJsonAlloc(allocator, doc);
}

fn runNormalizeSecrets(allocator: std.mem.Allocator, query: QueryOptions) !void {
    const stdout = std.fs.File.stdout().deprecatedWriter();
    var client = try SkipdClient.connect(query.socket_path);
    defer client.deinit();

    const schema = try dupOrEmpty(allocator, try client.getAlloc(allocator, "fss_data_schema"));
    defer allocator.free(schema);
    if (!std.mem.eql(u8, schema, "2")) {
        try stdout.print("scanned=0 changed_nodes=0 changed_fields=0\n", .{});
        return;
    }

    const secret_mode = try dupOrEmpty(allocator, try client.getAlloc(allocator, "fss_data_secret_mode"));
    defer allocator.free(secret_mode);
    const effective_anytls_only = query.anytls_only or (!query.force and std.mem.eql(u8, secret_mode, "raw"));

    const nodes = try loadSchema2Nodes(allocator, query.socket_path);
    defer freeNodeSlice(allocator, nodes);

    const updated_at = nowMs();
    var changed_nodes: usize = 0;
    var changed_fields: usize = 0;
    for (nodes) |node| {
        if (try normalizeNodeSecretsJsonAlloc(allocator, node.raw_json, effective_anytls_only, updated_at, &changed_fields)) |new_json| {
            defer allocator.free(new_json);
            changed_nodes += 1;
            if (!query.dry_run) {
                const key = try std.fmt.allocPrint(allocator, "fss_node_{s}", .{node.id});
                defer allocator.free(key);
                const encoded = try encodeBase64StandardAlloc(allocator, new_json);
                defer allocator.free(encoded);
                try client.setValue(allocator, key, encoded);
            }
        }
    }

    if (!query.dry_run) {
        if (changed_nodes > 0) {
            const ts_str = try std.fmt.allocPrint(allocator, "{d}", .{updated_at});
            defer allocator.free(ts_str);
            try client.setValue(allocator, "fss_node_catalog_ts", ts_str);
            try client.setValue(allocator, "fss_node_config_ts", ts_str);
        }
        if (!effective_anytls_only) {
            try client.setValue(allocator, "fss_data_secret_mode", "raw");
        }
        try client.setValue(allocator, "fss_data_anytls_pass_raw", "1");
    }

    try stdout.print("scanned={d} changed_nodes={d} changed_fields={d}\n", .{ nodes.len, changed_nodes, changed_fields });
}

fn writeSortedCanonicalJson(writer: anytype, val: std.json.Value, allocator: std.mem.Allocator, strip_top_meta: bool) !void {
    switch (val) {
        .null => try writer.writeAll("null"),
        .bool => |b| try writer.writeAll(if (b) "true" else "false"),
        .integer => |n| try writer.print("{d}", .{n}),
        .float => |f| try writer.print("{d}", .{f}),
        .number_string => |s| try writer.writeAll(s),
        .string => |s| try writeJsonString(writer, s),
        .array => |arr| {
            try writer.writeByte('[');
            for (arr.items, 0..) |item, idx| {
                if (idx > 0) try writer.writeByte(',');
                try writeSortedCanonicalJson(writer, item, allocator, false);
            }
            try writer.writeByte(']');
        },
        .object => |obj| {
            var keys = std.ArrayList([]const u8){};
            defer keys.deinit(allocator);
            var it = obj.iterator();
            while (it.next()) |entry| {
                const k = entry.key_ptr.*;
                if (strip_top_meta) {
                    if (k.len > 0 and k[0] == '_') continue;
                    if (std.mem.eql(u8, k, "latency") or std.mem.eql(u8, k, "ping")) continue;
                }
                try keys.append(allocator, k);
            }
            std.mem.sort([]const u8, keys.items, {}, struct {
                fn lessThan(_: void, a: []const u8, b: []const u8) bool {
                    return std.mem.lessThan(u8, a, b);
                }
            }.lessThan);
            try writer.writeByte('{');
            for (keys.items, 0..) |k, idx| {
                if (idx > 0) try writer.writeByte(',');
                try writeJsonString(writer, k);
                try writer.writeByte(':');
                try writeSortedCanonicalJson(writer, obj.get(k).?, allocator, false);
            }
            try writer.writeByte('}');
        },
    }
}

fn canonicalNodeJsonForStampAlloc(allocator: std.mem.Allocator, raw_json: []const u8) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, raw_json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidJson;
    var out = std.ArrayList(u8){};
    errdefer out.deinit(allocator);
    try writeSortedCanonicalJson(out.writer(allocator), parsed.value, allocator, true);
    return try out.toOwnedSlice(allocator);
}

fn computeNodeStampAlloc(allocator: std.mem.Allocator, node: NodeRecord, all_nodes: []const NodeRecord) ![]u8 {
    const base_json = try canonicalNodeJsonForStampAlloc(allocator, node.raw_json);
    defer allocator.free(base_json);
    if (std.mem.eql(u8, node.type_id, "10")) {
        if (try resolveChainEndpoints(allocator, node, all_nodes)) |pair| {
            const r_json = try canonicalNodeJsonForStampAlloc(allocator, pair.relay.raw_json);
            defer allocator.free(r_json);
            const l_json = try canonicalNodeJsonForStampAlloc(allocator, pair.landing.raw_json);
            defer allocator.free(l_json);
            const combined = try std.fmt.allocPrint(allocator, "{s}|{s}|{s}", .{ base_json, r_json, l_json });
            defer allocator.free(combined);
            return try md5Hex32Alloc(allocator, combined);
        }
    }
    return try md5Hex32Alloc(allocator, base_json);
}

fn runNodeStamp(allocator: std.mem.Allocator, query: QueryOptions) !void {
    const stdout = std.fs.File.stdout().deprecatedWriter();
    const nodes = try loadSchema2Nodes(allocator, query.socket_path);
    defer freeNodeSlice(allocator, nodes);

    if (query.node_id) |single_id| {
        const idx = findNodeIndexById(nodes, single_id) orelse return error.NodeNotFound;
        const stamp = try computeNodeStampAlloc(allocator, nodes[idx], nodes);
        defer allocator.free(stamp);
        try stdout.print("{s}\n", .{stamp});
        return;
    }

    if (query.ids_csv) |csv| {
        var it = std.mem.splitScalar(u8, csv, ',');
        while (it.next()) |raw_id| {
            const id = std.mem.trim(u8, raw_id, " \t\r\n");
            if (id.len == 0) continue;
            const idx = findNodeIndexById(nodes, id) orelse continue;
            const stamp = try computeNodeStampAlloc(allocator, nodes[idx], nodes);
            defer allocator.free(stamp);
            try stdout.print("{s}\t{s}\n", .{ id, stamp });
        }
        return;
    }

    for (nodes) |node| {
        const stamp = try computeNodeStampAlloc(allocator, node, nodes);
        defer allocator.free(stamp);
        try stdout.print("{s}\t{s}\n", .{ node.id, stamp });
    }
}

test "normalizeNodeSecretsJsonAlloc decodes legacy base64 password and anytls UUID" {
    const allocator = std.testing.allocator;
    // "mysecret" -> "bXlzZWNyZXQ="
    var changed_fields: usize = 0;
    const out1 = (try normalizeNodeSecretsJsonAlloc(allocator, "{\"type\":\"0\",\"password\":\"bXlzZWNyZXQ=\",\"_rev\":2}", false, 123456, &changed_fields)).?;
    defer allocator.free(out1);
    try std.testing.expectEqual(@as(usize, 1), changed_fields);
    var p1 = try std.json.parseFromSlice(std.json.Value, allocator, out1, .{});
    defer p1.deinit();
    try std.testing.expectEqualStrings("mysecret", p1.value.object.get("password").?.string);
    try std.testing.expectEqualStrings("raw", p1.value.object.get("_b64_mode").?.string);
    try std.testing.expectEqual(@as(i64, 3), p1.value.object.get("_rev").?.integer);

    // Non-UUID anytls_pass must NOT be touched; valid base64 UUID must be decoded
    // "11111111-2222-3333-4444-555555555555" -> "MTExMTExMTEtMjIyMi0zMzMzLTQ0NDQtNTU1NTU1NTU1NTU1"
    var cf2: usize = 0;
    const out2 = (try normalizeNodeSecretsJsonAlloc(allocator, "{\"type\":\"9\",\"anytls_pass\":\"MTExMTExMTEtMjIyMi0zMzMzLTQ0NDQtNTU1NTU1NTU1NTU1\"}", true, 999, &cf2)).?;
    defer allocator.free(out2);
    try std.testing.expectEqual(@as(usize, 1), cf2);
    var p2 = try std.json.parseFromSlice(std.json.Value, allocator, out2, .{});
    defer p2.deinit();
    try std.testing.expectEqualStrings("11111111-2222-3333-4444-555555555555", p2.value.object.get("anytls_pass").?.string);

    // Non-UUID base64 on anytls_pass should return null
    var cf3: usize = 0;
    try std.testing.expect((try normalizeNodeSecretsJsonAlloc(allocator, "{\"type\":\"9\",\"anytls_pass\":\"bXlzZWNyZXQ=\"}", true, 999, &cf3)) == null);
}

test "computeNodeStampAlloc ignores _-prefixed and runtime fields and tracks chain endpoints" {
    const allocator = std.testing.allocator;
    var a1 = try parseNodeRecordFromRawJson(allocator, "{\"_id\":\"1\",\"type\":\"5\",\"server\":\"a.test\",\"port\":\"443\",\"_rev\":1,\"latency\":\"50\"}");
    defer a1.deinit(allocator);
    var a2 = try parseNodeRecordFromRawJson(allocator, "{\"port\":\"443\",\"server\":\"a.test\",\"type\":\"5\",\"_id\":\"1\",\"_rev\":9,\"ping\":\"12\"}");
    defer a2.deinit(allocator);
    const s1 = try computeNodeStampAlloc(allocator, a1, &.{a1});
    defer allocator.free(s1);
    const s2 = try computeNodeStampAlloc(allocator, a2, &.{a2});
    defer allocator.free(s2);
    try std.testing.expectEqualStrings(s1, s2);
    try std.testing.expectEqual(@as(usize, 32), s1.len);
}


// ============================================================================
// airport-dns-runtime & build-shunt-config (v0.1.48)
// ============================================================================

fn fileNonEmptyCompat(path: []const u8) bool {
    const file = std.fs.cwd().openFile(path, .{}) catch return false;
    defer file.close();
    var buf: [1]u8 = undefined;
    const n = file.read(&buf) catch return false;
    return n > 0;
}

fn isDomainNameStrict(host: []const u8) bool {
    if (host.len == 0) return false;
    if (std.mem.indexOfScalar(u8, host, ':') != null) return false;
    if (isIpLiteral(host)) return false;
    // Also reject naive 4-dotted-numeric strings matching ^([0-9]{1,3}\.){3}[0-9]{1,3}$
    var dot_count: usize = 0;
    var all_numeric_dots = true;
    var label_len: usize = 0;
    var label_start: usize = 0;
    for (host, 0..) |ch, idx| {
        if (ch == '.') {
            if (label_len == 0 or label_len > 63) return false;
            const first = host[label_start];
            const last = host[idx - 1];
            if (!std.ascii.isAlphanumeric(first) or !std.ascii.isAlphanumeric(last)) return false;
            if (label_len > 3) all_numeric_dots = false;
            dot_count += 1;
            label_len = 0;
            label_start = idx + 1;
        } else {
            if (!std.ascii.isAlphanumeric(ch) and ch != '-') return false;
            if (!std.ascii.isDigit(ch)) all_numeric_dots = false;
            label_len += 1;
        }
    }
    if (dot_count == 0 or label_len == 0 or label_len > 63) return false;
    const first = host[label_start];
    const last = host[host.len - 1];
    if (!std.ascii.isAlphanumeric(first) or !std.ascii.isAlphanumeric(last)) return false;
    if (label_len > 3) all_numeric_dots = false;
    if (dot_count == 3 and all_numeric_dots) return false;
    return true;
}

fn extractAirportDnsHostAlloc(allocator: std.mem.Allocator, raw_in: []const u8) !?[]u8 {
    var raw = std.mem.trim(u8, raw_in, " \t\r\n");
    if (raw.len >= 2 and raw[0] == '"' and raw[raw.len - 1] == '"') {
        raw = raw[1 .. raw.len - 1];
    } else if (raw.len >= 2 and raw[0] == '\'' and raw[raw.len - 1] == '\'') {
        raw = raw[1 .. raw.len - 1];
    }
    if (raw.len == 0) return null;
    for (raw) |c| {
        if (std.ascii.isWhitespace(c)) return null;
    }

    var proto: []const u8 = "";
    var authority: []const u8 = raw;
    if (std.mem.startsWith(u8, raw, "https://")) {
        proto = "https";
        authority = raw["https://".len..];
    } else if (std.mem.startsWith(u8, raw, "quic://")) {
        proto = "quic";
        authority = raw["quic://".len..];
    } else if (std.mem.startsWith(u8, raw, "tls://")) {
        proto = "tls";
        authority = raw["tls://".len..];
    } else if (std.mem.startsWith(u8, raw, "tcp://")) {
        proto = "tcp";
        authority = raw["tcp://".len..];
    } else if (std.mem.startsWith(u8, raw, "udp://")) {
        proto = "udp";
        authority = raw["udp://".len..];
    } else {
        // Bare IPv4[:port] has no domain host
        return null;
    }

    if (std.mem.indexOfScalar(u8, authority, '/')) |slash| {
        authority = authority[0..slash];
    }

    var host_part: []const u8 = "";
    if (std.mem.eql(u8, proto, "tls")) {
        if (std.mem.indexOfScalar(u8, authority, '@')) |at| {
            host_part = authority[0..at];
            authority = authority[at + 1 ..];
        }
    } else if (std.mem.eql(u8, proto, "https") or std.mem.eql(u8, proto, "quic")) {
        if (std.mem.lastIndexOfScalar(u8, authority, '@')) |at| {
            authority = authority[at + 1 ..];
        }
    }

    var addr: []const u8 = "";
    var port_str: []const u8 = "";
    if (authority.len > 0 and authority[0] == '[') {
        const rb = std.mem.indexOfScalar(u8, authority, ']') orelse return null;
        addr = authority[1..rb];
        if (rb + 1 < authority.len) {
            if (authority[rb + 1] != ':') return null;
            port_str = authority[rb + 2 ..];
        }
    } else {
        const first_colon = std.mem.indexOfScalar(u8, authority, ':');
        const last_colon = std.mem.lastIndexOfScalar(u8, authority, ':');
        if (first_colon != null and first_colon == last_colon) {
            addr = authority[0..first_colon.?];
            port_str = authority[first_colon.? + 1 ..];
        } else {
            addr = authority;
        }
    }
    if (addr.len == 0) return null;
    if (port_str.len > 0) {
        const port_val = std.fmt.parseUnsigned(u16, port_str, 10) catch return null;
        if (port_val == 0) return null;
    }

    if (host_part.len > 0) {
        const clean_host = std.mem.trimRight(u8, host_part, ".");
        if (!isDomainNameStrict(clean_host)) return null;
        if (!isIpLiteral(addr)) return null;
        return try allocator.dupe(u8, clean_host);
    }

    const clean_addr = std.mem.trimRight(u8, addr, ".");
    if (isDomainNameStrict(clean_addr)) {
        return try allocator.dupe(u8, clean_addr);
    }
    return null;
}

fn endsWithDotLabel(dom: []const u8, suf: []const u8) bool {
    if (dom.len <= suf.len) return false;
    return dom[dom.len - suf.len - 1] == '.' and std.mem.endsWith(u8, dom, suf);
}

fn isKeyValueConfLine(line: []const u8) bool {
    const eq = std.mem.indexOfScalar(u8, line, '=') orelse return false;
    if (eq == 0) return false;
    for (line[0..eq]) |ch| {
        if (!std.ascii.isAlphanumeric(ch) and ch != '_') return false;
    }
    return true;
}

fn clearAirportRuntimeFiles(out_dir: []const u8) void {
    var dir = std.fs.cwd().openDir(out_dir, .{ .iterate = true }) catch return;
    defer dir.close();
    var it = dir.iterate();
    while (it.next() catch null) |entry| {
        const n = entry.name;
        const should_delete =
            std.mem.eql(u8, n, "ss_node_domains_airport.txt") or
            std.mem.eql(u8, n, "ss_node_domains_airport_dns.txt") or
            std.mem.eql(u8, n, "ss_node_domains_other.txt") or
            std.mem.eql(u8, n, "ss_node_domains_airport_targets.tsv") or
            (std.mem.startsWith(u8, n, "ss_node_domains_airport_") and std.mem.endsWith(u8, n, ".txt"));
        if (should_delete) {
            dir.deleteFile(n) catch {};
        }
    }
}

fn writeSortedUniqueLinesFile(allocator: std.mem.Allocator, path: []const u8, items: []const []const u8) !bool {
    if (items.len == 0) {
        std.fs.cwd().deleteFile(path) catch {};
        return false;
    }
    const copy = try allocator.dupe([]const u8, items);
    defer allocator.free(copy);
    std.mem.sort([]const u8, copy, {}, lessThanString);

    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    var prev: ?[]const u8 = null;
    for (copy) |s| {
        if (s.len == 0) continue;
        if (prev) |p| {
            if (std.mem.eql(u8, p, s)) continue;
        }
        try out.appendSlice(allocator, s);
        try out.append(allocator, '\n');
        prev = s;
    }
    if (out.items.len == 0) {
        std.fs.cwd().deleteFile(path) catch {};
        return false;
    }
    try writeFileAtomic(path, out.items);
    return true;
}

const AirportTargetRow = struct {
    target_id: []u8,
    airport_identity: []u8,
    label: []u8,
    plan: []u8,
    domain_file: []u8,
    urls_file: []u8,
    urls: std.ArrayList([]u8),

    fn deinit(self: *AirportTargetRow, allocator: std.mem.Allocator) void {
        allocator.free(self.target_id);
        allocator.free(self.airport_identity);
        allocator.free(self.label);
        allocator.free(self.plan);
        allocator.free(self.domain_file);
        allocator.free(self.urls_file);
        for (self.urls.items) |u| allocator.free(u);
        self.urls.deinit(allocator);
    }
};

const AirportMeta = struct {
    label: []u8,
    plan: []u8,
};

fn runAirportDnsRuntime(allocator: std.mem.Allocator, query: QueryOptions) !void {
    const conf_dir = query.conf_dir orelse "/koolshare/configs/fancyss";
    const airport_domains_path = query.airport_domains_path orelse "/koolshare/configs/fancyss/node_airport_domains.txt";
    const out_dir = query.output_dir orelse "/tmp";
    const current_airport = query.current_airport orelse "";
    const stdout = std.fs.File.stdout().deprecatedWriter();
    const sep: u8 = 0x1f;

    clearAirportRuntimeFiles(out_dir);

    const index_path = try std.fmt.allocPrint(allocator, "{s}/airport_special.list", .{conf_dir});
    defer allocator.free(index_path);

    const index_content = readFileAllocCompat(allocator, index_path, 1024 * 1024) catch {
        try stdout.print("0{c}0{c}{c}{c}\n", .{ sep, sep, sep, sep });
        return;
    };
    defer allocator.free(index_content);

    const domains_content = readFileAllocCompat(allocator, airport_domains_path, 4 * 1024 * 1024) catch {
        try stdout.print("0{c}0{c}{c}{c}\n", .{ sep, sep, sep, sep });
        return;
    };
    defer allocator.free(domains_content);

    // Map airport_id -> list of domains (borrowed slices into domains_content)
    var domains_by_airport = std.StringHashMap(std.ArrayList([]const u8)).init(allocator);
    defer {
        var it = domains_by_airport.valueIterator();
        while (it.next()) |list| list.deinit(allocator);
        domains_by_airport.deinit();
    }
    {
        var lines = std.mem.splitScalar(u8, domains_content, '\n');
        while (lines.next()) |raw_line| {
            const line = std.mem.trimRight(u8, raw_line, "\r");
            if (line.len == 0) continue;
            const tab = std.mem.indexOfScalar(u8, line, '\t') orelse continue;
            const aid = line[0..tab];
            const rest = line[tab + 1 ..];
            const dom = if (std.mem.indexOfScalar(u8, rest, '\t')) |t2| rest[0..t2] else rest;
            if (aid.len == 0 or dom.len == 0) continue;
            const gop = try domains_by_airport.getOrPut(aid);
            if (!gop.found_existing) {
                gop.value_ptr.* = std.ArrayList([]const u8){};
            }
            try gop.value_ptr.append(allocator, dom);
        }
    }

    // Active identities in index order (first_active uses index order; processing uses sorted unique)
    var active_in_order = std.ArrayList([]const u8){};
    defer active_in_order.deinit(allocator);
    var active_set = std.StringHashMap(void).init(allocator);
    defer active_set.deinit();
    {
        var lines = std.mem.splitScalar(u8, index_content, '\n');
        while (lines.next()) |raw_line| {
            const line = std.mem.trim(u8, raw_line, " \t\r\n");
            if (line.len == 0 or line[0] == '#') continue;
            if (!domains_by_airport.contains(line)) continue;
            const conf_path = try std.fmt.allocPrint(allocator, "{s}/{s}.conf", .{ conf_dir, line });
            defer allocator.free(conf_path);
            if (!fileExists(conf_path)) continue;
            if (!active_set.contains(line)) {
                try active_set.put(line, {});
                try active_in_order.append(allocator, line);
            }
        }
    }

    if (active_in_order.items.len == 0) {
        try stdout.print("0{c}0{c}{c}{c}\n", .{ sep, sep, sep, sep });
        return;
    }

    var other_domains = std.ArrayList([]const u8){};
    defer other_domains.deinit(allocator);
    var airport_all_domains = std.ArrayList([]const u8){};
    defer airport_all_domains.deinit(allocator);

    // Non-active airport domains go directly to other_domains
    {
        var it = domains_by_airport.iterator();
        while (it.next()) |entry| {
            if (!active_set.contains(entry.key_ptr.*)) {
                for (entry.value_ptr.items) |dom| {
                    try other_domains.append(allocator, dom);
                }
            }
        }
    }

    const active_sorted = try allocator.dupe([]const u8, active_in_order.items);
    defer allocator.free(active_sorted);
    std.mem.sort([]const u8, active_sorted, {}, lessThanString);

    var metas = std.StringHashMap(AirportMeta).init(allocator);
    defer {
        var it = metas.valueIterator();
        while (it.next()) |m| {
            allocator.free(m.label);
            allocator.free(m.plan);
        }
        metas.deinit();
    }

    var targets = std.ArrayList(AirportTargetRow){};
    defer {
        for (targets.items) |*t| t.deinit(allocator);
        targets.deinit(allocator);
    }

    for (active_sorted) |aid| {
        const conf_path = try std.fmt.allocPrint(allocator, "{s}/{s}.conf", .{ conf_dir, aid });
        defer allocator.free(conf_path);
        const conf_content = readFileAllocCompat(allocator, conf_path, 1024 * 1024) catch continue;
        defer allocator.free(conf_content);

        var conf_label: []const u8 = "";
        var conf_plan: []const u8 = "";
        var default_urls = std.ArrayList([]const u8){};
        defer default_urls.deinit(allocator);

        const PolicyPat = struct {
            pat_lower: []u8,
            urls: std.ArrayList([]u8),
        };
        var pol_pats = std.ArrayList(PolicyPat){};
        defer {
            for (pol_pats.items) |*pp| {
                allocator.free(pp.pat_lower);
                for (pp.urls.items) |u| allocator.free(u);
                pp.urls.deinit(allocator);
            }
            pol_pats.deinit(allocator);
        }
        var pat_index = std.StringHashMap(usize).init(allocator);
        defer pat_index.deinit();

        var lines = std.mem.splitScalar(u8, conf_content, '\n');
        while (lines.next()) |raw_line| {
            const line = std.mem.trimRight(u8, raw_line, "\r");
            const trimmed = std.mem.trim(u8, line, " \t");
            if (trimmed.len == 0 or trimmed[0] == '#') continue;
            if (std.mem.startsWith(u8, line, "airport_label=")) {
                if (conf_label.len == 0) conf_label = line["airport_label=".len..];
                continue;
            }
            if (std.mem.startsWith(u8, line, "preferred_dns_plan=")) {
                if (conf_plan.len == 0) conf_plan = line["preferred_dns_plan=".len..];
                continue;
            }
            if (std.mem.startsWith(u8, line, "policy=")) {
                const pol = line["policy=".len..];
                const bar = std.mem.indexOfScalar(u8, pol, '|') orelse continue;
                if (bar == 0) continue;
                const pat_raw = pol[0..bar];
                const url_raw = pol[bar + 1 ..];
                if (pat_raw.len == 0 or url_raw.len == 0) continue;
                const pat_lower = try std.ascii.allocLowerString(allocator, pat_raw);
                if (pat_index.get(pat_lower)) |pidx| {
                    allocator.free(pat_lower);
                    var dup = false;
                    for (pol_pats.items[pidx].urls.items) |existing| {
                        if (std.mem.eql(u8, existing, url_raw)) {
                            dup = true;
                            break;
                        }
                    }
                    if (!dup) {
                        try pol_pats.items[pidx].urls.append(allocator, try allocator.dupe(u8, url_raw));
                    }
                } else {
                    const pidx = pol_pats.items.len;
                    var ulist = std.ArrayList([]u8){};
                    try ulist.append(allocator, try allocator.dupe(u8, url_raw));
                    try pol_pats.append(allocator, .{ .pat_lower = pat_lower, .urls = ulist });
                    try pat_index.put(pol_pats.items[pidx].pat_lower, pidx);
                }
                continue;
            }
            if (isKeyValueConfLine(line)) continue;
            try default_urls.append(allocator, line);
        }

        const eff_label = if (conf_label.len > 0) conf_label else aid;
        const eff_plan = if (conf_plan.len > 0) conf_plan else "smartdns";
        try metas.put(aid, .{
            .label = try allocator.dupe(u8, eff_label),
            .plan = try allocator.dupe(u8, eff_plan),
        });

        const default_urls_file = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_urls_{s}.txt", .{ out_dir, aid });
        defer allocator.free(default_urls_file);
        const default_domain_file = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_{s}.txt", .{ out_dir, aid });
        defer allocator.free(default_domain_file);

        const has_default_urls = try writeSortedUniqueLinesFile(allocator, default_urls_file, default_urls.items);
        const raw_doms = domains_by_airport.get(aid).?.items;
        // Deduplicate & sort airport domains
        const sorted_doms_buf = try allocator.dupe([]const u8, raw_doms);
        defer allocator.free(sorted_doms_buf);
        std.mem.sort([]const u8, sorted_doms_buf, {}, lessThanString);
        var unique_doms = std.ArrayList([]const u8){};
        defer unique_doms.deinit(allocator);
        for (sorted_doms_buf) |d| {
            if (unique_doms.items.len > 0 and std.mem.eql(u8, unique_doms.items[unique_doms.items.len - 1], d)) continue;
            try unique_doms.append(allocator, d);
        }

        if (pol_pats.items.len == 0) {
            if (has_default_urls and unique_doms.items.len > 0) {
                _ = try writeSortedUniqueLinesFile(allocator, default_domain_file, unique_doms.items);
                for (unique_doms.items) |d| try airport_all_domains.append(allocator, d);
                var row_urls = std.ArrayList([]u8){};
                for (default_urls.items) |u| try row_urls.append(allocator, try allocator.dupe(u8, u));
                try targets.append(allocator, .{
                    .target_id = try allocator.dupe(u8, aid),
                    .airport_identity = try allocator.dupe(u8, aid),
                    .label = try allocator.dupe(u8, eff_label),
                    .plan = try allocator.dupe(u8, eff_plan),
                    .domain_file = try allocator.dupe(u8, default_domain_file),
                    .urls_file = try allocator.dupe(u8, default_urls_file),
                    .urls = row_urls,
                });
            } else {
                std.fs.cwd().deleteFile(default_urls_file) catch {};
                std.fs.cwd().deleteFile(default_domain_file) catch {};
                for (unique_doms.items) |d| try other_domains.append(allocator, d);
            }
        } else {
            // Group patterns by identical \n-joined URL signature (1-based group index p1, p2...)
            const PolicyGroup = struct {
                sig: []u8,
                urls: []const []u8,
                domains: std.ArrayList([]const u8),
            };
            var groups = std.ArrayList(PolicyGroup){};
            defer {
                for (groups.items) |*g| {
                    allocator.free(g.sig);
                    g.domains.deinit(allocator);
                }
                groups.deinit(allocator);
            }
            var sig_to_grp = std.StringHashMap(usize).init(allocator);
            defer sig_to_grp.deinit();
            var pat_grp = try allocator.alloc(usize, pol_pats.items.len);
            defer allocator.free(pat_grp);

            for (pol_pats.items, 0..) |pp, pi| {
                var sig_buf = std.ArrayList(u8){};
                defer sig_buf.deinit(allocator);
                for (pp.urls.items, 0..) |u, ui| {
                    if (ui > 0) try sig_buf.append(allocator, '\n');
                    try sig_buf.appendSlice(allocator, u);
                }
                if (sig_to_grp.get(sig_buf.items)) |gidx| {
                    pat_grp[pi] = gidx;
                } else {
                    const gidx = groups.items.len;
                    const sig_owned = try allocator.dupe(u8, sig_buf.items);
                    try groups.append(allocator, .{
                        .sig = sig_owned,
                        .urls = pp.urls.items,
                        .domains = std.ArrayList([]const u8){},
                    });
                    try sig_to_grp.put(sig_owned, gidx);
                    pat_grp[pi] = gidx;
                }
            }

            var def_doms = std.ArrayList([]const u8){};
            defer def_doms.deinit(allocator);

            for (unique_doms.items) |orig_dom| {
                const dom_lower = try std.ascii.allocLowerString(allocator, orig_dom);
                defer allocator.free(dom_lower);
                var best_score: usize = 0;
                var best_grp: ?usize = null;
                for (pol_pats.items, 0..) |pp, pi| {
                    const p = pp.pat_lower;
                    var sc: usize = 0;
                    if (std.mem.startsWith(u8, p, "+.")) {
                        const suf = p[2..];
                        if (std.mem.eql(u8, dom_lower, suf) or endsWithDotLabel(dom_lower, suf)) {
                            sc = 1000 + suf.len;
                        }
                    } else if (std.mem.startsWith(u8, p, "*.")) {
                        const suf = p[2..];
                        if (endsWithDotLabel(dom_lower, suf)) {
                            const prefix = dom_lower[0 .. dom_lower.len - suf.len - 1];
                            if (std.mem.indexOfScalar(u8, prefix, '.') == null) {
                                sc = 1000 + suf.len;
                            }
                        }
                    } else if (std.mem.startsWith(u8, p, ".")) {
                        const suf = p[1..];
                        if (endsWithDotLabel(dom_lower, suf)) {
                            sc = 1000 + suf.len;
                        }
                    } else {
                        if (std.mem.eql(u8, dom_lower, p)) {
                            sc = 2000 + p.len;
                        }
                    }
                    if (sc > best_score) {
                        best_score = sc;
                        best_grp = pat_grp[pi];
                    }
                }
                if (best_grp) |gidx| {
                    try groups.items[gidx].domains.append(allocator, orig_dom);
                } else if (has_default_urls) {
                    try def_doms.append(allocator, orig_dom);
                } else {
                    try other_domains.append(allocator, orig_dom);
                }
            }

            if (has_default_urls and def_doms.items.len > 0) {
                _ = try writeSortedUniqueLinesFile(allocator, default_domain_file, def_doms.items);
                for (def_doms.items) |d| try airport_all_domains.append(allocator, d);
                var row_urls = std.ArrayList([]u8){};
                for (default_urls.items) |u| try row_urls.append(allocator, try allocator.dupe(u8, u));
                try targets.append(allocator, .{
                    .target_id = try allocator.dupe(u8, aid),
                    .airport_identity = try allocator.dupe(u8, aid),
                    .label = try allocator.dupe(u8, eff_label),
                    .plan = try allocator.dupe(u8, eff_plan),
                    .domain_file = try allocator.dupe(u8, default_domain_file),
                    .urls_file = try allocator.dupe(u8, default_urls_file),
                    .urls = row_urls,
                });
            } else {
                std.fs.cwd().deleteFile(default_domain_file) catch {};
                if (!has_default_urls) std.fs.cwd().deleteFile(default_urls_file) catch {};
            }

            for (groups.items, 0..) |g, gi| {
                if (g.domains.items.len == 0) continue;
                const gnum = gi + 1;
                const tid = try std.fmt.allocPrint(allocator, "{s}_p{d}", .{ aid, gnum });
                defer allocator.free(tid);
                const d_file = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_{s}_p{d}.txt", .{ out_dir, aid, gnum });
                defer allocator.free(d_file);
                const u_file = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_urls_{s}_p{d}.txt", .{ out_dir, aid, gnum });
                defer allocator.free(u_file);

                const u_blob = try std.fmt.allocPrint(allocator, "{s}\n", .{g.sig});
                defer allocator.free(u_blob);
                try writeFileAtomic(u_file, u_blob);
                _ = try writeSortedUniqueLinesFile(allocator, d_file, g.domains.items);
                for (g.domains.items) |d| try airport_all_domains.append(allocator, d);

                var row_urls = std.ArrayList([]u8){};
                for (g.urls) |u| try row_urls.append(allocator, try allocator.dupe(u8, u));
                try targets.append(allocator, .{
                    .target_id = try allocator.dupe(u8, tid),
                    .airport_identity = try allocator.dupe(u8, aid),
                    .label = try allocator.dupe(u8, eff_label),
                    .plan = try allocator.dupe(u8, eff_plan),
                    .domain_file = try allocator.dupe(u8, d_file),
                    .urls_file = try allocator.dupe(u8, u_file),
                    .urls = row_urls,
                });
            }
        }
    }

    const targets_path = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_targets.tsv", .{out_dir});
    defer allocator.free(targets_path);
    const airport_path = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport.txt", .{out_dir});
    defer allocator.free(airport_path);
    const other_path = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_other.txt", .{out_dir});
    defer allocator.free(other_path);
    const dns_all_path = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_dns.txt", .{out_dir});
    defer allocator.free(dns_all_path);

    _ = try writeSortedUniqueLinesFile(allocator, airport_path, airport_all_domains.items);
    _ = try writeSortedUniqueLinesFile(allocator, other_path, other_domains.items);

    if (targets.items.len == 0) {
        std.fs.cwd().deleteFile(targets_path) catch {};
        std.fs.cwd().deleteFile(dns_all_path) catch {};
        try stdout.print("0{c}0{c}{c}{c}\n", .{ sep, sep, sep, sep });
        return;
    }

    {
        var tbuf = std.ArrayList(u8){};
        defer tbuf.deinit(allocator);
        const tw = tbuf.writer(allocator);
        for (targets.items) |t| {
            try tw.print("{s}{c}{s}{c}{s}{c}{s}{c}{s}{c}{s}\n", .{
                t.target_id, sep, t.airport_identity, sep, t.label, sep, t.plan, sep, t.domain_file, sep, t.urls_file,
            });
        }
        try writeFileAtomic(targets_path, tbuf.items);
    }

    // Write ss_node_domains_airport_dns.txt and per-airport ss_node_domains_airport_dns_<id>.txt
    var all_dns_hosts = std.ArrayList([]u8){};
    defer {
        for (all_dns_hosts.items) |h| allocator.free(h);
        all_dns_hosts.deinit(allocator);
    }
    for (active_sorted) |aid| {
        var per_hosts = std.ArrayList([]u8){};
        defer {
            for (per_hosts.items) |h| allocator.free(h);
            per_hosts.deinit(allocator);
        }
        for (targets.items) |t| {
            if (!std.mem.eql(u8, t.airport_identity, aid)) continue;
            for (t.urls.items) |u| {
                if (try extractAirportDnsHostAlloc(allocator, u)) |h| {
                    try per_hosts.append(allocator, h);
                    try all_dns_hosts.append(allocator, try allocator.dupe(u8, h));
                }
            }
        }
        const per_dns_path = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_dns_{s}.txt", .{ out_dir, aid });
        defer allocator.free(per_dns_path);
        const per_slices = try allocator.alloc([]const u8, per_hosts.items.len);
        defer allocator.free(per_slices);
        for (per_hosts.items, 0..) |h, i| per_slices[i] = h;
        _ = try writeSortedUniqueLinesFile(allocator, per_dns_path, per_slices);
    }
    {
        const all_slices = try allocator.alloc([]const u8, all_dns_hosts.items.len);
        defer allocator.free(all_slices);
        for (all_dns_hosts.items, 0..) |h, i| all_slices[i] = h;
        _ = try writeSortedUniqueLinesFile(allocator, dns_all_path, all_slices);
    }

    var matched: u8 = '0';
    var chosen_id: []const u8 = active_in_order.items[0];
    if (current_airport.len > 0 and active_set.contains(current_airport)) {
        matched = '1';
        chosen_id = current_airport;
    }
    const chosen_meta = metas.get(chosen_id);
    const out_label = if (chosen_meta) |m| m.label else chosen_id;
    const out_plan = if (chosen_meta) |m| m.plan else "smartdns";
    try stdout.print("1{c}{c}{c}{s}{c}{s}{c}{s}\n", .{ sep, matched, sep, chosen_id, sep, out_label, sep, out_plan });
}

fn isValidWblistDomain(d: []const u8) bool {
    if (d.len == 0) return false;
    var dots: usize = 0;
    var label_len: usize = 0;
    for (d) |ch| {
        if (ch == '.') {
            if (label_len == 0) return false;
            dots += 1;
            label_len = 0;
        } else {
            if (!((ch >= 'a' and ch <= 'z') or (ch >= '0' and ch <= '9') or ch == '-')) return false;
            label_len += 1;
        }
    }
    return dots >= 1 and label_len > 0;
}

fn isValidWblistIpEntry(tok: []const u8) bool {
    if (tok.len == 0) return false;
    if (std.mem.indexOfScalar(u8, tok, '/')) |slash| {
        if (std.mem.indexOfScalar(u8, tok[slash + 1 ..], '/') != null) return false;
        const addr = tok[0..slash];
        const mask_s = tok[slash + 1 ..];
        if (mask_s.len == 0) return false;
        const mask = std.fmt.parseUnsigned(u16, mask_s, 10) catch return false;
        if (std.mem.indexOfScalar(u8, addr, ':') != null) {
            return ip_address.isValidIpv6Strict(addr) and mask >= 1 and mask <= 128;
        }
        return ip_address.isValidIpv4Strict(addr) and mask >= 1 and mask <= 32;
    }
    if (std.mem.indexOfScalar(u8, tok, ':') != null) {
        return ip_address.isValidIpv6Strict(tok);
    }
    return ip_address.isValidIpv4Strict(tok);
}

fn stripWblistIpBracketsAlloc(allocator: std.mem.Allocator, tok: []const u8) ![]u8 {
    if (tok.len >= 3 and tok[0] == '[') {
        if (std.mem.indexOfScalar(u8, tok, ']')) |rb| {
            const after = tok[rb + 1 ..];
            if (after.len == 0 or (after[0] == '/' and after.len > 1)) {
                return try std.fmt.allocPrint(allocator, "{s}{s}", .{ tok[1..rb], after });
            }
        }
    }
    return try allocator.dupe(u8, tok);
}

fn parseWblistDomainsAlloc(allocator: std.mem.Allocator, b64_val: []const u8, out: *std.ArrayList([]u8)) !void {
    if (b64_val.len == 0) return;
    const decoded = decodeBase64SmartAlloc(allocator, b64_val) catch return;
    defer allocator.free(decoded);
    var lines = std.mem.splitScalar(u8, decoded, '\n');
    while (lines.next()) |raw_line| {
        var line = std.mem.trimRight(u8, raw_line, "\r");
        if (std.mem.indexOfScalar(u8, line, '#')) |hash| line = line[0..hash];
        var toks = std.mem.tokenizeAny(u8, line, " \t");
        while (toks.next()) |tok| {
            const lower = try std.ascii.allocLowerString(allocator, tok);
            defer allocator.free(lower);
            const stripped = std.mem.trimLeft(u8, lower, "*.");
            if (isValidWblistDomain(stripped)) {
                try out.append(allocator, try std.fmt.allocPrint(allocator, "domain:{s}", .{stripped}));
            }
        }
    }
}

fn parseWblistIpsAlloc(allocator: std.mem.Allocator, b64_val: []const u8, out: *std.ArrayList([]u8)) !void {
    if (b64_val.len == 0) return;
    const decoded = decodeBase64SmartAlloc(allocator, b64_val) catch return;
    defer allocator.free(decoded);
    var lines = std.mem.splitScalar(u8, decoded, '\n');
    while (lines.next()) |raw_line| {
        var line = std.mem.trimRight(u8, raw_line, "\r");
        if (std.mem.indexOfScalar(u8, line, '#')) |hash| line = line[0..hash];
        var toks = std.mem.tokenizeAny(u8, line, " \t,;");
        while (toks.next()) |tok| {
            const lower = try std.ascii.allocLowerString(allocator, tok);
            defer allocator.free(lower);
            const clean = try stripWblistIpBracketsAlloc(allocator, lower);
            defer allocator.free(clean);
            if (isValidWblistIpEntry(clean)) {
                try out.append(allocator, try allocator.dupe(u8, clean));
            }
        }
    }
}

fn shuntTargetOutboundTagAlloc(allocator: std.mem.Allocator, target_id: []const u8) ![]u8 {
    if (std.ascii.eqlIgnoreCase(target_id, "DIRECT")) return try allocator.dupe(u8, "direct");
    if (std.ascii.eqlIgnoreCase(target_id, "REJECT")) return try allocator.dupe(u8, "reject");
    return try std.fmt.allocPrint(allocator, "proxy{s}", .{target_id});
}

fn writeSortedUniqueJsonStringArray(allocator: std.mem.Allocator, writer: anytype, items: []const []const u8) !usize {
    const copy = try allocator.dupe([]const u8, items);
    defer allocator.free(copy);
    std.mem.sort([]const u8, copy, {}, lessThanString);
    try writer.writeByte('[');
    var prev: ?[]const u8 = null;
    var count: usize = 0;
    for (copy) |s| {
        if (s.len == 0) continue;
        if (prev) |p| {
            if (std.mem.eql(u8, p, s)) continue;
        }
        if (count > 0) try writer.writeByte(',');
        try writeJsonString(writer, s);
        prev = s;
        count += 1;
    }
    try writer.writeByte(']');
    return count;
}

fn shuntArtifactsReadyForIds(allocator: std.mem.Allocator, artifact_dir: []const u8, ids: []const []const u8, expected_config_ts: []const u8) bool {
    const meta_path = std.fmt.allocPrint(allocator, "{s}/cache.meta", .{artifact_dir}) catch return false;
    defer allocator.free(meta_path);
    const meta_content = readFileAllocCompat(allocator, meta_path, 256 * 1024) catch return false;
    defer allocator.free(meta_content);

    var rev_ok = false;
    var ts_ok = (expected_config_ts.len == 0 or std.mem.eql(u8, expected_config_ts, "0"));
    var lines = std.mem.splitScalar(u8, meta_content, '\n');
    while (lines.next()) |raw| {
        const line = std.mem.trim(u8, raw, " \t\r");
        if (std.mem.startsWith(u8, line, "gen_rev=")) {
            if (std.mem.eql(u8, line["gen_rev=".len..], shunt_cache_gen_rev)) rev_ok = true;
        } else if (!ts_ok and std.mem.startsWith(u8, line, "node_config_ts=")) {
            if (std.mem.eql(u8, line["node_config_ts=".len..], expected_config_ts)) ts_ok = true;
        }
    }
    if (!rev_ok or !ts_ok) return false;

    for (ids) |id| {
        const out_path = std.fmt.allocPrint(allocator, "{s}/nodes/{s}_outbounds.json", .{ artifact_dir, id }) catch return false;
        defer allocator.free(out_path);
        if (!fileNonEmptyCompat(out_path)) return false;
    }
    return true;
}

fn readNonEmptyLinesAlloc(allocator: std.mem.Allocator, path: []const u8) !std.ArrayList([]u8) {
    var result = std.ArrayList([]u8){};
    const content = readFileAllocCompat(allocator, path, 4 * 1024 * 1024) catch return result;
    defer allocator.free(content);
    var it = std.mem.splitScalar(u8, content, '\n');
    while (it.next()) |raw| {
        const line = std.mem.trimRight(u8, raw, "\r");
        if (std.mem.trim(u8, line, " \t").len == 0) continue;
        try result.append(allocator, try allocator.dupe(u8, line));
    }
    return result;
}

fn resetDirEmpty(path: []const u8) !void {
    if (std.fs.cwd().openDir(path, .{ .iterate = true })) |dir_const| {
        var dir = dir_const;
        defer dir.close();
        var it = dir.iterate();
        while (it.next() catch null) |entry| {
            dir.deleteFile(entry.name) catch {};
        }
    } else |_| {
        try ensureDirExistsCompat(path);
    }
}

fn writeNormalizedOutboundFragmentAlloc(allocator: std.mem.Allocator, writer: anytype, raw_fragment: []const u8) !void {
    const trimmed = std.mem.trim(u8, raw_fragment, " \t\r\n");
    if (std.mem.indexOf(u8, trimmed, "\"uot\"") == null and std.mem.indexOf(u8, trimmed, "\"udpHop\"") == null) {
        try writer.writeAll(trimmed);
        return;
    }
    // Wrap fragment (which may contain multiple comma-separated outbound objects) into a JSON array, normalize each
    const wrapped = try std.fmt.allocPrint(allocator, "[{s}]", .{trimmed});
    defer allocator.free(wrapped);
    var parsed = std.json.parseFromSlice(std.json.Value, allocator, wrapped, .{}) catch {
        try writer.writeAll(trimmed);
        return;
    };
    defer parsed.deinit();
    if (parsed.value != .array) {
        try writer.writeAll(trimmed);
        return;
    }
    for (parsed.value.array.items, 0..) |*item, idx| {
        try normalizeRuntimeOutboundValue(parsed.arena.allocator(), item, false);
        if (idx > 0) try writer.writeAll(",\n");
        const rendered = try std.json.Stringify.valueAlloc(allocator, item.*, .{});
        defer allocator.free(rendered);
        try writer.writeAll(rendered);
    }
}

fn runBuildShuntConfig(allocator: std.mem.Allocator, query: QueryOptions) !void {
    const current_id = query.node_id orelse return error.InvalidArguments;
    const output_path = query.output_path orelse return error.InvalidArguments;
    const runtime_dir = query.runtime_dir orelse "/tmp/fancyss_shunt";
    const backend = query.backend orelse "geodata";
    const presets_file = query.presets_file orelse "/koolshare/ss/rules_ng2/meta/presets.json";
    const anytls_conf = query.anytls_conf orelse "/tmp/anytls_shunt.json";
    const arch_label = query.arch_label orelse "32位";
    const tuic_limit: usize = if (query.tuic_limit) |s| (std.fmt.parseUnsigned(usize, s, 10) catch 0) else 0;
    const ssr_limit: usize = if (query.ssr_limit) |s| (std.fmt.parseUnsigned(usize, s, 10) catch 0) else 0;
    const default_target_in = query.default_target orelse current_id;
    const eff_default_target = if (default_target_in.len > 0) default_target_in else current_id;
    const default_is_special = std.ascii.eqlIgnoreCase(eff_default_target, "DIRECT") or std.ascii.eqlIgnoreCase(eff_default_target, "REJECT");

    const stdout = std.fs.File.stdout().deprecatedWriter();
    const stderr = std.fs.File.stderr().deprecatedWriter();

    const artifact_dir = try std.fmt.allocPrint(allocator, "{s}/runtime_artifacts", .{runtime_dir});
    defer allocator.free(artifact_dir);
    const outbound_dir = try std.fmt.allocPrint(allocator, "{s}/outbounds", .{runtime_dir});
    defer allocator.free(outbound_dir);
    const active_file = try std.fmt.allocPrint(allocator, "{s}/active_rules.tsv", .{runtime_dir});
    defer allocator.free(active_file);
    const targets_file = try std.fmt.allocPrint(allocator, "{s}/target_nodes.txt", .{runtime_dir});
    defer allocator.free(targets_file);
    const cache_ids_file = try std.fmt.allocPrint(allocator, "{s}/cache_ids.txt", .{runtime_dir});
    defer allocator.free(cache_ids_file);
    const hot_state_file = try std.fmt.allocPrint(allocator, "{s}/hot_reload_state.tsv", .{runtime_dir});
    defer allocator.free(hot_state_file);
    const sidecars_wanted_file = try std.fmt.allocPrint(allocator, "{s}/sidecars_wanted.tsv", .{runtime_dir});
    defer allocator.free(sidecars_wanted_file);

    try ensureDirExistsCompat(runtime_dir);

    // 1. Load all nodes once + read skipd settings in one connection
    var owned_nodes = std.ArrayList(NodeRecord){};
    defer {
        for (owned_nodes.items) |*n| n.deinit(allocator);
        owned_nodes.deinit(allocator);
    }
    var loaded_skipd_nodes: ?[]NodeRecord = null;
    defer if (loaded_skipd_nodes) |s| freeNodeSlice(allocator, s);
    var all_nodes: []const NodeRecord = &.{};

    var custom_presets_b64: []u8 = try allocator.dupe(u8, "");
    defer allocator.free(custom_presets_b64);
    var white_dom_b64: []u8 = try allocator.dupe(u8, "");
    defer allocator.free(white_dom_b64);
    var white_ip_b64: []u8 = try allocator.dupe(u8, "");
    defer allocator.free(white_ip_b64);
    var black_dom_b64: []u8 = try allocator.dupe(u8, "");
    defer allocator.free(black_dom_b64);
    var black_ip_b64: []u8 = try allocator.dupe(u8, "");
    defer allocator.free(black_ip_b64);
    var proxy_newb: []u8 = try allocator.dupe(u8, "");
    defer allocator.free(proxy_newb);
    var node_config_ts: []u8 = try allocator.dupe(u8, "");
    defer allocator.free(node_config_ts);

    if (query.node_json_file) |json_file| {
        const content = try readFileAllocCompat(allocator, json_file, max_skipd_frame);
        defer allocator.free(content);
        var line_it = std.mem.splitScalar(u8, content, '\n');
        var seq: usize = 1;
        while (line_it.next()) |raw_line| {
            const trimmed = std.mem.trim(u8, raw_line, " \t\r\n");
            if (trimmed.len == 0) continue;
            var rec = try parseNodeRecordFromRawJson(allocator, trimmed);
            if (rec.id.len == 0) {
                allocator.free(rec.id);
                rec.id = try std.fmt.allocPrint(allocator, "{d}", .{seq});
            }
            try owned_nodes.append(allocator, rec);
            seq += 1;
        }
        all_nodes = owned_nodes.items;
    } else {
        loaded_skipd_nodes = try loadSchema2Nodes(allocator, query.socket_path);
        all_nodes = loaded_skipd_nodes.?;
        if (SkipdClient.connect(query.socket_path)) |client_const| {
            var client = client_const;
            defer client.deinit();
            if (client.getAlloc(allocator, "ss_basic_shunt_custom_presets") catch null) |v| {
                allocator.free(custom_presets_b64);
                custom_presets_b64 = v;
            }
            if (client.getAlloc(allocator, "ss_wan_white_domain") catch null) |v| {
                allocator.free(white_dom_b64);
                white_dom_b64 = v;
            }
            if (client.getAlloc(allocator, "ss_wan_white_ip") catch null) |v| {
                allocator.free(white_ip_b64);
                white_ip_b64 = v;
            }
            if (client.getAlloc(allocator, "ss_wan_black_domain") catch null) |v| {
                allocator.free(black_dom_b64);
                black_dom_b64 = v;
            }
            if (client.getAlloc(allocator, "ss_wan_black_ip") catch null) |v| {
                allocator.free(black_ip_b64);
                black_ip_b64 = v;
            }
            if (client.getAlloc(allocator, "ss_basic_proxy_newb") catch null) |v| {
                allocator.free(proxy_newb);
                proxy_newb = v;
            }
            if (client.getAlloc(allocator, "fss_data_node_config_ts") catch null) |v| {
                allocator.free(node_config_ts);
                node_config_ts = v;
            }
        } else |_| {}
    }

    // 2. Gather initial IDs (current_id + default_target + targets.txt)
    var target_ids = try readNonEmptyLinesAlloc(allocator, targets_file);
    defer {
        for (target_ids.items) |s| allocator.free(s);
        target_ids.deinit(allocator);
    }

    var raw_ids = std.ArrayList([]const u8){};
    defer raw_ids.deinit(allocator);
    try raw_ids.append(allocator, current_id);
    if (!default_is_special and !containsSliceConst(raw_ids.items, eff_default_target)) {
        try raw_ids.append(allocator, eff_default_target);
    }
    for (target_ids.items) |tid| {
        const t = std.mem.trim(u8, tid, " \t\r\n");
        if (t.len == 0) continue;
        if (!containsSliceConst(raw_ids.items, t)) {
            try raw_ids.append(allocator, t);
        }
    }
    std.mem.sort([]const u8, raw_ids.items, {}, lessThanString);

    // 3. Expand chain nodes & validate chain pairs
    var cache_ids = std.ArrayList([]const u8){};
    defer cache_ids.deinit(allocator);
    const require_bins = fileExists("/koolshare/bin/xray");
    for (raw_ids.items) |id| {
        const idx_opt = findNodeIndexById(all_nodes, id);
        if (idx_opt) |idx| {
            const node = all_nodes[idx];
            if (std.mem.eql(u8, node.type_id, "10")) {
                const pair = (try resolveChainEndpoints(allocator, node, all_nodes)) orelse {
                    try stderr.print("错误：链式节点 {s} 引用的前置或落地节点不存在。\n", .{id});
                    std.process.exit(1);
                };
                if (try validateChainPairAlloc(allocator, pair.relay, pair.landing, false, require_bins)) |err_msg| {
                    defer allocator.free(err_msg);
                    try stderr.print("错误：链式节点 {s} 校验失败：{s}\n", .{ id, err_msg });
                    std.process.exit(1);
                }
                if (!containsSliceConst(cache_ids.items, pair.relay.id)) {
                    try cache_ids.append(allocator, pair.relay.id);
                }
            }
        }
        if (!containsSliceConst(cache_ids.items, id)) {
            try cache_ids.append(allocator, id);
        }
    }

    // Write cache_ids.txt
    {
        const ids_blob = try joinIdsWithNewlineAlloc(allocator, cache_ids.items);
        defer allocator.free(ids_blob);
        try writeFileAtomic(cache_ids_file, ids_blob);
    }

    // 4. Validate TUIC / SSR protocol quotas
    var tuic_count: usize = 0;
    var ssr_count: usize = 0;
    for (cache_ids.items) |id| {
        if (findNodeIndexById(all_nodes, id)) |idx| {
            if (std.mem.eql(u8, all_nodes[idx].type_id, "7")) tuic_count += 1;
            if (std.mem.eql(u8, all_nodes[idx].type_id, "1")) ssr_count += 1;
        }
    }
    if (tuic_count > tuic_limit) {
        if (tuic_limit == 0) {
            try stderr.print("错误：当前插件版本未包含 tuic-client，不支持 TUIC 节点参与 xray 分流。\n", .{});
        } else {
            try stderr.print("错误：当前{s}路由器在 xray 分流模式下最多允许 {d} 个 TUIC 节点参与分流（分流+兜底），当前已选 {d} 个！\n", .{ arch_label, tuic_limit, tuic_count });
        }
        std.process.exit(1);
    }
    if (ssr_count > ssr_limit) {
        if (ssr_limit == 0) {
            try stderr.print("错误：当前插件未找到 rss-local，不支持 SSR 节点参与 xray 分流。\n", .{});
        } else {
            try stderr.print("错误：当前{s}路由器在 xray 分流模式下最多允许 {d} 个 SSR 节点参与分流（分流+兜底），当前已选 {d} 个！\n", .{ arch_label, ssr_limit, ssr_count });
        }
        std.process.exit(1);
    }

    // 5. Reuse or materialize shunt runtime artifacts
    var selected_nodes = std.ArrayList(NodeRecord){};
    defer selected_nodes.deinit(allocator);
    for (cache_ids.items) |id| {
        if (findNodeIndexById(all_nodes, id)) |idx| {
            try selected_nodes.append(allocator, all_nodes[idx]);
        }
    }

    var rebuilt: bool = false;
    if (!shuntArtifactsReadyForIds(allocator, artifact_dir, cache_ids.items, node_config_ts)) {
        if (query.node_json_file != null) {
            try stderr.print("error: runtime artifacts missing in offline --node-json-file mode\n", .{});
            std.process.exit(1);
        }
        _ = try materializeRuntimeArtifactsFresh(allocator, query.socket_path, all_nodes, selected_nodes.items, artifact_dir, .shunt);
        rebuilt = true;
    }

    // Verify current_id outbound exists
    const current_art_path = try std.fmt.allocPrint(allocator, "{s}/nodes/{s}_outbounds.json", .{ artifact_dir, current_id });
    defer allocator.free(current_art_path);
    if (!fileNonEmptyCompat(current_art_path)) {
        try stderr.print("error: missing shunt outbound artifact for current node {s}\n", .{current_id});
        std.process.exit(1);
    }

    // 6. Refresh runtime_outbounds symlinks (compatible with hot_reload)
    try resetDirEmpty(outbound_dir);
    for (cache_ids.items) |id| {
        const src = try std.fmt.allocPrint(allocator, "{s}/nodes/{s}_outbounds.json", .{ artifact_dir, id });
        defer allocator.free(src);
        if (!fileNonEmptyCompat(src)) continue;
        const dst = try std.fmt.allocPrint(allocator, "{s}/{s}_outbounds.json", .{ outbound_dir, id });
        defer allocator.free(dst);
        std.fs.cwd().deleteFile(dst) catch {};
        try std.posix.symlink(src, dst);
    }

    // 7. Prune missing targets from targets.txt & active.tsv if any
    var pruned: bool = false;
    var kept_target_set = std.StringHashMap(void).init(allocator);
    defer kept_target_set.deinit();
    var kept_targets = std.ArrayList([]const u8){};
    defer kept_targets.deinit(allocator);
    for (target_ids.items) |tid| {
        const t = std.mem.trim(u8, tid, " \t\r\n");
        if (t.len == 0) continue;
        const out_p = try std.fmt.allocPrint(allocator, "{s}/nodes/{s}_outbounds.json", .{ artifact_dir, t });
        defer allocator.free(out_p);
        if (fileNonEmptyCompat(out_p)) {
            try kept_target_set.put(t, {});
            try kept_targets.append(allocator, t);
        } else {
            pruned = true;
        }
    }
    var active_lines = try readNonEmptyLinesAlloc(allocator, active_file);
    defer {
        for (active_lines.items) |s| allocator.free(s);
        active_lines.deinit(allocator);
    }
    if (pruned) {
        const tblob = try joinIdsWithNewlineAlloc(allocator, kept_targets.items);
        defer allocator.free(tblob);
        try writeFileAtomic(targets_file, tblob);

        var kept_active = std.ArrayList(u8){};
        defer kept_active.deinit(allocator);
        var new_active_lines = std.ArrayList([]u8){};
        for (active_lines.items) |line| {
            var parts = std.mem.splitScalar(u8, line, '|');
            _ = parts.next();
            const tid = parts.next() orelse "";
            if (std.mem.eql(u8, tid, "DIRECT") or std.mem.eql(u8, tid, "REJECT") or kept_target_set.contains(tid)) {
                try kept_active.appendSlice(allocator, line);
                try kept_active.append(allocator, '\n');
                try new_active_lines.append(allocator, try allocator.dupe(u8, line));
            }
        }
        try writeFileAtomic(active_file, kept_active.items);
        for (active_lines.items) |s| allocator.free(s);
        active_lines.deinit(allocator);
        active_lines = new_active_lines;
    }

    // 8. Sync /tmp/anytls_shunt.json, sidecars/wanted.tsv, and check non-sidecar helpers
    var has_helpers: bool = false;
    {
        var anytls_buf = std.ArrayList(u8){};
        defer anytls_buf.deinit(allocator);
        var anytls_count: usize = 0;

        var wanted_buf = std.ArrayList(u8){};
        defer wanted_buf.deinit(allocator);
        const ww = wanted_buf.writer(allocator);

        for (cache_ids.items) |id| {
            // AnyTLS endpoint
            const ep_path = try std.fmt.allocPrint(allocator, "{s}/nodes/{s}_anytls_endpoint.json", .{ artifact_dir, id });
            defer allocator.free(ep_path);
            if (readFileAllocCompat(allocator, ep_path, 256 * 1024)) |ep_raw| {
                defer allocator.free(ep_raw);
                const ep_trim = std.mem.trim(u8, ep_raw, " \t\r\n");
                if (ep_trim.len > 0) {
                    if (anytls_count == 0) {
                        try anytls_buf.appendSlice(allocator, "{\"endpoints\":[");
                    } else {
                        try anytls_buf.append(allocator, ',');
                    }
                    try anytls_buf.appendSlice(allocator, ep_trim);
                    anytls_count += 1;
                }
            } else |_| {}

            // Meta for TUIC / SSR sidecars and helper start scripts
            const meta_path = try std.fmt.allocPrint(allocator, "{s}/meta/{s}.meta", .{ artifact_dir, id });
            defer allocator.free(meta_path);
            if (readFileAllocCompat(allocator, meta_path, 64 * 1024)) |meta_raw| {
                defer allocator.free(meta_raw);
                var ntype: []const u8 = "";
                var sport: []const u8 = "";
                var has_start = false;
                var ml = std.mem.splitScalar(u8, meta_raw, '\n');
                while (ml.next()) |raw_m| {
                    const m = std.mem.trim(u8, raw_m, " \t\r");
                    if (std.mem.startsWith(u8, m, "node_type=") and ntype.len == 0) {
                        ntype = m["node_type=".len..];
                    } else if (std.mem.startsWith(u8, m, "start_port=") and sport.len == 0) {
                        sport = m["start_port=".len..];
                    } else if (std.mem.eql(u8, m, "has_start=1")) {
                        has_start = true;
                    }
                }
                if (std.mem.eql(u8, ntype, "7")) {
                    const conf = try std.fmt.allocPrint(allocator, "{s}/nodes/{s}_tuic.json", .{ artifact_dir, id });
                    defer allocator.free(conf);
                    if (fileNonEmptyCompat(conf)) {
                        try ww.print("tuic\t{s}\t{s}\t{s}\n", .{ id, sport, conf });
                    }
                } else if (std.mem.eql(u8, ntype, "1")) {
                    const conf = try std.fmt.allocPrint(allocator, "{s}/nodes/{s}_ssr.json", .{ artifact_dir, id });
                    defer allocator.free(conf);
                    if (fileNonEmptyCompat(conf)) {
                        try ww.print("ssr\t{s}\t{s}\t{s}\n", .{ id, sport, conf });
                    }
                } else if (!std.mem.eql(u8, ntype, "9") and has_start) {
                    has_helpers = true;
                }
            } else |_| {}
        }

        if (anytls_count > 0) {
            try anytls_buf.appendSlice(allocator, "]}\n");
            try writeFileAtomic(anytls_conf, anytls_buf.items);
        } else {
            std.fs.cwd().deleteFile(anytls_conf) catch {};
        }
        try writeFileAtomic(sidecars_wanted_file, wanted_buf.items);
    }

    // 9. Write hot_reload_rules.tsv
    {
        var hot_buf = std.ArrayList(u8){};
        defer hot_buf.deinit(allocator);
        if (active_lines.items.len > 0) {
            const hw = hot_buf.writer(allocator);
            for (active_lines.items) |line| {
                var parts = std.mem.splitScalar(u8, line, '|');
                const rule_id = parts.next() orelse "";
                const target_id = parts.next() orelse "";
                const domain_file = parts.next() orelse "";
                if (rule_id.len == 0) continue;
                const base = if (std.mem.endsWith(u8, domain_file, ".domains"))
                    domain_file[0 .. domain_file.len - ".domains".len]
                else
                    domain_file;
                const ip_file = try std.fmt.allocPrint(allocator, "{s}.ips", .{base});
                defer allocator.free(ip_file);
                const geoip_file = try std.fmt.allocPrint(allocator, "{s}.geoips", .{base});
                defer allocator.free(geoip_file);
                if (fileNonEmptyCompat(domain_file)) {
                    try hw.print("fss_{s}_domain|{s}|{s}||||prepend\n", .{ rule_id, target_id, domain_file });
                }
                if (fileNonEmptyCompat(ip_file) or fileNonEmptyCompat(geoip_file)) {
                    try hw.print("fss_{s}_ip|{s}||{s},{s}|||prepend\n", .{ rule_id, target_id, ip_file, geoip_file });
                }
            }
            try hw.print("fss_default|{s}|||||append\n", .{eff_default_target});
        }
        try writeFileAtomic(hot_state_file, hot_buf.items);
    }

    // 10. Parse custom preset IDs and presets.json (for geodata backend)
    var custom_preset_ids = std.StringHashMap(void).init(allocator);
    defer {
        var it = custom_preset_ids.keyIterator();
        while (it.next()) |k| allocator.free(k.*);
        custom_preset_ids.deinit();
    }
    if (custom_presets_b64.len > 0 and !std.mem.eql(u8, custom_presets_b64, "W10=") and !std.mem.eql(u8, custom_presets_b64, "W10")) {
        if (decodeBase64SmartAlloc(allocator, custom_presets_b64)) |dec| {
            defer allocator.free(dec);
            if (std.json.parseFromSlice(std.json.Value, allocator, dec, .{})) |parsed| {
                defer parsed.deinit();
                if (parsed.value == .array) {
                    for (parsed.value.array.items) |item| {
                        if (item == .object) {
                            if (item.object.get("id")) |idv| {
                                if (idv == .string and idv.string.len > 0) {
                                    if (!custom_preset_ids.contains(idv.string)) {
                                        try custom_preset_ids.put(try allocator.dupe(u8, idv.string), {});
                                    }
                                }
                            }
                        }
                    }
                }
            } else |_| {}
        } else |_| {}
    }

    const PresetAssets = struct {
        sites: std.ArrayList([]u8),
        ips: std.ArrayList([]u8),
    };
    var preset_map = std.StringHashMap(PresetAssets).init(allocator);
    defer {
        var it = preset_map.iterator();
        while (it.next()) |e| {
            allocator.free(e.key_ptr.*);
            for (e.value_ptr.sites.items) |s| allocator.free(s);
            e.value_ptr.sites.deinit(allocator);
            for (e.value_ptr.ips.items) |s| allocator.free(s);
            e.value_ptr.ips.deinit(allocator);
        }
        preset_map.deinit();
    }
    const use_geodata = std.mem.eql(u8, backend, "geodata");
    if (use_geodata and active_lines.items.len > 0) {
        if (readFileAllocCompat(allocator, presets_file, 2 * 1024 * 1024)) |p_raw| {
            defer allocator.free(p_raw);
            if (std.json.parseFromSlice(std.json.Value, allocator, p_raw, .{})) |parsed| {
                defer parsed.deinit();
                if (parsed.value == .array) {
                    for (parsed.value.array.items) |item| {
                        if (item != .object) continue;
                        const pid_val = item.object.get("id") orelse continue;
                        if (pid_val != .string or pid_val.string.len == 0) continue;
                        var sites = std.ArrayList([]u8){};
                        var ips = std.ArrayList([]u8){};
                        if (item.object.get("site")) |sv| {
                            if (sv == .array) {
                                for (sv.array.items) |a| {
                                    if (a == .string and a.string.len > 0) {
                                        try sites.append(allocator, try std.ascii.allocUpperString(allocator, a.string));
                                    }
                                }
                            }
                        }
                        if (item.object.get("ip")) |iv| {
                            if (iv == .array) {
                                for (iv.array.items) |a| {
                                    if (a == .string and a.string.len > 0) {
                                        try ips.append(allocator, try std.ascii.allocUpperString(allocator, a.string));
                                    }
                                }
                            }
                        }
                        try preset_map.put(try allocator.dupe(u8, pid_val.string), .{ .sites = sites, .ips = ips });
                    }
                }
            } else |_| {}
        } else |_| {}
    }

    // 11. Assemble complete shunt xray.json
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    const w = out.writer(allocator);

    try w.writeAll(
        \\{
        \\  "log": {
        \\    "access": "none",
        \\    "error": "none",
        \\    "loglevel": "warning"
        \\  },
        \\  "api": {
        \\    "tag": "api",
        \\    "services": ["StatsService", "HandlerService", "RoutingService"]
        \\  },
        \\  "stats": {},
        \\  "policy": {
        \\    "system": {
        \\      "statsOutboundUplink": true,
        \\      "statsOutboundDownlink": true
        \\    }
        \\  },
        \\  "inbounds": [
        \\    {
        \\      "tag": "socks-in",
        \\      "port": 23456,
        \\      "listen": "127.0.0.1",
        \\      "protocol": "socks",
        \\      "settings": {
        \\        "auth": "noauth",
        \\        "udp": true,
        \\        "ip": "127.0.0.1"
        \\      }
        \\    },
        \\    {
        \\      "tag": "tproxy-in",
        \\      "listen": "0.0.0.0",
        \\      "port": 3333,
        \\      "protocol": "dokodemo-door",
        \\      "settings": {
        \\        "network": "tcp,udp",
        \\        "followRedirect": true
        \\      },
        \\      "sniffing": {
        \\        "enabled": true,
        \\        "destOverride": ["http", "tls"],
        \\        "routeOnly": true
        \\      }
        \\    },
        \\    {
        \\      "tag": "api-in",
        \\      "listen": "127.0.0.1",
        \\      "port": 10085,
        \\      "protocol": "dokodemo-door",
        \\      "settings": {
        \\        "address": "127.0.0.1"
        \\      }
        \\    }
        \\  ],
        \\  "outbounds": [
        \\
    );

    // Emit outbounds in exact shell order: current_id -> default_target -> targets.txt -> remaining cache_ids.txt -> direct -> reject -> api
    var emitted_outbounds = std.StringHashMap(void).init(allocator);
    defer emitted_outbounds.deinit();
    var outbound_emit_order = std.ArrayList([]const u8){};
    defer outbound_emit_order.deinit(allocator);

    try outbound_emit_order.append(allocator, current_id);
    try emitted_outbounds.put(current_id, {});
    if (!default_is_special and !emitted_outbounds.contains(eff_default_target)) {
        try outbound_emit_order.append(allocator, eff_default_target);
        try emitted_outbounds.put(eff_default_target, {});
    }
    for (kept_targets.items) |t| {
        if (!emitted_outbounds.contains(t)) {
            try outbound_emit_order.append(allocator, t);
            try emitted_outbounds.put(t, {});
        }
    }
    for (cache_ids.items) |cid| {
        if (!emitted_outbounds.contains(cid)) {
            try outbound_emit_order.append(allocator, cid);
            try emitted_outbounds.put(cid, {});
        }
    }

    var emitted_count: usize = 0;
    for (outbound_emit_order.items) |id| {
        const p = try std.fmt.allocPrint(allocator, "{s}/nodes/{s}_outbounds.json", .{ artifact_dir, id });
        defer allocator.free(p);
        const frag = readFileAllocCompat(allocator, p, 2 * 1024 * 1024) catch continue;
        defer allocator.free(frag);
        if (std.mem.trim(u8, frag, " \t\r\n").len == 0) continue;
        if (emitted_count > 0) try w.writeAll(",\n");
        try writeNormalizedOutboundFragmentAlloc(allocator, w, frag);
        emitted_count += 1;
    }
    try w.writeAll(",\n        {\"tag\":\"direct\",\"protocol\":\"freedom\",\"settings\":{}}");
    try w.writeAll(",\n        {\"tag\":\"reject\",\"protocol\":\"blackhole\",\"settings\":{}}");
    try w.writeAll(",\n        {\"tag\":\"api\",\"protocol\":\"freedom\",\"settings\":{}}\n  ],\n");

    const default_outbound_tag = if (std.ascii.eqlIgnoreCase(eff_default_target, "DIRECT"))
        try allocator.dupe(u8, "direct")
    else
        try std.fmt.allocPrint(allocator, "proxy{s}", .{eff_default_target});
    defer allocator.free(default_outbound_tag);

    try w.print(
        \\  "routing": {{
        \\    "domainStrategy": "AsIs",
        \\    "rules": [
        \\      {{"type":"field","ruleTag":"fss_socks_in","inboundTag":["socks-in"],"outboundTag":"proxy{s}"}},
        \\      {{"type":"field","inboundTag":["api-in"],"outboundTag":"api"}}
    , .{current_id});

    // Internal policy rules (direct 204 + white domains/IPs + black domains/IPs)
    {
        const builtin_direct_204 = @import("shunt_plan_context.zig").direct_204;
        var wd = std.ArrayList([]u8){};
        defer {
            for (wd.items) |s| allocator.free(s);
            wd.deinit(allocator);
        }
        for (builtin_direct_204) |h| try wd.append(allocator, try allocator.dupe(u8, h));
        try parseWblistDomainsAlloc(allocator, white_dom_b64, &wd);
        if (wd.items.len > 0) {
            const slices = try allocator.alloc([]const u8, wd.items.len);
            defer allocator.free(slices);
            for (wd.items, 0..) |s, i| slices[i] = s;
            try w.writeAll(",\n        {\"type\":\"field\",\"ruleTag\":\"fss_internal_direct_site\",\"domain\":");
            _ = try writeSortedUniqueJsonStringArray(allocator, w, slices);
            try w.writeAll(",\"outboundTag\":\"direct\"}");
        }

        var wi = std.ArrayList([]u8){};
        defer {
            for (wi.items) |s| allocator.free(s);
            wi.deinit(allocator);
        }
        try parseWblistIpsAlloc(allocator, white_ip_b64, &wi);
        if (wi.items.len > 0) {
            const slices = try allocator.alloc([]const u8, wi.items.len);
            defer allocator.free(slices);
            for (wi.items, 0..) |s, i| slices[i] = s;
            try w.writeAll(",\n        {\"type\":\"field\",\"ruleTag\":\"fss_internal_direct_cidr\",\"ip\":");
            _ = try writeSortedUniqueJsonStringArray(allocator, w, slices);
            try w.writeAll(",\"outboundTag\":\"direct\"}");
        }

        var bd = std.ArrayList([]u8){};
        defer {
            for (bd.items) |s| allocator.free(s);
            bd.deinit(allocator);
        }
        if (std.mem.eql(u8, proxy_newb, "1")) {
            try bd.append(allocator, try allocator.dupe(u8, "domain:bing.com"));
        }
        try parseWblistDomainsAlloc(allocator, black_dom_b64, &bd);
        if (bd.items.len > 0) {
            const slices = try allocator.alloc([]const u8, bd.items.len);
            defer allocator.free(slices);
            for (bd.items, 0..) |s, i| slices[i] = s;
            try w.writeAll(",\n        {\"type\":\"field\",\"ruleTag\":\"fss_internal_proxy_site\",\"domain\":");
            _ = try writeSortedUniqueJsonStringArray(allocator, w, slices);
            try w.print(",\"outboundTag\":\"proxy{s}\"}}", .{current_id});
        }

        var bi = std.ArrayList([]u8){};
        defer {
            for (bi.items) |s| allocator.free(s);
            bi.deinit(allocator);
        }
        try parseWblistIpsAlloc(allocator, black_ip_b64, &bi);
        if (bi.items.len > 0) {
            const slices = try allocator.alloc([]const u8, bi.items.len);
            defer allocator.free(slices);
            for (bi.items, 0..) |s, i| slices[i] = s;
            try w.writeAll(",\n        {\"type\":\"field\",\"ruleTag\":\"fss_internal_proxy_cidr\",\"ip\":");
            _ = try writeSortedUniqueJsonStringArray(allocator, w, slices);
            try w.print(",\"outboundTag\":\"proxy{s}\"}}", .{current_id});
        }
    }

    // Active shunt routing rules
    var emitted_rules: usize = 0;
    for (active_lines.items) |line| {
        var parts = std.mem.splitScalar(u8, line, '|');
        const rule_id = parts.next() orelse "";
        const target_id = parts.next() orelse "";
        const domain_file = parts.next() orelse "";
        const source_type = parts.next() orelse "";
        const preset = parts.next() orelse "";
        if (target_id.len == 0 or domain_file.len == 0) continue;

        const out_tag = try shuntTargetOutboundTagAlloc(allocator, target_id);
        defer allocator.free(out_tag);

        if (use_geodata and std.mem.eql(u8, source_type, "builtin") and !custom_preset_ids.contains(preset)) {
            if (preset_map.get(preset)) |pa| {
                if (pa.sites.items.len > 0) {
                    try w.print(",\n        {{\"type\":\"field\",\"ruleTag\":\"fss_{s}_domain\",\"domain\":[", .{rule_id});
                    for (pa.sites.items, 0..) |s, si| {
                        if (si > 0) try w.writeByte(',');
                        const ref = try std.fmt.allocPrint(allocator, "geosite:{s}", .{s});
                        defer allocator.free(ref);
                        try writeJsonString(w, ref);
                    }
                    try w.print("],\"outboundTag\":\"{s}\"}}", .{out_tag});
                    emitted_rules += 1;
                }
                if (pa.ips.items.len > 0) {
                    try w.print(",\n        {{\"type\":\"field\",\"ruleTag\":\"fss_{s}_ip\",\"ip\":[", .{rule_id});
                    for (pa.ips.items, 0..) |ip_a, ii| {
                        if (ii > 0) try w.writeByte(',');
                        const ref = try std.fmt.allocPrint(allocator, "geoip:{s}", .{ip_a});
                        defer allocator.free(ref);
                        try writeJsonString(w, ref);
                    }
                    try w.print("],\"outboundTag\":\"{s}\"}}", .{out_tag});
                    emitted_rules += 1;
                }
            }
            continue;
        }

        const base = if (std.mem.endsWith(u8, domain_file, ".domains"))
            domain_file[0 .. domain_file.len - ".domains".len]
        else
            domain_file;
        const ip_file = try std.fmt.allocPrint(allocator, "{s}.ips", .{base});
        defer allocator.free(ip_file);
        const geoip_file = try std.fmt.allocPrint(allocator, "{s}.geoips", .{base});
        defer allocator.free(geoip_file);

        var dom_lines = try readNonEmptyLinesAlloc(allocator, domain_file);
        defer {
            for (dom_lines.items) |s| allocator.free(s);
            dom_lines.deinit(allocator);
        }
        if (dom_lines.items.len > 0) {
            try w.print(",\n        {{\"type\":\"field\",\"ruleTag\":\"fss_{s}_domain\",\"domain\":[", .{rule_id});
            for (dom_lines.items, 0..) |d, di| {
                if (di > 0) try w.writeByte(',');
                try writeJsonString(w, d);
            }
            try w.print("],\"outboundTag\":\"{s}\"}}", .{out_tag});
            emitted_rules += 1;
        }

        var ip_lines = try readNonEmptyLinesAlloc(allocator, ip_file);
        defer {
            for (ip_lines.items) |s| allocator.free(s);
            ip_lines.deinit(allocator);
        }
        var geoip_lines = try readNonEmptyLinesAlloc(allocator, geoip_file);
        defer {
            for (geoip_lines.items) |s| allocator.free(s);
            geoip_lines.deinit(allocator);
        }
        if (ip_lines.items.len > 0 or geoip_lines.items.len > 0) {
            try w.print(",\n        {{\"type\":\"field\",\"ruleTag\":\"fss_{s}_ip\",\"ip\":[", .{rule_id});
            var first_ip = true;
            for (ip_lines.items) |ip_l| {
                if (!first_ip) try w.writeByte(',');
                first_ip = false;
                try writeJsonString(w, ip_l);
            }
            for (geoip_lines.items) |g_l| {
                if (!first_ip) try w.writeByte(',');
                first_ip = false;
                const ref = try std.fmt.allocPrint(allocator, "geoip:{s}", .{g_l});
                defer allocator.free(ref);
                try writeJsonString(w, ref);
            }
            try w.print("],\"outboundTag\":\"{s}\"}}", .{out_tag});
            emitted_rules += 1;
        }
    }

    try w.print(
        \\,
        \\      {{"type":"field","ruleTag":"fss_default","network":"tcp,udp","outboundTag":"{s}"}}
        \\    ]
        \\  }}
        \\}}
        \\
    , .{default_outbound_tag});

    try writeFileAtomic(output_path, out.items);

    // Collect artifact summary counts for logging compatibility
    const meta_dir = try std.fmt.allocPrint(allocator, "{s}/meta", .{artifact_dir});
    defer allocator.free(meta_dir);
    var summary = try collectRuntimeArtifactSummary(allocator, meta_dir, selected_nodes.items, .shunt);
    defer summary.deinit(allocator);

    try stdout.print("rebuilt={d}\n", .{@as(u8, if (rebuilt) 1 else 0)});
    try stdout.print("pruned={d}\n", .{@as(u8, if (pruned) 1 else 0)});
    try stdout.print("helpers={d}\n", .{@as(u8, if (has_helpers) 1 else 0)});
    try stdout.print("native={d}\n", .{summary.native_count});
    try stdout.print("shell={d}\n", .{summary.shell_count});
    try stdout.print("missing={d}\n", .{summary.missing_count});
    try stdout.print("other={d}\n", .{summary.other_count});
    try stdout.print("outbounds={d}\n", .{emitted_count});
    try stdout.print("rules={d}\n", .{emitted_rules});
}

test "airport-dns-runtime partitions policy, default, other and extracts DNS hosts" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const base_dir = try tmp.dir.realpathAlloc(allocator, ".");
    defer allocator.free(base_dir);
    const conf_dir = try std.fmt.allocPrint(allocator, "{s}/conf", .{base_dir});
    defer allocator.free(conf_dir);
    const out_dir = try std.fmt.allocPrint(allocator, "{s}/out", .{base_dir});
    defer allocator.free(out_dir);
    try ensureDirExistsCompat(conf_dir);
    try ensureDirExistsCompat(out_dir);

    const list_p = try std.fmt.allocPrint(allocator, "{s}/airport_special.list", .{conf_dir});
    defer allocator.free(list_p);
    try writeFileAtomic(list_p, "ap_a\nap_unused\n");

    const conf_a = try std.fmt.allocPrint(allocator, "{s}/ap_a.conf", .{conf_dir});
    defer allocator.free(conf_a);
    try writeFileAtomic(
        conf_a,
        \\airport_label=AirportA
        \\preferred_dns_plan=smartdns
        \\https://dns1.example.com/dns-query
        \\policy=+.vip.example.org|tls://dot.vip.net@1.2.3.4:853
        \\policy=exact.vip.example.org|https://9.9.9.9/dns-query
        \\
    );

    const doms_p = try std.fmt.allocPrint(allocator, "{s}/domains.txt", .{base_dir});
    defer allocator.free(doms_p);
    try writeFileAtomic(
        doms_p,
        "ap_a\tn1.default.com\nap_a\thk.vip.example.org\nap_a\texact.vip.example.org\nother_ap\tplain.other.net\n",
    );

    try runAirportDnsRuntime(allocator, .{
        .conf_dir = conf_dir,
        .airport_domains_path = doms_p,
        .output_dir = out_dir,
        .current_airport = "ap_a",
    });

    const p_def = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_ap_a.txt", .{out_dir});
    defer allocator.free(p_def);
    const def_c = try readFileAllocCompat(allocator, p_def, 4096);
    defer allocator.free(def_c);
    try std.testing.expectEqualStrings("n1.default.com\n", def_c);

    const p_p1 = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_ap_a_p1.txt", .{out_dir});
    defer allocator.free(p_p1);
    const p1_c = try readFileAllocCompat(allocator, p_p1, 4096);
    defer allocator.free(p1_c);
    try std.testing.expectEqualStrings("hk.vip.example.org\n", p1_c);

    const p_p2 = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_ap_a_p2.txt", .{out_dir});
    defer allocator.free(p_p2);
    const p2_c = try readFileAllocCompat(allocator, p_p2, 4096);
    defer allocator.free(p2_c);
    try std.testing.expectEqualStrings("exact.vip.example.org\n", p2_c);

    const p_other = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_other.txt", .{out_dir});
    defer allocator.free(p_other);
    const other_c = try readFileAllocCompat(allocator, p_other, 4096);
    defer allocator.free(other_c);
    try std.testing.expectEqualStrings("plain.other.net\n", other_c);

    const p_dns = try std.fmt.allocPrint(allocator, "{s}/ss_node_domains_airport_dns.txt", .{out_dir});
    defer allocator.free(p_dns);
    const dns_c = try readFileAllocCompat(allocator, p_dns, 4096);
    defer allocator.free(dns_c);
    try std.testing.expectEqualStrings("dns1.example.com\ndot.vip.net\n", dns_c);
}

test "build-shunt-config assembles valid shunt xray.json, sidecars and hot_reload_rules offline" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const base_dir = try tmp.dir.realpathAlloc(allocator, ".");
    defer allocator.free(base_dir);
    const rt_dir = try std.fmt.allocPrint(allocator, "{s}/shunt", .{base_dir});
    defer allocator.free(rt_dir);
    const art_nodes = try std.fmt.allocPrint(allocator, "{s}/runtime_artifacts/nodes", .{rt_dir});
    defer allocator.free(art_nodes);
    const art_meta = try std.fmt.allocPrint(allocator, "{s}/runtime_artifacts/meta", .{rt_dir});
    defer allocator.free(art_meta);
    const rules_dir = try std.fmt.allocPrint(allocator, "{s}/rules", .{rt_dir});
    defer allocator.free(rules_dir);
    try ensureDirExistsCompat(art_nodes);
    try ensureDirExistsCompat(art_meta);
    try ensureDirExistsCompat(rules_dir);

    const gmeta = try std.fmt.allocPrint(allocator, "{s}/runtime_artifacts/cache.meta", .{rt_dir});
    defer allocator.free(gmeta);
    const gmeta_body = try std.fmt.allocPrint(allocator, "gen_rev={s}\n", .{shunt_cache_gen_rev});
    defer allocator.free(gmeta_body);
    try writeFileAtomic(gmeta, gmeta_body);

    const n1_ob = try std.fmt.allocPrint(allocator, "{s}/1_outbounds.json", .{art_nodes});
    defer allocator.free(n1_ob);
    try writeFileAtomic(n1_ob, "{\"tag\":\"proxy1\",\"protocol\":\"trojan\",\"settings\":{\"servers\":[{\"address\":\"a.test\",\"port\":443,\"password\":\"p\"}]}}");
    const n2_ob = try std.fmt.allocPrint(allocator, "{s}/2_outbounds.json", .{art_nodes});
    defer allocator.free(n2_ob);
    try writeFileAtomic(n2_ob, "{\"tag\":\"proxy2\",\"protocol\":\"socks\",\"settings\":{\"servers\":[{\"address\":\"127.0.0.1\",\"port\":24001}]}}");
    const n2_ep = try std.fmt.allocPrint(allocator, "{s}/2_anytls_endpoint.json", .{art_nodes});
    defer allocator.free(n2_ep);
    try writeFileAtomic(n2_ep, "{\"listen\":\"127.0.0.1:24001\",\"server\":\"b.test:443\"}");

    const r1_dom = try std.fmt.allocPrint(allocator, "{s}/r1.domains", .{rules_dir});
    defer allocator.free(r1_dom);
    try writeFileAtomic(r1_dom, "domain:openai.com\n");

    const active_p = try std.fmt.allocPrint(allocator, "{s}/active_rules.tsv", .{rt_dir});
    defer allocator.free(active_p);
    const active_body = try std.fmt.allocPrint(allocator, "r1|2|{s}|builtin|ai|AI\n", .{r1_dom});
    defer allocator.free(active_body);
    try writeFileAtomic(active_p, active_body);

    const targets_p = try std.fmt.allocPrint(allocator, "{s}/target_nodes.txt", .{rt_dir});
    defer allocator.free(targets_p);
    try writeFileAtomic(targets_p, "2\n");

    const presets_p = try std.fmt.allocPrint(allocator, "{s}/presets.json", .{base_dir});
    defer allocator.free(presets_p);
    try writeFileAtomic(presets_p, "[{\"id\":\"ai\",\"site\":[\"openai\"],\"ip\":[]}]");

    const nodes_p = try std.fmt.allocPrint(allocator, "{s}/nodes.jsonl", .{base_dir});
    defer allocator.free(nodes_p);
    try writeFileAtomic(nodes_p, "{\"id\":\"1\",\"type\":\"5\",\"server\":\"a.test\",\"port\":\"443\"}\n{\"id\":\"2\",\"type\":\"9\",\"server\":\"b.test\",\"port\":\"443\"}\n");

    const xray_out = try std.fmt.allocPrint(allocator, "{s}/xray.json", .{base_dir});
    defer allocator.free(xray_out);
    const anytls_out = try std.fmt.allocPrint(allocator, "{s}/anytls_shunt.json", .{base_dir});
    defer allocator.free(anytls_out);

    try runBuildShuntConfig(allocator, .{
        .node_id = "1",
        .output_path = xray_out,
        .default_target = "1",
        .runtime_dir = rt_dir,
        .backend = "geodata",
        .presets_file = presets_p,
        .anytls_conf = anytls_out,
        .tuic_limit = "2",
        .ssr_limit = "3",
        .node_json_file = nodes_p,
    });

    const xray_raw = try readFileAllocCompat(allocator, xray_out, 1024 * 1024);
    defer allocator.free(xray_raw);
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, xray_raw, .{});
    defer parsed.deinit();
    const outbounds = parsed.value.object.get("outbounds").?.array.items;
    try std.testing.expectEqual(@as(usize, 5), outbounds.len);
    try std.testing.expectEqualStrings("proxy1", outbounds[0].object.get("tag").?.string);
    try std.testing.expectEqualStrings("proxy2", outbounds[1].object.get("tag").?.string);
    const rules = parsed.value.object.get("routing").?.object.get("rules").?.array.items;
    var found_ai = false;
    for (rules) |r| {
        if (r.object.get("ruleTag")) |rt| {
            if (std.mem.eql(u8, rt.string, "fss_r1_domain")) {
                try std.testing.expectEqualStrings("geosite:OPENAI", r.object.get("domain").?.array.items[0].string);
                try std.testing.expectEqualStrings("proxy2", r.object.get("outboundTag").?.string);
                found_ai = true;
            }
        }
    }
    try std.testing.expect(found_ai);

    const anytls_raw = try readFileAllocCompat(allocator, anytls_out, 4096);
    defer allocator.free(anytls_raw);
    var ap = try std.json.parseFromSlice(std.json.Value, allocator, anytls_raw, .{});
    defer ap.deinit();
    try std.testing.expectEqual(@as(usize, 1), ap.value.object.get("endpoints").?.array.items.len);
}

test "strict IPv4/IPv6/CIDR whitelist-blacklist validation matches shell and UI (audit B1)" {
    try std.testing.expect(isValidWblistIpEntry("2001:db8::10"));
    try std.testing.expect(isValidWblistIpEntry("2001:db8::/32"));
    try std.testing.expect(isValidWblistIpEntry("::ffff:192.0.2.1"));
    try std.testing.expect(isValidWblistIpEntry("1:2:3:4:5:6:192.0.2.1"));
    try std.testing.expect(isValidWblistIpEntry("1.2.3.4/24"));
    try std.testing.expect(!isValidWblistIpEntry("2001:db8:1"));
    try std.testing.expect(!isValidWblistIpEntry("12345::1"));
    try std.testing.expect(!isValidWblistIpEntry("::1/0"));
    try std.testing.expect(!isValidWblistIpEntry("0.0.0.0/0"));
    try std.testing.expect(!isValidWblistIpEntry("1:2:3:4:5:6:7::8"));
    try std.testing.expect(!isValidWblistIpEntry("2001:db8::192.0.2.1:1"));
    try std.testing.expect(!isValidWblistIpEntry("01.2.3.4"));

    const allocator = std.testing.allocator;
    const raw = "2001:db8:1\n12345::1\n::1/0\n[2001:db8::9]/64\n::ffff:192.0.2.1\n2001:db8::10\n";
    var encoded: [256]u8 = undefined;
    const b64 = std.base64.standard.Encoder.encode(&encoded, raw);
    var out = std.ArrayList([]u8).empty;
    defer {
        for (out.items) |it| allocator.free(it);
        out.deinit(allocator);
    }
    try parseWblistIpsAlloc(allocator, b64, &out);
    try std.testing.expectEqual(@as(usize, 3), out.items.len);
    try std.testing.expectEqualStrings("2001:db8::9/64", out.items[0]);
    try std.testing.expectEqualStrings("::ffff:192.0.2.1", out.items[1]);
    try std.testing.expectEqualStrings("2001:db8::10", out.items[2]);
}

test "effectiveEndpointValue resolves protocol-specific server and port fields for chains and sniOnly" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const hy2 = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"id":"3","type":8,"hy2_server":"hy2.example.org","hy2_port":"443","hy2_pass":"secret"}
    , .{});
    const hy2_ep = effectiveEndpointValue(a, hy2);
    try std.testing.expectEqualStrings("hy2.example.org", hy2_ep.server);
    try std.testing.expectEqualStrings("443", hy2_ep.port);

    const anytls = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"id":"9","type":"9","anytls_server":"any.example.org","anytls_port":"8443"}
    , .{});
    const any_ep = effectiveEndpointValue(a, anytls);
    try std.testing.expectEqualStrings("any.example.org", any_ep.server);
    try std.testing.expectEqualStrings("8443", any_ep.port);

    const tuic = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"id":"7","type":7,"tuic_json":"{\"relay\":{\"server\":\"tuic.example.org:443\",\"ip\":\"198.51.100.7\"}}"}
    , .{});
    const tuic_ep = effectiveEndpointValue(a, tuic);
    try std.testing.expectEqualStrings("198.51.100.7", tuic_ep.server);
    try std.testing.expectEqualStrings("443", tuic_ep.port);

    const compact_hy2 = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"id":"8","type":8,"server":"compact.example.org","port":"443"}
    , .{});
    const compact_ep = effectiveEndpointValue(a, compact_hy2);
    try std.testing.expectEqualStrings("compact.example.org", compact_ep.server);
    try std.testing.expectEqualStrings("443", compact_ep.port);
}

test {
    _ = @import("shunt_catalog.zig");
}
