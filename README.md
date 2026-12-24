# node-tool

`node-tool` 是一个使用 Zig 编写的轻量级本地节点库工具。

规划文档：

- [fancyss 未来待办：node-tool 规划](../../doc/todo/future_todo_node_tool.md)

它的职责边界是：

- 面向 `schema2` 节点库做结构化读写
- 为 shell 提供稳定的数据面接口
- 处理本地节点导出、导入、批量变更、排序、统计、预热计划

它不负责：

- 订阅下载
- 订阅格式识别与 URI 解析
- Xray API 控制
- `iptables/ipset/dnsmasq` 等运行时 orchestration

也就是说：

- 订阅输入仍然归 `sub-tool`
- 运行时热更新仍然归 `xapi-tool`
- geodata 资产仍然归 `geotool`
- `node-tool` 处理本地节点库，并提供高级分流档案的离线结构校验和引用解析

## 当前版本

发布版本见 [VERSION](VERSION)。开发工作树可能包含尚未分发的命令。

当前代码按 Zig `0.15.2` 编写并验证。

## 当前命令骨架

```bash
node-tool list
node-tool stat
node-tool find
node-tool current-env
node-tool find-duplicates
node-tool node2json
node-tool json2node
node-tool add-node
node-tool delete-node
node-tool delete-nodes
node-tool dedupe
node-tool warm-cache
node-tool runtime-artifact
node-tool reorder
node-tool plan
node-tool shunt-profile-validate --file shunt_profiles.json
node-tool shunt-profile-resolve --file shunt_snapshot.json
node-tool shunt-legacy-acl --file legacy_acl.json
node-tool shunt-plan --file plan_input.json
node-tool shunt-xray --file xray-request.json --output-dir /tmp/private/cold
node-tool shunt-cold --file xray-request.json --output-dir /tmp/private/cold
node-tool shunt-tcp4 --file tcp4-request.json --output-dir /tmp/private/tcp4
node-tool shunt-udp4 --file udp4-request.json --output-dir /tmp/private/udp4
node-tool shunt-dual --file dual-request.json --output-dir /tmp/private/dual
node-tool shunt-ondemand --file snapshot.json --output-dir /tmp/private/ondemand
node-tool shunt-runtime --file runtime-request.json --output-dir /tmp/private/material
node-tool shunt-bundle --file host-request.json --output-dir /tmp/private/host-material
node-tool shunt-preview --file comparison.json
node-tool shunt-trace --file probes.json
node-tool shunt-confirm --file confirmation_input.json
node-tool shunt-profile-migrate --file migration_input.json --output-dir /tmp/private-work/candidate
node-tool version
```

当前阶段：

- `version` 可用
- `list / stat / find / node2json` 已实现第一版只读能力
- `json2node / add-node / delete-node` 已实现第一版写能力
- `find-duplicates / dedupe / delete-nodes / reorder / plan` 已实现第一版能力
- 通过 Unix socket 直接访问 `skipd`，不依赖外部 `dbus` 可执行文件
- 当前只支持 `schema2`
- `warm-cache` 已实现 `json / env / direct-domains / webtest 节点级产物与聚合物料` 四类缓存预热
- `runtime-artifact` 已提供显式的统一运行产物导出入口，当前支持 `webtest / shunt` 两种 profile
- `json2node --reuse-ids` 已支持按 `_identity / _source_scope + _identity_secondary / _identity_primary` 复用旧节点
- `json2node --mode replace --reuse-ids` 在输入与现网一致时不会触发无意义重写
- `plan` 已输出 `added / updated / removed / moved / current_before / current_after / failover_before / failover_after / final_order`
- `plan` 的 `updated` 项已输出关键字段级 `changes`
- `plan --format shell` 已提供稳定的 `TAB` 分隔行协议，便于 shell 直接消费
- `find-duplicates / dedupe` 已支持 `identity / config / all` 三种匹配模式
- `add-node / json2node` 已支持重复节点自动 `skipped`，显式 `_id` 冲突直接报错
- `webtest` 运行结果缓存后续再接

## 第一阶段目标

当前已实现：

- `node2json`
- `list`
- `stat`
- `find`
- `json2node`
- `add-node`
- `delete-node`
- `delete-nodes`
- `find-duplicates`
- `dedupe`
- `reorder`
- `plan`
- `warm-cache`

后续优先实现：

- 更完整的 `warm-cache`
- 面向写库的 `plan`

强烈建议一起做：

- `list`
- `stat`
- `find`
- `reorder`
- `plan`

## 构建

直接构建：

```bash
zig build
```

构建后可执行文件位于：

```bash
./zig-out/bin/node-tool
```

生成多平台发布产物：

```bash
bash ./scripts/build-release.sh
```

默认目标：

- `x86_64`
- `armv5te`
- `armv7a`
- `armv7hf`
- `aarch64`

默认启用 `UPX` 压缩：

- `armv5te` 使用 `UPX 4.2.4`
- 其它目标使用 `UPX 5.0.2`

## 高级分流档案校验（开发中）

`shunt-profile-validate` 只读取 Schema v2，无需 DBus、节点目录、网络或运行中的插件。读取文件可使用 `--file` 或 `--input`，从标准输入读取可使用 `--stdin`、`-` 或不传选项。一次只能指定一个来源。示例在本仓库根目录执行，产物写入临时目录。

```bash
work=$(mktemp -d)
zig build-exe src/main.zig src/vendor/musl_sha256.c -lc -fsingle-threaded -O ReleaseSmall -femit-bin="$work/node-tool"
"$work/node-tool" shunt-profile-validate --file shunt_profiles.json
"$work/node-tool" shunt-profile-validate --stdin < shunt_profiles.json
zig test src/main.zig src/vendor/musl_sha256.c -lc -fsingle-threaded
```

输入只接受单个 UTF-8 JSON 文档。先检查原始结构，再补齐可选显示字段、裁剪地址两侧空白及统一 MAC 大小写，最后复查。保留数组顺序、旧版联合匹配的 `skip` 与休眠规则。`mac_hint` 仅供显示，不自动绑定。设备与规则 ID 共用命名空间，使用 1–64 位 ASCII 字母、数字、下划线或连字符。选中的自定义门闸最多 15 槽，规则目标端口单独校验。读取保护为 16 MiB、最多 32 层嵌套及 262144 个容器起始或标量标记（含对象键）。这些上限与设备运行配额分开计算。

| stdout 的 status | 意义 |
| --- | --- |
| `ok` | 退出码 0，`profiles` 为规范化档案。空设备列表合法 |
| `not_initialized` | 输入文件不存在 |
| `empty` | 文件或标准输入为空或只有空白 |
| `corrupted` | 非法 JSON、重复键、结构或字段错误，或旧 v1 未先迁移 |
| `future_schema` | 更高版本，调用者应只读保留 |
| `error` | 读取失败或超出资源保护上限 |

校验失败退出非零，不返回可用档案。`errors[0]` 包含 `path`、`code`、`message` 及可确认的 `device_id`、`rule_id`。例如 `devices[0].rules[1].port`。参数用法错误走通用命令行帮助。不要把 stdout 直接重定向回原输入文件。节点身份和预设用下述解析命令检查。实际端口占用、配额及 Xray 最终正则编译由后续阶段检查。

## 高级分流引用解析（开发中）

`shunt-profile-resolve` 与校验命令共用输入方式、读取保护与 Schema v2 校验。只读一个 UTF-8 JSON 快照，支持 `--file PATH`、`--input PATH`、`--stdin` 或省略参数。不读写 skipd，不自行猜测当前或历史节点。在上一级 fancyss 仓库根目录可用下列命令试跑 B01 的换号样本。

```bash
node --input-type=module -e '
  import { makeResolveCases } from "./scripts/tests/fixtures/shunt-v2-b03/cases.mjs";
  process.stdout.write(JSON.stringify(makeResolveCases().cases.find(c => c.id === "V22").input));
' | "$work/node-tool" shunt-profile-resolve --stdin
```

| 输入字段 | 约定 |
| --- | --- |
| `profiles` | 完整的 Schema v2 档案，先原样校验，再规范化并复查。设备及规则沿用 `id` |
| `nodes` | 当前节点目录数组。将节点库 `_id`、`_identity` 投影为 `id`、`identity`。ID 为无前导零的正整数字符串，目录内唯一。`type` 为非负整数。可带 `shuntSupported` 布尔值和 `cfgErr` 字符串。宿主须在生成快照时检查退役标记、协议、旁路程序与链式端点能力，不能交给本命令推测设备状态 |
| `mainId`、`mainMode` | 当前主节点 ID，空串表示未取得。模式为数字 0、1、2、3、5、6、7。模式 7 的系统探测也需要主节点 |
| `sourceNodes` | 可选，来自旧档案同一时点的可信目录，仅需 `id` 和原 `identity`。只给缺身份的旧引用补证，禁止以今天的节点目录冒充原快照 |
| `presets`、`customPresets` | 内置 `meta/presets.json` 数组及可选的定制数组。定制项取 `ss_basic_shunt_custom_presets` **外层** Base64 解码后的 JSON，保留 `domain_b64`、`ip_b64`。内置项按 `site`、`ip` 展开，展示样例不计入 |
| `rulesetRev` | 生成快照时计算的非空修订字符串，随报告带回。离线对照用两个 DAT、三个元数据文件及定制集计算摘要。宿主负责保证内容与修订来自同一时点 |

`ok=true` 时退出 0。`references` 按设备顺序、再按 `remaining_xray` 列出各规则及 `__default__`，含暂停和休眠项。通过 `cardId`、`ruleId` 定位原始引用。`kind` 保留动态 `main`、固定 `node`、`direct`、`block`，`nodeId` 表示当前解析到的物理编号。`physicalTags` 只列活动代理出口，按首次出现去重。直连和屏蔽分别使用 `direct`、`reject`。`presets` 按引用去重，域名与地址条件分列。

- 原编号与身份一致为 `exact`，否则仅在稳定身份唯一命中时返回 `rebound`。多候选为 `ambiguous` 并给出 `candidates`。无法证明身份为 `missing`。不支持或静态配置异常为 `unsupported`。内部解析器将未知目标标为 `unknown`，外部档案会先被结构校验拦截。
- 活动引用或系统主出口不可用时，仍给出诊断报告，`ok=false`，退出 1。不得拿部分成功的 `physicalTags` 应用配置。保留项会标出 `active=false`，重新启用时重查。候选编号累计上限 65536 个，引用及预设项的 JSON 字节累计上限 16 MiB。
- 读取、档案或目录错误返回 `errors` 并退出非零，不生成部分清单。重复节点编号使目录整体无效。重复预设 ID 为该项冲突，损坏的定制列表整项失效，不丢弃坏行后继续套用剩余条件。

旧 `sync-refs` 也优先匹配编号和完整身份。同名、同号或目录顺序不能替代身份。仅旧映射能证明同一订阅或来源内的唯一端点改名，且新旧身份的配置部分相符、目标仍唯一存在时，允许沿用该映射。新档案解析不依赖旧同步命令，也不回写休眠配置。

## 3.6.11 ACL 只读预检（开发中）

`shunt-legacy-acl` 读取一次脱敏快照，供高级分流迁移前对照。与上述两条命令共用文件、标准输入和严格 JSON 读取方式。不连接 skipd，不运行 Shell，不学习 MAC，不改端口键，也不执行防火墙命令。

```bash
"$work/node-tool" shunt-legacy-acl --stdin <<'JSON'
{
  "dbus": {
    "ss_basic_mode": "7", "ss_basic_type": "4", "ss_basic_shunt_ingress_mode": "2",
    "ss_acl_default_mode": "0", "ss_acl_default_mode_format": "2",
    "ss_acl_match_2": "ip_mac", "ss_acl_ip_2": "192.0.2.9",
    "ss_acl_mac_2": "02:00:00:00:00:09", "ss_acl_mode_2": "5",
    "ss_acl_port_2": "80,443", "ss_acl_udp_2": "1", "ss_acl_quic_2": "0"
  },
  "ipv6_active": true
}
JSON
```

- `dbus` 的值是字符串，取实际 `ss_acl_*` 原始键和主模式、节点类型、混淆、SHU 入口、UDP 和 QUIC 全局配置。保留未设置、空串、单复数端口键的区别。只传必要字段，不传密码、整份节点或订阅。`ss_basic_type` 和 `ss_basic_ss_obfs` 应对应运行节点。没有类型时须提供布尔 `udp_capable`。同时提供时两者要一致。
- 可用数字 `runtime_mode` 指定已确认的运行主模式。未提供时以 `ss_basic_mode` 进入 ACL 函数。`cold_start_mode` 单列完整启动对不支持 UDP 的游戏主模式作出的降档。`neighbors` 可选，格式为 `{"192.0.2.9":"02:00:00:00:00:09"}`，仅表示同一时点可取得的邻居证据。缺证据的行会标记待复核。
- `ipv6_active` 为可选布尔值。`ipv6_requested` 从开关键读取，不能据此证明实际挂链。两族都生成条件投影，`entries[].hooked` 表示该场景下是否经过本表，IPv6 状态未知时为 `null`，明确不挂的 mangle 为 `false`。IPv4 按插件正常运行且挂链成功推演。
- `rows` 按数字索引升序保留完整行，`skipped` 给出不完整行索引。`source4`、`source6` 为空表示该行在对应族没有可用来源。`mac_hint` 只作显示。`mode` 决定门闸，`action_mode` 决定动作链。`default` 的索引为空串。旧端口区间使用冒号，非规范数字、非递增范围、超限或无法确认的类型会拒绝解析。
- `entries` 需按地址族和表分别保序读取。`policies` 的 `first_match` 按目的集合首个命中执行。`forward=true` 在 nat、mangle、filter 分别代表 REDIRECT、TPROXY、REJECT。`tcp_tail` 与 `udp_tail` 为假时表示链尾隐式返回。`review` 列出可能影响迁移的证据或差异，`index=""` 代表全局或默认策略。
- `ok=true` 仅代表旧策略可读，`migration_verified` 固定为 `false`。端口未命中、黑白名单交集、回国链尾和缺少动态证据等情况必须另行比较。解析错误退出非零且不返回部分规则。

离线复测从 fancyss 根目录运行 `python3 -BS scripts/tests/shunt-legacy-acl.py "$work/node-tool" --json`。命令会从本地固定 Git 对象提取旧版函数，在独立命名空间和 chroot 内核验。输入为测试套件内的合成样本，不读取主机实时配置。

## 高级分流迁移候选（开发中）

`shunt-profile-migrate` 只生成离线候选。不连接 skipd，不启动服务，不写入插件目录。命令必须显式指定 `--output-dir`，输入可选 `--file PATH`、`--input PATH` 或标准输入。不要将路由器的完整 DBus 导出、密码或订阅链接放进输入。`source.json` 会逐字节保留所提供的材料。

以下示例使用上文在 `$work` 编译的测试件。目录应为 `/tmp` 下独立的临时工作区。父目录须已存在，叶目录由命令创建。

```bash
scratch=$(mktemp -d /tmp/fss-migrate.XXXXXXXX)
"$work/node-tool" shunt-profile-migrate --stdin --output-dir "$scratch/dbus" <<'JSON'
{
  "source": "dbus",
  "dbus": {
    "ss_basic_mode": "7", "ss_basic_type": "4",
    "ss_basic_shunt_ingress_mode": "5", "ss_basic_shunt_rules": "W10=",
    "ss_basic_shunt_default_node": "DIRECT",
    "ss_acl_default_mode": "follow", "ss_acl_default_mode_format": "2",
    "ss_acl_default_ports": "all", "ss_acl_default_udp": "1", "ss_acl_default_quic": "0",
    "ss_acl_mode_2": "7", "ss_acl_port_2": "all", "ss_acl_match_2": "ip_mac",
    "ss_acl_ip_2": "192.0.2.9", "ss_acl_mac_2": "02:00:00:00:00:09"
  },
  "ipv6_active": true, "mainId": "1",
  "nodes": [{"id":"1","identity":"main-a","type":4}],
  "presets": [], "rulesetRev":"offline-example"
}
JSON
"$work/node-tool" shunt-profile-validate --file "$scratch/dbus/profiles.json"
```

- **正式版**　使用 `source="dbus"`。`dbus`、`neighbors`、`runtime_mode`、`ipv6_active`、`udp_capable` 与旧 ACL 预检一致。另给 `nodes`、`mainId`、`presets`、`rulesetRev` 和可选的 `sourceNodes`，约定同引用解析。正式输入应携带真实预设与修订。`ss_basic_shunt_rules`、`ss_basic_shunt_custom_presets` 沿用旧式 Base64，内部自定义字段也保留其独立编码。没有来源证据不能用当前同号节点补身份。
- **Demo**　单份原始 v1 可直接输入，或用 `{"source":"demo","profiles":...}`。有运行快照时加 `appliedProfiles`。外层修订信息 `savedRev`、`appliedRev`、`runtimeState` 成组提供。保存与运行分别校验，任一份损坏或修订冲突均不导出。混合版本只转换 v1，原 v2 内容不变。
- **目标保护**　若调用方已经读到目标档案，在输入中提供 `existingProfiles`。已有 v2 不覆盖，目标损坏或版本过高时拒绝。已有 v2 的历史回执可另给 `existingContextDigest` 以复查节点和规则库等证据。命令不主动读取真实目标。
- **输出**　新目录权限 0700，文件权限 0600。保存 `source.json`、`profiles.json` 和最后生成的 `report.json`。Demo 双快照多一份 `applied_profiles.json`。DBus 多两份 `custom_presets.json` 和 `resolved.json`。禁止路径跳转、软链接及 `/tmp/upload` 和 `/tmp/mnt`。同一目录只有在文件集、权限和字节完全一致且无额外硬链接时才只读复用。冲突、局部结果或损坏一律不覆盖。
- **来源校验**　`sourceDigest` 对应输入原文的 SHA256。`legacySourceDigest` 对应旧 DBus 键值对象，写入候选的 `migration_meta.legacy_source_digest`。`contextDigest` 单独记录节点、旧身份、邻居、主模式、能力、预设和规则库修订等输入。后两项递归按对象键排序，数组保序，对紧凑 JSON 计算摘要。Demo 保留原档案元数据，来源摘要只放在报告。
- **结果判断**　`candidate` 仅表示生成候选，`review` 表示仍有阻断项，`existing` 表示已有 v2 且未创建输出目录。三者退出码均为 0，绝不能仅据退出码执行覆盖。`migrationVerified` 固定为 `false`。错误退出非零，原始 JSON、参数或旧字段损坏时不生成部分候选。检查 `issues` 中的 `blocking`、`index`、`rule_id` 和 `key`。旧 ACL 的空索引代表默认行或全局项，固定兜底使用 `__default__`。`resolved.json` 只描述节点和预设解析，不判断新旧路由策略是否等价。
- **回归**　从 fancyss 根目录运行 `python3 -BS scripts/tests/shunt-profile-migrate.py "$work/node-tool" --json`。默认重新生成 B04 原版对照。也可通过 `--b04-report PATH` 使用已固定摘要的离线对照文件。多个位置参数可传宿主二进制与 QEMU 包装程序，结果需完全相同。

## 高级分流有效计划（开发中）

`node-tool shunt-plan` 一次读取完整的 UTF-8 JSON 快照，从标准输出返回一份版本为 1 的计划。默认读标准输入，也可用 `--file PATH`、`--input PATH` 或 `--stdin`。命令不接受输出路径、DBus 套接字或运行操作。不会读取实时路由状态、查询 DNS、分配实际监听或写入插件配置。

在 fancyss 根目录用上文编译的程序及 B01 合成样本，可直接查看电视规则与默认主机的输出。

```bash
python3 -BS - <<'PY' | "$work/node-tool" shunt-plan --stdin
import json, runpy
kit = runpy.run_path("scripts/tests/fixtures/shunt-v2-b06/matrix.py")
print(json.dumps(kit["request"]()))
PY
```

### 输入

沿用 `shunt-profile-resolve` 的 `profiles`、`nodes`、`mainId`、`mainMode`、`presets`、`rulesetRev`、可选 `sourceNodes` 和 `customPresets`。主模式限 1、2、3、5、6、7。设备与默认行可显式选 0。已保存版和运行版各用自己的完整上下文调用。不要传旧 DBus 原文代替 v2 档案。

| 参数 | 说明 |
| --- | --- |
| `proxyIpv6` | 必填布尔值，记录用户选择。有效 IPv6 和代理 AAAA 另行计算 |
| `capabilities` | 按 FssBridgeV2 提供 `ipv6Ready`、`ipv6Deferred`、`xtMacV4`、`xtMacV6`、`ipsetV6`、`dnsPlan`、`dnsGroupsUsed`、`dnsGroupsMax`、`isLite`、`supportedSidecars`、`unsupportedProtocols`。`arch` 建议用实际包平台或 ABI 名。B01 兼容快照可省略 `ip6tables`、`tproxyV4`、`tproxyV6`、`policyRoutingV4`、`policyRoutingV6`，省略时假定可用，正式宿主应提供实测值 |
| `limits` | 可部分提供 `maxDevices`、`maxKernelCards`、`maxXrayCards`、`maxRules`、`maxTargets`、`maxSidecars`，缺项用开发基准 56、32、24、64、48(64位)/24(32位)、16(64位)/8(32位) 并提示。可另设 `maxPhysicalRules`、`maxSidecarProcesses`、`maxListenerFds`、`maxTuic`、`maxSsr`、`maxAnytls`。均为非负整数。若给 `isLite` 须与能力一致 |
| `catalogRev` | 可选的节点目录修订。节点的 `configDigest` 可用于记录配置指纹。不要提供密码、订阅或节点原始配置 |
| `slots`、`occupiedPorts` | 可选的 `{"设备ID":3341}` 本机已提交绑定与外部占用或待回收的端口数组。按 ID 复用已有槽位，保留暂停及休眠绑定。新槽位按 ID 稳定试排，双栈共用。宿主应传入当前设备的真实槽位表 |
| `xrayLists` | B11 候选必须具备四份完整用户名单。普通诊断可省略。提供时按 `whiteDomains`、`whiteCidrs`、`blackDomains`、`blackCidrs` 给出数组，空名单显式写 `[]`。计划仅输出 `xrayListsDigest`，名单变化会影响预览和确认 |
| `migration` | 带旧来源摘要的 v2 必须提供 `{"sourceJson":"原始 UTF-8 文本","report":回执对象}`。分别读 B05 的 `source.json` 原始文本和 `report.json`。Demo 同时有运行版时，可加 `applied:true` 选择运行版。命令在内存复算原始转换，核对候选、回执、定制集和相应目录。B05 的阻断项不能靠删除回执字段解除 |

节点目录使用 B03 的 ID、身份、协议和能力字段。链式目标另需 `chain_relay_id`、`chain_relay_identity`、`chain_landing_id`、`chain_landing_identity`。如有来源字段，按 `_profile_id`、`_airport_identity`、`_source_scope`、`_source_url_hash`、`group` 等核对。`server` 应由宿主投影为端点主机，不能传整段 URI。只检查提供的静态证据，缺少服务器时给出提示。未验证 DNS 同址或实际二进制文件。

### 读计划

- `ok=true`、`status=planned` 退出 0。结构或上下文非法时只返回错误。能力、引用、槽位、配额或迁移检查不通过时，`ok=false`，退出 1，可能附带完整诊断。禁止执行阻断计划。`migration.matches` 仅表示证据一致，不能据此认定原行为等价。
- `system` 记录系统保护，`devices` 记录设备状态和按地址族跳过的原因。`ipv4.entries`、`ipv6.entries` 按同一档案顺序投影，末行为默认主机。先匹配 `source` 并锁定，再执行 `gate`、`policy`，所有分支均终止。逻辑集合名在 IPv6 下使用 `setSuffix`。`filter443` 仅对待代理目标执行拒绝。实际链、ipset 和策略路由仍由后续阶段生成。
- `listeners`、`slots` 是需求和试排。3333 用于共享树或普通主核心，3335 仅供主模式 7 的固定主节点设备，3341–3399 供专属设备。无引用入口不保留监听。`references` 包含保留引用，`outbounds` 和 `sidecars` 只列当前所需的物理节点与旁路。多条 AnyTLS 旁路可共享进程，节点配额仍分别计算。
- 本机已提交映射优先于旧 `port_slot` 提示。同 ID 的旧提示产生 `slot_local`，提示被另一设备保留时产生 `slot_reserved`。外部冲突产生 `slot_reassigned`，用对应行的 `requested` 和 `port` 查看旧值与试选值。59 个槽位耗尽报 `slot_exhausted`，固定端口冲突报 `listener_busy`。计划不会写回槽位、检查真实套接字或释放端口。调用方在加载成功且核对监听归属后才可发布，再单独处理旧端口排空。
- `routing.trees` 中的物理规则按入站隔离，附设备、逻辑规则和唯一物理标签。黑名单标记、兜底和固定主节点行单独计数。`routing.dns` 将普通代理域、按需动态域、静态 IP、不能投射的条件和来源分列。DAT 标签是待展开引用，地址集合与域名命中仍需运行证据。
- `conflicts` 报告各族覆盖程度及前序设备。`resources` 列实际需求和有效上限，超限不裁剪。`lowerBound=true` 表示引用缺失时只能计已知需求，`routingCompiled=false` 表示未发布不完整路由。监听 FD 为透明入口的最低需求，不含 API、DNS、代理连接或独立服务的其他开销。`profileDigest` 是规范化内容指纹，尚未作为提交确认凭据。

离线回归使用 `python3 -BS scripts/tests/shunt-plan.py "$work/node-tool" --json`。可用 `--b04-report PATH` 复用已固定摘要的原版观察报告。支持同时给出多个宿主或 QEMU 入口逐份比对。独立计时入口 `scripts/tests/fixtures/shunt-v2-b06/measure.py` 只测宿主进程和计划生成。

## 双快照预览、试算与确认（开发中）

`shunt-preview`、`shunt-trace`、`shunt-confirm` 均只读单份 JSON，接受 `--file`、`--input` 或标准输入。不连接路由器、不执行服务命令，不接受输出目录或 DBus 参数。下列示例在 fancyss 根目录执行，沿用前文临时编译的 `$work/node-tool`。

```bash
python3 -BS - <<'PY' > "$work/preview-input.json"
import copy, json, runpy
kit = runpy.run_path("scripts/tests/fixtures/shunt-v2-b06/matrix.py")
running = kit["request"]()
candidate = copy.deepcopy(running)
d = candidate["profiles"]["devices"]
d[0], d[1] = d[1], d[0]
query = dict(kit["TV"], destIp="198.51.100.23", sets=[], dat=["geosite:media"], sniffed=True,
             xrayLists=dict(whiteDomains=[], whiteCidrs=[], blackDomains=[], blackCidrs=[]))
print(json.dumps(dict(baseRev=7, running=running, candidate=candidate, queries=[query])))
PY
"$work/node-tool" shunt-preview --file "$work/preview-input.json" > "$work/preview.json"
jq '.tier, .changedServices, .affectedDevices, .traces' "$work/preview.json"
jq --slurpfile p "$work/preview.json" '.confirmation=$p[0].confirmation' \
  "$work/preview-input.json" | "$work/node-tool" shunt-confirm --stdin | jq '.confirmed'
jq '{snapshot:.candidate, queries}' "$work/preview-input.json" | "$work/node-tool" shunt-trace
```

### 预览输入和确认边界

- `running` 和 `candidate` 各自是完整的 `shunt-plan` 输入快照，各用自己的档案、主模式与主节点、节点目录、预设、规则库修订、能力、限额和槽位。命令重新编译两份计划，不接受外部提供的编译结论。`baseRev` 必填，对应候选档案的基础修订。运行档案可以更旧。若提供 `savedRev`、`appliedRev`，必须分别与基础修订和运行修订一致。`editGeneration` 可区分同一基础修订中的多次编辑。
- 只有旧 DBus 而无运行版 v2 时，使用 `legacyRunning:true` 代替 `running`，并给 `candidate.migration` 携带 B05 原始快照与回执。允许对来源完整的候选给出只读试算。无有效运行计划时 `tier=null`，不会签发确认。损坏的活动树、无效链式依赖及错配的迁移证据不输出可误用的路径。
- 可确认时 `confirmation` 绑定 `baseRev`、`appliedRev`、`editGeneration`、`planId`、`candidateDigest`、`runningDigest`、`catalogRev`、`rulesetRev`。无外部节点目录修订时以投影目录摘要替代。将原确认连同**重新读取的当前两份快照**传给 `shunt-confirm`。命令重算并逐字段比对。通过只表示快照相符，`confirmed=true` 不会写配置或启动服务。旧确认、缺少字段、修订冲突或阻断项会被拒绝，需重新预览。
- 摘要使用 SHA256，属于离线内容标识，不是登录凭据、签名或防重放授权。真实宿主仍需认证、锁内读取、申请号去重和提交前复查。不要把提交请求自身提供的快照当成实时状态。前端预览桥采用仅供 Demo 使用的 `mock-` 标识，不能作为正式后端凭据。
- `stats`、`trafficStats`、`telemetry`、`ui`、`skin`、`pagePreferences`、`statsRev` 等采样或界面上下文不进入确认。已保存档案中的设备名称、图标和出口展示顺序属于持久编辑，可以只需 Tier 0，但仍应重新预览。确认会核对节点内容，不能靠保留编号或只更新延迟冒充节点配置未变。
- `risks` 单独列出启用全局引流、兜底非直连的活动树。未得到完整保护时，须先明确知晓风险，将该树 `global_ack` 设为 true、`global_ack_digest` 设为本次风险的 `digest`，再发起预览。真实唯一的内置 `chnlist` 须覆盖 `geosite:cn`、`geoip:cn` 和 `geoip:private`，同时启用全端口 TCP/UDP 直连，且前方没有无法排除遮蔽的非直连规则。缺失或重名时不视为已保护。风险确认不会解除其他错误。

### 如何读取结果

`runningPlan`、`candidatePlan` 为两份独立计划。`affectedDevices` 含设备 ID、名称、前后顺位、两族优先级、入口、门闸、有效出口、变化原因和逻辑规则 ID。`actions` 和 `changedServices` 保留各项工作，`tier` 取最高目标等级。0 表示没有运行产物变化，1 为仅 Xray 路由，2 为防火墙、静态集合或增量出站，3 为 DNS 投射或策略，4 为主模式、监听、出站替换或旁路等需要受控重启的变化。`hotReloadVerified=false`。Tier 1–3 仍可能需要降级重启，不能承诺不断流。诊断回包须先检查 `ok`、`errors` 和 `conflict`。成功退出 0，失败、过期或被阻止退出非零。

从 0.1.55 起，`actions.setLayout` 比较双栈网桥使用的集合及其物理槽位。首次启用按需引流、移除最后一个按需入口或改变集合编号时，预览会明确要求 Tier 4，待确认后重建。已有集合增删网段仍走 Tier 2。IPv6 不可用时，`dual.json` 的 `requested`、`reason` 和 `filterAAAA` 分别记录请求、降级原因与过滤策略。仅改变未接管的 IPv6 网段时，如果 Xray 路由有变化且其他资源不变，走 Tier 1。

### 流量试算

`shunt-trace` 输入 `{snapshot,queries}`。预览可选 `queries`，共用同一请求时直接给出请求对象。两时点证据不同时，单项为 `{running:请求对象,candidate:请求对象}`。上限 256 项。试算请求本身不改变配置确认。

| 字段 | 约定 |
| --- | --- |
| `family`、`network`、`port` | 必填，`ipv4` 或 `ipv6`，`tcp` 或 `udp`，1–65535 的数字 |
| `ip`、`mac`、`skipDeviceMatch` | 来源证据。只试默认主机可显式跳过设备匹配 |
| `domain`、`destIp`、`targetType`、`protocol` | 目标域名、实际地址、`domain` 或 `ip` 和已知的协议。协议允许 `http`、`tls`、`quic`、`bittorrent`、`unknown` |
| `sets` | 本次目标 IP 在内核命中的集合。IPv6 使用带 6 的集合名。兼容原有的 `white_domain`、`black_domain` 正命中标记，须同时提供域名 |
| `xrayLists` | 本次 Xray 使用的独立名单对象。可分别给出 `whiteDomains`、`whiteCidrs`、`blackDomains`、`blackCidrs` 四个数组 |
| `dat`、`sniffed` | 已核实的 `geosite:…`、`geoip:…` 分类列表及是否已核实嗅探结果 |
| `system` | 路由器本机流量、探测或 API、SOCKS、DNS 等固定路径标记 |

`sets` 和 `dat` 均表示完整的当次归属证据。空数组表示已核实没有命中，缺少证据时应省略字段。命令不会联网查询或执行外部正则。`certainty` 为 `certain`、`conditional`、`insufficient`。应同时阅读 `steps`、`notes`、`kernelAction` 与 `action`，区分内核放行、已进 Xray 后直连和无法确定的分支。仅有域名样例不足以证明 DNS 已回填。

**内核与 Xray 独立判定。** DNS 可以把不同域名的地址回填到同一 `black_list` 或 `black_list6`。这个集合只参与入口筛选。进入 Xray 后先判系统直连和用户白名单，再按 `blacklist_policy` 确定用户黑名单的位置。`legacy_before_user_rules` 在分流规则前判断，`after_user_rules` 只在用户规则均未命中时判断。由白名单放行时查看 `kernelAction`，可以区分内核直连与经 Xray 直连。

每个名单数组分别提供完整证据。域名支持裸域名、`domain:` 后缀和 `full:` 精确匹配，地址支持双栈单 IP 和 CIDR。域名与网段任一命中即可。只传给定时点实际生效的 Xray 条件，不能用 DNS 合并文件填充。缺项表示未知，显式 `[]` 表示已确认该项为空。缺失的证据若影响当前路径，会给出 `conditional` 及原因。已命中前序规则时，后置黑名单未知不影响该结果。旧域名标记与显式域名列表矛盾时拒绝请求。运行和候选名单不同时，给出两个请求各自的 `xrayLists`。这些试算字段不写入档案，也不参与配置确认。

如果快照已含 `xrayLists`，试算以该快照为准，查询不再重复传入或覆盖它。只有快照未含名单时，才可按单次请求补充名单证据。

统一复测入口为 `python3 -BS scripts/tests/shunt-preview.py "$work/node-tool" --json`。支持多个本地或 QEMU 可执行入口，以及 `--b04-report` 复用摘要已验证的原版观察记录。单独复现 B08 用 `"$work/node-tool" shunt-trace --file scripts/tests/fixtures/shunt-v2-b07/blacklist-probe.json`。

## 高级分流应用事务（B24）

`node-tool shunt-journal --output-dir "$ledger" --stdin` 每次从标准输入读一份 JSON。`$ledger` 必须是已存在的 0700 私有目录，路径位于 `/tmp/`、`/jffs/` 或 `/data/`，末级目录名为 `shunt-ledger`。不允许软链接、`upload` 或 `mnt` 路径段。目录由后端选择。`load` 会返回含节点参数的完整配置，只能写入当前事务私有文件。浏览器不能直接调用该命令或提供核验结果。

| 操作 | 输入和作用 |
| --- | --- |
| `seed`、`init` | 用 `snapshot`、`options` 生成初始快照。核验运行状态后，将对应 `verified` 交给 `init` 一次性建立保存版和应用版 |
| `save` | `baseRev` 必须等于当前保存修订，`snapshot.profiles.rev` 恰好加一。更新保存版，不改运行指针 |
| `state`、`load`、`pending` | 读取指针、按 `side` 读取 `saved` 或 `applied`，有事务时还可以读取 `last_good` 或 `candidate`。`pending.committed` 用于选择恢复方向 |
| `begin` | 绑定 `requestId`、B07 的 `confirmation`、后端复核的 `tier`、`steps` 和 `policy`。同号同内容返回已有回执，内容不符返回 `conflict` |
| `mark` | 按顺序记录已完成的步骤，之后记录 `published` 和 `verified`。没有完整证据不能标为已核验 |
| `commit`、`ack` | 核验通过后切换运行指针，再写终态回执。意外中断时先查运行指针和请求号 |
| `rollback`、`error` | 核实恢复后才能写回滚成功回执。恢复失败时保留事务和错误原因，允许重试 |
| `status`、`clear` | 按请求号查询结果。仅在回执与运行指针一致、宿主已清理旧资源后撤销未完成标记 |

`verified` 由受信任的宿主生成，包含快照 `key` 和八项成功标志 `pid`、`listeners`、`rules`、`sets`、`dns`、`exit`、`slots`、`files`。node-tool 校验绑定、顺序和证据完整性，服务检查与流量探测由调用者执行。宿主须在整个操作期间持有应用锁。目录锁只覆盖单次命令。冲突使用 JSON 返回，调用者还须检查 `status`。

主仓回归入口为 `python3 -BS scripts/tests/shunt-journal.py "$NODE_TOOL"` 和 `python3 -BS scripts/tests/shunt-crash.py "$NODE_TOOL" "$LAB/bin" "$LAB/anyserver"`。后者使用 B16–B23 的测试工具和独立网络命名空间。

## 档案初始化与恢复（B26）

`shunt-journal` 在物理路径以 `/configs/fancyss/shunt-ledger` 结束时管理正式档案。调用者须先解析受信任的挂载路径并准备私有目录。主目录和账本目录均为 0700，文件为 0600。独立试验使用同布局的临时目录，旧的 B24 单独账本不自动接管档案。

| 操作 | 约定 |
| --- | --- |
| `archive-install` | `source` 为 `{"source":"new"}` 或 B05 的 `dbus`、`demo` 输入。已有原始档案优先读取。源文件或 DBus 先存到受限目录，遇到未来版本、损坏或未完成事务拒绝新建替代品 |
| `archive-normalize` | 宿主完成旧键解析、内联转换和 DAT 编译后，在安装锁下分别重建保存版与运行版，核对原修订并移除旧来源副本 |
| `archive-info`、`archive-load` | 分别读取状态摘要和完整私有档案。`appliedRev=null` 代表尚无已应用版本。`stored` 表示保存版与上次应用版一致，不证明当前服务运行 |
| `archive-boot` | 需要布尔值 `enabled`。返回 `disabled`、`unapplied` 或 `ready`。仅输出已应用内容及对应槽位，不输出未应用的草稿 |
| `archive-save`、`archive-discard` | 按 `baseRev` 防止覆盖。提交的 `profiles.rev` 等于基线加一。丢弃时使用已应用内容生成下一修订，防止旧请求再次有效。仅编辑档案时保留暂存上下文 |


`shunt_profiles.json`、`shunt_applied.json` 和 `port_slots.json` 为私有文件。先同步 `archive.next`，再依次替换视图，最后写入带校验的 `archive.json` 并清理意图文件。恢复前逐一核对旧内容或候选摘要。正式应用仍走 B24 的运行核验和提交路径。`archive-load`、`load` 和 `archive-boot` 的结果须由可信宿主私下消费，不能直接作为管理 HTTP 接口。调用者需检查 JSON 的 `ok`、`status` 和迁移诊断。

在主仓运行 `python3 -BS scripts/tests/shunt-archive.py "$NODE_TOOL" "$LAB/bin" "$LAB/anyserver"`，以及 `python3 -BS scripts/tests/shunt-storage.py "$NODE_TOOL"`。

### 高级分流保存与应用（0.1.57）

预览、档案与请求摘要继续使用 SHA-256。`src/vendor/musl_sha256.c` 取自 Zig 0.15.2 内置 musl 的 `lib/libc/musl/src/crypt/crypt_sha256.c`，只取独立的公有领域 SHA-256 部分，末尾是本工具的三个接口。无需固件安装密码库。`zig build test` 会执行单元测试，包含单次与分段输入和 Zig 标准库的逐字节对照。

读取运行记录时对实际内容算一次摘要，同时校验文件记录和版本引用。摘要编码、修订号、预览凭据、写入回读和崩溃恢复流程沿用 0.1.56。

### 定制集合与自动迁移（0.1.56）

定制集合在 `customPresets` 中保存 `extra.site`、`extra.ip` 的完整内容摘要及内置标签引用。文件名严格由固定前缀、摘要前 16 位和 DAT 扩展名构成，分类固定为 FSS。文件名不从网页输入读取。带 `extra` 的命名集合编译为两条按 OR 匹配的外部 DAT 引用，DNS 和静态集合按需解析同一份文件。正式升级只从旧档案导入一次，取消手工选择接管入口与退版重迁。

## 私有备份（B30）

`shunt-journal` 的 `archive-export` 只用于本机私有备份。格式版本 1 的 `shunt_profiles` 保存两版规则、定制集、迁移报告及已绑定的两版主节点身份和运行选项。无已应用版时不补造运行状态。节点和主备来自外层私有 JSON。不要把这份文档用于公开分享、状态接口或日志。

`archive-restore` 只接受空的私有暂存目录。宿主传入 `backup`、从备份自身提取的 `source` 和本机重新核对的 `host`。主节点编号与身份须匹配。对已绑定的运行版和草稿分别编译，检查规则、资源配额和占用端口，生成新的账本。不会带入源机的端口表、旧确认、回执或未完成事务。仅在宿主验证数据库写入和档案回读后才完成恢复。外层 `schema_version=2` 旧备份走 `archive-install` 迁移，不继承目标机原有分流档案。

回归入口为主仓 `scripts/tests/shunt-lifecycle.py`、`scripts/tests/shunt-legacy-install.sh` 和 `scripts/tests/backup-tar.sh`。

## 订阅和规则库变更（B29）

已初始化的 v2 账本接受以下 `shunt-journal` 私有请求。宿主持有写锁并从本机取数。不要把完整节点、候选、确认凭据或核验结果交给浏览器。

| 操作 | 输入与结果 |
| --- | --- |
| `catalog-usage` | `query` 指定 `kind=node`、`id` 及当前 `identity`，或 `kind=preset` 和 `id`。按运行版及独立草稿列出卡片、规则、引用位置与活动状态。 |
| `catalog-check` | `catalog` 可更新 `nodes`、`presets`、`customPresets`、`rulesetRev` 及 `catalogRev`。切主另给 `switchMain` 中的 `fromId/fromIdentity/toId/toIdentity`。结果为 `noop`、`blocked` 或 `changed`。 |
| `catalog-stage` | 按原请求及 `ticket` 重新计算，绑定前后两份快照。只在仍匹配时生成私有候选和 `catalog.pending`。 |
| `catalog-candidate` | 按票读取投影后的运行版。已暂存草稿始终独立，不能作为切换输入。 |
| `catalog-commit`、`catalog-abort` | 传票及 `verified`。前者核验候选，后者先恢复并核验旧版。未结期间禁止并行写账本。 |
| `catalog-status` | 私有恢复入口。若状态文件已切换，继续完成提交，否则先恢复旧服务。 |

订阅仅改 SNI 时要求同一账号、旧新唯一身份、相同原编号和其余业务字段一致。仅有相同名称、编号或用户组均不能作为换绑依据。无唯一目标时保留原意图。活动引用缺失会阻断本次发布。仅休眠或暂停的引用可保留为待修复项。

回归入口为主仓的 `scripts/tests/shunt-catalog.py` 及 `scripts/tests/shunt-catalog-hooks.sh`。前者需要 B24 试验二进制，另将 `fixtures/shunt-v2-b29/skipd.c` 静态编译为试验目录内的 `private-skipd`。不要将该模拟服务打进插件。

## 独立的按需候选（B17）

`shunt-ondemand` 读取与 `shunt-plan` 相同的完整快照，重新编译设备顺序、有效入口和规则引用。传入 `--bin-dir`、`--dat-dir` 可指定受信任的工具及 DAT 目录。默认分别为 `/koolshare/bin` 和 `/koolshare/ss/rules_ng2/dat`。只有展开分类时才直接调用该目录的 geotool。输出目录沿用 0700 私有父目录规则。条目不可解析、分类缺失、资源不足或已有不同内容时拒绝生成。本命令不写 DBus、ipset 或解析器配置。

| 文件 | 用途 |
| --- | --- |
| `sources.json` | 展开前的选择器、设备与规则来源、不能投射的条件、地址族和入口。相同选择器保留全部有效贡献者 |
| `ordinary.tokens` | 全部代理域名的审计视图，含按需设备贡献，保留 domain/full 前缀。不会传给旧版全局黑名单生成函数 |
| `regular.tokens` | 只保留至少有一条普通代理树引用的域名。两类入口同时引用时，域名仍在本表，供两套解析器计算交集 |
| `shunt_ondemand_domains.txt`、`shunt_ondemand_full.txt` | 后缀和精确域名分别去重排序。解析器接入需保持匹配范围 |
| `shunt_od_static.txt`、`shunt_od_static6.txt` | 按有效地址族展开并规范化的静态网段，单 IP 补 /32 或 /128 |
| `receipt.json` | 计划摘要、规则库版本、逻辑集合、候选条数和各列表的 SHA256 |

只投射有按需入口的模式 7 树。启用的非直连目标含拒绝规则。协议、端口、any、keyword 和 regexp 只能在流量进入 Xray 后参与判断。只有旧跟随引用、没有独立按需入口的共享树不贡献候选。

试验控制器将计划中每族的逻辑集合映射到本轮私有名称，动态集合为 `hash:ip`，默认回收超时 86400 秒，静态集合为 `hash:net`，不设超时。冷切换在规则库版本、域名与精确列表不变时按剩余时间迁移动态地址。列表改变后需要解析器重新回填。每次切换都从新候选重建静态集合。

沿用 B16 的主机目录，加入本机可执行的 geotool，在主仓运行 `python3 -BS scripts/tests/shunt-ondemand.py "$NODE_TOOL" "$LAB/bin" "$LAB/anyserver"`。QEMU 用法与 B16 相同。自动化用受控 A/AAAA 应答定向写入私有集合以核对转发和回收，正式解析器回填由后续阶段验证。

## 冷启动隔离原型（B16）

`shunt-cold` 与 B11 的 `shunt-xray` 使用同样的请求和文件格式。主模式 7 走原编译器。为验证 7 → 2 → 7，冷启动入口额外允许主模式 2 的单个原生主节点。此时模式 7 设备休眠，只有实际需要转发时才产生 `redir-in`，无共享树、专属树或旁路。旧的 `shunt-xray` 对主模式 2 仍返回 `inactive_mode`。配置签名、出站材料校验和计划复核保持启用。

主仓 `ss_shunt_trial.sh` 的 `cold-run` 只在 B09 私有目录中使用 B15 的独立输入及上游链路，按行接收 `start`、`status`、`stop`、`quit`。调用方提供 `request.json` 快照和 `scope.json` 测试范围。运行摘要包含快照、测试范围和所用文件的本地指纹，以及计划、出站请求、配置和规则索引的摘要。相同请求仅在资源归属和实际服务检查通过后复用。候选不合法时保留当前实例，新启动阶段失败时清理候选并重新拉起旧实例。停止或控制管道关闭时撤销私有资源。`cold-recover` 用于外部复查清理。

试验使用独立端口及专用回显服务，不能直接用在普通 LAN。B12 旁路只在旧核心已停止、候选就绪并提交后立即回收无引用的进程。原有热切换路径继续使用宽限期。正式启动未启用这条试验路径。

主仓 `scripts/tests/shunt-cold.py` 在 Ubuntu 私有命名空间验证 C1–C5。测试目录需提供同架构的 `xray`、`proc-tool`、`dnsclient`、`xapi-tool`、`anytls-zig`、`chinadns-ng`。用 QEMU 执行随包 ChinaDNS-NG 时，将同架构静态 QEMU 复制为目录中的 `chinadns-ng`，再用 `--emulated` 指向 ARM 程序。

```sh
(cd scripts/tests/fixtures/shunt-v2-b16 && go build -mod=readonly -o "$LAB/anyserver" .)
python3 -BS scripts/tests/shunt-cold.py "$NODE_TOOL" "$LAB/bin" "$LAB/anyserver"
python3 -BS scripts/tests/shunt-cold.py "$NODE_TOOL" "$LAB/bin" "$LAB/anyserver" --faults
```

`--faults` 在私有命名空间占用 3335，并在测试副本里将候选 DNS 监听改为另一个端口，分别核对旧配置恢复、旧旁路复用、占用者保留及 TCP、UDP 解析。测试结束后释放所有临时资源。

## 双栈隔离试验（B15）

`shunt-dual` 复核 B11 的 `snapshot` 和 `plan`，复用 B13 的 IPv4 `scope`，另收 `v6.sources` 中两个不同的临时地址和 `v6.target`。仅接受独立的 `b15c` 加八位十六进制接口，IPv4 来源和目标分别限制在 192.0.2.0/24、198.51.100.0/24，IPv6 限文档地址，源端口从 61001 起。DNS 53 不进入试验。实际测试用例在主仓 `scripts/tests/shunt-dual.py`。

命令只写私有候选目录。每族的 `guard` 保护临时监听，`filter` 处理 UDP 443，`mangle` 处理 UDP 透明代理，`nat` 处理 TCP。每个文件都有 `.add` 与 `.del`，按精确规则撤销。所有目的集合独立创建，不改全局 ipset。`dual.json` 区分用户请求、运行能力、代理 AAAA 策略和逐设备跳过原因。设备重排只改变首个有效命中，IPv6 不使用 IPv4 的地址条件。

试验入口 `dual-probe` 分开检查三表、REDIRECT、TPROXY、MAC、inet6 集合、策略路由和试验上游。旧快照缺少 `redirectV6` 时沿用原假设，实际试验要求本次探测值。能力变化会改变计划和确认摘要。只有 IPv6 可用时才生成 v6 文件，开关关闭、WAN 未就绪、暂缓和缺能力可区分。仅缺 IPv6 MAC 匹配时跳过相关设备，继续按该族有效顺序判断。

`dual-run` 检查实际能力与快照一致后再提交。对已经双栈就绪的试验，输入 `refresh` 可按试验上游变化撤下或恢复 IPv6 转发。输出的 `dns` 值为 `none`、`proxy` 或 `all`，分别表示保留 AAAA、仅过滤代理域名、暂时过滤全部。测试驱动按此启动独立 ChinaDNS-NG。退出或任意一族提交失败均按本次归属逆序清理，可单独用 `dual-recover` 复查。本入口不写 DBus，未接管正式 WAN 事件。

## IPv4 UDP、QUIC 试验规则（B14）

`shunt-udp4` 复用下节 B13 的请求格式、主模式 7 计划复核与私有目录要求。将 `scope.ports` 换成 `[3478,50000,443]`，显式列出允许试验的 UDP 目标端口。禁止纳入 53 和临时监听端口。命令仅输出 `udp4.json` 及 mangle、filter 各自的 `.add`、`.del`，不执行规则。输出中的 `sets` 是语义集合名到临时集合名的映射。除只读的系统 `ignlist`，其他集合由试验环境单独创建，初始为空，仅允许放入受控目的 IP。不能把这组文件作为生产规则安装。

两表按计划的同一顺序锁定首个来源。模式 0 直连。普通 UDP 仅在 `legacy_udp_port_coupling=true` 时受 TCP 端口限制。启用 QUIC 拦截时先让 UDP 443 跳过 TPROXY，再由 FORWARD 的插件链按本设备目的策略拒绝。放行使用 goto 和 RETURN 回到原 FORWARD 后续规则。关闭拦截时，UDP 443 遵从普通 UDP 策略。

仅 B09 的 `udp4-run` 和 `udp4-recover` 使用这些文件，依赖原有 FORWARD 到 SHADOWSOCKS 的 UDP 443 入口。只有需要 UDP 透明代理时才启动临时核心、检查监听归属并复用标记 7 对应的表 310。缺少完整路由时仅在空闲的表 314 和优先级 10014 建立限定源、目的及接口的临时策略，退出时按所有权撤销。生产入口未接入。

Ubuntu 从主仓根目录运行 `python3 -BS scripts/tests/shunt-udp4.py "$NODE_TOOL" "$PROC_TOOL" "$XRAY"`。需要支持用户命名空间、IPv4 TPROXY、ipset、iptables 和 BusyBox。两个 UDP 端口的独立 socket 用于核对路由。复用 socket 时，Xray 默认 Cone 可能沿用第一条出站及其 NAT 映射，单次流量试算只代表新会话。

## IPv4 TCP 试验规则（B13）

`shunt-tcp4` 只生成试验规则文件，不执行 iptables。输入对象含 `snapshot`、`plan` 和 `scope`。前两项与 B11 相同，生成前复用 B11 的完整计划复查和全局风险检查。仅限主模式 7，需完整 Xray 用户名单。以下为仅供隔离环境复测的范围示例。

```json
{"id":"abcd01234567","interface":"lan13","source":"192.0.2.10","target":"198.51.100.99","first":43100,"last":43199,"ports":[22,443],"sharedPort":3333}
```

- `id` 为本次试验的 12 位十六进制标识。入口限定一个接口、一个 IPv4 来源、一个目标、连续最多 128 个非特权源端口及 1–8 个不重复的目标端口。设备卡可用网段，最外层试验范围不接受网段。共享入口默认 3333，若生产占用可在 38000–39999 内单独映射。映射不改变 `tproxy-in` 或设备绑定。
- 生成 `filter.add`、`nat.add`、`nat.del`、`filter.del` 和 `tcp4.json`。每张卡使用独立子链。内核豁免、设备直连、未选端口和目的集合不命中均以 nat 表 ACCEPT 终止，避免继续落到旧代理链。这不跳过 filter 表。设备和默认行严格按计划顺序。按需入口要求调用环境已准备好静态和动态集合。
- 加载由独立试验入口负责。先安装 INPUT 保护，只在试验接口地址监听 TCP，核对归属后再挂接 PREROUTING。撤销时先去 NAT，再停私有核心，最后去 INPUT 保护。禁止将文件当作全表恢复清单，禁止覆盖生产 Xray 配置。

Ubuntu 可运行 `python3 -BS scripts/tests/shunt-tcp4.py "$NODE_TOOL" "$XRAY"`。测试自行建立用户、网络、PID 和挂载命名空间，使用真实 iptables、ipset、回环回显和 Xray。

## 分流运行材料（B12）

`shunt-runtime` 在离线快照下复用 SS、SSR、VMess、Xray、Trojan、TUIC、Hysteria2 和 AnyTLS 原生生成逻辑。只生成材料，不读 skipd、不启动服务、不执行测速缓存内的脚本。链式目标复用已解析的中继出站，复制落地配置并写入 `streamSettings.sockopt.dialerProxy`。两端都要提供稳定身份和可核对的地址。

- `snapshot` 采用 B06 主模式 7 快照，含 B11 四项用户名单。节点目录使用字符串 `id`、`identity`、数字 `type`、服务器和未编码的协议字段。主节点、固定目标和中继按解析后的 ID 去重。仅休眠树引用的目标不启动实例。
- `availablePorts` 是宿主提供的空闲端口整数数组，范围 12000–31999，排除 23456。分配后还须逐端口检查实际监听和程序归属。
- `leases` 是宿主核验过的在用及等待回收的进程记录。首次传 `[]`。进程键、输入摘要、端点列表相符才复用端口。不得直接信任来自网页的进程记录。
- 默认在 `/koolshare/bin` 检查所需程序。测试可指定绝对 `--bin-dir`。核对 ELF 位宽、机器类型和 ARM 浮点 ABI 的明显冲突。动态依赖及实际运行能力仍须现场核对。

沿用 B11 的 0700 父目录规则。输出 `helper-N.json`、`xray-request.json` 及最后的 `runtime.json`。前两类含私有节点配置和凭据，禁止公开、打印或加入分发。标准输出仅含运行摘要。将 `xray-request.json` 交给 `shunt-xray`，宿主核对核心、旁路监听和实际连接后再提交。

## TUIC 旁路启动与测速

`shunt` 运行产物、单节点链式前置和高级分流使用 `lazy=false`。随包 TUIC 2.2.0 在初次 QUIC 建联后开放 SOCKS 监听。宿主应按进程与端口核对就绪，首次建联可比单纯绑定监听慢数秒。监听就绪不能代替服务端认证与实际转发验证。

`webtest` 运行产物沿用按需连接。分流缓存修订和 TUIC 旁路复用标识单独更新，避免复用带有旧启动策略的配置。未修改订阅原文及用户节点。主仓可用 `scripts/tests/tuic-shunt-startup.sh` 对照旧版分流启动器的等待、端口归属和清理。

## 正式宿主合并生成（B33）

`shunt-bundle` 供持有写锁的宿主使用。输入为 `shunt-runtime` 使用的 `snapshot`、`leases`、`availablePorts`，另加 `ingress`。后者仅含 `bridge`（`br` 加 1 到 4 位数字）及 `id`（12 位十六进制标识）。宿主仍须核对授权网桥、实际占用和进程归属。可用 `--bin-dir`、`--dat-dir` 指定本机工具与规则目录。

工具在同一进程中严格读取快照，校验配额和引用，生成出站并绑定实际摘要。Xray、入站防火墙、DNS 使用同一份经核验的计划。包含旧迁移凭据时仍重放原始证据。外部传入的 `plan` 和 `outbounds` 不能代替这条路径。各独立命令保留原有输入协议与校验。

私有输出目录一并包含旁路材料、`xray.json`、`rules.json`、`cold.receipt`、`dual.json`、各表增删文件、按需列表及 `ondemand.receipt`，最后写入 `runtime.json`。不保存重复的 `xray-request.json`。宿主应核对三份回执的 `planDigest`、网桥及集合映射，并在启动前用随包核心自检。文件包含私有配置，不得作为 Web 返回值或公开日志。主仓测试 `scripts/tests/shunt-bundle.py` 可与旧工具逐文件对照。

## Xray 冷启动候选（B11）

`shunt-xray` 只接受主模式 7 的完整输入。根对象恰有三项。

- `snapshot` 是 `shunt-plan` 的实际输入，包括本机分配、能力和 `xrayLists`。名单用实际 Xray 用户域和地址条件，不能从合并后的 DNS 黑名单或内核集合反推。纯全局保护和风险摘要沿用 B07。
- `plan` 是该快照完整的成功计划，可取 B10 试排结果的 `.plan`。生成前重新编译并逐项核对，禁止手工编辑。只有私有候选通过检查，不代表已经获得应用许可。
- `outbounds` 是宿主准备好的 Xray 出站对象数组。每个计划标签 `proxy<节点ID>` 必须恰好有一份材料。规划前把该对象按对象键排序、保持数组顺序、UTF-8 紧凑 JSON 计算的 SHA256 写入对应节点的 `configDigest`，带 `sha256:` 前缀。材料变化后重新预览。不要包含 direct、reject 或 API，禁止把真实出站、密码或证书写入公开报告。出站生成、旁路启动和实际可达性另行核验。

按 B06 的 `listeners` 和 `routing.trees` 生成，不从旧缓存或 DBus 补配置。黑名单占位在树内展开为非空的域名、网段分支，实际标签分别追加 `_d`、`_i`。每条物理规则的入站、出站、设备、逻辑 ID 及分支在 `rules.json` 中可查。调用成功仅表示写出了私有候选。核心配置校验还须通过 `xray run -test`。

输出目录的父目录须位于 `/tmp` 下、属主为当前用户、模式 0700。叶目录由工具创建。先写 `xray.json` 和 `rules.json`，最后写 `receipt.json`。相同请求可重复读取，遇到不一致的已有内容拒绝覆盖。示例在 fancyss 仓库根目录运行，需设置 `NODE_TOOL`、`XRAY` 和 `INPUT`，输入文件应仅限当前用户读取。

```bash
set -eu
work=$(mktemp -d /tmp/fss-xray.XXXXXXXX)
"$NODE_TOOL" shunt-xray --file "$INPUT" --output-dir "$work/cold"
env "xray.location.asset=$PWD/fancyss/ss/rules_ng2/dat" "$XRAY" run -test -c "$work/cold/xray.json"
python3 -BS scripts/tests/shunt-xray.py --xray "$XRAY" "$NODE_TOOL"
```

## 双 DNS 引擎的交集回归（B20）

`shunt-dual` 在隔离试验中可显式增加 `secondSource`，仅允许 192.0.2.10 与 192.0.2.20 这一对测试客户端。继续限定试验接口、目标和端口。`shunt-trace` 分开报告未观察到 DNS 回填、内核放行及 Xray 内部直连。共享地址在内核路径上无法区分同 IP 域名，UDP 443 拦截可能影响其他设备访问该地址。

在 B18、B19 的 Ubuntu 隔离环境使用包含交集补丁的两套 DNS 核心执行 `python3 -BS scripts/tests/shunt-joint.py "$NODE_TOOL" "$LAB/bin" "$LAB/anyserver"`。脚本创建私有客户端、受控 DoH 和代理应答端，比较交集、换序、白名单、DNS 重载和出口。
