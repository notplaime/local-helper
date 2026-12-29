# 一致备份清单与恢复目标

[5.5 设计](5.5.md) · [验收方法](5.5-验收.md) · [审查规范](代码审查规范.md) · [删除与预演](删除.md) · [上手与升级](../README.zh-CN.md) · [Epic #2](https://github.com/shabi640/local-helper/issues/2) · [Story #21](https://github.com/shabi640/local-helper/issues/21) · [关联 #32](https://github.com/shabi640/local-helper/issues/32)

本文定义 Local Helper 的一致备份范围、资产分级、密钥隔离原则、并发一致性边界、容量与 RPO/RTO 测法、恢复先后顺序，以及用户对备份目的地和保留周期的显式选择规则。

> **范围边界（仅覆盖 #21）**：本文是备份与恢复的规格定义，**不包含**备份执行器、校验脚本、失败报告实现或恢复演练代码。受保护备份生成与损坏检测在 [#22](https://github.com/shabi640/local-helper/issues/22) 实现；空白隔离恢复与索引重建演练在 [#23](https://github.com/shabi640/local-helper/issues/23) 验证；旧备份防复活门禁在 [#37](https://github.com/shabi640/local-helper/issues/37) 实现。

## 1. 备份资产分级总览

Local Helper 的所有本地状态划分为四类，边界互不重叠：

| 级别 | 名称 | 是否进入主备份 | 核心原则 |
|---|---|---|---|
| **A 类** | 不可替代原件与权威状态 | **必选** | 丢失后无法从其他地方重建；须在同一一致点下成组备份并校验指纹 |
| **B 类** | 可重建派生索引与缓存 | **可选** | 可由 A 类数据通过 `local-helper migrate` 与 `local-helper replay` 重建；保留可缩短恢复时间，省略可节省空间 |
| **C 类** | 密钥、私钥与明文凭据 | **严禁混入主备份** | 与主数据备份物理或加密隔离，严禁写入清单、校验报告、日志或公开文档；可独立加密托管或在恢复后重签/重配 |
| **D 类** | 瞬态运行状态与临时文件 | **不备份** | 进程运行期中间状态，恢复时清空或重新生成，禁止把半截写入标成有效副本 |

---

## 2. 数据库表完整清单（PostgreSQL，共 55 张表）

以当前 `local_helper/sql/001`–`037` 及 `local_helper/db.py` 建表脚本为基线，数据库内全部 55 张表按四类逐一归口，不留未分类表。迁移 `037` 只给两张已有的 B 类表各加一列 `inputs`（见第 2.2 节），不增减表，不改分类。

### 2.1 A 类：不可替代的权威账本、授权、擦除、同义词种子与幂等表（31 张）

| 表名 | 来源迁移 | 职责与不可替代原因 |
|---|---|---|
| `schema_migrations` | `db.py` | 已执行的迁移版本，决定恢复时表结构与代码版本是否匹配 |
| `synonyms` | `001` | 全文检索同义词表（`001_schema.sql` 一次性写入 28 条种子记录，如 `酒店 → hotel`）。保留 `schema_migrations` 恢复时，`local_helper/db.py:migrate()` 会跳过已记录的 `001`（见 `db.py:43-58`），省略 `synonyms` 数据会使恢复库清零（0 条）并改变同义词扩展检索结果；且严禁重跑整份 `001_schema.sql`。因此当前版本（迁移 `001`–`037`）**必须随 A 类权威备份保留 `synonyms` 种子数据**，除非后续实现并实测验证等价的、不重跑整份 `001` 的版本感知种子恢复路径 |
| `devices` | `001`, `009` | 已配对设备身份、公钥（`sign_pub`/`push_pub`）、推送钥匙号及吊销时间（`revoked_at`） |
| `tokens` | `001` | 令牌 SHA-256 哈希、权限范围（`scopes`）和吊销时间；**不存明文令牌** |
| `sources` | `001` | 各来源采集书签（`cursor`）、首次/最近收件时刻与计数，是续传与防重起点 |
| `batches` | `001`, `024` | 已收批次指纹、归档路径（`object_key`）及首收幂等回执（`receipt`） |
| `blobs` | `001` | 文件库原件登记表（`sha256`、`byte_size`、`mime`），与 `blobs/` 目录一一核对 |
| `records` | `001`, `011`, `024`, `028` | 只增不改的核心总账（含 `erased_by`/`image_erased_by` 标记与全部历史版本） |
| `record_blobs` | `001`, `024` | 记录版本与内容寻址原件的关联（角色、原文件名、MIME） |
| `record_seen` | `024` | 来源重复声明“内容未变”的观测记录，乱序补传旧版时决定版本恢复逻辑 |
| `tombstones` | `001`, `011` | 按身份彻底删除的拒收名单（对话、问答、整件办事），防止重传复活 |
| `erase_scopes` | `011` | 按时间窗/条件删除的持久规则，后续晚到记录收件时继续自动补删 |
| `erased_blobs` | `011` | 已彻底删除的文件指纹名单，防止被删文件重新传回时残留 |
| `erase_files` | `011`, `013`, `025` | 擦除提交后待完成的文件收尾队列（放黑帧 MP4、删旧文件、重写封存批次） |
| `erase_lists` | `030` | 擦除涉及的片段起始帧与需重索引消息编号，用于追溯引用已删内容的回答 |
| `diary_days` | `025` | 擦除或总结更新后待重写的日记日期队列 |
| `errand_folders` | `025` | 已删办事的待清理磁盘目录队列 |
| `screenpipe_ranges` | `030` | 待通知上游 Screenpipe 删除的时间段队列 |
| `push_tokens` | `009` | 已配对 iOS 设备的有效 APNs 推送令牌及作废记录 |
| `memo_screens` | `018` | 口述备忘已筛选标记，防止换转写模型重建后重复建提醒或重复发消息 |
| `errand_seen` | `020` | 办事记录已处理标记，防止重复写入决定记录或记忆条目 |
| `job_steps` | `029` | 后台分步任务（筛备忘、读办事）的已完成步骤与重试计数，避免重做已提交动作 |
| `memory_exports` | `026`, `032` | `关于我.md`、`我的习惯.md` 各导出版的条目摘要与文档属性基线，防止读回时误判删除 |
| `dictionary_copy` | `026` | `词典.md` 最近一次完整副本，用于文件残缺或丢失时恢复用户手写条目 |
| `tool_access` | `034` | 受信宿主授予本地工具令牌的能力矩阵（`tools`/`targets`/`local_only`/`expires`） |
| `permissions` | `036` | 每个来源的采集、保留、分析、访问、披露决定（允许、拒绝、撤回、到期），只增不改；一致点记录 `max(seq)` |
| `destinations` | `036` | 本机、局域网 `host:port` 背后真实目的地的声明，只增不改；一致点记录 `max(seq)`，换机或恢复后逐条复核 |
| `tool_operations` | `034`, `035` | 显式写操作的幂等账本、状态机与唯一业务效果键（`effect_key`），防止恢复后重复执行 |
| `tool_observations` | `034` | 某次授权版本实际读到过的记录版本，约束修改前必须先读当前版本 |
| `tool_mail_evidence` | `035` | 已披露本地邮件绑定证据，用于跨轮复核且不额外留存邮件正文 |
| `tool_deliveries` | `035` | 签名读取实际返回给调用方的记录版本集合，用于删除追溯 |

### 2.2 B 类：可从总账与原件重建的派生表（19 张）

| 表名 | 所属投影器 / 来源 | 重建成本 | 重建方式 |
|---|---|---|---|
| `projections` | 投影框架（`001`, `002`） | 确定性、极快 | 随重放重建；全库备份时保留可跳过全量重放 |
| `projection_errors` | 投影框架（`001`） | 确定性、极快 | 重放时自动清空重算 |
| `projection_touches` | 投影框架（`005`） | 确定性、极快 | 重放时自动清空重算 |
| `ts_points` | `timeseries` | 确定性、无模型 | `local-helper replay timeseries` |
| `screen_segments` | `screen_segments` | 确定性、无模型 | `local-helper replay screen_segments` |
| `screen_frame_video` | `screen_video` | 确定性、无模型 | `local-helper replay screen_video` |
| `search_docs` | `search` | 确定性、无模型 | `local-helper replay search` |
| `events` | `events_jsonld`, `events_calendar` | 确定性、无模型 | `local-helper replay events_jsonld` 与 `events_calendar` |
| `gateway_codes` | `gateway_codes` | 确定性、无模型 | `local-helper replay gateway_codes` |
| `chat_conversations` | `chat` | 确定性、无模型 | `local-helper replay chat` |
| `chat_turns` | `chat` | 确定性、无模型 | `local-helper replay chat` |
| `chat_reminders` | `chat` | 确定性、无模型 | `local-helper replay chat` |
| `screen_descriptions` | `screen_descriptions` | 依赖视觉模型 + ffmpeg | `local-helper replay screen_descriptions`（后台逐段追赶）；`inputs`（`037`）随新描述重新记录，见下方说明 |
| `screen_summaries` | `screen_summaries` | 依赖本地模型 | `local-helper replay screen_summaries`（依赖描述结果）；`inputs`（`037`）随新总结重新记录，见下方说明 |
| `voice_transcripts` | `voice_transcripts` | 依赖本地 ASR 模型 | `local-helper replay voice_transcripts` |
| `name_texts` | `name_scan` | 依赖本地模型（仅 `sends_out=true`） | `local-helper replay name_scan` |
| `name_lines` | `name_scan` | 依赖本地模型（仅 `sends_out=true`） | `local-helper replay name_scan` |
| `chunks` | `vectors` | 依赖本地向量模型 | `local-helper replay vectors` |
| `embed_cache` | `vectors`（缓存） | 可重算缓存 | 缺失时由 `vectors` 重新调用向量模型计算 |

> **说明**：`local_helper/projections/registry.py` 中全部 14 个投影器为：`timeseries`、`screen_segments`、`screen_video`、`screen_descriptions`、`screen_summaries`、`voice_transcripts`、`search`、`name_scan`、`events_jsonld`、`events_calendar`、`gateway_codes`、`chat`、`vectors`、`erase_rules`。其中 `erase_rules` 不产生派生表，仅运行文件/擦除收尾和每日只删图任务（依赖 `docs/删除规则.md` 与 A 类擦除队列表）。另：`synonyms` 虽为迁移 `001` 写入的静态种子，但因保留 `schema_migrations` 恢复时 `migrate()` 不会重跑 `001`，故归入第 2.1 节 A 类随主数据保留（迁移 `036` 合计：31 张 A 类 + 19 张 B 类 + 5 张 D 类 = 55 张表；`037` 后不变）。

> **`inputs` 列（迁移 `037`）**：`screen_descriptions` 和 `screen_summaries` 的每一行用它记下写这段文字时用到的记录版本编号、文件指纹和文字位置，与文字同一次写入，不含原文，也不是权限依据（见 [Lineage](lineage.md)）。
> - **备份的范围**：两种备份都保留这一列的结构，只有全库备份（A + B 类）含其中的内容。`public_visible` 里的视图不含这一列。
> - **重建的限度**：重放由模型重新写文字，`inputs` 记的是这一次的依据。旧文字和它当时的确切依据无法靠重放找回：模型可能已换，晚到的记录、替换或擦除的文件也会改变输入。要保留它们，须在备份中保留这两张表的数据。
> - **旧行**：`037` 以前写的行，`inputs` 为空，表示依据未知。恢复 `037` 以前的备份再执行 `local-helper migrate`，也不会补填。
> - **旧程序**：`037` 以前的程序不能在已升级的库上运行，回退方法见 [Going back](lineage.md#going-back)。

### 2.3 D 类：瞬态运行表（5 张，不纳入权威备份）

| 表名 | 来源迁移 | 瞬态原因与恢复处理 |
|---|---|---|
| `pair_codes` | `001` | 15 分钟一次性配对码哈希；恢复后直接清空，需要时重新生成 |
| `seen_requests` | `009` | 180 秒 HPKE 请求防重放短窗口；恢复后清空，旧请求自然过期 |
| `uploads` | `014` | 手机分块上传未完成进度（对应 `tmp/upload-*`）；恢复后清空，由设备重查 `/v1/blobs/held` 重传 |
| `uploaded` | `016` | 刚传完尚未被记录引用的短生命期登记；恢复后清空，未引用原件由采集端重传或 `sweep_unused` 清理 |
| `tool_pages` | `034` | 1 小时服务端分页游标；恢复后清空，调用方使用原筛选条件重新分页 |

### 2.4 与 #32（PR #107，迁移 036）的衔接

[#32](https://github.com/shabi640/local-helper/issues/32)（PR #107）的 `local_helper/sql/036_authorizations.sql` 新增两张表、一组视图和几个函数，归类和恢复要求如下：

| 迁移 `036` 的对象 | 语义与约束 | 备份与恢复 |
|---|---|---|
| `permissions`（表，只增不改） | 每个来源的五项决定（`collect` / `retain` / `analyze` / `access` / `disclose`）：允许、拒绝、撤回、到期。只由 `local-helper permission` 写入 | **A 类**。随主库备份，一致点记录 `max(permissions.seq)` |
| `destinations`（表，只增不改） | 本机、局域网 `host:port` 背后的真实目的地（`this-machine` / `lan:<name>` / `external:<host>`）。只由 `local-helper destination` 写入 | **A 类**。随主库备份，一致点记录 `max(destinations.seq)`。换机或恢复后逐条重新核实 |
| `public_visible` 里的 19 个视图、`summary_sources()`、`scope_chunks()`、`decisions_append_only()` 和两个触发器 | 按授权过滤读取结果；拦住对两张表的修改和删除 | 不是数据表，不计入 55 张。**必须随转储一起备份和恢复**：`schema_migrations` 已记 `036`，`local-helper migrate` 不会重建它们。向量维度变更时，`scope_chunks()` 只重建 `chunks` 一个视图 |

- **转储范围**：转储整个数据库。只留 A 类数据时，用 `pg_dump --exclude-table-data` 排除 B、D 类表的数据，表结构、视图、函数和触发器照样保留。不能用 `-t` 或 `-n public` 只取一部分。
- **缺视图的恢复库**：19 个视图缺任何一个，按授权的读取都会报错停止，不会改读原表。
- **明确的限制和模型的理解**：`permissions` 只存用户用命令下的决定。本机模型从一句话里读出的“别往外发”不写进这张表，它随对话和授权类别记在总账（`records`）里，与总账一起备份。恢复后两者各自生效；核对限制时看 `permissions`，不能拿模型的理解代替。
- **适配责任**：#21 先合入，按 [代码审查规范](代码审查规范.md) 由后合入 `main` 的 PR 完成最终适配，即 PR #107。它在本文加入两张 A 类表并更新合计。误归入 B 类或 D 类时，[`tests/test_backup_inventory_doc.py`](../tests/test_backup_inventory_doc.py) 会报错。`docs/README.md` 同时保留本文和 [Authorization](authorization.md) 两个入口。

---

## 3. 文件系统、手工记忆、规则、配置与密钥清单

涵盖 `local_helper/config.py:PATHS` 全部 14 个路径配置及项目外运行凭据：

### 3.1 A 类：文件库原件与用户手工文件

| 资产 | 环境变量与默认路径 | 归类 | 说明与核对要求 |
|---|---|---|---|
| 内容寻址原件库 | `LOCAL_HELPER_BLOB_DIR` 下的 `blobs/<aa>/<bb>/<sha256>`（默认 `data/archive/blobs/`） | **A 类** | 邮件原件、截图、HEVC MP4、语音录音、超大 payload 压缩件。与 DB `blobs` 表的 `sha256`、`byte_size` 一一对应 |
| 封存原始批次 | `LOCAL_HELPER_BLOB_DIR` 下的 `inbox/<YYYY>/<MM>/<sha256>.jsonl[.zst\|.gz]`（默认 `data/archive/inbox/`） | **A 类** | 收件时原样落盘的批次包。与 DB `batches.object_key` 对应；经彻底删除改写后字节数可能小于 `batches.byte_size`，须按当前文件 SHA-256 登记清单 |
| 关于我（手工记忆） | `LOCAL_HELPER_ABOUT_ME`（默认 `docs/关于我.md`） | **A 类** | 与总账 `chat.fact` 双向同步，但保留用户未读回编辑与 YAML frontmatter；核对末尾 `%% 第 N 版 %%` |
| 我的习惯（手工记忆） | `LOCAL_HELPER_HABITS`（默认 `docs/我的习惯.md`） | **A 类** | 与总账 `chat.habit` 双向同步，要求同上 |
| 隐私换代号词典 | `LOCAL_HELPER_DICTIONARY`（默认 `docs/词典.md`） | **A 类** | 含用户手写别名与“不换”清单（仅部分决定在总账中，DB `dictionary_copy` 为最近完整快照）；核对 `%% 第 N 版 %%` |
| 主动检查清单 | `LOCAL_HELPER_CHECKLIST`（默认 `docs/检查清单.md`） | **A 类** | 仅存于文件，总账不存清单定义；丢失后无法恢复 |
| 只删图规则 | `LOCAL_HELPER_ERASE_RULES`（默认 `docs/删除规则.md`） | **A 类** | 仅存于文件，总账不存规则定义；丢失后按 App 定时删图规则失效 |

### 3.2 B 类：磁盘派生文件与可重下载资源

| 资产 | 环境变量与默认路径 | 归类 | 重建方式 |
|---|---|---|---|
| 每日总结日记 | `LOCAL_HELPER_DIARY_DIR`（默认 `docs/总结/`） | **B 类** | 由 `screen_summaries` 与 `summary.write_diaries` 重新写出 |
| 本地语音/VAD 模型 | `LOCAL_HELPER_MODELS_DIR`（默认 `data/models/`） | **B 类** | 从官方源重新下载安装（见 `docs/语音转文字.md`） |
| 本地模型选择文件 | `LOCAL_HELPER_MODEL_CHOICE`（默认 `data/model-choice.json`） | **B 类** | 仅存当前本地模型名，可用 `local-helper model use <model>` 重设 |
| 启动服务模板 | `launchd/*.plist`、`launchd/tunnel/` 模板 | **B 类** | 已在 Git 仓库受控，部署时替换路径并重新 `launchctl bootstrap` |

### 3.3 C 类：需单独保护的密钥、私钥与凭据

| 密钥/凭据 | 位置与环境变量 | 保护要求与恢复策略 |
|---|---|---|
| 秘书入口网关与推送私钥 | `LOCAL_HELPER_SECRETARY_DIR`（默认 `data/secretary/`，目录 `0700`、文件 `0600`）：`ohttp-*.pem`、`push-*.pem` | `keys.py` 每次启动及轮换均强制调用 `tmutil addexclusion` 排除出 Time Machine。**严禁**进入普通备份或清单。可选：(1) 不备份私钥，恢复后由 `keys.reset()` 生成新钥匙并让 App 重新配对；(2) 用户单独存入离线强加密密钥库以实现免重配迁移 |
| Apple APNs 签名私钥 | `LOCAL_HELPER_APNS_KEY_FILE_SANDBOX`、`LOCAL_HELPER_APNS_KEY_FILE_PRODUCTION`（`.p8`，权限 `0600`） | 严禁进入普通备份或日志。独立密钥库保管，或在恢复后从 Apple Developer 后台重新签发并配置 |
| 环境配置与 API/邮件/采集密钥 | `.env`（含 `LOCAL_HELPER_DSN` 密码、`LOCAL_HELPER_TOKEN`、`LOCAL_HELPER_READ_TOKEN`、`LOCAL_HELPER_CHAT_TOKEN`、`LOCAL_HELPER_CLOUD_KEY`、`LOCAL_HELPER_VISION_KEY`、`IMAP_PASSWORD`、`SCREENPIPE_TOKEN`、`LOCAL_HELPER_APNS_*`、`LOCAL_HELPER_MAIL_WATCH_GRANTS`） | 不进 Git、不进普通明文备份、不写入校验报告。可由用户在受信密码管理器独立留存脱敏配置说明与各项凭据，或恢复后通过 `local-helper token` / `operations.grant` 重新签发短期令牌 |
| 数据库密码文件 | `~/.pgpass`（权限 `0600`） | 仅留受信主机或密码管理器，恢复时为新实例专用角色重新配置 |
| 客户端/网关侧凭据 | iPhone Keychain 令牌、MCP 宿主环境中的 `LOCAL_HELPER_TOOL_TOKEN`、Cloudflare Tunnel 凭证 | 留在各自受信端，不在服务端明文落盘；若服务端发生密钥重置或设备吊销，按需重新配对/发证 |

> **核心安全约束**：备份清单（manifest）、校验报告、错误日志和公开文档中**严禁**出现任何明文私钥、`.p8`/`.pem` 内容、DSN 密码、Bearer Token、`IMAP_PASSWORD`、`CLOUD_KEY` 或真实私人路径。同时，由于 A 类数据（PostgreSQL 转储、`blobs/`、`inbox/`、手工记忆文件）本身包含完整个人隐私原文，整个备份副本在目的地必须启用**静态加密**（如加密磁盘卷或客户端加密归档）。

### 3.4 D 类：磁盘瞬态目录与外部缓存（不纳入备份）

| 路径 | 说明 |
|---|---|
| `LOCAL_HELPER_BLOB_DIR/tmp/` | 含未提交封存标记 `batch-*`、分块上传半截文件 `upload-*`/`whole-*`、重编码临时 MP4。正常一致点备份不复制 `tmp/` |
| `LOCAL_HELPER_ERRAND_DIR`（默认 `data/errand/`） | 进行中的 `./do` 临时工作目录，完成后已入账并清理 |
| `LOCAL_HELPER_PAIR_SOCKET`（默认 `~/Library/Application Support/bid.smarttally.secretary/pair.sock`） | 本机配对 Unix Socket，随服务启动自动重建 |
| `data/logs/*.log` | 本地运行日志，不纳入备份 |
| `~/.screenpipe/` 等外部上游缓存 | 属于上游采集源本地短期缓存（如 7 天保留），不属于 Local Helper 归档范围 |

---

## 4. 一致点定义与采集中途、删除并发控制

### 4.1 为什么不能任意顺序直接拷贝

结合 `local_helper/blobstore.py`、`local_helper/ingest.py` 和 `local_helper/erase.py` 的锁顺序与落盘顺序：

1. **收件写入顺序**（持有 `LEDGER_LOCK = 727274`）：
   - `blobstore.keep` 先把文件硬链接落盘到 `blobs/`，再在事务内写 `blobs` 表。
   - `ingest._seal` 在事务提交前先写 `tmp/batch-*` 标记与 `inbox/` 封存文件，提交后再删标记。
   - **风险**：如果先拷文件库再导出 PostgreSQL，两次操作间新提交的批次会出现在 DB 中却缺实体文件，破坏引用完整性。
2. **彻底删除与后置收尾顺序**（持有 `MEMORY_LOCK = 727276` → `uploads` 行锁 → `LEDGER_LOCK` → `projections` 表锁）：
   - `erase._write` 在数据库事务内清空 `records` 行、写入 `tombstones`/`erase_scopes`/`erased_blobs`/`erase_files`/`diary_days`/`errand_folders`/`screenpipe_ranges` 并提交；
   - **提交之后**，`erase.finish_files`（或 `RulesJob` 每分钟轮询）才把新编好的黑帧 MP4 从 `tmp/` 移入 `blobs/`、改写 `inbox/` 批次去掉已删行、删除不再被引用的 `blobs/` 文件；
   - `erase.sweep_unused` 也会每分钟清理超期未引用的 blob。
   - **风险 1（删在拷中）**：若 DB 快照在前、并发 `erase` 在后，文件拷贝到一半时原文件被 `finish_files` 删除或 `inbox/` 被改写，会导致备份缺文件或内容与快照不一致。
   - **风险 2（半擦除一致点）**：若 DB 快照恰好落在 `erase` 提交之后、`finish_files` 完成之前，则 `erase_files WHERE done_at IS NULL` 非空——此时 `records`/`blobs` 已指向尚未从 `tmp/` 发布的新黑帧 MP4，而旧 `inbox/` 里仍残留已删行。
3. **手工文件并发编辑**：`docs/关于我.md`、`docs/我的习惯.md`、`docs/词典.md` 在 Obsidian 保存时可能与 `memory.push`/`sync` 或 `dictionary.tend` 并发。

### 4.2 两种合法的一致点获取方式

#### 方式一：静默一致点（推荐，默认用于升级前与周期备份）

1. 停止写入服务与采集器（`local-helper.api`、`local-helper.secretary`、`local-helper.projector` 及所有采集器），并确认无正在执行的 `local-helper erase --execute`。
2. 核对挂起队列：查询 `_pending` 状态（`erase_files WHERE done_at IS NULL`、`diary_days`、`errand_folders`、`screenpipe_ranges`）及 `tmp/batch-*`。
   - 若前 3 项或 `tmp/batch-*` 非零，先完成对应收尾（`finish_files`、`write_diaries`、`drop_errands`、`clean_pending`），直到全部归零后再取快照。
   - 若 `screenpipe_ranges > 0`（如上游 Screenpipe 暂时不可达），不得静默忽略，须在备份元数据记录 `pending_screenpipe_ranges` 计数并在恢复清单中提示人工核对上游。
3. 核对 5 个手工/规则文件无残缺（`关于我.md`、`我的习惯.md`、`词典.md` 均能被 `handfile.read()` 稳定读取且末尾存在合法的单一 `%% 第 N 版 %%`）。
4. 在同一静默点完成抓取并登记一致点坐标：
   - **一致点坐标**：`backup_id`、`snapshot_at_utc`、`schema_version`（`max(schema_migrations.version)`）、`ledger_max_seq`（`max(records.seq)`）、`ledger_record_count`、`latest_erase_seq`（最新 `ledger.erase` 的 `seq`）、`tombstones_count`、`erase_scopes_count`、`erased_blobs_count`、`sources_cursors` 摘要，以及授权/目的地基线坐标（`devices`/`tokens`/`tool_access` 摘要、`max(permissions.seq)`、`max(destinations.seq)`）。
   - 导出 PostgreSQL 一致快照（`pg_dump --format=custom`，单 `REPEATABLE READ` 事务）；
   - 按该快照内的 `blobs` 表和 `batches` 表清单复制 `blobs/`、`inbox/`，逐文件验证存在性、字节数与 SHA-256；
   - 复制 5 个 A 类手工/规则文件并记录 SHA-256 与版次。

#### 方式二：采集中途的在线一致点（允许收件继续，但必须冻结删除）

当业务不允许中断采集器写入时，必须同时满足以下 4 条硬约束，缺一不可：

1. **擦除与文件清理互斥门禁**：在备份启动到文件复制校验结束期间，禁止运行 `local-helper erase --execute`，并暂停 `RulesJob` 的物理文件删除与批次改写（`finish_files`、`sweep_unused`、`clean_pending`）。若启动瞬间检测到 `erase_files WHERE done_at IS NULL` 非空，必须等待当前擦除收尾完成后再开始，或直接中止本次备份并返回明确原因（不得生成半擦除备份）。
2. **严格先 DB 后文件（按清单复制）**：
   - 先用单事务 `REPEATABLE READ` 执行 PostgreSQL 逻辑快照，并从**同一快照事务**导出该一致点的权威文件清单：`blobs(sha256, byte_size)` 与 `batches(batch_sha256, object_key)`。
   - 因 `blobstore.keep` 和 `ingest._seal` 保证先落盘后提交，该清单引用的文件在快照时刻必然已落盘。
   - 随后**严格只复制清单列出的文件**，忽略快照之后由并发采集新写入的未登记文件（它们属于下一次一致点，不破坏当前一致点）。
   - 若部署在 APFS 卷上，推荐在 DB 快照提交后的瞬间创建只读 APFS 快照并从该只读卷复制文件，随后即可立即解除物理删除冻结，将阻塞擦除/清理的窗口压到数秒内。
3. **手工文件原子稳定读**：读取 5 个手工/规则文件时，复用 `handfile.read()` 的稳定性检查（`ino`、`size`、`mtime_ns` 前后一致且距上次修改超过 `SETTLE`），并校验 `关于我.md`、`我的习惯.md`、`词典.md` 的末尾版次与 DB 快照中的 `memory_exports`/`dictionary_copy` 不倒退；若文件正在被改写或缺失版次，重试或判定本次备份失败。
4. **任何并发篡改即判失败，不顶替旧副本**：若复制过程中任一清单文件不存在、大小不符（`blobs/`）或在读写前后发生变更，本次备份必须标记为 `failed` 并保留上一份已验证成功的副本（原子提交与失败报告由 `#22` 实现）。

---

## 5. 容量估算与校验分层

### 5.1 容量估算方法（以简单乘除法核算）

单份完整备份的逻辑大小：

$$S_{\text{full}} = S_{\text{pg}} + S_{\text{blobs}} + S_{\text{inbox}} + S_{\text{hand}}$$

其中：
- $S_{\text{pg}}$：PostgreSQL 转储大小。选择**全库备份**（A + B 类）时包含全文索引与向量表，体积较大但恢复后无需重跑昂贵模型投影；选择**仅权威表备份**（仅 A 类，含 `synonyms` 种子数据）时排除 19 张 B 类派生表，体积显著下降但恢复后需重放投影。
- $S_{\text{blobs}}$：`data/archive/blobs/` 总字节（屏幕 HEVC MP4、截图、邮件原件、语音录音等占大头）。
- $S_{\text{inbox}}$：`data/archive/inbox/` 总字节（已 zstd 压缩的 JSONL 批次）。
- $S_{\text{hand}}$：5 个手工/规则 Markdown 文件（通常 < 1 MB）。

**合成容量算例（纯合成假设，非真实机器数据）**：
假设某合成档案当前基线为 `blobs/` 20 GB、`inbox/` 1.5 GB、全库 `pg_dump` 2.5 GB（其中仅 A 类表 0.8 GB），每日新增 `blobs/` 0.25 GB、`inbox/` 0.02 GB、数据库增量 0.03 GB：
- **第 1 天单份全量**：
  - 全库模式：$2.5 + 20 + 1.5 = 24.0\text{ GB}$
  - 仅权威表模式：$0.8 + 20 + 1.5 = 22.3\text{ GB}$
- **30 天后单份全量**：
  - 新增总量：$30 \times (0.25 + 0.02 + 0.03) = 9.0\text{ GB}$
  - 第 30 天全库单份：$24.0 + 9.0 = 33.0\text{ GB}$
- **保留 7 份日备份 + 4 份周备份（共 11 份）时的目标盘占用**：
  - **独立非去重副本**（最坏上界）：约 $11 \times 33.0 = 363.0\text{ GB}$（按每份取期末上界估算）
  - **内容寻址/硬链接去重快照**（`blobs/` 与未改写的 `inbox/` 物理只存一份，仅 11 份 `pg_dump` 各自独立保存）：约 $33.0 + 10 \times 2.8 = 61.0\text{ GB}$（其中 10 份历史 `pg_dump` 按平均 2.8 GB 计）
- **目标盘安全余量要求**：目的地可用空间至少应大于 `预计最大保留集占用 × 1.25`，并保证单次写入前剩余空间大于 `单份增量 + 1 份完整 pg_dump`（避免写满导致中断；空间不足检测与回滚由 `#22` 实现）。

### 5.2 三级校验标准

| 校验层级 | 执行时机 | 核对内容 | 落地归属 |
|---|---|---|---|
| **L1 清单完备校验** | 备份生成后 | DB 快照中 `blobs` 每行均存在于 `blobs/` 且字节数一致；`batches` 每行均存在于 `inbox/`；5 个手工文件存在性及版次已记录；`_pending` 队列状态已记录 | 规格在本文件，实现在 `#22` |
| **L2 字节指纹校验** | 备份写入目标后、恢复读取前 | 对目标介质上每个备份文件（PostgreSQL 转储、全部 `blobs/`、全部 `inbox/`、5 个手工文件）逐字节重算 SHA-256 并比对清单，能检出任意单字节损坏或截断 | 实现与演练在 `#22` |
| **L3 语义与授权校验** | 空白隔离恢复后 | 核对 `records` 行数/最大 `seq`/版本数、`sources.cursor`、`synonyms` 种子行数（迁移 `001`–`037` 保留 28 行）、抽样 `record_content` 指纹、擦除防复活（`tombstones`/`erase_scopes`/`erased_blobs`）、撤权生效、`permissions` 与 `destinations` 的最大 `seq` 与一致点相同（在第 7 节第 5 步追加新决定以前核对），以及**检索等价对照（Search-Equivalence Control）**（同义词扩展 `"酒店"` 命中 `"hotel"`、中文字面正对照、无关词负对照均与备份前一致） | 演练在 `#23` 与 `#37` |

---

## 6. RPO 与 RTO 目标及测量方法

### 6.1 RPO（允许的数据损失窗口）

**定义与测法**：
- 时间窗口：$\text{RPO}_{\text{time}} = t_{\text{failure}} - t_{\text{snapshot}}$，其中 $t_{\text{snapshot}}$ 为最近一份**校验通过**的备份一致点 UTC 时间。
- 丢失条数（按来源分列）：$\Delta N_s = N_s(t_{\text{failure}}) - N_s(t_{\text{snapshot}})$，进一步拆分为：
  - **上游可补采条数**：仍处于外部源留存期内、凭恢复后的 `sources.cursor` 可重新拉取的记录（如 Screenpipe 7 天内窗口、IMAP 远端邮箱、iPhone 发件箱）。
  - **不可补采净损失条数**：无外部上游或已过上游留存期的记录，包括本地写入的 `secretary`（对话/提醒/决策/记忆/授权）、`mac:gateway`、`local-helper` 删除记录、5 个手工文件的新编辑，以及已超期清理的屏幕原件。

**初始目标（由用户选定频率决定，不得把“上游可补采”冒充为 RPO = 0）**：

| 场景 | 目标 RPO | 说明 |
|---|---|---|
| 日常定时备份（用户选定每日一次） | **≤ 24 小时** | 最多损失最近 24 小时内本地独占记录；外部未过期来源按 `sources.cursor` 补采 |
| 关键操作前手动备份（版本升级、`migrate`、大范围迁移前） | **0（0 条已提交记录）** | 必须在静默一致点完成并验通后再执行变更 |

### 6.2 RTO（恢复时间目标）与分段测量法

遵循 [ADR 0001](adr/0001-memory-boundary.md) 的内核独立运行原则，RTO 分为两段分别测量并报告：

1. **RTO-Core（纯内核可读恢复时间，不依赖任何模型或推理服务）**：
   - 覆盖范围：空白 PostgreSQL 实例建库 + 还原权威数据 + 还原并逐文件校验 `blobs/`/`inbox/`/手工文件 + 擦除与撤权核实（`#37` 门禁）+ 确定性无模型投影就绪（`timeseries`、`screen_segments`、`screen_video`、`search`、`events_jsonld`、`events_calendar`、`gateway_codes`、`chat`）+ 只读 `/v1/tools` 验通。
   - **初始目标**：对 10 GB 级合成档案在本地 SSD / 直连加密外置 SSD 上恢复，目标 **≤ 30 分钟**；大型档案按吞吐公式拆解验收：

     $$\text{RTO}_{\text{core}} = T_{\text{db}} + T_{\text{files}} + T_{\text{verify}} + T_{\text{gate}} + T_{\text{det\_replay}}$$

     其中 $T_{\text{files}} = \frac{S_{\text{blobs}} + S_{\text{inbox}}}{R_{\text{copy}}}$，$T_{\text{verify}} = \frac{S_{\text{total}}}{R_{\text{sha256}}}$。

2. **RTO-Full（含可选模型派生追赶时间）**：
   - 覆盖范围：若未备份 B 类模型表（或换用了新模型/新提示词版本），在 `RTO-Core` 之后继续在后台重算 `screen_descriptions`、`screen_summaries`、`voice_transcripts`、`name_scan`、`vectors` 并重写 `docs/总结/`。
   - 测法：单独记录 $T_{\text{full}} - T_{\text{core}}$ 与参与计算的模型名称、吞吐（条/分钟）；离线无模型环境记为“未启用（N/A）”，不影响 `RTO-Core` 达标判定。

**标准演练计时点（供 `#23` 演练脚本采集）**：

| 计时点 | 触发事件 | 阶段耗时 |
|---|---|---|
| `T0` | 空白隔离恢复开始（已准备好空库和空目录） | — |
| `T1` | `pg_restore` 完成且 `local-helper migrate` 校验无未执行迁移 | `T1 - T0`（数据库还原） |
| `T2` | `blobs/`、`inbox/` 与 5 个手工文件还原且 L2 指纹校验 100% 通过 | `T2 - T1`（文件恢复与校验） |
| `T3` | 擦除与撤权基线核实通过（`#37` 门禁完成）、瞬态表清空、挂起队列归零 | `T3 - T2`（限制对齐） |
| `T4` | 确定性无模型投影全部追平 `max(records.seq)`（若全库恢复则验证投影版本与游标一致） | `T4 - T3`（索引就绪） |
| `T5` | 离线抽样比对与只读工具接口验通（**`RTO-Core = T5 - T0`**） | `T5 - T4`（验收冒烟） |
| `T6` | 可选模型投影全部追平（仅启用模型时记录，**`RTO-Full = T6 - T0`**） | `T6 - T5`（后台模型追赶） |

---

## 7. 恢复先后顺序与防复活门禁

恢复必须在**完全隔离**的空白环境先完成校验，严禁直接覆盖正在运行的生产库或文件库：

1. **停服与隔离检查**：确认目标实例上所有对外接口、采集器、投影器、秘书心跳、提醒派发、APNs 推送与外部工具全部关闭；目标 PostgreSQL 实例为独立空白库，不连接真实邮箱或外部服务。
2. **准备空库与扩展**：按 [上手指南](../README.zh-CN.md#在-macos-上快速上手) 创建专用非超级用户角色、空白数据库与 `vector` 扩展（如有需要准备 `timescaledb`），撤销 `PUBLIC` 连接权限。
3. **还原数据库并校验迁移版本与同义词种子**：导入备份的 PostgreSQL 转储；确认 `schema_migrations` 不高于当前代码版本（遵循“仅支持最新版本、单向迁移”原则）；如有必要执行一次 `local-helper migrate`；确认 `public_visible` 的 19 个视图齐全（第 2.4 节）。由于恢复库已保留 `schema_migrations` 中的迁移 `001` 记录，`migrate` 会跳过 `001_schema.sql`（且**严禁重跑整份 `001_schema.sql`**），因此 `public.synonyms` 必须随 A 类权威数据完整保留（当前基线核验 `SELECT count(*) FROM synonyms` 保留 28 条种子记录，不得清零；除非后续提供并验证等价的、不重跑整份 `001` 的版本感知种子恢复路径）。
4. **还原 A 类文件并完成 L2 指纹校验**：将 `blobs/`、`inbox/` 恢复到新的 `LOCAL_HELPER_BLOB_DIR` 并建立空 `tmp/`；恢复 5 个手工/规则文件到目标 `docs/` 路径；按清单逐一核对 SHA-256、字节数及 `%% 第 N 版 %%`，任何缺失或单字节损坏立即中止恢复。
5. **【强制门禁 · 对应 #37 与 #32 兼容】对齐备份之后发生的删除、撤权与目的地复核**：
   - **先全部关闭**：启动任何服务以前，按 [Authorization](authorization.md#after-restoring-a-backup) 的步骤关闭访问、分析和披露，核对完再打开；
   - **后续删除与撤权对齐**：在任何查询接口、检索索引、模型分析或外发通道开放之前，核查自该备份 `snapshot_at_utc` 之后是否存在更新的彻底删除（`tombstones`、`erase_scopes`、`erased_blobs`、`ledger.erase`）、设备/令牌撤权（`devices.revoked_at`、`tokens.revoked_at`、`tool_access` 变更），以及来源授权历史变更（`permissions` 后续追加的 `deny`/`revoke` 或已到期 `expires`）。
   - 若存在更新记录，先在隔离态把更新的擦除、撤权与拒权施加到当前恢复实例，并完成 `finish_files` / `write_diaries` / `memory.push`；
   - **备份后目的地变化与换机复核（Destination Revalidation）**：历史备份中的 `destinations` 声明绑定的是旧主机或旧网络拓扑下的 `host:port`（例如 `127.0.0.1:18080` 回环转发或 `lan:<name>` 局域网机器）。换机、重装隧道或端口变更后，同一本地端口可能指向完全不同的目标甚至外部服务。因此恢复后：
     - 涉及模型分析（`analyze`）、外发披露（`disclose`）和外部工具的通道必须保持**关闭**，严禁沿用旧副本的 `destinations` 隐式放行；
     - 由用户在受信目标机上逐一核实当前每个 `host:port` 的真实目的地并通过 `local-helper destination` 重新确认或追加新声明；
     - 任何无法核实最新撤权状态或真实目的地的来源/端点必须保持**关闭/未声明**，不对外提供服务。
   - **对接 #37 的组合对照要求**：演练旧备份恢复时，既要验证已删记录、已撤权来源和未复核目的地均保持拒绝，也要同时包含至少一条未受影响的已授权记录可正常读取，避免“全部拒绝”掩盖缺陷。
6. **清空 D 类瞬态表与核对挂起队列**：清空 `pair_codes`、`seen_requests`、`uploads`、`uploaded`、`tool_pages`；核对 `_pending`（`erase_files`、`diary_days`、`errand_folders`、`screenpipe_ranges`），在无外部网络访问状态下完成本地文件清理，`screenpipe_ranges` 交人工确认上游状态。
7. **独立注入或重签 C 类密钥与凭据**：由用户在受信环境放置单独保管的 `.env`、`~/.pgpass`、APNs `.p8`；对 `data/secretary/` 私钥，按用户选择放回独立加密保管的密钥或执行 `local-helper secretary reset-keys` 并重新配对设备。严禁从旧备份自动复活已吊销的令牌或越权授权。
8. **重建或复核 B 类派生索引**：
   - 按 `REGISTRY` 依赖顺序执行无模型确定性投影（`timeseries`、`screen_segments`、`screen_video`、`search`、`events_jsonld`、`events_calendar`、`gateway_codes`、`chat`）；
   - 如为全库备份且代码/模型版本未变，核对 `projections` 表游标与指纹一致，并确认经过第 5 步后无已删内容残留在 `search_docs`/`chunks`/`screen_summaries` 中（必要时强制 `replay`）；
   - 如启用本地模型，再按需在后台追赶 `screen_descriptions`、`screen_summaries`、`voice_transcripts`、`name_scan`、`vectors`。
9. **分层验收后再恢复业务（含 `#23` 检索等价对照）**：
   - 先用只读模式抽样核对 `records` 旧版/现版、`record_content` 指纹、`blobs/` 清单、`sources.cursor` 与 `synonyms` 种子行数（迁移 `001`–`037` 应为 28 行）；
   - 执行 **#23 检索等价对照（Search-Equivalence Control）**：在恢复库上经 `local_helper/cjk.py` 查询扩展与 PostgreSQL 全文匹配核对三组用例与备份前完全一致——(a) **同义词扩展正对照**：查询 `"酒店"` 必须命中仅含英文 `"hotel"` 的记录（验证 `synonyms` 种子在保留 `schema_migrations` 恢复后仍有效）；(b) **中文字面正对照**：查询 `"酒店"` 命中含字面 `"酒店"` 的记录；(c) **无关负对照**：查询 `"酒店"` 不得命中无关内容（如 `"天气预报"`）；
   - 确认上述检查未触发任何提醒、派发或外部请求；验收通过后，再按“本地只读工具服务 → 完整 API 与投影器 → 采集器（先 `exchange` 取回书签再增量续传）→ 秘书入口”顺序逐项启用。

---

## 8. 用户显式选择备份目的地与保留周期

备份目的地与保留策略完全属于用户主权，系统默认不启用备份、不外发数据、不静默删旧副本：

### 8.1 目的地选择规则

1. **默认未配置即停用**：未由用户显式指定备份目的地时，不创建后台备份任务，不向本机以外或未授权路径传输任何字节。
2. **允许的目的地选项（由用户显式指定路径/目标与加密方式）**：
   - **本地独立加密外置存储（推荐主目标）**：如启用 FileVault / APFS 加密的外置 SSD 绝对路径，物理隔离主机磁盘故障。
   - **本机指定隔离目录（仅用于升级前快照或隔离演练）**：需位于项目工作树和云同步目录之外；无法抵御整机丢失或盘损。
   - **用户自管局域网 NAS 或受控加密远端**：仅在用户明确授权并启用客户端静态加密（密钥不随密文存储）后启用。
3. **禁止的默认目的地**：
   - 严禁把明文备份、数据库文件或 `data/secretary/` 指向 iCloud Drive、Dropbox、OneDrive 等自动同步目录；
   - 严禁将 `data/secretary/` 放回未排除 Time Machine 的路径（与 `local_helper/secretary/keys.py` 保持一致）。

### 8.2 保留周期选择规则

1. **显式配置，默认不自动清理**：任何过期裁剪或滚动淘汰规则都必须由用户显式选择并确认；未配置保留上限前，系统只报告目标盘剩余容量与已存份数，不擅自删除既有有效备份。
2. **可选保留策略参考（供 `#22` 配置选项采用）**：
   - **仅手动保留**：每次手动/升级前生成，由用户决定何时删除。
   - **轻量滚动（默认推荐候选）**：保留最近 7 份日备份 + 4 份周备份。
   - **长期留档**：保留最近 30 份日备份 + 12 份月备份（适合配合内容寻址去重目标使用）。
3. **保留周期与彻底删除的权衡告知**：
   - 保留较长的历史副本有助于抵御延迟发现的损坏或误操作，但也意味着擦除前的旧介质副本在淘汰前仍物理存有旧密文；
   - 恢复时由 `#37` 的防复活门禁确保旧副本不会重新开放已删或撤权内容；若用户要求物理清除历史备份中的被删数据，需由用户显式缩短保留周期、淘汰旧副本或重建新基线，系统不在未确认时擅自覆写离线介质。

---

## 9. 验证方式与未覆盖项

- **已验证内容（#21，迁移 `036` 部分由 PR #107 完成）**：
  - 通过静态一致性测试 [`tests/test_backup_inventory_doc.py`](../tests/test_backup_inventory_doc.py)（`PYTHONPATH=. python -m pytest --noconftest -v tests/test_backup_inventory_doc.py`）独立核对本文第 2.1–2.3 节对迁移 `001`–`036` 全部 55 张数据库表（31 张 A 类含 `synonyms`、`permissions`、`destinations` + 19 张 B 类 + 5 张 D 类，对应 `schema_migrations` + `local_helper/sql/001`–`036`）、`local_helper/config.py:PATHS` 全部 14 个配置路径、`local_helper/projections/registry.py` 全部 14 个投影器的覆盖完整且互不重复；
  - 在隔离的 PostgreSQL 上迁移到 `036`，按数据库系统目录里的实际表再核对一次（PR #107，`tests/test_authorization.py::test_the_backup_inventory_lists_every_table_of_the_database`）；
  - 通过离线同义词种子与检索等价对照测试，核验 `001_schema.sql` 含 28 条同义词种子（含 `酒店 → hotel`），并对照验证 `local_helper/cjk.py:build_tsquery()` 仅在保留 `synonyms` 种子时把 `"酒店"` 扩展到 `"hotel"`（而中文字面命中与无关负对照保持一致）；
  - 通过错类对照测试：`permissions`、`destinations` 都归入 B 类、只有一张归入 B 类，或 `synonyms` 归入 B 类，检查都会报错；两张授权表都归入 A 类才通过；
  - 核对所有 C 类密钥均明确与普通备份和校验报告隔离，不含真实路径、真实样本或凭据；
  - 通过仓库边界检查 `scripts/check_boundaries.py --review --guards`。
- **明确未覆盖项（留待后续 Story）**：
  - 含迁移 `037` 的备份尚未在空白库上恢复演练，归 [#23](https://github.com/shabi640/local-helper/issues/23)。备份程序已支持 `037`，对表、视图、函数和触发器的要求与 `036` 相同；编号更高的迁移一律拒绝，须先在 `local_helper/backup.py` 的 `_SCHEMA_ADDITIONS` 登记；
  - 实际受保护备份打包、清单生成、目标端指纹校验与损坏/中断/空间不足演练：归 [#22](https://github.com/shabi640/local-helper/issues/22)；
  - 空白 PostgreSQL 实例真实恢复、确定性索引重建及实测 `RTO-Core` 计时：归 [#23](https://github.com/shabi640/local-helper/issues/23)；
  - 旧备份叠加后续擦除、撤权与目的地变化后的防复活与正常对照组实测：归 [#37](https://github.com/shabi640/local-helper/issues/37)；
  - 真实生产环境的物理空间占比与外置盘 I/O 吞吐需由用户在受信环境用本机数据自行测量，不进入公开仓库。
