# 按审查顺序推进的迭代记录

2026-10-23 用户授权按 [项目审查报告](project-review-20261023.md) 的顺序执行。先完成可靠执行与预算保护，再让 Iloli 观测和目标规划成为正式能力；其他站点的收益策略仍以 Iloli 验证通过为前提逐站调整。

## 实施约束

- 本地实现、离线验证、生产发布和真实收益验收分别记账，不以测试通过代替线上收益。
- 共享程序发布采用 [部署协议](../deploy/README.md)，检查版本与 SELinux；保留其他会话和已有任务约束。
- 既有 Iloli 样本继续观察；自动化不扩池、不删除数据、不暂停已完成任务。
- 认证信息只在对应服务内部使用；日志和证据不包含 Cookie、认证头、profile UUID 或完整 tracker URL。

## 当前批次

| 批次 | 内容 | 状态 |
|---|---|---|
| 1 | qB 4/5、错误传播、限时/取消、会话恢复、标签与站点选值、日志脱敏 | 本地集成通过，见下方发布记录 |
| 2 | 普通刷流、考核、官保和动态保种的最终预算、优惠和保护 | 回归及race通过，见下方发布记录 |
| 3 | 配置原子合并、站点传输、Iloli持久化观测及优惠守卫 | 只读shadow通过；timer未接管；代理传输已完成有界化修复 |
| 4 | 账号预算、目标缺口、组合收益和可达性规划 | Iloli只读plan已实测；不触发收费下载 |
| 5 | 辅种内容确认、按站推广及规模性能 | qB 生产辅种和分站调度已运行；Transmission 适配器离线回归已补齐，现场验证属于该后端接入后的独立验收项 |

## 验证与发布记录

- 配置写回改为持协作锁读取最新文件，仅合并本次变更字段；同字段并发变化会拒绝覆盖。编码和落盘通过临时文件、fsync、原子替换，保留权限。与不遵守同一锁的写者之间仍不是不可分割的比较交换。
- 配置定向测试覆盖 TOML/YAML、并发修改其他字段、同字段冲突、并发导入、原文件解析/新文件编码失败、0600权限与临时文件清理；`go test ./config ./client -count=1 -timeout=60s` 通过。
- CI增加vet、部署保护测试、tidy后差异检查；tag发布必须先运行同一验证工作流。2026-12-26 推送 `f33c110` 后 GitHub Actions 已完整通过构建、测试、vet 和部署保护测试。
- 初始定向验证时未发布生产程序；当前发布状态见文末记录。

## 正式观测与目标规划接口

- `ptool --timeout 30 retention watch local ilolicon --state <文件> --max-pages 1 --budget 5m`：只读客户端与站点，0600原子保存观测；已有 heartbeat JSON 可用 `--import-state` 导入ID/hash/完整大小和最早期限，不把旧积分记录自动认作新程序验收证据。
- `watch --apply` 的唯一写操作是对来源和 `_retention` 双标签、完整大小、保护均复核通过的未完成任务执行优惠临界暂停并读回。不会新增、删除、恢复或暂停已完成任务。默认不启用这个参数；现有 heartbeat 继续管理真实试验。
- `retention plan local ilolicon --target-days 365 --download-reserve 100GiB`：报告年龄/计费下载/累计积分缺口、所需平均速率、未完成最坏计费暴露和用户预留后的下载预算。`--unposted-download` 是必须自行核实的站点记账滞后量，默认0只是假设。该命令不会触发下载或兑换。
- `plan --candidates` 按当前小池限制做组合预览，逐笔重算非线性边际收益；列表大小尚未经元数据核对，因此不作为自动接纳凭证。理想小池可达性是乐观上界，不是承诺。
- [service](../deploy/iloli-retention-watch.service) 和 [timer](../deploy/iloli-retention-watch.timer) 仅为模板，尚未安装或启用。需要只读对照通过后再切换，不能同时运行两套写控制器。

## 2026-10-23 本轮实施结果

| 审查项 | 落地行为 | 验证与剩余边界 |
|---|---|---|
| A1–A5 | qB 4/5 控制端点自适应；停止/恢复错误传播；正确删除标签；默认每请求30秒及命令取消；只读认证恢复一次、写请求不重放；新增定点读回与六项停止限制 | mock HTTP、错误/取消/认证/缺字段回归及 race；默认30秒是每请求，watch另有整轮预算 |
| A6、A8、A9 | passkey选值修正；成功站点实例缓存及配置失效；派生凭据/失败缓存可清理；日志隐藏URL路径、认证头值、响应正文及argv；会话按站点/身份/行为隔离 | 站点、工具与并发回归；会话隔离不代表站点不会临时拒绝请求 |
| A7 | CookieCloud站点写回在协作锁内读最新文件并按字段合并，冲突拒绝；原子替换并保持权限 | TOML/YAML、未知字段保留、并发冲突、缺省值/整数类型、失败不破坏原文件；绕过协作锁的外部写者仍有竞争窗口 |
| A10 | 直连及 HTTP/HTTPS CONNECT、SOCKS5/SOCKS5H 共用请求期限；目标 TLS 仍保留 CA、主机名和 ClientHello 校验；Iloli 请求与重试退避可取消 | 代理成功、停滞超时和 race 回归通过；生产入口已部署，未配置代理的站点没有产生代理流量 |
| B1–B3 | 实际元数据之后重读全池，校验配额/下载承诺/并发/NoAdd/根内容冲突；删除失败停止该站新增，添加结果未知停止整轮；优惠≤1h真实暂停并读回；单站超数不删别站 | 包含不同来源、部分选择、待显现新增、单文件根目录、晚到保护/完成及HTTP200但未暂停等回归；用户/UI等非协作写者仍不能被本地锁原子排除 |
| C1–C2 | 考核免费任务未来剩余计入潜在收费暴露；站点记账滞后单独计入；最后候选刷新后重新读客户端和时钟 | 不把暴露当已完成计费下载；保留新账号首笔免费启动，**未保证该首笔优惠失效后也必然守住分享率** |
| C3 | 正式watch状态、最早优惠截止、限时请求、六项限制核验、站点明确做种状态、账号/客户端绑定、两次完成后观测；默认只读，apply仅临界暂停 | 扩页冲突/读取失败撤销旧行、账号切换、tracker归属与本轮失败、真实账号采集间隔、状态重启/损坏、完成种不误停均有回归；模板未启用，现有heartbeat继续 |
| D1–D2 | 官保/动态保种候选与执行双重限制；真实大小+配置磁盘余量+全部未完成承诺；先确认实际回收再补种；删除前复核来源、保护、当前人数/活动/状态/NoDel | 3槽/30候选、满池轮换、共享文件不释放、未知写入/大小、最后时刻优惠过期、根冲突、保护和NoDel变化均覆盖 |
| D3 | 辅种持共享锁重确认源；具体源引用临时保护；默认暂停添加并强制hash校验；仅明确观察校验完成且全量完整才恢复；`--check`续查pending任务 | qB 生产已验证多站辅种和分片分流；Transmission 现场验收不影响 qB 路线，错过快速校验状态继续保守停留 |
| 目标规划 | Iloli年龄/计费下载/累计积分缺口、目标天数所需速率、用户下载预留/未入账量/免费剩余暴露、组合边际重新计算 | 只读规划，默认用户预留100GiB可显式调整；不自动制造收费下载、不兑换魔力；其他站等级仍需官方逐站核实 |

本轮完成基础安全与可观察性迭代；不是所有站点策略或全项目性能重构已经完成。下一阶段依据 Iloli 长期收益和真实目标预算做选种/组合优化；逐站推广、内容资产清单和全池增量统计保留为后续独立迭代。Transmission 现场验收单独记录，不阻塞其它站点路线。

### 集成验证

- `go test ./... -count=1 -timeout=120s`：15个有测试包通过，104个无测试文件包。
- `go vet ./...`：通过。
- qB/client、config、普通刷流、考核、common、官保、动态保种、retention 的 `go test -race` 通过；站点缓存/隔离/身份及取消的针对性race也通过。
- 部署脚本8项保护测试通过；`git diff --check`通过。
- 首次离线tidy因缺少依赖自测模块无法完成；随后从官方Go代理补齐缓存，tidy通过。仅把已直接使用的utls标为直接依赖，未变更版本；再次离线tidy验证go.mod/go.sum稳定。
- CI工作流增加test/vet/tidy差异/部署测试，tag发布依赖同一验证工作流；2026-12-26 已实际触发并通过 GitHub Actions。
- 独立Iloli只读shadow在服务器完成，150秒内取得四任务、三个明确精选做种样本及账号累计积分，未发生客户端写入。该耗时是观测基线，**不是已量化的性能提速**；定点读回减少了单任务确认对全池sync的依赖。
- 快速样本链路已验收通过，证据和归因限制见 [Iloli记录](iloli-retention.md)。慢样本未完成，继续保留优惠安全监测；不自动启用正式timer或扩展到其他站点。

### Iloli目标规划实测

01:19:10只读规划成功：还缺636,998.6累计积分；若期望365天补足，需要平均72.72/小时，当前约26.86/小时。即使把剩余试验池按理想成熟、低人数资源填满，估算总速率也仅约41.86/小时，不能承诺一年内达标。还缺约401.66GiB计费下载；在安全分享率3.5、用户预留100GiB、全部未完成Iloli剩余按最坏收费预留、假设未入账量为0时，额外预算约2.58TiB。这个预算受页面舍入与未入账假设限制，不是下载授权。当前主要瓶颈仍是积分速率，计费下载应结合真实内容需求安排。未下载新内容、未扩池。证据：ignored `.local/iloli-goal-plan-20261023.json`。

### 发布与交接

2026-10-23 01:25:55最终构建已通过共享部署脚本发布，SHA-256 `1e37551e4732c195f68711591493f2b2fea47cbdc1af2b4781b6fdec11f7eea7`；01:25:56独立复核为`system_u:object_r:bin_t:s0`、SELinux Enforcing。整个发布窗口均先预检与核对预期当前哈希，给暂存inode标注后原子替换，保留逐次备份。首个本轮版本之前的备份为`/home/workplace/ptool.before-ntbfp9xe`，最终替换前备份为`/home/workplace/ptool.before-sbd825s7`。最终补充了watch认证/解析错误分类、非合格收益轮次的最新账号指标和当前tracker状态，retention定向测试通过。发布证据位于ignored `.local/iteration-release-complete-20261023.json`、`.local/iteration-runtime-complete-20261023.json`。

NicePT timer仍disabled/inactive，原service invocation未变化，普通守护未重启；新CLI用于后续调用，不能将磁盘上的程序替换当作旧常驻进程已经使用新代码。没有修改站点配置、tracker、兑换魔力或新增试验任务。正式watch模板未安装启用；现有heartbeat继续跟踪54022优惠安全。源码改动保留在工作区，未提交或推送Git。

### IYUU 独立接入（2026-12-23）

沿用 Audiences 会话的 PT 主机和生产配置。服务器独立入口 `/home/workplace/ptool-iyuu-fa88810543ba`，SHA-256 `fa88810543ba7551f84a91a439802bb65b0d03a579dd35ea45fd737ceb47ef98`。未替换共享入口，未启用定时任务。服务器 DNS 曾超时，随后公开站点接口成功，105 站中映射 mteam、hdhome、nicept、audiences、hh、zmpt、ubits、qingwa、ilolicon。Piggo 的 piggo-api 未映射。映射不证明站规允许或有收益。

生产 /root/.config/ptool/ptool.toml 的 iyuuToken 为空。未提交源哈希。待绑定后先核对状态，再用 local 的小范围源标签和单一已核准目标站 dry-run。按站记录候选、完整校验、pending、实际上传和有效升级积分。保持现有考核、H&R 和保留边界，不能把查询结果直接当作可执行分配。未进行真实添加。

### IYUU 绑定及首轮只读结果（取代上节的待绑定状态）

当前独立入口 `/home/workplace/ptool-iyuu-409c0b5526b9`，上传 SHA-256 已验证。对齐 IYUUPlus v8.3.24 的请求版本、200 条分批和启用目标站上报，Piggo 指向 piggo-api。服务器 10 站全部映射。HDHome 绑定成功，profile sid=7、state=1，activated 仍为空；真实查询成功。不要重复绑定。status 原始输出含个人信息和令牌，不要转存或贴出。

首次只读执行 `iyuu xseed local --dry-run --min-torrent-size 30GiB --request-server yes`。82 个源中 71 个有新候选，按源哈希汇总 3629.30 GiB。候选 250 个，mteam 58、hdhome 46、zmpt 39、ubits 42、qingwa 30、audiences 29、hh 5、ilolicon 1、nicept 0、piggo 0。大种样本不可外推。未下载候选元数据、写入下载器或启用调度。下一轮按站核对站规、H&R、计费与现有保留边界，小批校验通过再推广；不要直接全站去掉 dry-run。

### 2026-12-23 IYUU 生产首批 200 个名额（进行中）

用户将首批调整为 200。仅 local，源为 official-seeding-hh 中 400 MiB 至 3 GiB 完成任务，缓存 320 个源、221 命中、389 个候选。目标限定 ubits、zmpt、qingwa、mteam、hdhome。批次标签 `iyuu-20261223-200`，分类 `_iyuu`。查看 qB 标签实际状态、downloaded 和 Tracker 响应，不将提交数当作做种数。没有新增定时器。

首批 b 添加 3 个，其中 1 个超过 120 秒后由 c 精确复查；三条都确认已做种，下载 0。2026-12-23 11:55 CST 启动一次性 systemd 单元 `iyuu-200-d`，使用 `/usr/local/bin/ptool-iyuu-24c6d59b5771`，只读缓存、小文件优先、新增上限 197、校验等待 20 分钟。私有日志 /root/.config/ptool/iyuu-20261223-200/d.log 可能含敏感数据。不要与本批并发重跑。超时或未确认任务维持暂停，需复核后再继续。优堡考核维护已对同站辅种补充 _assessment/nodel，保留其保护。织梦曾超时，关注站点成功率。

长校验采用分阶段客户端锁，待验引用可见并发起校验后释放，观察到完整校验结束再取得锁并重新读取源、目标和准入。其他部署版本仍可能长时间占用客户端锁。没有替换共享入口。

### 2026-12-23 全量上线（覆盖上节 200 限额）

用户确认分片哈希、长度和文件布局相同时信任已完成源，其他可用源重新读盘。用户取消 200 上限。旧 d 在锁内确认 125 个已完成且无 pending 后主动停止，取消日志不代表新增失败。快速验证首条通过。新任务直接使用扫描缓存，未改变共享入口和原有定时器。

- 主机独立入口 /usr/local/bin/ptool-iyuu-179cf5aaaece，SHA256 179cf5aaaece10675cc4cc411c6b860adc8e1603bb04631e5b1540da0a5e52a1。systemd 临时服务 ptool-iyuu-full，单次全量，无定时重跑。不要重复启动。
- local，全部十站。全量快照 11540 个符合筛选的源，3545 个命中，6831 候选，含已完成 _brush，排除 noxseed、_iyuu、未完整和已存在目标。只增私有种。命令参数 `iyuu xseed local --new-only --trust-matching-pieces --include-brush --min-torrent-size=-1 --smallest-first --add-category _iyuu --add-tags iyuu-full-20261223 --check-wait 20m --slow --max-consecutive-fail 3 --request-server no`。
- /root/.config/ptool/iyuu-20261223-200 下的 status.jsonl 是 ptool-iyuu-watch 每 120 秒只读聚合新旧两个标签的结果，主程序结束后退出。full.log 中 matchedPieces=true 表示分片免重读。只保留脱敏汇总，勿输出原始地址、Cookie、标题或令牌。13:54:29 128 条在做种，待验 0，下载 0。Audiences 有冷却，织梦 403，馒头间歇超时。连续失败站点本次跳过，不能把候选数当成功数。预览重跑避免高频请求。尚未改动删除调度，优堡等考核保护维持原样。

### IYUU 长期调度（2026-12-23 14:04 CST 已上线）

服务器命令 `ptool-iyuu-status`，qB 分类 `_iyuu`、标签 `_xseed_pending`。旧批次 iyuu-20261223-200、iyuu-full-20261223 和后续 iyuu-managed 一起计数。统计入口不展示哈希、站点密钥或文件名。2026-12-23 14:04 实测两项定时器 enabled/active，单次启动均成功，cycle 在首批运行时返回 plan wait。

* ptool-iyuu-sample.timer 每 2 分钟读取 qB，分站存量、按天新增和上传/下载累计正增量存入 /root/.config/ptool/iyuu-scheduled/metrics.sqlite。只统计两次采样之间观察到的变化，删除前未采到的字节不可恢复。逻辑容量按任务计，跨站文件可能重复。积分无逐种入账证据，不能用上传量代替。
* ptool-iyuu-cycle.timer 每 10 分钟检查。全量或同一服务运行期间不并发。空闲且有受管待验时每日最多实际复检一次，避免重复读盘。只处理匹配分类及批次标记、暂停、下载为 0 的 pending；源信息不存在或状态改变不写入。无故障时每日 04:20 后首个可用周期查询一次，第一次建立完整基线，此后周日复扫，其他日仅查询新增源。错过周日会补跑。失败的候选每日从缓存重试，已观察到的历史任务不自动重新添加。当天全量运行算作当日扫描，不额外调度。扫描错误回退缓存，任务结束状态及失败详见私有日志。
* 程序 /usr/local/bin/ptool-iyuu-26f473e9fcd8，独立于共享程序。周期脚本 deploy/iyuu-schedule.py 安装为 /usr/local/bin/ptool-iyuu-status。服务单元在 deploy/ptool-iyuu-{cycle,sample}.{service,timer}。日常日志和 schedule.json 在 /root/.config/ptool/iyuu-scheduled/，仅 root 可读。zmpt 连续 403 已列入 holds，认证恢复后在 cycle 未运行时移除对应站名。禁用定时器不会终止已启动任务。首批原服务仍按原参数运行，禁止手动并发重跑。

### 织梦登录恢复与续跑（2026-12-23 14:32 CST）

用户更新 Cookie 后，织梦列表登录态 200，ptool status --timeout 45 成功，实际新增一条辅种，Tracker status=2、下载 0。已移除 zmpt 授权暂停并处理旧批次的失效记录。服务器 DNS 仍有间歇超时。旧全量在青蛙 99.34% 校验不完整时停下，该条继续暂停并保留。新版仅在已观察到校验、确认停止、零下载且不完整时允许跳过继续，未知状态仍停批。已切换 /usr/local/bin/ptool-iyuu-56769a432586 和对应调度脚本；ptool-iyuu-resume 从缓存接续，持有 cycle.lock，排除 managed.txt 记录，完成后由原定时器接管。

### 辅种分站队列和缩短客户端持锁时间（2026-12-23）

切换时累计 175 条，174 条做种。旧 resume 批次的 12 条均完整，下载 0。持客户端锁检查后停止旧批次，采样刷新 175 条历史哈希，沿用本地 IYUU 缓存启动 ptool-iyuu-optimized。10 站独立取种，单消费者复核和写入。分片哈希与文件布局完全一致才允许免重复读盘。原有青蛙待验项保留暂停。

IYUU、青蛙、考核和普通刷流使用 b1a8edfef0ae，Piggo 受限入口为 ade8a7c27d58。独立更新守护脚本的两处刷流调用，保留共享 ptool。服务器原件备份分别为 ptool_daemon.sh.before-pmc5m3td、ptool-piggo-ratio.before-c784tkqm、ptool-qingwa-retention.before-9aagokq0、ptool-assessment-safe.before-z_r45kpk、ptool-audiences.before-d9t2rc60、ptool-iyuu-status.before-grxapym_。部署前验证 SHA 和 SELinux 标签。全量 Go 测试、四个变更包的竞态测试及周期脚本测试通过。

### 快慢队列及 qB 多文件判定（2026-12-23）

普通刷流 b700be3173d6 在实际删除成功后按原格式追加统计，省去启动时回放整个统计文件。守护脚本备份为 ptool_daemon.sh.before-4fno7hul。双队列首批从 496 条开始，青蛙完整校验 40.376 秒期间快速队列验证了 13 条。该批共验证 73 条，另有 90 次源状态检查未通过。抽查 100 个候选源时发现 15 个多文件任务的部分文件缺少 is_seed，全部文件进度为 1，所有分片状态为 2。

切换时已有 569 条托管记录。IYUU 专用程序 430107e830e4，服务 ptool-iyuu-pieces，日志 iyuu-scheduled/pieces.log。仅辅种核对缺失字段时查询 qB pieceStates，要求文件进度满、未跳过、分片范围覆盖完整且所有状态为 2。明确 is_seed=false 仍拒绝。分片哈希和布局比对保持，无法匹配时转完整校验。状态脚本备份 ptool-iyuu-status.before-twvxckuv 与 ptool-iyuu-status.before-0piwcf3h。

### 2026-12-23 18:05 CST 分流优化

已切换每日调度至 718319b1861b，状态脚本备份 ptool-iyuu-status.before-9sz4aaa2。保留运行中的 pieces 批次至自然结束。对 qB 暂停任务逐个核对种子对应关系、路径、分片大小和分片哈希，已记录 8 对同规格分片冲突和 1 对已校验不完整。没有更改 qB 任务。全量 Go 测试、相关包竞态测试、调度脚本测试及服务器只读试运行通过。

### 2026-12-24 13:02 调度故障恢复

12:00 获取 qB 清单超时被当作空候选，后续 retry_at 归零。按当天最近有效 Backlog 记录恢复 5 个站点、3950 个剩余和 13 个延后项。调度脚本旧版备份 /usr/local/bin/ptool-iyuu-status.before-ge3zth94，状态备份 /root/ptool-resume.MLfFFxhA/before.json。使用独立版本 96461961228d，仅执行缓存续跑，未增加远端扫描，未重启 qB。全量 Go 测试、相关竞态测试、7 项调度测试和服务器预览通过。qB 三次登录耗时 0.14–0.16 秒，分类清单读取 0.58–0.60 秒，另有间歇超时。观察到 qB 主线程出现 folio_wait_bit_common，磁盘等待与超时的因果关系尚未确认。

### 2026-12-24 15:57 校验恢复与观察

调度脚本切换到 d6697d1f1759，生产原件备份 ptool-iyuu-status.before-_ziixhi8，第二次脚本更新前备份 ptool-iyuu-status.before-15fj3p70，状态备份 /root/ptool-auto.VIK0N6XC/before.json。15:24 超时后重查 3 个完整暂停目标，39 GiB 青蛙与源分片、布局一致，已恢复。34.6 GiB 青蛙完整复查启动，另有 111.85 GiB HDHome 等待。独立复核和缓存续跑并行，原 9 条不完整任务不恢复。首次即时检查的 47 条未显示 Tracker 的任务均为更新中。监测期间 sda 忙碌率样本为 79%–92%，qB 多次出现大量主缺页，15:58 登录耗时 13.28 秒。没有证据能将所有超时归于单一原因。没有重启 qB 或改变其全局设置。

### 2026-12-26 IYUU 回收调度器上线复核

已清理并确认分支引用。`codex/nicept-assessment` 早已快进合并到 `master`，当前没有残留本地工作树或未合并分支；远端只保留 `origin/master`。执行 Git 垃圾回收后，源码对象无可回收垃圾。

受限回收调度器已通过 53 项部署保护测试，生产入口 `/usr/local/bin/ptool-iyuu-reclaim-dispatch` 的 SHA-256 为 `42f9134b797a4aff94a8da7127dd6ebd91d32a27cd1aa4058b6e1620fdf7503b`，SELinux 仍为 Enforcing 且入口为 `bin_t`。`ptool-iyuu-reclaim.timer` 已启用，每轮最多释放 8 GiB、最多处理两个 IYUU 绑定，qB 全部未完成字节均计入保护预算，低收益候选仍受站点最低保留数、硬义务、共享物理内容和实时状态复核约束。

首轮生产复核发现 qB 5.x 的空闲空间字段不在 `transfer/info`，调度器已补充从 `sync/maindata.server_state` 读取并部署。修复后手动启动一次服务，审计事件为 `no_pressure`，空闲空间约 2.01 TiB、未完成约 77.7 GiB，qB 任务数前后均为 17111，没有发生解绑或删除。此前两条 `hold_error` 记录保留作为故障审计，不代表发生过数据删除。后续压力轮次仍只会按需小批量执行，无法确认客户端、账本或复核状态时保持 hold。

### 2026-12-26 IYUU 未确认写入复核门禁修复

旧调度器在当天写入结果未确认时只留下 `执行未确认，保留积压待复核`，随后持续返回 `review`，直到次日才可能进入缓存续跑。`deploy/iyuu-schedule.py` 现把该结果提升为 `apply_review_pending` 状态。每轮先重新读取 qB，存在待验任务时只启动受保护的 `ptool-iyuu-recover.service`，不发起新的添加；待验清零后再延迟一个复核周期进入缓存重试。未知写入不会自动重放。脚本已通过 11 项调度测试，修复预览模式后以 SHA-256 `0ab979ecf4a9dc61f5c523711c388a176a8936b99e9d52191bfb145cc9311841` 原子部署，入口保持 `bin_t`，未重启客户端或手工重跑 IYUU。18:30 的自然周期已进入保护复核，当前 9 条待验仍保守保留；下一轮自然周期将继续复核该门禁。

### 2026-12-26 全局容量影子规划

`tools/allocation-shadow/snapshot.py` 增加 `global_allocation` 只读报告。它按生命周期阶段统一列出考核/升级接纳顺序和维护阶段回收审查顺序，单站最低保留按全站任务总数计算，多个池不会各自保留后再把站点清空。动态官保、官保、IYUU 和普通刷流分别计池，维护阶段的回收权重为普通刷流、IYUU、官保、动态官保递增。考核、未完成义务、站点账号或站规证据不新鲜时整站保持保护。所有逻辑释放都标注必须重新核对共享物理引用，不能直接折算为物理空间。

影子入口以 SHA-256 `4af7117d87451632b56ea53546494251c463efe15916cddf00c9837b3287ecf6` 原子部署并完成一次只读采集。18:43 的最新报告约有 1.89 TiB 可用余量，压力为零且 `release_allowed=false`，因此没有回收候选，也没有新增、暂停或删除任务。憨憨账号证据当前不新鲜，官保和 IYUU 池因此全部保持保护。该层仍是影子决策，未接管任何站点执行器。

### 2026-12-26 19:47 代理传输与 Transmission 适配器收尾

- 站点 HTTP 客户端现在统一使用有界 transport。直连、HTTP/HTTPS CONNECT 和 SOCKS5/SOCKS5H 都把连接、代理握手、目标 TLS 握手绑定到同一请求上下文，移除了代理路径中 AzureTLS 旧的二次直连 pin 探测；目标 TLS 仍执行 CA、主机名和浏览器 ClientHello 校验。
- 新增代理成功和代理停滞超时回归；`go test ./... -count=1 -timeout=180s`、`go vet ./...`、`go test -race ./client/transmission ./site` 及部署保护测试全部通过。
- Transmission RPC 的 `sizeWhenDone` 是 bit 类型，适配器现在转换为公共接口所需的 byte 类型，并有回归覆盖未完成总量和下载中未完成量。该修复随共享程序以 SHA-256 `12e5e4792ee39414170e97e2cb9ed3a30b3d045755db2ce022dd76a37960f912` 通过 `deploy/install-ptool.py` 原子发布；SELinux 保持 Enforcing，入口保持 `bin_t`，发布前版本备份为 `/home/workplace/ptool.before-2ke_6tip`。没有重启正在运行的守护进程，下一次新进程启动时使用新入口。
- 生产只读核对显示 IYUU、回收和总调度 timer 均 active，`schedule.json` 仍是 `apply_review_pending=true`，所以未手工重跑写入。全局容量影子最新快照为 17111 个任务、约 2.01 TiB 空闲、约 76.1 GiB 未完成，`capacity_available`、`release_allowed=false`、回收候选 0，没有新增、暂停、解绑或删除。
- Transmission 配置仍指向 `http://localhost:9091`，当前主机没有部署该服务；`ptool status tr` 真实返回连接拒绝。适配器代码和离线回归已完成，现场字段与性能基线留到未来实际接入 Transmission 时单独核对，不作为当前其它工作的前置条件。

当前继续推进 IYUU 待验复核、全局容量影子和各站生命周期策略。Transmission 现场核对作为未来独立验收项，不能改变当前 qB 路线。容量层继续只读，按需小批量释放并复核共享物理引用。任何资源充足期间的批量删种、未知写入重放或人工并发重跑都不在计划内。

### 2026-12-26 20:30 IYUU 绑定库存批量写入修复

自然周期实际复核时发现，绑定库存写回一次提交过多行会超过生产 SQLite 的 host parameter 限制，导致复核服务退出并让 `apply_review_pending` 保持为真。问题发生在本地生命周期账本写入，不代表 qB 已添加、删除或恢复了任务。`cmd/iyuu` 现将每批绑定从 25 降为 8，给低变量上限的 SQLite 构建留出列数余量；已有绑定不会被清理或重放。定向、竞态、全量测试、vet 和部署保护测试均通过，共享入口及周期实际调用的独立 IYUU 入口均已以 SHA-256 `12e5e4792ee39414170e97e2cb9ed3a30b3d045755db2ce022dd76a37960f912` 原子更新，独立入口原件备份为 `/usr/local/bin/ptool-iyuu-d6697d1f1759.before-pgnfvu9u`。

20:50 的自然周期已验证库存写入不再出现变量上限错误，qB 仍有 9 条待验任务，复核日志将它们全部按既有分片不匹配记录为 `Pending held: prior mismatch`，因此 `apply_review_pending` 继续保持为真。这是保护性停留，不是新的写入失败。下一步只能在源/目标内容证据重新满足完整校验条件后逐条复核并恢复；禁止手工并发重跑或把未知写入当成失败后自动补发。

### 2026-12-26 IYUU mismatch 保守重检

原有 mismatch 记录会永久跳过同一对源和目标，可能让已经修复的分片状态长期占住 pending 门禁。现改为每个自然复核周期最多重检一条，单条失败后冷却 24 小时。重检仍使用 `pending-only`、暂停状态、零下载、共享路径和完整内容校验，不会添加新任务。验证成功才清除对应 mismatch 记录，仍不完整或冲突则继续保护。共享入口和周期实际调用的独立入口均已部署 SHA-256 `53da82168494a09a0837c48c00ae682f3d1c93da5fad844eabdcc65f252b2c92`，共享入口备份为 `/home/workplace/ptool.before-glzcapuh`，周期入口备份为 `/usr/local/bin/ptool-iyuu-d6697d1f1759.before-scbhamju`，保护复核 service 实际入口 `/usr/local/bin/ptool-iyuu-89913ccfbc5cc91cce23877ec5969b7593f9acfe8f1eedc19193c2511329b388` 的备份为 `/usr/local/bin/ptool-iyuu-89913ccfbc5cc91cce23877ec5969b7593f9acfe8f1eedc19193c2511329b388.before-n2bo89hg`。


00:20 的自然周期已启动一条 mismatch 重检，任务仍保持暂停和零下载，复核 service 正在运行。门禁继续保持，剩余任务不会并发重检。

### 2026-12-27 00:25 保护复核结果与调度健壮性修复

00:25 的保护复核完成了 00:20 启动的单条重检，约 10.35 GB 任务返回 `Pending held: confirmed mismatch`。任务继续暂停、下载量为 0，未恢复、未下载、未新增或删除；其余 8 条仍按 `prior mismatch` 保留。`apply_review_pending=true` 继续生效，后续仍由自然周期逐条复核，禁止手工并发重跑。

Transmission 当前没有部署，`localhost:9091` 的拒绝连接是未接入状态，不构成其它模块的等待条件。Transmission 适配器保留为未来接入后的独立现场验收项，IYUU、回收、全局容量影子和站点生命周期工作继续按 qB 路线推进。

发现 qB 标签 CSV 可能返回无空格形式（例如 `site:hh,_xseed_pending`），旧调度器只按 `", "` 分割会漏计待验任务和站点。`deploy/iyuu-schedule.py` 已增加统一标签解析并以 SHA-256 `4e08066ef814692450e6c46cd87e2d3a8682fa3573c25a191e18d79941dff239` 原子发布到 `/usr/local/bin/ptool-iyuu-status`，保留备份 `/usr/local/bin/ptool-iyuu-status.before-tags-1798302709`，SELinux 仍为 `bin_t`。部署测试 58 项通过，新增 watch 汇总回归覆盖。

全局容量影子同样放宽了 IYUU 识别，`_iyuu` 分类结合 `_xseed`、`_xseed_pending` 或源待验标记均可归入 IYUU 池，避免待验任务落入 `other` 后绕过容量审查。`tools/allocation-shadow/snapshot.py` 已部署为 SHA-256 `886eae2e6642f7d74c901cb0a8bbd9940b3603503c60e6be23fedce237174512`，备份为 `/usr/local/lib/ptool-allocation-shadow/snapshot.py.before-tags-1798302776`，影子层仍只读且不触发释放。分配影子测试 16 项通过。

回收器补上物理删除前的精确站点绑定校验。现在客户端实时任务上的全部 `site:` 标签必须与本地 active/drain 绑定账本完全相等，账本缺行、客户端多出标签或标签已变化都会直接 hold，不会标记物理文件为可删。共享内容、硬义务、站点最低保留和状态复核仍保持原门禁。定向回收测试和全量 Go 测试、vet 通过。共享入口已使用 guarded installer 原子发布为 SHA-256 `23e84b242f736d71dca089585da3dffe8059e1fbe3b301bcad75ea9865359485`，备份 `/home/workplace/ptool.before-sup2hhzg`；IYUU 周期和保护复核入口也同步更新为该 SHA，备份分别为 `ptool-iyuu-d6697d1f1759.before-8j5eqngc` 与 `ptool-iyuu-89913ccfbc5cc91cce23877ec5969b7593f9acfe8f1eedc19193c2511329b388.before-t1hfg9q7`。SELinux 仍为 Enforcing/bin_t，运行中的 `ptool-daemon.service` 未重启，后续新进程使用新入口。

00:40 自然周期按每轮一条限制重检了另一条约 8.26 GB 的历史 mismatch，结果仍为 `Pending held: confirmed mismatch`。该任务及其余待验项保持暂停和零下载，`apply_review_pending=true` 未清除。保护复核继续逐周期推进，资源充足期间回收审计仍为 `no_pressure`，任务总数保持 17111。

### 2026-12-27 02:00 执行格式故障修复

02:00 保护复核服务出现 `203/EXEC`。复核入口被误发布为本机 macOS arm64 Mach-O 文件，Linux 未能启动它；这是部署产物架构错误。systemd 在执行入口阶段即失败，IYUU 命令没有运行，因此没有发生写入、恢复、删除或下载。共享守护进程仍使用发布前已打开的旧 ELF 进程，但共享路径上的后续新进程同样需要修复。

已使用 `GOOS=linux GOARCH=amd64 CGO_ENABLED=0` 重新构建并核验为 Linux x86-64 ELF，随后用 guarded installer 原子更新共享、IYUU 周期和保护复核三个入口。统一 SHA-256 为 `81fd3272aa869775391b0db9d200640cd15b901898f787b7fbf07934ac5ebc08`。备份分别为 `/home/workplace/ptool.before-mkfjb_gh`、`ptool-iyuu-d6697d1f1759.before-r10fb9ta` 和 `ptool-iyuu-89913ccfbc5cc91cce23877ec5969b7593f9acfe8f1eedc19193c2511329b388.before-5bxi834d`。直接执行 `version` 已确认 `linux/amd64`，SELinux 仍为 Enforcing/bin_t。只清除了旧的 failed 状态，没有手工启动复核服务，等待 02:10 自然周期验证。

`deploy/install-ptool.py` 现在发布前强制检查 Linux ELF 格式及目标主机架构，新增跨平台产物拒绝测试。部署测试共 59 项通过。

02:20 自然周期已验证修复后的保护复核入口可以正常执行，service 以成功状态结束。该轮只重检一条约 4.70 GB 历史 mismatch，仍为 `Pending held: confirmed mismatch`；任务保持暂停和零下载，`apply_review_pending=true` 继续有效。没有新增、恢复、删除或下载。

### 2026-12-29 10:10 最新自然周期

保护复核服务连续正常运行。10:10 自然周期重检一条约 293 MB 历史 mismatch，仍为 `Pending held: confirmed mismatch`；qB 当前仍有 9 条 `_xseed_pending`，`apply_review_pending=true`，没有恢复、下载或删除。qB 总任务数为 17116，未完成约 75.4 GiB，当前下载速度为 0。当天 IYUU metrics 的新增数为 0，最近增加的任务类别读数主要是 `official-seeding-hh`，因此不把总任务数相对旧快照的变化归因给 IYUU。

容量影子仍为 `capacity_available`，可用空间约 1.98 TiB，未产生回收候选，回收审计继续为 `no_pressure`。IYUU 周期、保护复核、回收和容量影子定时器均正常，三个生产入口保持相同的 Linux x86-64 ELF SHA-256 `81fd3272aa869775391b0db9d200640cd15b901898f787b7fbf07934ac5ebc08`。

### 2026-12-29 全局规划第一阶段落地

按磁盘与内存压力优先级推进了第一批公共层改造。新增 `ptool-qb-inventory` 快照服务和五分钟定时器，使用 qB `sync/maindata` 的 `rid` 增量，在本地物化完整任务清单。快照使用客户端共享锁、临时文件、fsync 和原子替换。快照不完整、空闲空间字段异常或超过 15 分钟未更新时，容量影子、IYUU 和 Audiences 进入保护状态，不回退为空清单。

容量影子现在支持 SQLite 资源租约账本，按 owner、volume、site、purpose、字节数和过期时间计入 headroom。租约接入当前仍是只读影子计算，站点执行器尚未自动申请，避免在迁移期间改变现有写入节奏。

IYUU 调度器已区分未知写入和已确认 mismatch。未知写入继续关闭整个 apply lane。复核日志确认只有 mismatch 时，相关任务继续暂停和零下载保护，同时允许无关站点进入后续缓存调度。Audiences 状态输出新增官种计入与未计入原因汇总，2 TiB 承诺只接受完整、活跃、标签完整且 Tracker 来源可信的任务。

本批次新增部署与影子测试均通过。当前代码已完成本地验证，生产安装仍须按先启用库存快照、再切换容量影子、最后观察多个自然周期的顺序进行。没有在无法实时连接生产 qB 的环境中直接改动任务或服务。

### 2026-12-29 全局规划第二阶段：写入准入与回收旁路封堵

资源租约从影子统计推进为写入前准入。`resource_admission.py` 在 `client-local.lock` 下读取新鲜 qB 库存，按保留线、未完成字节和已有 active lease 原子检查 headroom。执行器使用固定幂等 lease ID 申请上限，周期回收器按类别、站点标签和本次 `added_on` 记录把租约缩小到真实未完成字节，任务完成后释放。缓存过期、标识不完整、容量不足或缩容会产生不确定结果时保持 hold。

已先接入新人考核、保号/升级、Piggo 普通刷流和 M-Team 补池入口，IYUU 保持零下载契约，不为辅种伪造下载租约。M-Team 原有直接 `deleteFiles=true` 旁路已封堵，必须同时满足全局压力计划、站点证据新鲜、普通刷流回收候选、唯一 qB 内容路径和存在的物理对象，健康容量期间不会删除。该批次只新增准入和审计，不主动添加、恢复、解绑或删除既有任务。

### 2026-12-29 全局规划第三阶段：保护复核和准入门禁收敛

IYUU 已将已确认 mismatch 的保护复核改成独立的 10 分钟时钟。它不再受当天普通 review 标记影响，每个自然周期最多启动一次保护复核；未知写入仍关闭整个 apply lane，mismatch 任务继续暂停、零下载和逐条冷却复核。远端部署后 21:00 和 21:10 两个自然周期均各启动一次复核，9 条待验保持不变，没有恢复、下载、删除或 qB 重启。

资源租约准入发现并修复了一个 fail-open 路径。带 `--require-site-enabled` 的 `ExecStartPre` 在站点证据缺失或执行器未启用时现在返回非零状态，systemd 会阻止后续写入服务启动。M-Team 现场验证按预期被阻断，未创建租约、未执行回收。准入、库存、容量影子和 IYUU 入口继续采用原子部署并保留远端备份。

当前共享 qB 库存约 17,210 个任务，缓存完整且自然刷新。Audiences 只读官种核算为 184 个活跃完整任务、约 2.23 TB，已达到 2 TiB 承诺下限。全局容量仍为 `capacity_available`，压力为零，`release_allowed=false`，回收候选为空，动态官保、官保、IYUU 和普通刷流没有批量迁移或删除。

下一步保持只读/小批准入。动态官保与官保的全局执行接入仍需新鲜站点规则证据和独立回收验证后再打开。新增站点继续沿用 CookieCloud 导入后的 assessment 状态和考核门禁，不自动下载或绕过资源租约。

### 2026-12-29 全局规划第四阶段：租约生命周期和 hold 表现收敛

自然调度复核发现固定 lease ID 在完成后被标记为 `released`，下一轮重新申请会错误地视为冲突，导致 HDHome/UBits 后续轮次停在准入前。现在同一 owner、volume、site、purpose 的 released/expired lease 可以安全复用，身份不同仍拒绝。UBits 21:30 自然周期已验证复用成功，考核按现有速率和最小任务条件安全 hold，没有新增任务。

资源租约 drop-in 已从 `ExecStartPre` 改为 `ExecCondition`。准入失败继续阻断写入，但 systemd 将其记录为 skipped，避免把容量不足或站点证据不足误报为服务故障。M-Team 现场验证已按该方式跳过，qB 和物理文件均未改变。

Audiences 达到官种下限后，调度器现在先用完整本地核算判断 floor，直接跳过补位和站点访问。21:37 周期仅读取共享库存并结束，未再次申请租约。临时租约仍由 reconciler 按 grace 释放。

同一阶段又发现并修复了 IYUU 的同日 review 提前返回边界。普通 review 已完成时，只要独立 mismatch 时钟到期，cycle 仍会先进入保护复核。部署后的受控周期已实际启动复核并顺延 due 时间，复核结束仍无恢复、下载或删除。
