# 共享服务器的程序部署

`/home/workplace/ptool` 同时供普通刷流、NicePT 和 Iloli 使用。单站点迭代也会替换共享入口；部署前须核对当前版本和其它会话的运行约束。只读诊断及单站点试验优先使用独立命名的辅助程序；需要变更共享入口时使用本目录的 `install-ptool.py`，不要临时拼接 `copyfile + replace`。安装器会在发布前拒绝非 Linux ELF 或与目标主机架构不匹配的构建产物。

在服务器上传新构建和安装脚本后，先运行只读预检：

```sh
python3 /tmp/install-ptool.py /tmp/ptool-candidate \
  --expected-current-sha <已核对的当前程序SHA256> \
  --expected-artifact-sha <本地构建SHA256>
```

核实版本来源和适用范围后，同一命令加 `--apply` 才发布。预检会创建或取得专用部署锁，不修改程序或标签。脚本要求当前 SELinux 为 Enforcing、持久规则为目标要求的类型（默认是本站已配置的 `bin_t`，非执行的库目录可显式传入 `--expected-context lib_t`）、现有程序标签验证通过；不修改 SELinux 策略。若当前标签已错，先核对版本，再对现有文件执行 `restorecon` 和 `matchpathcon -V`，保留独立修复记录。

发布过程持有 `/root/.config/ptool/deployment.lock`，核对当前程序及构建哈希，在目标目录创建暂存文件，按**最终路径的持久规则**标注新 inode 后才原子替换；保留旧程序备份，发布前再次检查原文件身份和哈希，发布后执行 `restorecon`、`matchpathcon -V` 并核对内容及 Enforcing。不能只对临时文件路径运行 `restorecon`，该路径可能仍匹配 `user_home_t`。

版本或标签不符立即停止，不自动刷新预期哈希后强行覆盖。专用锁只协调采用同一脚本的部署者，不能阻止绕过脚本的外部写入；哈希检查也不证明新构建包含另一会话的全部源码修改。发布后的校验失败会返回 `published=true` 和备份路径，不盲目回滚覆盖可能存在的新版本。回退也须通过相同的版本及标签检查。

本脚本不运行 ptool，不更新配置，不重启守护进程、客户端或 systemd 服务，不改变定时器或任务。NicePT 当前有意停止新增的状态应继续保留。测试：`PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s deploy -p 'test_*.py' -v`；自动化测试模拟 SELinux 命令，真实服务器另做只读预检。

已有的独立版本化入口也可以复用同一安装器，显式传入 `--target /usr/local/bin/<entry>` 并核对该入口的当前 SHA。非执行脚本目录按目标的持久规则传入 `--expected-context`。这样仍使用同一部署锁、原子替换、备份和 SELinux 校验，不直接覆盖正在运行的进程；下一次服务轮次才加载新 inode。

Piggo 使用独立入口及安装器 `install-piggo-ratio.py`，不替换共享程序。安装器校验当前配置、共享程序和候选程序三个 SHA-256，仅更新 Piggo 的 API/分享率字段并安装尚未启用的 service/timer。完成 API 状态及只读候选验证后，由下述总调度接手执行，详细准入及 H&R 保留规则见 [Piggo 方案](../docs/piggo-migration.md)。

2026-11-25 Piggo 已交回原总调度；上述 service/timer 保留作历史部署文件，独立 timer 应保持停用。`integrate-piggo-scheduler.py` 用于这次旧入口的一次性交接，保留旧脚本，向唯一已验证的旧调度父进程发送退出请求。须等旧父进程及捕获到的子进程自然退出后再由 `ptool-daemon.service` 接管，并核对唯一进程及首次 Piggo 日志；不要用会强杀运行任务的脚本 `restart` 辅助命令。总调度直接同步调用独立 Piggo 程序，使用 `--lock-wait 2m`，然后再执行其余原站点。

`ptool-daemon-graceful.conf` 是现有总调度服务的 drop-in：使用 `Type=simple` 和 `DAEMON_MODE=0` 前台执行，由 systemd 直接追踪 MainPID；停止时仅通知父进程，给子任务自然结束的时间。该主机还针对唯一调度脚本路径增加了持久 `bin_t` 文件标记，修复原服务的执行拒绝；没有放宽 SELinux 或修改其它路径。后续更新仍须等待运行轮次结束再交接，避免并行启动脚本或重新启用 Piggo 的重复 timer。

青蛙使用`/usr/local/bin/ptool-qingwa-retention`独立入口，联合推进累计做种积分、计费下载、上传与保号分享率。`install-qingwa-retention.py`同时校验候选、配置、共享程序和旧调度脚本的哈希；取得部署、配置和客户端锁后备份并发布，只移除旧调度的青蛙新增入口，保留其他站点设置。安装前必须在客户端锁内交接正在运行的旧调度循环，安装器不会代停，也不会自动重启它。新timer先保持关闭；验证同一账号快照后启用。后续独立程序更新可将`install-ptool.py`的`install(..., target=Path('/usr/local/bin/ptool-qingwa-retention'))`用于该固定目标，继续校验旧版本及SELinux，不替换共享入口。

新青蛙任务放入`qingwa-progress`分类，使服务器上仍运行的旧普通刷流程序无法把它们当作`_brush`回收；青蛙预算仍计入历史刷流和新目标任务。额度、暂停恢复、轮换及首轮生产证据见[青蛙联合方案](../docs/qingwa-retention.md)。

### IYUU 分站执行（2026-12-23）

日常执行入口为 `/usr/local/bin/ptool-iyuu-status`，源码见 `deploy/iyuu-schedule.py`。首次续跑服务为 `ptool-iyuu-pieces.service`，与周期任务共用 `cycle.lock`。查看进度可运行 `ptool-iyuu-status`，实时事件见 `/root/.config/ptool/iyuu-scheduled/pieces.log`。周期执行写入当天的 `YYYY-MM-DD-apply.log`。不要公开原始日志。

* `--parallel-sites` 用于单客户端 `--new-only`。按站串行，最多 4 个站点同时请求，每个站点只预取一个待交付结果。每站按源大小排序，跨站按返回时间处理。下载后立即解析种子，解析结果只在内存中保留。单 qB 客户端在启用分片比对、校验等待且不限总数时使用双队列。快速队列遇到无法确认完全匹配的候选，交给唯一的完整校验工作线程，最多缓存 32 个等待项。两个会话共用客户端文件锁，完整校验期间释放锁，恢复时重新核对源任务与目标。限量模式保持串行。
* 明确返回 HTTP 404 的候选按站点 ID、种子 ID、目标哈希在 iyuu.db 的 meta 表保留 14 天。401、403 和登录失效触发 AuthHold。其他取种错误连续 3 次后该站本轮停止。首次续跑结束后周期脚本读取授权暂停记录。
* 普通刷流由守护脚本的两处 brush local 调用独立程序 `/usr/local/bin/ptool-brush-b700be3173d6`，保种仍用原共享程序。站点读取期间释放客户端锁，重新获得锁后清理缓存并复核写入条件。重取锁最长等待 30 秒。守护脚本变更应保留原站点参数，先执行 bash -n，使用现有 systemd 优雅停止配置切换。

### 分片分流与暂停记录

IYUU 计划任务使用 `ptool-iyuu-718319b1861b`。在无限量双队列模式下，快速队列按 `FullReason` 区分分片规格、布局、大小、文件数量、元数据等问题。源种子导出失败、导出内容无效或分片比对时文件列表读取失败，释放客户端锁并等待 250 ms 后重新走一次完整准入。仅在尚未提交目标且没有不明写入结果时重试。完整校验工作线程仍然逐个处理，等待期间让出客户端锁。

只有源种完整、布局和分片规格相同、两边的分片数组长度均有效且摘要不同，才直接跳过。已观察到完整校验后确认停止、零下载且不完整的任务也会记录。记录保存在 iyuu.db 的 meta 表，键为 `xseed-mismatch:<客户端>:<源哈希>:<目标哈希>`。更换源或目标会重新评估。pending-only 复核每个自然周期最多重新检查一条既有 mismatch，失败后冷却 24 小时，避免单个组合永久占住门禁，同时继续保持暂停、零下载和完整路径校验。既有任务不会因记录被删除或恢复。状态页按当轮日志展示分流原因、重试和冲突计数。

### 共享 qB 库存快照

大任务量下不再让容量影子、IYUU 采样和站点观察器同时序列化全量 qB 清单。`ptool-qb-inventory.service` 使用与写入任务相同的 `client-local.lock`，维护 `/var/lib/ptool-qb-inventory/inventory.json`。首次运行取得完整 `sync/maindata`，后续使用 qB 的 `rid` 增量并在本地物化为完整快照。快照包含版本、观察时间、rid、服务器空闲空间和任务映射，不保存认证信息。

快照写入采用临时文件、fsync 和原子替换。增量缺少完整基线、空闲空间字段异常或超过 15 分钟未更新时，容量影子直接失败并保持保护，不以空清单覆盖旧状态。首次上线顺序应为先安装并启用 `ptool-qb-inventory.timer`，确认快照连续成功，再启用使用 `--inventory-cache` 的容量影子服务。IYUU 和 Audiences 仍需后续改为读取同一快照，当前保留各自的分类和站点字段复核。

容量影子同时读取 `/var/lib/ptool-allocation-shadow/resource-leases.db` 中的 active 租约。租约按 `lease_id` 幂等写入，带 owner、volume、site、purpose、字节数和过期时间，过期记录不会继续占用 headroom。`resource_admission.py reserve` 在共享库存新鲜且 headroom 足够时才允许写入服务启动，写入完成后由 `ptool-resource-lease-reconcile.timer` 按任务的类别、站点标签和 `added_on` 观察未完成字节，完成任务释放租约，仍在下载的任务缩小为实际占用。库存过期、任务标识缺失或容量不足时保持 hold，不回退为无租约写入。systemd 写入服务使用 `ExecCondition` 接入该门禁，hold 会跳过服务且不被误报为执行失败。

当前租约准入按生命周期顺序接入新人考核、保号/升级、Piggo 普通刷流和 M-Team 补池。IYUU `safe-cross-seed` 明确要求零下载和零 HR，因此不虚构下载租约，仍由 IYUU 的零下载审计和未确认写入门禁保护。官保与动态官保继续由各自执行器的站点证据和容量影子控制，接入时必须沿用同一 lease 接口。

`global_allocation` 仍是只读决策层。普通刷流、IYUU、官保、动态官保按低收益到高收益排序，动态官保优先于官保保留。健康磁盘不会触发清理，M-Team 回收还必须有压力计划、站点执行器启用、唯一 qB 内容路径和存在的物理对象。任何逻辑解绑都不能直接折算成物理释放，IYUU 物理回收仍由 `ptool iyuu reclaim` 的绑定账本和共享内容检查执行。

### 2026-12-24 IYUU 缓存续跑

当前调度入口为 /usr/local/bin/ptool-iyuu-status，调用 ptool-iyuu-b24ae91a99ad。保留每日一次发现和每周完整扫描，已有积压时使用本地缓存及历史托管清单。调度计时器每 10 分钟检查，上一轮结束至少 30 分钟且有到期积压时进入 cache，cycle.lock 防止重复运行。单站连续 3 次失败后冷却 15、30、60 分钟，成功后重置。明确限流立即停止该站，遵守 Retry-After 和 Audiences 本地预算。授权异常由 schedule.json 的 holds 暂停。状态页的获取失败分类按当天日志汇总，积压记录按最近结束的批次展示。

分站记录保存在 iyuu.db 的 meta，键为 xseed-queue:<客户端>:<站点>。每次根据当前源、已存在任务、历史托管清单、404 和冲突记录重建候选。失败目标按站点 ID、种子 ID 和目标哈希延后 1 小时，元数据无效或文件不匹配延后 24 小时。先处理新目标，再处理到期的失败目标。发生未确认写入等批次错误时停止缓存自动续跑并复核日志。查看运行状态用 ptool-iyuu-status，查看只读调度计划用 ptool-iyuu-status plan。

* `ptool-iyuu-reclaim.timer` 只在显式启用文件存在且磁盘低于保留线时运行。它把 qB 全部未完成任务计入保护预算，每轮最多释放 8 GiB、最多两个 IYUU 绑定，并调用 `ptool iyuu reclaim` 的共享文件和站点保留线检查。qB 5.x 从 `sync/maindata.server_state` 读取空闲空间，旧版本仍兼容 `transfer/info`。客户端有错误、账本读取失败或复核服务运行时只记录 hold，不删除任务。没有压力时只写 `no_pressure` 审计事件。

已确认的辅种绑定另存于 iyuu.db 的 bindings 表。`ptool iyuu reclaim <client> --demand <size>` 默认只输出按站点保留线筛选后的解绑计划。只有显式增加 `--apply` 才会执行小批量解绑。该命令没有默认定时器，空间调度器必须先确认真实受益方再调用。共享物理内容默认跳过，避免把逻辑解绑误报成物理空间释放。

### 2026-12-24 13:02 缓存队列恢复

部署版本 96461961228d。缓存周期按站点 until 选择到期站点，未到期站点保留旧记录。每站每轮最多取 120 个候选，所有站点仍共享四个请求槽、同一客户端写锁和一条完整校验队列。各站下一次处理不早于本轮开始后 30 分钟，站点冷却优先。前一批尚未结束时，调度锁防止重叠。每日发现不使用站点切片过滤。仅限站点返回的已知单种错误，馒头“種子未找到”延后 30 天，青蛙“你没有该权限”延后 7 天。登录页、限流和未知错误仍走原保护路径。

清单读取失败或异常空清单最多重试两次，仍失败则保留原积压并安排重试。周期脚本只有在退出码为零且本次日志记录 QueueComplete 后才替换对应积压记录。InventoryUnavailable 可自动重试，BatchHold 和不明确的写入结果必须复核。定时采样异常不会用空列表覆盖历史。调度器跳过当天已完成的空闲复查，减少额外 qB 登录。

### 2026-12-24 15:57 独立复核与超时恢复

版本 d6697d1f1759。同时安装 deploy/ptool-iyuu-recover.service 和调度脚本。更新二进制时同步核对复核单元的 ExecStart，执行 systemctl daemon-reload。复核由周期调度按需启动，没有额外的周期定时器。日志在 iyuu-scheduled/recover.log。复核和新增完整校验共用 iyuu-check-local.lock，锁忙时新候选留待下轮，快速任务正常推进。校验等待时释放客户端写锁。

* 仅复查有托管标签、_iyuu 分类、_xseed_pending、零下载且明确暂停的任务。已记录的分片冲突和不完整组合继续跳过。已完整的暂停任务需重新比对源和目标的元数据、路径与文件完整性，分片完全相同才可快速恢复。其余执行完整校验，观察到 qB 实际校验后重新核对双方，恢复前再次确认零下载。
* 只读校验查询超时最多重试两次，临时延长读超时至最多 90 秒，完整校验长时间运行时轮询间隔增至 4 秒。确认仍受保护且停止后可隔离，周期脚本安排后续复核。读超时耗尽且无法确认暂停时先等待新快照，写入结果未知仍需人工复核。不会自动重放添加或恢复请求。
* 每次采样最多查询 4 个未显示 Tracker 的任务，单任务至少间隔 15 分钟。tracker.json 只保存任务哈希、观察时间与状态，不保存地址或错误正文。状态页显示持续 30 分钟未见 Tracker 的数量和最近 30 分钟抽查。未主动触发重新汇报。qB 登录和列表耗时记录在 ptool-iyuu-sample 的 journal 中。缓存阶段读取 Audiences 共享预算的冷却时间，不改变站点请求上限。

未确认写入会进入 `apply_review_pending` 门禁。该状态只允许重新读取客户端并启动受保护的 pending 复核，待验清零后才会安排下一轮缓存重试，不能由定时器直接重放未知写入。全局容量影子报告中的 `global_allocation` 只读列出考核/升级优先级、站点最低保留和低收益回收审查顺序。维护阶段普通刷流和 IYUU 先于官保，动态官保权重高于官保；账号、站规或共享物理引用证据不足时保持保护。
