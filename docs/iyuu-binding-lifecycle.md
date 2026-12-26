# IYUU 绑定生命周期

IYUU 辅种任务是零下载增长动作。它可以在新手考核期间运行，但必须使用 `safe-cross-seed` 用途，不能进入考核下载预算或考核池。

## 绑定记录

每个已确认的本地辅种会写入 `iyuu.db` 的 `bindings` 表。记录包含客户端、目标站点、目标 info hash、来源 hash、物理内容标识、用途、状态、硬义务标志、收益评分和重新添加冷却时间。

状态按以下顺序变化：

```text
candidate → pending → active → drain-requested → detached
                                              ├→ file-preserved
                                              └→ reclaimed
```

`iyuu xseed` 的非 dry-run 清单读取会回填已经存在的 `_iyuu` 任务。新任务只有在完成 hash 校验或可信分片匹配后才写入 `active`。

IYUU 服务本身不会因为磁盘压力自动解绑或删除客户端任务。IYUU API 只负责发现源与目标的匹配，站点绑定的生命周期和物理空间释放由本项目账本与受限回收器管理。这样可以把“站点逻辑解绑”与“删除共享文件”分开，避免一次 API 结果变化就误删内容。

## 按需解绑

`ptool iyuu reclaim local --demand 5GiB` 只生成计划，不修改 qBittorrent。加上 `--apply` 后才执行解绑。

执行器会跳过：

- 硬义务绑定。
- 已经低于站点保留线的站点。
- 下载、校验、pending 或状态未知的任务。
- 共享物理内容的任务，除非显式使用 `--logical-only`。
- 已受客户端保护的任务。

执行前还要重新读取客户端任务，要求所有 `site:` 标签与账本中该 hash 的 active/drain 绑定集合完全一致。账本少一行、客户端多一个站点标签、标签或路径发生变化都会保持 hold。只有所有站点绑定都进入解绑流程、客户端任务删除得到确认，并且没有其他任务引用同一物理内容时，才允许把状态记为 `reclaimed`。存在任意共享引用时只能记为 `file-preserved`，逻辑解绑不会折算为物理空间释放。

每次最多处理配置数量的绑定。解绑前写入 `drain-requested`，删除后重新读取 qB 任务，确认任务消失后才记录 `detached`、`file-preserved` 或 `reclaimed`。解绑任务在 `--readd-after` 时间内不会被 IYUU 自动重新添加。

该命令没有默认 timer，也不会在 IYUU discovery 中自动删除任务。空间调度器确认有真实受益方后再调用它。
