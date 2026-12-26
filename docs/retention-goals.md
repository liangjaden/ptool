# 各站永久保留目标初查（公开 PTD 元数据）

## 执行目标（用户于2026-11-19再次确认）

**所有站点均以达到其永久保留账号的普通等级为长期终点。** 下一等级、考核通过、短期时魔目标及“封存后才保留”的等级均为中间节点，不作为长期策略停止条件。永久保留仍须以当前站点规则、账号实际等级及适用条件核验，不表示违规或降级后也永远豁免。

每次选种/扩池评估必须同时报告：当前累计值和有效速率、未来各关键等级的剩余缺口、新增资源对30/90/180/365天累计收益的影响，以及到永久等级预计节省的时间。只用下一等级所剩几天判断长期投入价值是不完整的。达标时间可以随实测更新，历史失败和已登记试验终态不能因此改写。

按各站升级实际使用的指标优化。Iloli优先累计做种积分及精选基础积分/小时，钱包魔力、勋章魔力和非精选魔力不混入升级收益；其它站点若要求魔力余额，则按本站规则计。中间升级是否会提高升级积分速率，须有站点规则或前后取证支持，不能把魔力加成假设为做种积分复利。

注册时长、计费下载、分享率及积分按目标等级分别记账，不把当前下一等级的“其它条件已满足”直接外推到永久等级。当前考核期限、H&R、优惠保护和预算仍是推进长期目标的前置条件。这次统一目标不自动改写各站已批准的容量/计费边界、恢复暂停的自动化或修改生产任务。

Iloli当前长期重算见[2026-11-19积分优化复盘](iloli-points-optimization-20261119.md)：目标为经验丰富的魔法少女，1,011,000做种积分；400,000和688,888为中间里程碑。

Iloli用户随后明确：磁盘配额可扩至拉满140基础积分/小时，计费承诺也可相应放宽，目标是安全基线下最快达到永久等级。新阶段不再把旧试验或160/96GiB静态配额当作长期上限；额度以实际可用空间、当前及最坏分享率、等级和保护约束。旧试验账本不重开；既有安全门禁仍须解决。积分、实际上传与计费下载同步规划，不因只拉高时魔而遗漏永久等级的其它条件。

## 历史目标清单与来源范围

青蛙已于2026-11-24核对[当前官方账号规则](https://wiki.qingwapt.org/docs/rules/user-management/account)：传火蛙的妙蛙花要求364天、4096 GiB计费下载、做种积分**严格大于640,000**、分享率**至少1且严格小于6**。下表青蛙的历史闭区间不作为执行条件；新[保号刷流策略](qingwa-retention.md)使用5.9停刷、1.2重启，持续核对站点实际等级和条件。

采集日期：2026-10-22（Asia/Shanghai）。来源为公开 PT-Depiler 仓库 commit `e54e0f4a333c02e6366042e39dd316a7f73aef25`，未读取安装中的浏览器扩展；本表不包含各站账号实时数据。下表是后续逐站核验的候选目标；本轮已核对 Iloli 当前站点 FAQ，其余站点尚未核对当前官方规则。Iloli 自有账号的只读基线和试验说明另见 [iloli-retention.md](iloli-retention.md)。

`GB/TB` 在该 PTD 版本按 2 的幂解析，表中因此写为 GiB/TiB。所有条件为并且；青蛙标出的两条路径为二选一。分享率列为元数据阈值，站点可能要求严格大于；实施时应留裕量。普通等级永久保留不等同于永不降级，元数据没有证明达标一次后豁免仍终身有效。

| 配置站点 | 最低永久保留普通等级 | 注册时长 | 计费下载 | 分享率阈值 | 积分条件 | 额外权益 | 仅封存后保留的较低等级 |
|---|---|---:|---:|---:|---|---|---|
| keepfrds | Veteran User | 60周 | 1TiB | 3.5 | **魔力余额**640,000（`bonus`，不是做种积分） | 查看他人评论/帖子历史 | Elite User：10周、150GiB、1.5、魔力余额19,200 |
| mteam | Extreme User | 24周 | 2,000GiB | 7 | 未声明积分门槛 | 魔力加成6% | Veteran User：20周、1,000GiB、6；魔力加成5% |
| zmpt | 传说训练家（Nexus Master） | 100周 | 3TiB | 4.55 | 做种积分1,500,000 | 永久保留 | 道馆训练家（Insane User）：28周、500GiB、2.55、做种积分250,000 |
| ilolicon | 经验丰富的魔法少女（Veteran User） | 40周 | 750GiB | 3.05 | 做种积分1,011,000 | 永久保留 | 疯狂魔法少女（Crazy User）：15周、300GiB、2.05、做种积分400,000 |
| hh（PTD `hhanclub`） | 憨笑如花（Ultimate User） | 80周 | 1.5TiB | 4.05 | 做种积分1,300,000 | 1个邀请 | 憨状可掬（Veteran User）：40周、750GiB、3.05、做种积分900,000 |
| piggo | 天蓬元帅 | 100周 | 6TiB | 6 | 做种积分1,000,000 | 5个永久邀请 | 香猪：8周、300GiB、2.5、做种积分80,000 |
| qingwa 路径A | 妙蛙花（Veteran User） | 52周 | 未声明此路径下载门槛 | 1 | 做种积分200,000 **且发布500个种子** | 4个邀请、查看他人评论/帖子历史 | 成蛙（Elite User）：16周、做种积分70,000、分享率1、发布120个种子 |
| qingwa 路径B | 妙蛙花（Veteran User） | 52周 | 4TiB | **区间[1,6]**（原样记录） | 做种积分640,000 | 同路径A | 成蛙：16周、300GiB、分享率区间[1,4.5]、做种积分80,000 |
| nicept | Veteran User（显式复用 NexusPHP 默认等级表） | 40周 | 750GiB | 3.05 | 做种积分400,000 | 3个邀请、查看他人评论/帖子历史 | Elite User：8周、120GiB、1.55、做种积分80,000 |

## 来源与解释

- [keepfrds 等级表](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/definitions/keepfrds.ts#L284)：独立覆盖等级表。
- [mteam 等级表](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/definitions/mteam.ts#L72)：独立等级表。未写积分条件表示该元数据没有该门槛，不应擅自套用 Iloli 做种积分。
- [zmpt 等级表](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/definitions/zmpt.ts#L127)：独立覆盖等级表。
- [ilolicon 等级表](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/definitions/ilolicon.ts#L257)：独立覆盖等级表；本轮已用当前站点 FAQ 核验。
- [hhanclub 等级表](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/definitions/hhanclub.ts#L299)：配置 `hh` 对应 PTD 的 `hhanclub`，独立覆盖等级表。
- [piggo 等级表](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/definitions/piggo.ts#L75)：独立覆盖等级表；永久保留从天蓬元帅开始，香猪仅封存后保留。
- [qingwa 等级表](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/definitions/qingwa.ts#L18)：使用 `alternative` 二选一，不能合并成全条件。分享率数组在 [level.ts](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/utils/level.ts#L116) 被解释为最小和最大限制，必须核对实际站点；不可把上限6简单当作最低分享率6。
- [nicept 定义](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/definitions/nicept.ts#L84)：明确使用 `levelRequirements: [...xiaomloveDefaultUserLevelRequirements]`。上述门槛源于 [默认表](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/schemas/NexusPHP.ts#L210)，其真实性需要站点当前 FAQ 复核，不能因为插件复用了默认表就认定现行规则。
- [单位解析](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/utils/filesize.ts)、[用户字段定义](https://github.com/pt-plugins/PT-depiler/blob/e54e0f4a333c02e6366042e39dd316a7f73aef25/src/packages/site/types/userinfo.ts)：`bonus` 为魔力余额，`seedingBonus` 为做种积分，`bonusPerHour` 和 `seedingBonusPerHour` 也分开。

2026-10-22初查只提供后续核验清单，没有据此更改其它站点刷流策略或消耗魔力。后续执行目标以本文顶部2026-11-19用户确认的长期原则为准，生产变更仍须遵守各站已有授权和保护边界。
