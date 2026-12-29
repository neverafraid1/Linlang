# 媒体目录怎样回到简单的增删改查

评审基线为 `main@3fcc359` 到 `perf-pg19-catalog@2caf04f`。本文记录后续改动采用的业务规则和仍保留的冗余。

**每个操作先说清三件事。查哪张表，用哪个键，当前用户有权读写哪些行。** 保留[现有表和外键](README.md)以及[普通视图](../../migrations/pg19/001_initial_schema.sql)。剧集归属和父级名称的查询复用既有外键和关联，无需引入物化视图。

## 一季到底有哪些集

假设 E 属于 A 季，在 B 的目录下也能看到，E 有两个同目录、不同文件名的版本。A 有一集 E，B 的剧集数不包含 E，删除 B 不能碰这两个文件。扫描看到浏览目录不同，也不该拆分版本或重置播放进度。

对一季，数据库已经能直接给出答案。这里的参数是季的内部实体 ID，查询只表达归属。

```sql
SELECT id, content_id, primary_version_id
FROM media_entities
WHERE type = 'Episode' AND tv_parent_id = $1
```

整剧通过 `tv_folder_scope` 取得直接挂剧和挂季的集。`browse_parent_id` 只决定浏览位置。下游操作复用归属规则，各自只取需要的行和列。

| 用户操作 | 数据库应做什么 |
|---|---|
| 列表、计数、已播筛选 | 取有版本且用户可见的条目。一个条目有两个版本仍算一集。零个可见集时不算整季已播。 |
| 标记整季已播或未播 | 校验根项，只给获准目标按 `(user_id, content_id)` 写进度。会话和同步事件沿用这批目标。 |
| 删除整季、预览路径 | 检查完整目标，含季本身和所有相关版本。任一成员无权操作就拒绝整季，不展示路径。执行时复用现有事务复核成员、授权和路径。 |
| 重扫同一文件 | 只有真实剧集坐标变化才进入重新识别流程。仅变更浏览位置时保留原身份、版本组和进度。 |

这里有一个关键区别。**先过滤掉隐藏集再删除，会造成部分删除。** 因此标记和删除共享归属条件，各自保留现有动作入口。播放列表保留整批校验和顺序，合集保留按内容去重。

## 哪些重复工作可以删掉

| 事实 | 只认一个来源 | 可以省去的工作 |
|---|---|---|
| 这是谁 | `people.id`。署名表说明这个人与哪些条目有关 | 按名请求在当前库和权限内选定人物后，详情、头像沿用这个 ID。去掉图片服务的第二次按名猜人。 |
| 是不是同一部电影 | `content_id`。文件操作才需要落到具体版本 | 推荐按人物 ID 和职务匹配，按内容排除原片及其跨库副本，避免拿版本 ID 判断同片。 |
| 剧名和季名是什么 | 当前父条目的名称 | 普通视图复用已有父级关联。详情、列表、报表和新事件读取同一组名称。改名只写父项，原有事件不变。 |

关联字段同样需要授权。用户能看单集时，仍要单独判断能否展示父剧名称和图片。带用户权限的结果留在已有用户缓存。搜索也要验证仅出现在隐藏父剧中的词不会让单集命中。

## 验收与取舍

1. **剧季归属和授权。** 用上面的 A、B、E 再加一个隐藏集，在同一份数据上核对列表、计数、标记、删除预览、执行与重扫。检查数据库行、文件和事件。整季标记后验证单剧及全局 Next Up，批量写入时间相同时按最靠后的季集位置推进。
2. **人物与推荐。** 用同名跨库、改名、兼任演员和导演、同片多版本验证 ID。保留 Emby 按名展示和按 ID 收藏的区别。
3. **父级名称。** 搜索键只保存单集自身的检索词。带剧名或季名标签的单集允许匹配相应的可见父项，按父项当前的标题、原名、排序名及解析名匹配。已关联父项的名称由目录视图提供，受限用户仍需核对可见性。未关联的条目保留导入标签。剧名修改后，新活动和 Webhook 使用改后的名称，已有记录保留事件发生时的名称。仅修改名称时，后续扫描也不逐集覆盖已有标签。

[MediaReadCache](../../crates/emby-catalog/src/media/reads.rs)统一管理按键合并并发回填、缓存读写与失效代次。各入口决定用户、可见库、筛选条件等影响返回结果的参数。过滤类型中的空项在生成缓存键和查询前统一去除。用户无权访问任何库时始终返回空集合。

### 代码核对位置

- [浏览父级解析](../../crates/emby-app/src/browse/parent.rs#L147)、[计数](../../crates/emby-db/src/repo/items/hierarchy.rs#L223)、[已播筛选](../../crates/emby-db/src/repo/items/query/filters.rs#L876)和[整树展开](../../crates/emby-db/src/repo/items/lookup.rs#L1044)分别处理浏览和剧集归属。
- [批量标记](../../crates/emby-app/src/playback/user_data.rs#L20)和[删除计划](../../crates/emby-app/src/media_cleanup.rs#L112)先校验根项。[播放列表](../../crates/emby-catalog/src/playlists.rs#L215)已有展开后批量校验。[删除事务](../../crates/emby-db/src/repo/items/write/deletion.rs#L136)已有成员复核。
- [重扫条件](../../crates/emby-library/src/ingestion.rs#L231)和[身份变化判断](../../crates/emby-db/src/repo/items/write/hierarchy.rs#L195)均已排除单独的浏览位置变化。
- [人物详情](../../crates/emby-app/src/browse/taxonomy.rs#L759)、[头像](../../crates/emby-api/src/routes/taxonomy.rs#L61)和[推荐](../../crates/emby-app/src/browse/discovery/recommendations.rs#L235)可分别核对范围、职务和去重键。
- [目录名称](../../migrations/pg19/001_initial_schema.sql)、[搜索索引](../../crates/emby-db/src/repo/search_index.rs#L22)、[父级检索](../../crates/emby-db/src/repo/items/query/filters.rs#L466)、[父级补全](../../crates/emby-catalog/src/tv_metadata.rs#L213)和[共享缓存](../../crates/emby-catalog/src/detail.rs#L119)需要一起核对。
