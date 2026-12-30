# PostgreSQL 19 建库边界

新部署请使用[部署模板](deployment.md)提供的独立数据卷。服务首次启动时在空库中执行 [PG19 建库脚本](../../migrations/pg19/001_initial_schema.sql)，创建 [45 张业务表](../database/fields.md) 和 3 个普通视图，再依次执行[目录查询索引脚本](../../migrations/pg19/002_catalog_query_indexes.sql)、[媒体流路径索引脚本](../../migrations/pg19/003_stream_path_references.sql)、[目录排序索引脚本](../../migrations/pg19/004_catalog_sort_name.sql)、[刮削待确认脚本](../../migrations/pg19/005_scrape_needs_confirmation.sql)、[TV 父级索引脚本](../../migrations/pg19/006_tv_episode_parents.sql)和[约束与多集支持脚本](../../migrations/pg19/007_schema_hardening.sql)。脚本内嵌在服务中，无需挂载 SQL 目录。数据库角色需要在目标库中创建表、函数、视图和索引的权限。

已有 PG19 库再次启动时，SQLx 会校验已执行脚本的校验和并依次应用新脚本。首次应用 `002` 会替换四个索引并新增三个索引。`003` 新增一个仅包含媒体流路径的部分索引，用于删除外挂字幕前检查其他文件引用。`004` 按目录查询的排序规则替换两个原有索引，统一处理排序名缺失、空格和大小写。`006` 为无代表版本的季/剧父节点补充 TV 父级覆盖索引。`007` 补齐非空白分级与 JSONB 数组约束、七表公开 ID 下界约束、规范 Provider 名称映射、`index_number_end` 多集范围列以及删库有序锁索引。

[005](../../migrations/pg19/005_scrape_needs_confirmation.sql) 扩展 `media_entities` 的刮削状态约束及已有问题列表索引，支持按「待确认」筛选。首次更新约束和索引期间可能阻塞读写，请安排在入库暂停的维护窗口执行。再次执行上述脚本会保留已建好的索引。[目录查询回归说明](../pg19-query-plans.md)介绍了如何在独立临时库核对执行计划和索引幂等性。

## 已有旧库的部署

- 保留原数据卷、原应用版本、配置与备份。不要把旧版本的数据目录挂到 PostgreSQL 19。
- 新版应用连接独立的 PG19 空库。启动前检查数据库连接指向的实例与库名，避免把新库的空目录误认为原有内容已删除。
- PostgreSQL 主版本升级不会改变旧版表结构。旧库整库备份无法直接恢复为新模型。存量内容由部署者另行处理，应用没有自动转换流程。
- 回退时使用彼此匹配的旧应用与旧库。新版写入的数据需单独保留。

[备份与恢复](../backup-and-restore.md)适用于使用相同数据库结构的部署。
