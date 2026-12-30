# PG19 目录 SQL 与执行计划回归

如无必要，勿增实体。先确定客户端请求和 Emby 契约要求的默认字段，再决定要读哪些列、连接哪些表。仅用于判断权限、筛选、排序或计算派生值的数据，应尽量留在对应步骤。新增列表字段时同时检查 SQL 和响应，避免查完资料再丢弃。人物详情、完整媒体详情和播放信息各自保留所需的资料。

## 检查范围

| 用户操作 | 回归检查 |
| --- | --- |
| 从首页打开最新电影 | 先取一页 ID 再读展示字段。仅请求简介时，SQL 不取演员、外部编号、媒体源、章节或类型。 |
| 最近更新的电影和剧集混排 | 跨库时先按直接父级归并单集日期，再归到剧。单库时从本库文件夹定位子项。读取量以样本实际集数为界，不允许按每部剧重扫全库单集。 |
| 打开一部剧，按最新内容排列季 | 父级判断只返回类型。每季按父级索引找最大日期，空季沿用自身日期。 |
| 已看、继续观看、按类型计数 | 已看列表复用同一批候选行算总数。继续观看使用用户进度索引。分类计数按电影和单集合并版本，其余保留原计数规则。 |
| 人物首屏、电影人物、单字搜人 | 先按可见署名选身份，同名选取同一胜出 ID。无总数首屏可以提前停止。列表不展开未请求的外部编号，单个汉字可使用单字索引。 |
| 电影和人物混排 | 两类候选只选身份和排序键，数据库按统一顺序分页。关闭总数且指定页长时，人物侧保留前 `StartIndex + Limit` 个候选。每个实体已有代表版本时，媒体侧也按库取相同上限。普通排序去除排序名首尾空格，空排序名使用片名。普通排序和拼音排序都检查电影索引读取量、署名探查次数和页内资料读取次数。 |
| 仅请求人物、关闭图片或用户数据 | 仅请求人物时跳过媒体列表查询。关闭图片时媒体列表不读取图片标签，人物列表不取头像标签。关闭用户数据时人物列表跳过用于展示的收藏查询。过滤和混排仍保留所需的键。 |
| 查看类型和制片厂 | 仅展开存在相应元数据的条目。数据稀疏时核对部分索引。 |
| 按外部编号导入电影、剧和单集 | 先查提供商和编号，再经剧和季的父级键定位单集。初次匹配与写入前的复查都要验证索引。 |
| 导入观看记录或修订媒体身份 | 已确认的别名只查候选键。一个批次内每个新键只得到一个内容 ID，锁覆盖原来的每个提供商范围。 |
| 导出观看记录 | 以一个只看过一部电影和一集剧的用户验证已看过滤。其他用户的状态不应被读入。 |
| 删除外挂字幕 | 有共享文件时保留文件。未命中时仍通过路径部分索引查找，包含只有 Path 的导入记录。 |
| 浏览预告片 | 同一个条目的两个版本均可返回，查询可以使用库和类型索引。 |

测试会从独立连接的 `pg_prepared_statements` 提取实际业务 SQL，用相同参数在合成数据上运行 `EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON)`。覆盖索引的测试在一次性数据库中写入样本并执行 `VACUUM (ANALYZE)`，模拟已维护的目录。检查返回内容、执行的索引、扫描关系、行数和循环次数。计划允许 PostgreSQL 选择不同的连接方式，不比较耗时或整棵树的文本。

## 混合分页的边界

`Mixed movie and person page` 和 `Mixed movie and person pinyin page` 共用 4,000 部电影、2,000 个人物和 4,000 条署名。每个人在两个电影库各有一条署名，用户可见一个电影库和一个剧集库。请求按 `SortName` 排序，跳过 20 项，返回 20 项，关闭总数。未优化的语句读完 4,000 条署名，另扫 2,000 个人物来取页内资料。

在同一组合成数据上，普通排序走 `media_entities_library_type_sort_name_idx`，拼音排序走 `media_entities_pinyin_sort_idx`。两份计划分别读取 41 个电影排序键。人物侧按名称索引取 40 名候选，对 `credits_by_person` 做 40 次可见性探查，共读取 80 条署名。该页恰好全是人物，`people_pkey` 读取 20 人，媒体版本和图片投影没有执行。

这个上界只用于检查这组标题唯一、人物均可见的样本。可见性过滤可能需要考察更多署名。同名分组可能需要读取更多排序键。要求精确总数时，数据库要计算整个匹配集。需要合并物理版本时，先选出代表版本再分页，不能在选代表版本前截断。

### 只查电影与人物时使用剧集排序

`Mixed movies without season lookup` 使用相同的电影和人物，指定 `SeriesPresentation,SortName`。数据库约束 `tv_direction` 限制了只有单集能把季作为直接上级。查询范围排除单集时，SQL 直接读取 `observed_season_number`，保留条目自身的序号。允许单集时仍使用目录视图中的 `parent_index_number`。

另在同一隔离事务中添加 11,000 个媒体实体及其文件记录和主图，按相同条件对比修改前后的 SQL。旧计划为取季号额外顺扫 11,041 行媒体实体。新计划只顺扫 14 行的媒体库表。两次都返回 20 行，共享块访问从 1,343 降至 532。该复合排序仍需处理匹配的候选电影，上节的 41 个排序键只针对按标题排序的样本。

## 运行和导出

只在隔离的 PG19 实例运行。测试角色需要 `CREATEDB` 权限。先在本地设置 `PG19_TEST_SERVER` 为该实例的连接 URL，仅含协议、认证信息和主机端口，不带库名、尾部斜杠或查询串。下列命令使用 Bash、PostgreSQL 客户端和仓库 Rust 工具链。

```bash
set -euo pipefail
: "${PG19_TEST_SERVER:?point to the isolated PG19 server}"
db="linlang_plans_$$_test"
createdb --maintenance-db="$PG19_TEST_SERVER/postgres" "$db"
trap 'dropdb --maintenance-db="$PG19_TEST_SERVER/postgres" "$db"' EXIT
export DATABASE_URL="$PG19_TEST_SERVER/$db"
export TEST_DATABASE_URL="$DATABASE_URL"
export LINLANG_PRINT_QUERY_PLANS=1
mkdir -p target
cargo test --locked -p emby-integration-tests -- --ignored --test-threads=1 --nocapture \
  test_pg19_core_home_and_credits_explain_plans \
  test_pg19_catalog_count_and_movie_people_plans \
  test_pg19_identity_lookup \
  persons_explain_reads_visible_credits_without_version_or_profile_expansion \
  | tee target/pg19-query-plans.log
sed -n 's/^.*PG19_PLAN //p' target/pg19-query-plans.log > target/pg19-query-plans.jsonl
test -s target/pg19-query-plans.jsonl
```

每条 JSON 记录包含 `case`、参数化的 `sql` 和实际执行的 `plan`。回归数据来自测试夹具，禁止把业务库日志、连接串或用户令牌放进仓库。完整 HTTP 覆盖和后台操作的边界见[接口 SQL 审核](pg19-http-sql-audit.md)。

`target_schema_roundtrip` 有独立的数据库名称保护。在全新的隔离实例中另开 Bash 子进程运行。测试会自行新建和删除子库，重新执行 [002](../migrations/pg19/002_catalog_query_indexes.sql)、[003](../migrations/pg19/003_stream_path_references.sql) 和 [004](../migrations/pg19/004_catalog_sort_name.sql)，校验十个索引的有效性、定义和对象 ID。下面的命令只在成功创建固定名称的库后才登记清理动作。

```bash
(
  set -euo pipefail
  : "${PG19_TEST_SERVER:?point to the isolated PG19 server}"
  db=linlang_db_unit_test
  createdb --maintenance-db="$PG19_TEST_SERVER/postgres" "$db"
  trap 'dropdb --maintenance-db="$PG19_TEST_SERVER/postgres" "$db"' EXIT
  export DATABASE_URL="$PG19_TEST_SERVER/$db"
  export TEST_DATABASE_URL="$DATABASE_URL"
  cargo test --locked -p emby-db target_schema_roundtrip -- --ignored
)
```

## 如何读计划

先核对返回行和顺序，再看实际执行的节点。PG19 的 `Actual Rows` 按每次循环平均，判断累计读取量时要结合 `Actual Loops` 和过滤掉的行数。没有执行的分支不能证明索引命中。窄索引读一遍、每个父级做一次定位、对每个父级重扫整张表，代价相差很大。

真实库核对时，区分基础表顺序扫描、索引扫描和临时结果的 `CTE Scan`。对小表确认实际行数后允许规划器顺序扫描。检查缓冲区时使用根节点的共享块计数，父节点已包含子节点。缓存命中和同一块的重复访问都会计数，不能直接当成磁盘读取量。
