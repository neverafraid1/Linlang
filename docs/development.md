# Linlang 开发指南

本文面向贡献者。项目简介与快速部署见仓库根目录的 [`README.md`](../README.md)。

## 架构与目录

Linlang 使用 Rust 2024。工作区包含 15 个生产 crate，另有一个集成测试包 `tests/`。
PG19 的建库脚本是 [001_initial_schema.sql](../migrations/pg19/001_initial_schema.sql)。

[W4 和 W5 复审记录](b15-wave4-5-review.md)列出了关键调用流、回归入口和 PG19 隔离测试结果。

| 职责 | crate |
| --- | --- |
| 进程启动、资源装配与关闭 | `linlang-server` |
| HTTP、WebSocket 与协议类型 | `emby-api`、`emby-dto` |
| 用例编排、任务调度与后台协调 | `emby-app` |
| 目录授权与读取、播放决策、刮削、索引 | `emby-catalog`、`emby-playback`、`emby-scraping`、`emby-library` |
| 扫描与伴随文件归属、元数据提供方、媒体处理 | `emby-scanner`、`emby-metadata`、`emby-media` |
| 云盘访问与封面渲染 | `emby-clouddrive`、`emby-cover-render` |
| 共享类型与配置、PostgreSQL 持久化 | `emby-core`、`emby-db` |

管理端使用 React、TypeScript 和 Vite，源码位于 `admin-ui/src/`。Docker 定义在 `docker/`，
使用与运维专题文档位于 `docs/`。

[数据库设计评审](database/README.md)包含 42 张基线表的逐表分析、目标数据字典和独立空库验证脚本。服务通过 SQLx 内嵌建库脚本，修改脚本后需重新编译并使用新的空库验证。旧库处理见[建库边界](guide/postgresql-19.md)。

启动时，`linlang-server` 创建共享资源，通过 `ServiceWiring` 装配服务。路由只持有各自需要的服务。
新增跨域流程时，由 `emby-app` 协调，四个业务域之间不直接依赖。生产、测试和构建依赖都受架构守卫检查。

全量扫描、增量扫描与手动刷新共用扫描器的伴随文件匹配规则。一个目录可包含同一影片的多个版本，
按文件名区分各自的字幕和元数据。修改匹配或入库逻辑时，可以分别运行以下测试。

```sh
cargo test -p emby-scanner --locked
cargo test -p emby-scraping --locked
cargo test -p emby-library --locked
```

## 本地环境

使用仓库固定的 Rust 工具链，并安装 Node.js LTS、npm、PostgreSQL 19 和 FFmpeg 开发库。先启动
开发数据库和 Redis：

```sh
docker compose -f docker/docker-compose.dev.yml up -d db redis
```

启动后端：

```sh
DATABASE_URL=postgres://linlang:password@localhost:5432/linlang \
REDIS_URL=redis://localhost:6379/0 \
WEB_DIR=web \
cargo run --package linlang-server
```

启动或构建管理端：

```sh
cd admin-ui
npm ci
npm run dev
# 生产静态资源：npm run build
```

## 验证

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
python3 scripts/check-arch-boundaries.py
python3 scripts/check-runtime-guards.py
cargo test --workspace --exclude emby-integration-tests --locked

# 仅在隔离开发实例中执行。建库失败时退出，避免复用已有库。
(
  set -eu
  db=linlang_ci_integration_test
  docker compose -f docker/docker-compose.dev.yml exec -T db createdb -U linlang "$db"
  trap 'docker compose -f docker/docker-compose.dev.yml exec -T db dropdb -U linlang "$db"' EXIT
  export DATABASE_URL="postgres://linlang:password@localhost:5432/$db"
  export TEST_DATABASE_URL="$DATABASE_URL"
  cargo test --package emby-integration-tests --locked -- --include-ignored --test-threads=1
)
```

管理端使用 `npm run build` 同时进行 TypeScript 检查。变更公开 API 时，还应针对真实 Emby
核对请求、状态码、响应结构和副作用；不能仅以路由存在或 OpenAPI 字段相似作为兼容依据。

运行接口集成测试的环境还需提供 PostgreSQL 19 的 `pg_dump` 和 `pg_restore`，可用 `pg_dump --version` 和 `pg_restore --version` 核对。备份用例会额外创建两个独立的临时测试库和临时配置目录。测试服务仅记录重启或关机请求，宿主进程不会执行这些命令。

### 第五轮工程回归

在上面的隔离 PG19 环境中，可用以下名称筛选用例。服务端和接口测试各用独立的临时 `*_test` 库，分别设置两个数据库变量并在结束后删库。另跑数据库和应用任务套件时，隔离实例中的库名须分别为 `linlang_db_unit_test` 和 `linlang_ci_app_test`，应用任务只运行 `tasks::pg19::` 过滤的用例。

| 入口 | 验证内容 |
| --- | --- |
| `linlang-server --bin linlang-server` 的 `interrupted_library_scan_preserves_old_items_and_resumes_without_duplicates` | 首目录提交后停机，重建服务，核对旧条目、续扫和变更广播 |
| `backup_download_upload_restore_roundtrip` | 在两个临时实例间创建、下载、上传和还原备份，核对用户、配置和重启信号 |
| `full_scan_reports_offline_mount_and_acknowledges_only_healthy_libraries` | 故障挂载和健康库共存时的任务结果、断点与恢复 |
| `scrape_sidecar_write_failures_recover_without_repeating_downloads` | NFO 和海报写入失败、保留原文件、手动重试和下载次数 |
| `test_pg19_episode_scan_batch_sql_and_writes` | [分批扫描 SQL 计数和改行范围](pg19-query-plans.md) |
| `scrape_batches_resume_after_enqueue_and_settlement_interruptions` | 在专用临时库注入第二批入队和结算写入故障，核对唤醒、回滚与重新扫描 |

默认写入故障用例使用临时目录模拟路径不可用。验证真实空间不足时，给一次性测试容器添加 `--tmpfs /sidecars:rw,size=64k,mode=1777` 和 `-e LINLANG_TEST_SIDECAR_DIR=/sidecars`。用例只在该挂载中尝试写入 128 KiB 填充文件，检查系统返回空间不足，清理后再重试。不要把变量指向媒体库或共享目录。

管理端在 `admin-ui/` 下执行 `npm ci`，设置 `CHROMIUM_PATH` 指向已安装的 Chromium，或运行 `npx playwright-core install chromium`。执行 `npm run test:browser` 运行隔离浏览器回归。页面资源在内存中构建，接口由测试拦截。

远端探测在装有 FFmpeg 且支持 libx264 的开发容器内执行 `cargo test --locked -p emby-media --features native-probe --lib remote_probe_ -- --nocapture`。样本和 HTTP Range 服务均在本机临时创建。核对日志中两个文件的请求偏移及 FFmpeg 实际读取字节数，避免把缺少 FFmpeg 时跳过的样本计为实测。

## 发布镜像构建

[发布工作流](../.github/workflows/release.yml)在 `main` 的版本、依赖、Rust 工具链、FFmpeg 配方或发布工作流变更时，和 CI 并行准备 amd64、arm64 两份二进制。已有 FFmpeg SDK 时才预编译，主干任务只读镜像仓库。二进制保留一天，跨版本的 Cargo 缓存只保存第三方依赖。

正式发布仍需同一提交的五项 CI 检查通过。若该提交还在预编译，发布任务会等待结果。只有提交、版本、架构、FFmpeg 摘要和两个 OAuth 客户端 ID 都匹配时才下载制品。下载校验失败会中止发布。没有匹配制品时从标签源码构建。手动重发始终从源码构建，也可以复用依赖。两条路径都会逐字节核对镜像内的服务端程序。

修改工作流时，在装有 Bash、jq、Python 3.11 以上版本和 PyYAML 的环境中运行离线回归。

```sh
python3 -m unittest discover -s scripts -p 'test_release_workflow.py'
```

## Docker 调试

本地迭代使用 debug 构建：

```sh
docker build --build-arg BUILD_MODE=debug \
  -f docker/Dockerfile \
  -t ghcr.io/neverafraid1/linlang:latest .
```

工程宪法见 [`docs/engineering-constitution.md`](./engineering-constitution.md)，贡献规范见根目录 `AGENTS.md`。

## 封面字体与授权文件

`docker/fonts.sha256` 每行记录最终文件的 SHA-256、相对路径和固定版本的下载地址。
更新字体时同时核对授权文件。Google Fonts 使用完整提交 SHA，其他上游使用版本标签。
ZIP 地址可用 `#路径` 指定成员，默认成员名与目标路径相同。摘要针对解压后的文件。

主分支 CI 按清单摘要预热 Actions 缓存。发版时 `fonts` 任务逐个核验缓存，缺失或损坏的
文件由 `docker/prepare-fonts.sh` 补齐。两个架构共用该任务上传的一份产物，通过
`fonts-assets` 构建上下文注入，镜像内的 `/app/fonts` 会再次核验。普通本地
`docker build` 由 Dockerfile 在构建机架构下执行同一脚本，无需预备目录。
