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
