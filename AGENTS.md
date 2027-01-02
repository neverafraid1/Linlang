# Repository Guidelines

## 工程宪法（强制遵守）

本仓库遵循最高工程准则，完整细则见 [`docs/engineering-constitution.md`](docs/engineering-constitution.md)。任何设计、编码、修复与评审都必须满足以下硬约束：

1. **根因优先，拒绝补丁叠补丁**：查清流程与架构根因，解决源头问题本身，接受合理小范围抽象与重构；严禁拍脑袋加锁、包外层超时或静默返回默认值把问题兜住。
2. **数据库与锁纪律**：严禁客户端用 `tokio::time::timeout` 取消/抛弃 SQLx/SeaORM 查询；严禁拿 `SET LOCAL lock_timeout` 掩盖锁争用；非阻塞抢占使用 PG 原生 `FOR UPDATE NOWAIT` / `SKIP LOCKED`；禁止持内存写锁（如 `RwLock::write()`）跨越任何 I/O；禁止在请求或单对象更新路径做全目录 `UPSERT`；运行身份与状态变更必须回滚安全。
3. **Fail-Closed 与精确错误分类**：破坏性策略与持久化配置严格区分「缺失（`None` → 默认）」与「存在但损坏/含未知字段/归一化丢数据（`Some(bad)` → 报错）」，严禁静默回退默认值；禁止吞错放行取消/权限检查；自动重试仅限显式白名单内的瞬态错误，永久错误立即停止重试并上报，批量重试仅限失败子作用域。
4. **严禁靠 `sleep` 保证时序与变更所有权隔离**：生产与测试均禁用 `sleep` 充当同步/就绪屏障，必须使用显式同步原语（`Notify`、`oneshot`、`Barrier`、`watch`、显式 `poll!`、事件广播、`pg_blocking_pids`、虚拟时间）；文件系统写/重命名/删除等变更须由按路径串行化的所有权任务持有锁与临时文件清理守卫直至 OS 完成；结算/清理路径不得覆盖活跃 worker 的取消通道。
5. **架构分层与机械守卫**：严守 crate 单向依赖与职责边界（`emby-app` 不依赖 `sqlx`/`sea_orm`/`axum`/`tower`；`emby-cover-render` 与 `emby-clouddrive` 保持 0 工作区依赖；重型原生依赖经 feature 隔离）；保持 `unwrap_used` / `expect_used` / `cognitive_complexity` 全 deny、`clippy -D warnings` 及 `scripts/check-arch-boundaries.py`、`scripts/check-runtime-guards.py` **0 违规**。
6. **证据先于结论与生产红线**：未实际运行并核验命令输出前不得宣称完成；集成测试仅在隔离环境与独立临时 `*_test` 库中运行（用完即删），严禁触碰宿主机生产服务或执行 `docker compose down -v`。

## 项目结构与模块组织

Linlang 是一个 Rust 2024 工作区，实现兼容 Emby 的视频媒体服务器。工作区 crate 位于
`crates/`：`emby-core` 负责配置与共享状态，`emby-dto` 定义 API 数据类型，`emby-db`
负责 PostgreSQL 持久化原语，`emby-app` 负责领域服务与编排，`emby-api` 提供 Axum 路由，
`emby-cover-render` 与 `emby-clouddrive` 为独立零工作区依赖模块；扫描、元数据、媒体和
薄装配入口 `linlang-server`（`crates/emby-server`）各自位于对应 crate。`tests/` 是唯一的
`emby-integration-tests` 包。数据库变更放在 `migrations/pg19/`，使用递增编号和描述性名称，
例如 `027_descriptive_change.sql`。

React/Vite 管理端源码在 `admin-ui/src/`，构建产物为 `admin-ui/dist/`，不应提交。Docker
定义位于 `docker/`，运维与工程文档在 `docs/`，架构守卫与审计工具在 `scripts/`。

## 容器验证与本地部署

隔离开发与集成验证使用 `docker/docker-compose.eval.yml` 或本地 Docker 环境，默认不改动宿主机生产服务。构建本地镜像可在仓库根目录执行 `docker build -f docker/Dockerfile -t ghcr.io/neverafraid1/linlang:latest .`（本地迭代可加 `--build-arg BUILD_MODE=debug`）。保留持久化数据卷，不得使用 `down -v` 或重置共享数据库。

## 构建、测试与开发命令

- `cargo fmt --all`：格式化全部 Rust crate；提交前必须运行。
- `cargo clippy --workspace --all-targets --locked -- -D warnings`：检查工作区严格 lint（含 `unwrap_used` / `expect_used` / `cognitive_complexity` deny）。
- `python3 scripts/check-arch-boundaries.py && python3 scripts/check-runtime-guards.py`：验证架构依赖边界、特性隔离与运行时守卫（须 0 违规）。
- `cargo test --workspace --exclude emby-integration-tests --locked`：运行不需要数据库的单元测试。
- `docker compose -f docker/docker-compose.dev.yml up -d db`：启动本地 PostgreSQL；随后使用
  `DATABASE_URL=postgres://linlang:password@localhost:5432/linlang_test cargo test --package emby-integration-tests -- --include-ignored`
  运行集成测试。
- `DATABASE_URL=... WEB_DIR=web cargo run --package linlang-server`：启动后端。在
  `admin-ui/` 中使用 `npm ci`、`npm run dev` 或 `npm run build`。

## 编码风格与命名

遵循 `rustfmt` 默认格式与惯用 Rust：模块、函数、文件使用 `snake_case`，类型使用
`PascalCase`，常量使用 `SCREAMING_SNAKE_CASE`。路由处理、DTO、持久化代码和媒体逻辑应留在
各自职责所属的 crate，避免跨层依赖。TypeScript 使用两个空格缩进；React 组件使用
`PascalCase`，变量使用 camelCase。仓库未配置独立 lint 命令，`npm run build` 会进行
TypeScript 类型检查。

## 测试要求

需要 PostgreSQL 的端点测试应放入对应的 `tests/*_test.rs`，在 `tests/integration.rs` 注册，
并标记 `#[ignore]`；新增的 `#[ignore]` PG19 测试需同步登记到 `scripts/b15-pg19-tests.json`
并更新 `scripts/test_check_arch_boundaries.py` 计数。复用会执行迁移并启动进程内服务的 `common::TestApp`。
测试应验证状态码及 Emby 响应结构或副作用，严禁使用 `sleep` 充当时序/同步屏障；聚焦运行时，
在 `-- --include-ignored` 前附加测试名称。

## 提交与拉取请求

提交历史采用简洁的 Conventional Commit 风格，如 `feat: add first-run administrator setup`
和 `ci: ship current FFmpeg with releases`。使用 `feat`、`fix`、`docs`、`ci` 或 `chore`
前缀，并用祈使句概述变更。拉取请求需说明行为变化、列出验证命令、关联相关 issue；涉及管理端
可见变更时附截图。禁止提交 `.env`、API 密钥、本地媒体、数据库、缓存或生成的 `web/` 资源。
