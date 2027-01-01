# 部署、反向代理与升级

> 返回 [Linlang 文档首页](../../README.md) · 下一章：[媒体库、刮削与元数据管理](libraries-and-metadata.md)

---

## 1. Docker Compose 部署

Linlang 官方镜像发布在 GitHub Container Registry，同时支持 `amd64` 与 `arm64`：

```text
ghcr.io/neverafraid1/linlang:latest
```

### 基础部署

> 本模板使用 PostgreSQL 19 和独立的新卷。已有 PG18 部署请先阅读[PG19 建库边界](postgresql-19.md)，保留旧卷直到验收完成。

新建部署目录，保存以下 `docker-compose.yml` 并修改数据库密码与媒体路径（完整模板见仓库根目录 [`docker-compose.yml`](../../docker-compose.yml) 与 [`.env.example`](../../.env.example)）：

```yaml
x-db-auth: &db-auth
  POSTGRES_USER: linlang
  POSTGRES_PASSWORD: change-me-please   # 请改成你自己的数据库密码
  POSTGRES_DB: linlang

x-common-env: &common-env
  TZ: Asia/Shanghai

services:
  app:
    container_name: linlang
    image: ghcr.io/neverafraid1/linlang:latest
    ports:
      - "8096:8096"
    environment:
      <<: [*common-env, *db-auth]
      # 默认走同机本地 Unix Socket（仅限 app 与 db 在同一台机器时可用；跨机请改为 db 或数据库 IP/域名）
      POSTGRES_HOST: "${POSTGRES_HOST:-%2Fvar%2Frun%2Fpostgresql}"
      MEDIA_CACHE_MEMORY_MB: ${MEDIA_CACHE_MEMORY_MB:-64}
      MEDIA_CACHE_ENTRY_KB: ${MEDIA_CACHE_ENTRY_KB:-512}
      # 如需限制磁盘上的缩略图，取消下一行注释并按 MiB 设置上限
      # RENDERED_IMAGE_DISK_CACHE_MB: ${RENDERED_IMAGE_DISK_CACHE_MB:-2048}
    volumes:
      - /path/to/your/media:/media:ro
      - linlang-postgres19-socket:/var/run/postgresql
      - type: bind
        source: "${LINLANG_DATA_PATH:-./data}"
        target: /data
        bind:
          create_host_path: false
    # 开启硬件转码时取消下方注释，映射宿主机显卡设备
    # devices:
    #   - /dev/dri:/dev/dri
    ulimits:
      nofile:
        soft: 65536
        hard: 65536
    depends_on:
      db:
        condition: service_healthy
    restart: unless-stopped

  db:
    container_name: linlang-db
    image: postgres:19-trixie
    environment:
      <<: [*common-env, *db-auth]
    volumes:
      - linlang-postgres19-data:/var/lib/postgresql
      - linlang-postgres19-socket:/var/run/postgresql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U $$POSTGRES_USER -d $$POSTGRES_DB && pg_isready -h /var/run/postgresql -U $$POSTGRES_USER -d $$POSTGRES_DB"]
      interval: 5s
      timeout: 5s
      retries: 10
      start_period: 10s
    restart: unless-stopped

volumes:
  linlang-postgres19-data:
  linlang-postgres19-socket:
```

> **本地 Unix Socket 适用范围**：上述模板默认让 `app` 与 `db` 通过共享卷 `linlang-postgres19-socket` 经 `/var/run/postgresql` 本地 Socket 通信。**该方式仅适用于 Linlang 与 PostgreSQL 运行在同一台宿主机上的场景**；如果数据库部署在另一台机器或使用外部托管 PostgreSQL，**无法使用本地 Socket**，请将 `POSTGRES_HOST` 设为数据库主机名/IP（同 Compose 走 TCP 时为 `db`）并移除 `linlang-postgres19-socket` 卷挂载。

首次部署时，在 Compose 所在目录创建应用数据目录，再启动服务。以下命令使用 Linux 镜像默认 UID/GID。使用自定义路径或 `user` 时，按实际值替换目录、属主和属组。已有部署请先看下方的[目录切换说明](#切换应用数据目录)。

```bash
sudo install -d -m 0750 -o 1000 -g 1000 ./data
docker compose up -d
```

### 常用环境变量

| 变量名 | 说明 | 默认值 |
| --- | --- | --- |
| `POSTGRES_USER` | PostgreSQL 用户名 | `linlang` |
| `POSTGRES_PASSWORD` | PostgreSQL 密码（必填） | — |
| `POSTGRES_DB` | PostgreSQL 数据库名 | `linlang` |
| `POSTGRES_HOST` | 数据库连接地址：主机名/IP（TCP），或 URL 编码后的本地 Unix Socket 目录（如 `%2Fvar%2Frun%2Fpostgresql`，**仅限同机且共享 socket 卷**；跨机无法使用） | Compose 模板默认 `%2Fvar%2Frun%2Fpostgresql`（应用代码默认 `db`） |
| `LINLANG_DATA_PATH` | Compose 绑定到 `/data` 的宿主机目录，可在 `.env` 中指定绝对路径 | `./data` |
| `SERVER_PORT` | 容器内服务监听端口 | `8096` |
| `TZ` | 容器时区 | `Asia/Shanghai` |
| `DATABASE_MAX_CONNECTIONS` | 数据库连接池上限 | `20` |
| `MEDIA_CACHE_MEMORY_MB` | 进程内媒体缓存总量上限，单位 MiB | `64` |
| `MEDIA_CACHE_ENTRY_KB` | 单条媒体缓存的大小上限，单位 KiB | `512` |
| `RENDERED_IMAGE_DISK_CACHE_MB` | 渲染缩略图磁盘清理目标，单位 MiB | 未设置，按 30 天保留期清理 |

### 缓存与持久化图片

**单实例可供多用户共享。** PostgreSQL 保存媒体元数据、账号、权限和播放记录。进程内媒体缓存同时受总量、单项大小和原有条目数上限约束。上表中的三个容量参数填写正整数，不附加单位。换算到相同单位后，单项上限不能超过总量。媒体缓存预算只约束这部分缓存，应用进程还需要为图片处理、并发请求等预留内存。

| 默认目录 | 数据用途 | 清理与备份 |
| --- | --- | --- |
| `/data/cache/images/blobs` | 受管原图 | 保留数据库引用的文件 |
| `/data/cache/chapters` | 章节图 | 保留数据库引用的文件 |
| `/data/cache/images/rendered` | 按客户端尺寸渲染的缩略图 | 可再次生成，按保留期和可选容量上限清理 |

未设置 `RENDERED_IMAGE_DISK_CACHE_MB` 时，后台按 30 天保留期清理渲染图。使用上述 Compose 模板时，取消该变量所在行的注释即可启用 2048 MiB 的示例限额，也可在 `.env` 中设置其他正整数覆盖示例值。若清理时仍超过上限，优先删除最旧的渲染图。两次清理之间磁盘占用可能短暂高于该值。该上限不影响原图和章节图。

[完整备份](../backup-and-restore.md)沿用 v1 归档布局。图片清单与 PostgreSQL 导出使用同一数据库快照，归档包含清单引用的受管原图和章节图，排除渲染缩略图等可再生缓存。恢复后首次访问时会按需重新生成缩略图。跨机恢复请保持应用内的图片根目录一致。原始媒体和媒体目录中的侧车文件请另行备份。

### 挂载目录与网盘挂载注意事项

- **`/data`** 默认绑定到 Compose 文件旁的 `./data`。NAS 可设置 `LINLANG_DATA_PATH=/volume1/docker/linlang/data`。请为图片预留足够空间，保留 `config/server-id` 和数据库引用的图片，不要整体清空 `cache` 目录。Compose 不自动创建挂载目录。启动时检查数据库在 `cache/images`、`cache/emby-import-images` 和 `images` 下的原图引用。通常只检查一个文件。若首个样本缺失，会在挂载目录中分批核实其他原图。存在引用但所有文件都无法匹配时会拒绝启动，请核对数据卷或补齐原图后重启。此检查用于识别错误挂载，不能证明所有文件完整。
- **`linlang-postgres19-data`**：存放全部媒体库索引、元数据、用户与播放记录，同样需要持久保留。
- **`linlang-postgres19-socket`**：同机部署时由 `app` 与 `db` 共享的 `/var/run/postgresql` 卷，用于本地 Unix Socket 通信（不要加 `:ro`，连接 Unix Socket 需要写权限）。若 `app` 与 PostgreSQL 不在同一台机器上则不可用，直接移除该卷并改用 TCP 主机名/IP 连接。
- **媒体目录**：默认建议只读挂载（`:ro`）；如需在客户端删除媒体或允许 Linlang 往媒体目录回写 NFO 文件，再改为读写挂载。
- **CloudDrive2 / Rclone 等网盘挂载目录**：建议在卷挂载参数中添加 `:ro,rslave`（例如 `/path/to/CloudNAS:/CloudNAS:ro,rslave`），确保宿主机网盘重新挂载后容器内能立即感知，不必重启容器。
- **`ulimits.nofile`**：如果宿主机对容器文件描述符上限较低导致启动报错，可将 `soft` 和 `hard` 调整为 `16384`。

### 切换应用数据目录

以下步骤只调整 `/data` 的存储位置，数据库版本和数据卷保持不变。已有命名卷的部署也可保留原挂载。

1. 在旧 Compose 目录运行 `docker compose stop app`。用 `docker inspect linlang --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Source}}{{end}}{{end}}'` 确认旧目录。容器改过名时替换 `linlang`。
2. 创建空的目标目录，保留属主和权限复制原目录的全部内容，包括隐藏文件。例如在 Linux 上执行 `sudo cp -a /旧目录/. /新目录/`。若两个目录在同一文件系统，可仅对按内容存储的原图使用硬链接节省空间。硬链接共享文件内容，不能作为独立备份。
3. 核对 `config/server-id`、原图和章节图，确认容器用户能读写新目录。将应用挂载改成上方模板中的绑定路径，设置 `LINLANG_DATA_PATH`，再执行 `docker compose up -d app`。
4. 确认服务器标识、媒体库海报和人物图片正常，再清理旧目录。移除旧硬链接不会删除新目录中的文件，也不会额外释放仍被引用的原图空间。不要执行 `docker compose down -v`。

---

## 2. 首次启动与初始化

1. 浏览器打开 `http://<服务器IP>:8096/`（会自动跳转至 `/web/`）。
2. 按首次初始化向导创建首个**管理员账号**并设置密码。
3. 登录后可选择：
   - 在 **「管理 → 媒体库」** 中新建媒体库并扫描；
   - 或在 **「系统 → Emby 迁移」** 中从现有 Emby 服务器一键迁移媒体库、用户与观影记录（详见 [从 Emby 一键迁移](../emby-migration.md)）。
4. 在手机、平板、电视或电脑上的 Emby 客户端中填入 `http://<服务器IP>:8096`（或反代域名）并使用账号登录即可观影。

---

## 3. 反向代理与公网访问

使用 **Lucky / Nginx / Caddy** 等反向代理将 Linlang 暴露到域名时，建议注意以下配置：

- **开启 WebSocket 透传**：管理端的实时日志、扫描进度与迁移进度依赖 WebSocket 连接。
- **放宽请求体与超时限制**：避免上传高清封面、恢复备份包或长时间直放/转码连接被反代提前断开。
- **透传客户端真实 IP**：开启 `X-Forwarded-For` / `X-Real-IP`，便于播放会话、活动日志以及「302 直链」正确区分内网与外网访问。

Nginx 参考片段：

```nginx
location / {
    proxy_pass http://127.0.0.1:8096;
    proxy_http_version 1.1;
    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_buffering off;
    client_max_body_size 0;
}
```

---

## 4. 局域网自动发现

Linlang 默认监听 UDP `7359` 端口，支持 Emby 客户端在同一局域网内自动发现服务器：

- 如需使用局域网自动发现，可在 `docker-compose.yml` 中额外映射 `7359:7359/udp`（或使用 `host` 网络）。
- 可在 **「系统 → 系统设置 → 扫描与网络」** 中开关局域网自动发现，并填写希望客户端连接到的广播地址（例如 `http://192.168.1.10:8096`）。

---

## 5. 版本更新

以下命令适用于 PostgreSQL 主版本和数据卷均保持不变的更新。旧表结构请使用[独立新库](postgresql-19.md)。

```bash
docker compose pull
docker compose up -d
```

升级前如需稳妥留底，可在 **「系统 → 系统设置 → 备份与恢复」** 下载一份完整备份归档（详见 [备份与恢复](../backup-and-restore.md)）。

---

> 返回 [Linlang 文档首页](../../README.md) · 下一章：[媒体库、刮削与元数据管理](libraries-and-metadata.md)
