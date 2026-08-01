# 主机直装与 `deb` 发版方案

本文是当前 MoqCast 仓库的推荐交付路线，覆盖：

- `apps/web-demo` 前端静态资源
- `moqcast-signaling-server`
- `moqcast-relay-node`

适用前提：

- 代码托管在 Gitee
- 暂时没有 Docker 镜像仓库
- 暂时没有正式的 `apt` 软件源

## 交付思路

当前建议分成两条线：

1. 日常部署：`tar.gz` 统一发布包 + systemd 直装到 Ubuntu 主机
2. 正式发版：生成 3 个 `deb`，上传到 Gitee Release 作为附件下载

这样可以先把 CI、部署和回滚跑通，不依赖额外的镜像仓库或包仓库。

## 覆盖的交付物

### 统一发布包

运行：

```bash
sh scripts/release/build-server-bundle.sh
```

如需显式指定目标架构：

```bash
LINUX_TARGET=linux-x64 sh scripts/release/build-server-bundle.sh
LINUX_TARGET=linux-arm64 sh scripts/release/build-server-bundle.sh
```

输出：

```text
artifacts/release/moqcast-server-<version>-<arch>.tar.gz
```

发布包内容包括：

- `bin/moqcast-signaling-server`
- `bin/moqcast-relay-node`
- `web/`：`apps/web-demo/dist` 构建产物
- `packaging/systemd/`：systemd unit
- `packaging/env/`：环境变量样例
- `packaging/caddy/`：Caddy 配置样例
- `scripts/install-from-tar.sh`
- `scripts/render-web-env.sh`

### `deb` 包

运行：

```bash
sh scripts/release/build-debs.sh v0.1.0
```

Linux 相关构建统一使用 `LINUX_TARGET` 表示目标架构。当前约定：

- `linux-x64` -> Rust `x86_64-unknown-linux-gnu` -> `deb` `amd64`
- `linux-arm64` -> Rust `aarch64-unknown-linux-gnu` -> `deb` `arm64`

例如：

```bash
LINUX_TARGET=linux-x64 sh scripts/release/build-debs.sh v0.1.0
LINUX_TARGET=linux-arm64 sh scripts/release/build-debs.sh v0.1.0
```

输出：

```text
artifacts/packages/out/moqcast-signaling_<version>_<arch>.deb
artifacts/packages/out/moqcast-relay_<version>_<arch>.deb
artifacts/packages/out/moqcast-web_<version>_<arch>.deb
```

`deb` 的用途是“正式版本下载和安装”，不是在线 `apt repo`。

## 服务器推荐布局

### 主机直装模式

建议目录：

```text
/opt/moqcast/releases/<version>
/opt/moqcast/current
/etc/moqcast/signaling.env
/etc/moqcast/relay.env
/etc/moqcast/web.env
/etc/caddy/conf.d/moqcast.Caddyfile
/var/lib/moqcast
/var/log/moqcast
```

其中：

- `/opt/moqcast/current` 是当前版本软链
- `/etc/moqcast/*.env` 是运维侧可编辑配置
- web 前端运行时配置由 `render-web-env.sh` 渲染到 `web/env.js`

### `deb` 安装模式

`deb` 安装后的主要路径：

```text
/usr/bin/moqcast-signaling-server
/usr/bin/moqcast-relay-node
/usr/share/moqcast/web
/usr/lib/moqcast/render-web-env.sh
/lib/systemd/system/moqcast-signaling.service
/lib/systemd/system/moqcast-relay.service
/etc/moqcast/*.env
/etc/caddy/conf.d/moqcast.Caddyfile.example
```

## 部署步骤

### 1. 准备系统依赖

建议在 Ubuntu 22.04 或 24.04 上准备：

- `caddy`
- `curl`
- 真实 TLS 证书文件

需要放行：

- `80/tcp`
- `443/tcp`
- `443/udp`

### 2. 构建统一发布包

```bash
sh scripts/release/build-server-bundle.sh
```

### 3. 上传并安装

把 `tar.gz` 上传到目标机器后执行：

```bash
sudo sh /path/to/install-from-tar.sh /path/to/moqcast-server-<version>-<arch>.tar.gz
```

也可以先解压包，从包里直接执行：

```bash
sudo sh scripts/install-from-tar.sh /path/to/moqcast-server-<version>-<arch>.tar.gz
```

安装脚本会：

- 创建 `moqcast` 系统用户
- 落地 systemd unit
- 初始化 `/etc/moqcast/*.env`
- 初始化 Caddy 配置样例
- 切换 `current` 软链
- 渲染 web `env.js`
- 启动或重启 signaling、relay
- 用 `curl` 探活 `/healthz`

## 环境变量

### `signaling.env`

参考 [packaging/env/signaling.env.example](/Users/yaorong/workspace/moqcast/packaging/env/signaling.env.example:1)。

最关键的值：

- `MOQCAST_MEDIA_ENDPOINT`
- `MOQCAST_MEDIA_TOKEN_SECRET`
- `MOQCAST_REGISTRY_PATH=/var/lib/moqcast/registry.json`：可选；持久化 room/track catalog，不恢复已断开的 session。
- `MOQCAST_ADMIN_SECRET`：可选；启用只读 `/v1/admin/overview`，独立管理后台使用该 Bearer token。
- `MOQCAST_RELAY_STATS_URL=http://127.0.0.1:4444/stats`：供 Signaling 在本机/内网汇总 Relay 数据。
- `MOQCAST_SESSION_CREATION_SECRET`：可选；配置后仅可信 gateway 可创建 session，并覆盖请求中的身份字段。
- `MOQCAST_WEB_ORIGIN`

### `relay.env`

参考 [packaging/env/relay.env.example](/Users/yaorong/workspace/moqcast/packaging/env/relay.env.example:1)。

最关键的值：

- `MOQCAST_RELAY_CERT_PEM`
- `MOQCAST_RELAY_KEY_PEM`
- `MOQCAST_MEDIA_TOKEN_SECRET`：必须与 `signaling.env` 完全相同；配置后 Relay 才会验证签名和过期时间。
- `MOQCAST_WEB_ORIGIN`

### `web.env`

参考 [packaging/env/web.env.example](/Users/yaorong/workspace/moqcast/packaging/env/web.env.example:1)。

运行时由 [scripts/release/render-web-env.sh](/Users/yaorong/workspace/moqcast/scripts/release/render-web-env.sh:1) 渲染为 `env.js`，所以同一套前端静态资源可以在不同环境复用。

## 健康检查

当前建议：

- signaling：`http://127.0.0.1:8080/healthz`
- signaling readiness：`http://127.0.0.1:8080/readyz`
- signaling metrics：`http://127.0.0.1:8080/metrics`（应仅内网采集）
- relay：`http://127.0.0.1:4444/healthz`
- relay stats：`http://127.0.0.1:4444/stats`

relay 已新增标准 `healthz`，方便 systemd、部署脚本和反向代理统一探活。

## Gitee Go 使用方式

仓库提供了 `.workflow/` 下的 4 条流水线模板：

- [PRPipeline.yml](/Users/yaorong/workspace/moqcast/.workflow/PRPipeline.yml:1)
- [BranchPipeline.yml](/Users/yaorong/workspace/moqcast/.workflow/BranchPipeline.yml:1)
- [MasterPipeline.yml](/Users/yaorong/workspace/moqcast/.workflow/MasterPipeline.yml:1)
- [TagPipeline.yml](/Users/yaorong/workspace/moqcast/.workflow/TagPipeline.yml:1)

流水线当前采用 `build@golang` runner，在步骤中自行补齐：

- Rust toolchain
- Node.js / npm
- `nfpm`

统一入口脚本是：

- [scripts/release/gitee-go-build.sh](/Users/yaorong/workspace/moqcast/scripts/release/gitee-go-build.sh:1)
- [scripts/release/build-linux-client.sh](/Users/yaorong/workspace/moqcast/scripts/release/build-linux-client.sh:1)
- [scripts/release/linux-target.sh](/Users/yaorong/workspace/moqcast/scripts/release/linux-target.sh:1)

执行模式：

- `ci`：格式检查、clippy、test、前端 build
- `linux-client`：构建 Linux 客户端，目标架构由 `LINUX_TARGET` 决定
- `bundle`：构建统一发布包，供 `main` 部署
- `deb`：构建 3 个 `deb`，供 tag 发版

### 关于持续部署

当前仓库已经把“部署到主机”的脚本准备好了，但 Gitee Go 的主机组 ID、部署目标和凭据需要在你的 Gitee 环境里配置后再接。

建议接法：

1. `main` 构建 `tar.gz`
2. 上传到目标主机
3. 在主机执行 `install-from-tar.sh`
4. 发布 tag 时再生成 `deb` 并上传到 Release

### Agent 部署示例

仓库额外提供了 2 份不进入自动触发目录 `.workflow/` 的 Agent 部署示例：

- [MainAgentDeployPipeline.yml.example](/Users/yaorong/workspace/moqcast/gitee-go/MainAgentDeployPipeline.yml.example:1)
- [TagAgentReleasePipeline.yml.example](/Users/yaorong/workspace/moqcast/gitee-go/TagAgentReleasePipeline.yml.example:1)

这两份示例的设计目标是：

- 不把主机密码写进脚本或仓库
- 通过 Gitee Go 主机组和 Agent 执行部署
- 使用 `publish@generalartifacts` 暂存发布包
- 使用 `agent-deploy@1` 把发布包推到目标主机并执行安装

### 在 Gitee 后台要先配好的东西

在开始接 Agent 部署前，先准备：

1. 一台 Ubuntu 22.04/24.04 主机
2. 在主机上安装并注册 Gitee Go Agent 到目标主机组
3. 在 Gitee Go 中创建或确认可用的通用制品库
4. 确认仓库已经开通 Gitee Go 流水线能力

配置完成后，把示例文件里的占位值替换掉：

- `HOST_GROUP_ID_REPLACE_ME`
- `compiled-artifact`

如果你在后台创建的制品库名字不是 `compiled-artifact`，就改成你自己的名字。

### 推荐接法

推荐直接分成两条：

- `main`：
  - 跑校验
  - 构建统一发布包
  - 上传到通用制品库
  - 手动触发 `deploy-staging`
- `tag`：
  - 跑校验
  - 构建统一发布包
  - 构建 `deb`
  - 上传 bundle 和 `deb`
  - 手动触发 `deploy-production`

### 为什么不把密码写进脚本

这套接法不需要在仓库里存：

- SSH 密码
- sudo 密码
- SCP 账号口令

Agent 部署本身就是为了把“登录目标主机执行脚本”这一步从仓库脚本里剥出去。仓库里只保留：

- 构建逻辑
- 发布包结构
- 目标主机上的安装逻辑

### 示例流水线的边界

这两份 `.example` 文件是基于 Gitee Go 官方 `publish@generalartifacts`、`agent-deploy@1`、`shell@agent` 相关文档整理的模板，目的是让你快速导入和改占位值。

第一次接入时，建议你在 Gitee Go 后台完成以下核对：

1. 主机组 ID 是否和示例里的字段一致
2. 通用制品库名称是否一致
3. `publish@generalartifacts` 的字段名是否和你当前 Gitee Go 版本导出的 YAML 一致
4. `agent-deploy@1` 的字段名是否和你当前 Gitee Go 版本导出的 YAML 一致

如果后台导出的 YAML 字段名和示例略有差异，优先以你当前 Gitee Go 页面导出的 YAML 为准，再把仓库脚本路径替换进去。

## 回滚

主机直装模式建议回滚到上一个 release：

1. 把 `/opt/moqcast/current` 指回上一版目录
2. 重启 `moqcast-signaling`
3. 重启 `moqcast-relay`
4. 重新渲染 `env.js`（如需要）

相比重新拉镜像或重装软件包，这条线更直接。

## 后续建议

当前方案已经适合第一阶段上线和测试。下一步可以继续补：

- Gitee Go 的主机部署阶段
- Gitee Release 自动上传附件
- 正式 `apt repo`
- Docker 镜像仓库
