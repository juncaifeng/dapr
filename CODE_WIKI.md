# Dapr Code Wiki

> 本文档为 [Dapr](https://github.com/dapr/dapr) 仓库的结构化代码知识库，覆盖项目整体架构、模块职责、关键类与函数、依赖关系以及构建运行方式。
>
> Dapr 是 CNCF 毕业项目，是一个用于构建可持久执行的分布式应用、AI Agent 与安全微服务的开源运行时。它以 sidecar 形式运行，通过标准的 HTTP/gRPC API 提供状态管理、发布订阅、服务调用、Actor、工作流、密钥、配置、锁、加密、作业调度等构建块。

---

## 目录

1. [项目整体架构](#1-项目整体架构)
2. [仓库目录结构](#2-仓库目录结构)
3. [六大服务入口（cmd/）](#3-六大服务入口cmd)
4. [核心运行时（pkg/runtime）](#4-核心运行时pkgruntime)
5. [API 层（pkg/api）](#5-api-层pkgapi)
6. [支撑模块（pkg/*）](#6-支撑模块pkg)
7. [组件系统（cmd/daprd/components + pkg/components）](#7-组件系统cmddaprdcomponents--pkgcomponents)
8. [安全与 mTLS（pkg/security、pkg/sentry）](#8-安全与-mtlspkgsecuritypkgsentry)
9. [可观测性（pkg/diagnostics、pkg/metrics）](#9-可观测性pkgdiagnosticspkgmetrics)
10. [弹性能力（pkg/resiliency）](#10-弹性能力pkgresiliency)
11. [依赖关系总览](#11-依赖关系总览)
12. [构建与运行方式](#12-构建与运行方式)
13. [开发与贡献流程](#13-开发与贡献流程)
14. [关键设计模式与约定](#14-关键设计模式与约定)

---

## 1. 项目整体架构

### 1.1 架构概览

Dapr 采用 **控制平面 + 数据平面（sidecar）** 的经典 Service Mesh 架构：

```
┌────────────────────────────────────────────────────────────────────┐
│                        Kubernetes / 自托管环境                       │
│                                                                    │
│   ┌─────────────────────── 控制平面 (Control Plane) ──────────────┐ │
│   │  operator      placement     sentry       injector   scheduler│ │
│   │  (CRD 控制器)  (Actor 放置)  (CA/mTLS)   (注入 webhook) (作业) │ │
│   └───────────────┬──────────────────────────────────────────────┘ │
│                   │ gRPC / CRD watch                                │
│   ┌───────────────▼────────────── 数据平面 (Data Plane) ──────────┐ │
│   │   Pod                              Pod                        │ │
│   │  ┌──────────┐  ┌────────┐       ┌──────────┐  ┌────────┐     │ │
│   │  │  App A   │◄►│ daprd  │◄─────►│  App B   │◄►│ daprd  │     │ │
│   │  │ (任意语言)│  │sidecar│ mTLS  │ (任意语言)│  │sidecar│     │ │
│   │  └──────────┘  └────┬───┘       └──────────┘  └────┬───┘     │ │
│   │                     │ HTTP/gRPC API                  │        │ │
│   │    state / pubsub / actors / workflow / secrets ...  │        │ │
│   └─────────────────────┼───────────────────────────────┼────────┘ │
│                         ▼                               ▼          │
│              Redis / Kafka / Azure / AWS / GCP ... 后端存储与消息    │
└────────────────────────────────────────────────────────────────────┘
```

### 1.2 六大服务

| 服务 | 二进制 | 职责 |
|------|--------|------|
| **daprd** | `cmd/daprd` | 数据平面 sidecar，每个应用 Pod 一个，对外暴露 Dapr HTTP/gRPC API |
| **operator** | `cmd/operator` | K8s 控制器，管理 Dapr CRD（components/subscriptions/configuration 等），运行 watchdog、webhook |
| **placement** | `cmd/placement` | Actor 实例放置服务，基于 Raft 一致性哈希，向 daprd 分发放置表 |
| **sentry** | `cmd/sentry` | 证书颁发机构（CA），为 daprd 与控制平面签发 SVID，支持 mTLS 与 JWT/OIDC |
| **injector** | `cmd/injector` | K8s Mutating Admission Webhook，向 Pod 注入 daprd sidecar |
| **scheduler** | `cmd/scheduler` | 作业调度服务，基于 etcd 存储，向 daprd 投递作业触发事件 |

### 1.3 核心设计原则

- **Sidecar 模式**：应用与运行时解耦，语言无关（HTTP/gRPC），可热升级。
- **Building Blocks API**：统一的状态、发布订阅、调用、Actor、工作流、密钥、配置、锁、加密、对话（LLM）、作业等 API。
- **可插拔组件**：所有后端（Redis/Kafka/Azure…）通过 `components-contrib` 实现，编译期注册。
- **默认安全**：基于 SPIFFE 的 mTLS、工作负载身份、细粒度 ACL。
- **可持久执行**：Dapr Workflows 自动持久化进度，崩溃后从最后一步恢复。
- **弹性内置**：超时、重试、熔断器作为一等公民。

---

## 2. 仓库目录结构

```
dapr/
├── cmd/                        # 六大服务入口
│   ├── daprd/                  # sidecar 运行时（含 components/ 组件注册目录）
│   ├── operator/               # K8s 控制器
│   ├── placement/              # Actor 放置服务
│   ├── sentry/                 # CA 服务
│   ├── injector/               # 注入 webhook
│   └── scheduler/              # 作业调度服务
├── pkg/                        # 核心代码
│   ├── runtime/                # ★ sidecar 运行时核心（编排所有子系统）
│   ├── api/                    # ★ HTTP/gRPC/universal API 实现
│   ├── actors/                 # Actor 系统
│   ├── messaging/              # 服务间调用
│   ├── security/               # mTLS/SPIFFE 身份
│   ├── sentry/                 # CA 服务端实现
│   ├── operator/               # operator 控制器实现
│   ├── placement/              # placement 服务实现
│   ├── scheduler/              # scheduler 服务实现
│   ├── injector/               # injector webhook 实现
│   ├── components/             # 组件分类、版本、注册表
│   ├── resiliency/             # 弹性策略（超时/重试/熔断）
│   ├── diagnostics/            # 指标与链路追踪
│   ├── config/                 # 全局配置 CRD 模型
│   ├── messages/               # 统一 API 错误类型
│   ├── proto/                  # 生成的 protobuf Go 代码
│   ├── apis/                   # CRD 类型定义（v1alpha1/v2alpha1）
│   ├── healthz/                # 健康检查注册表
│   ├── apphealth/              # 应用健康探测
│   ├── metrics/                # Prometheus 指标导出
│   ├── modes/                  # 运行模式（kubernetes/standalone）
│   ├── acl/                    # 访问控制列表
│   ├── scopes/                 # 发布订阅主题范围
│   └── ...
├── charts/dapr/                # Helm Chart（控制平面部署）
├── docker/                     # Dockerfile 与镜像构建脚本
├── tests/                      # 集成/E2E/性能测试
├── tools/                      # 代码生成（proto/CRD）
├── .build-tools/               # 构建 CLI 工具
├── Makefile                    # 顶层构建入口
├── go.mod / go.sum             # Go 模块定义
└── docs/                       # 开发文档与发布说明
```

---

## 3. 六大服务入口（cmd/）

所有服务遵循统一的 **三层结构**：

```
cmd/<service>/
├── main.go            # 仅调用 app.Run()
├── app/app.go         # 真正的 Run()：解析参数、构建 healthz/metrics/security，用 RunnerManager 并发运行
└── options/options.go # CLI 标志定义与解析
```

共享基础设施：
- `github.com/dapr/kit/signals` → `signals.Context()` 处理 SIGTERM/SIGINT 优雅关闭
- `github.com/dapr/kit/concurrency` → `RunnerManager` 并发运行多个 goroutine 并统一退出
- `github.com/dapr/kit/logger` → 统一日志
- `pkg/buildinfo` → 版本/提交信息
- `pkg/healthz` + `pkg/healthz/server` → 存活/就绪探针与 HTTP healthz 服务
- `pkg/metrics` → Prometheus 指标导出器

### 3.1 daprd — Sidecar 运行时

- **入口**：[cmd/daprd/main.go](file:///workspace/cmd/daprd/main.go) → [cmd/daprd/app/app.go](file:///workspace/cmd/daprd/app/app.go)
- **作用**：数据平面，加载组件、暴露 Dapr HTTP/gRPC API、处理服务调用、Actor、发布订阅、状态、密钥等。
- **关键标志**（[cmd/daprd/options/options.go](file:///workspace/cmd/daprd/options/options.go)）：
  - 身份与模式：`--app-id`、`--mode`（默认 `standalone`）、`--config`、`--resources-path`
  - 端口：`--dapr-http-port`（3500）、`--dapr-grpc-port`（50001）、`--dapr-internal-grpc-port`、`--dapr-public-port`、`--app-port`
  - 应用通道：`--app-protocol`（http/grpc/h2c/https/grpcs）、`--app-max-concurrency`
  - 应用健康：`--enable-app-health-check`、`--app-health-check-path`、`--app-health-probe-interval`
  - 安全/mTLS：`--enable-mtls`、`--sentry-address`、`--control-plane-trust-domain`
  - Actor/调度：`--placement-host-address`、`--scheduler-host-address`、`--scheduler-job-streams`
  - 关闭：`--dapr-graceful-shutdown-seconds`、`--dapr-block-shutdown-duration`
  - 子命令：`--version`、`--build-info`、`--wait`（等待 outbound 健康后退出）
- **启动流程**：
  1. `maxprocs.Set()` 修正容器内 GOMAXPROCS。
  2. 解析参数；处理 `--version/--build-info/--wait` 子命令。
  3. 应用日志选项，把 `dapr.contrib` logger 注入各组件 `DefaultRegistry`。
  4. 构建信号 context 与 SIGHUP 通道（支持热重载重启）。
  5. `runWithContext`：组装 `registry.NewOptions()` 链式注入 10 类组件注册表 → 创建 healthz + security provider → `concurrency.NewRunnerManager` 中等待 security handler → `runtime.FromConfig(ctx, &runtime.Config{...})` → `rt.Run(ctx)`。
- **核心依赖**：`pkg/runtime`、`pkg/runtime/registry`、`pkg/security`、`pkg/modes`、`pkg/metrics`、`pkg/healthz`、`pkg/config`、`cmd/daprd/components`（**空白导入**以触发组件 `init()` 注册）。

### 3.2 operator — K8s 控制器

- **入口**：[cmd/operator/main.go](file:///workspace/cmd/operator/main.go) → [cmd/operator/app/app.go](file:///workspace/cmd/operator/app/app.go)
- **作用**：Dapr 控制平面的 K8s 控制器，管理 Dapr 资源（Components/Configurations/Subscriptions/Resiliencies/HTTPEndpoints/MCPServers/WorkflowAccessPolicies），运行 watchdog 重启异常 Pod，为 Dapr 工作负载 reconcile Service，运行 webhook server，使用 leader election。
- **关键标志**（[cmd/operator/options/options.go](file:///workspace/cmd/operator/options/options.go)）：`--config`、`--watch-interval`、`--max-pod-restarts-per-minute`、`--disable-leader-election`、`--disable-service-reconciler`、`--watch-namespace`、`--port`（6500）、`--healthz-port`（8080）、`--webhook-server-port`（19443）、`--cache-sync-period`、`--watchdog-can-patch-pod-labels`。
- **核心依赖**：`pkg/operator`（`operator.NewOperator` → `op.Start`）、`pkg/operator/monitoring`、k8s 客户端。
- **启动**：`concurrency.NewRunnerManager(metricsExporter.Start, op.Start, healthzServer.Start).Run(ctx)`。

### 3.3 placement — Actor 放置服务

- **入口**：[cmd/placement/main.go](file:///workspace/cmd/placement/main.go) → [cmd/placement/app/app.go](file:///workspace/cmd/placement/app/app.go)
- **作用**：将 Actor 实例分布到各 daprd，使每个 Actor 类型/分区只被一个 sidecar 托管；维护一致性哈希放置表，使用 **Raft 共识**实现 HA，通过长连接 gRPC 流向 daprd 分发放置表（含 keepalive 探活）。
- **关键标志**（[cmd/placement/options/options.go](file:///workspace/cmd/placement/options/options.go)）：
  - Raft 集群：`--id`、`--initial-cluster`、`--inmem-store-enabled`、`--raft-logstore-path`
  - 网络：`--port`（50005）、`--listen-address`、`--healthz-port`（8080）
  - Actor 分布：`--replicationFactor`（100，虚拟节点数）、`--keepalive-time`（2s）、`--keepalive-timeout`（3s）、`--disseminate-timeout`（8s）、`--disseminate-coalesce-window`
  - 安全：`--tls-enabled`、`--trust-domain`、`--trust-anchors-file`、`--sentry-address`
  - 元数据：`--metadata-enabled`（在 healthz server 暴露 `/placement/state`）
- **核心依赖**：`pkg/placement`（`placement.New` → `place.Run`）、`pkg/placement/peers`、`pkg/placement/monitoring`、`pkg/security`（AppID `dapr-placement`）。
- **启动**：构建 security provider → `concurrency.NewRunnerManager(metricsExporter.Start, healthSrv.Start, secProvider.Run, <closure: placement.New + Run>)`。

### 3.4 sentry — 证书颁发机构（CA）

- **入口**：[cmd/sentry/main.go](file:///workspace/cmd/sentry/main.go) → [cmd/sentry/app/app.go](file:///workspace/cmd/sentry/app/app.go)
- **作用**：为 daprd 与控制平面服务签发 CSR，启用全网格 mTLS；可选签发 JWT token 并运行 OIDC HTTP server（暴露 JWKS 端点）；监听签发凭证文件变更并**热重载** CA server。
- **关键标志**（[cmd/sentry/options/options.go](file:///workspace/cmd/sentry/options/options.go)）：
  - `--config`、`--mode`、`--kubeconfig`、`--port`、`--listen-address`、`--healthz-port`
  - 凭证：`--issuer-credentials`、`--issuer-ca-filename`、`--issuer-certificate-filename`、`--issuer-key-filename`、`--trust-domain`
  - JWT：`--jwt-enabled`、`--jwt-key-filename`、`--jwks-filename`、`--jwt-issuer`、`--jwt-signing-algorithm`、`--jwt-ttl`
  - OIDC：`--oidc-enabled`、`--oidc-server-listen-port`（9080）、`--oidc-server-tls-enabled`、`--oidc-jwks-uri`、`--oidc-allowed-hosts`
- **核心依赖**：`pkg/sentry`（`sentry.New` → `sentry.Start`）、`pkg/sentry/config`、`pkg/sentry/server/ca/bundle`、`pkg/sentry/monitoring`、`github.com/dapr/kit/fswatcher`。
- **启动亮点**：采用"RunnerManager 嵌套"——内层 manager 跑 CA server，外层 manager 跑文件监听器；凭证变更时内层 manager 退出，外层循环重建 CA server，实现无需重启 healthz/watcher 的 CA 轮换。

### 3.5 injector — Sidecar 注入 Webhook

- **入口**：[cmd/injector/main.go](file:///workspace/cmd/injector/main.go) → [cmd/injector/app/app.go](file:///workspace/cmd/injector/app/app.go)
- **作用**：K8s Mutating Admission Webhook。当匹配选择器的 Pod 被创建时，K8s 调用 injector，它修改 Pod spec 注入 `daprd` sidecar 容器与 daprd CLI 标志；并持续把当前 Sentry 信任锚 CA bundle patch 到 `MutatingWebhookConfiguration` 以应对 CA 轮换。
- **关键标志**（[cmd/injector/options/options.go](file:///workspace/cmd/injector/options/options.go)）：`--port`（4000）、`--listen-address`、`--healthz-port`（8080）、`--kubeconfig`、`--scheduler-enabled`。其余配置（Sentry 地址、信任锚、信任域）来自 `service.GetConfig()`。
- **核心依赖**：`pkg/injector/service`（`service.NewInjector` → `inj.Run`）、`pkg/client/clientset/versioned`（Dapr CRD clientset）、`pkg/security`（AppID `dapr-injector`，**强制 RSA**——因部分云 K8s 拒绝 Ed25519 admission 证书）。
- **启动**：构建 kube/Dapr clientset → 解析允许触发注入的 controller SA UID → security provider → `NewInjector` → RunnerManager 并发跑 metrics、security、healthz、webhook 闭包、信任锚监听闭包（收到变更即重新 patch `MutatingWebhookConfiguration`）。

### 3.6 scheduler — 作业调度服务

- **入口**：[cmd/scheduler/main.go](file:///workspace/cmd/scheduler/main.go) → [cmd/scheduler/app/app.go](file:///workspace/cmd/scheduler/app/app.go)
- **作用**：Dapr 作业调度服务（2024 年新增），将调度作业存于 **etcd**（默认内嵌，或外部集群），通过 gRPC 流向 daprd 投递作业触发事件。是 Dapr 作业/提醒功能的支撑。
- **关键标志**（[cmd/scheduler/options/options.go](file:///workspace/cmd/scheduler/options/options.go)）：
  - 网络：`--port`（50006）、`--listen-address`、`--healthz-port`（8080）
  - `--override-broadcast-host-port`（NAT/分层网络下覆盖广播地址）
  - 安全：`--tls-enabled`、`--trust-domain`、`--trust-anchors-file`、`--sentry-address`、`--mode`、`--id`
  - **内嵌 etcd**（`--etcd-embed=true`）：`--etcd-initial-cluster`、`--etcd-data-dir`、`--etcd-client-port`（2379）、`--etcd-space-quota`、`--etcd-compaction-mode/retention`、`--etcd-snapshot-count`、`--etcd-max-txn-ops`（10000，为工作流扇出调高）等
  - **外部 etcd**（`--etcd-embed=false`）：`--etcd-client-endpoints`、`--etcd-client-username`、`--etcd-client-password`
  - `--workers`（2048，处理作业事件的 goroutine 数）
- **核心依赖**：`pkg/scheduler/server`（`server.New` → `server.Run`，K8s 模式额外 `server.NewController`）、`pkg/scheduler/monitoring`、`pkg/security`（AppID `dapr-scheduler`）。
- **启动**：RunnerManager 跑 healthz、metrics、security、闭包（K8s 模式建 Controller → `getServer` 工厂循环 `server.New` → `server.Run`，server 自行退出则重建）。

---

## 4. 核心运行时（pkg/runtime）

`pkg/runtime` 是 `daprd` 的核心，负责将所有子系统组装成一个可运行进程。

### 4.1 顶层文件职责

| 文件 | 职责 |
|------|------|
| [runtime.go](file:///workspace/pkg/runtime/runtime.go) | 构造、配置、运行、优雅关闭整个 sidecar；定义 `DaprRuntime` 聚合体与严格的初始化顺序 |
| [config.go](file:///workspace/pkg/runtime/config.go) | 配置边界：用户可配的 `Config`、解析后的 `internalConfig`、`FromConfig` 工厂 |
| [components.go](file:///workspace/pkg/runtime/components.go) | 组件发现与引导顺序（先 secret store，再其他组件） |
| [subscriptions.go](file:///workspace/pkg/runtime/subscriptions.go) | 加载声明式 pubsub 订阅 |
| [httpendpoints.go](file:///workspace/pkg/runtime/httpendpoints.go) | 发现、授权、入队 HTTP 端点资源 |
| [mcpservers.go](file:///workspace/pkg/runtime/mcpservers.go) | MCP（Model Context Protocol）服务器资源的发现与阻塞初始化 |
| [workflowaccesspolicy.go](file:///workspace/pkg/runtime/workflowaccesspolicy.go) | 工作流访问策略的加载、校验、编译 |
| [trace.go](file:///workspace/pkg/runtime/trace.go) | OpenTelemetry tracer provider 构造的抽象层 |
| [wait.go](file:///workspace/pkg/runtime/wait.go) | 独立工具：轮询 `v1.0/healthz/outbound` 直到 sidecar outbound 就绪 |

### 4.2 关键类型：`DaprRuntime`

定义于 [pkg/runtime/runtime.go#L95-L149](file:///workspace/pkg/runtime/runtime.go)，是所有核心子系统的聚合体。核心字段：

```go
type DaprRuntime struct {
    runtimeConfig          *internalConfig             // 解析后的内部配置
    globalConfig           *config.Configuration       // 全局 Configuration CRD
    accessControlList      *config.AccessControlList   // 解析后的 app-to-app ACL
    grpc                   *manager.Manager            // gRPC 连接管理器
    channels               *channels.Channels          // 应用通道管理
    directMessaging        invokev1.DirectMessaging    // sidecar 间调用
    actors                 actors.Interface            // Actor 运行时
    wfengine               wfengine.Interface          // 工作流引擎
    workflowAccessPolicies *workflowacl.Holder         // 编译后的工作流 ACL
    nameResolver           nr.Resolver                 // 服务发现解析器
    daprUniversal          *universal.Universal        // universal API
    daprHTTPAPI            http.API                    // HTTP API
    daprGRPCAPI            grpc.API                    // gRPC API
    operatorClient         operatorv1pb.OperatorClient // K8s operator gRPC client（standalone 下为 nil）
    jobsManager            *scheduler.Scheduler        // 作业/调度 client manager
    appHealth              *apphealth.AppHealth        // 应用健康探测
    httpMiddleware         *middlewarehttp.HTTP        // HTTP 中间件管道
    compStore              *compstore.ComponentStore   // 内存中的组件/订阅/端点状态
    pubsubAdapter          pubsub.Adapter              // 发布路径
    outbox                 outbox.Outbox               // outbox 模式
    meta                   *meta.Meta                  // 组件实例化元数据
    processor              *processor.Processor        // 组件生命周期循环
    authz                  *authorizer.Authorizer      // 资源级授权
    sec                    security.Handler            // mTLS/SPIFFE 安全 handler
    runnerCloser           *concurrency.RunnerCloserManager // 后台 goroutine + 关闭协调
    reloader               *hotreload.Reloader         // 热重载 reconciler
    resiliency             resiliency.Provider         // 弹性策略 provider
    tracerProvider         *sdktrace.TracerProvider    // 追踪 provider
    grpcAPIServer          grpc.Server
    grpcInternalServer     grpc.Server                 // 内部 sidecar-to-sidecar gRPC
    // ... 健康门控、关闭相关字段
}
```

### 4.3 关键方法

- **`newDaprRuntime`**（[runtime.go#L152-L510](file:///workspace/pkg/runtime/runtime.go)）— 构造函数：注册 proxy codec，创建 compStore、meta、operatorClient、gRPC manager、authorizer、httpMiddleware、channels、pubsubAdapter、outbox、actors、processor、reloader（K8s 用 operator，standalone 用 disk）、wfengine、jobsManager，组装 `DaprRuntime`，并向 `runnerCloser` 注册所有后台 runner（metrics、processor、reloader、actors、wfengine、jobsManager、actor callback stream、init goroutine、gRPC server closers）与 closer（组件关闭、socket 清理、gRPC manager close、stopTrace）。
- **`Run(ctx)`**（[runtime.go#L513-L544](file:///workspace/pkg/runtime/runtime.go)）— 对外入口。若设置了 `blockShutdownDuration`，覆盖父 context 为 `context.Background` 并加入优雅"阻塞关闭"例程（停止订阅/绑定，等待 block 时长或应用变为不健康）。然后委托 `runnerCloser.Run(ctx)`。
- **`initRuntime`**（[runtime.go#L690-L903](file:///workspace/pkg/runtime/runtime.go)）— 内部初始化管线（顺序敏感）：
  1. `reserveInternalGRPCServerPort`（issue #6023，组件初始化前预留内部端口）
  2. `utils.GetHostAddress` → hostAddress
  3. `setupTracing`（配置 OTel/Zipkin/stdout exporter）
  4. `initNameResolution`（服务发现解析器）
  5. `initProxy`、`initDirectMessaging`、`initPluggableComponents`
  6. `appendBuiltinSecretStore`（K8s 内置 secret store）
  7. `loadComponents` → `flushOutstandingComponents`
  8. `loadHTTPEndpoints` → `flushOutstandingHTTPEndpoints`
  9. `loadDeclarativeSubscriptions`
  10. `channels.Refresh()` + `populateSecretsConfiguration`
  11. 构建 `daprUniversal`、`daprGRPCAPI`
  12. `loadWorkflowAccessPolicies` + 安装 SIGHUP 策略重编译器
  13. `startGRPCAPIServer`、`startHTTPServer`、`startGRPCInternalServer`
  14. `initActors`
  15. `loadMCPServers` → `flushOutstandingMCPServers`（必须在 `initActors` 之后，因 MCP server 注册工作流 actor）
  16. `blockUntilAppIsReady` + 启动 `apphealth` 探测
- **`appHealthChanged`**（[runtime.go#L938-L1009](file:///workspace/pkg/runtime/runtime.go)）— `apphealth` 回调：变健康时完成首次初始化（`appHealthReady`）、启动应用订阅、启动输入 binding、订阅 outbox 主题、注册托管 actor、启动 jobs manager；变不健康时停止上述全部并注销托管 actor。
- **`ShutdownWithWait`** / **`WaitUntilShutdown`**（[runtime.go#L1316](file:///workspace/pkg/runtime/runtime.go)）— 优雅关闭入口，委托 `runnerCloser`。

### 4.4 配置类型（config.go）

- **`Config`**（[config.go#L92-L142](file:///workspace/pkg/runtime/config.go)）— 用户面对的运行时配置（即传给 daprd 的标志/env）。关键字段：`AppID`、`Mode`、`ControlPlaneAddress`、`SentryAddress`、`EnableMTLS`、`AppProtocol`、`MaxRequestSize`、`ResourcesPath`/`ComponentsPath`、各端口（字符串，后续解析）、`DaprGracefulShutdownSeconds`、`DaprBlockShutdownDuration`、`ActorsService`、`ActorsDisseminationTimeout`、`SchedulerAddress`、`SchedulerStreams`、应用健康探针参数、`UnixDomainSocket`、`DisableBuiltinK8sSecretStore`、`Metrics`、`Registry`、`Security`、`Healthz`、`DisableInitEndpoints`、`HotReloadReconcileInterval`。
- **`internalConfig`**（[config.go#L144-L182](file:///workspace/pkg/runtime/config.go)）— 内部使用的已解析、有类型的配置（端口为 int，mode 为 `modes.DaprMode` 等）。
- **`FromConfig`**（[config.go#L189-L348](file:///workspace/pkg/runtime/config.go)）— 公共构造入口：`cfg.toInternal()` → 设环境变量 → K8s 模式建 operator client → 加载全局 `config.Configuration` → `SetTracingSpecFromEnv`、`SetDefaultFeatures`、`LoadFeatures` → 初始化 metrics → 加载 resiliency 配置构建 `resiliencyConfig.Resiliency` provider → 挂载 SPIFFE 身份上下文 decorator → 解析 ACL → 调 `newDaprRuntime(...)`。
- **`toInternal`**（[config.go#L350-L570](file:///workspace/pkg/runtime/config.go)）— 把 `Config` 解析为 `internalConfig`：校验自托管 AppID、解析端口字符串（内部 gRPC 端口用 `ports.GetStablePort` 稳定随机回退）、检测端口冲突、应用默认值、解析 `AppProtocol`（含 deprecated `--app-ssl`）、校验 `DisableInitEndpoints`、拆分 `DaprAPIListenAddresses`、构建 `AppHealthConfig`。

### 4.5 关键子包

| 子包 | 职责 |
|------|------|
| `processor/` | 组件生命周期循环（bindings/pubsub/state/secret/configuration/crypto/lock/conversation/middleware/httpendpoint/mcpserver/subscription 的初始化与运行循环） |
| `compstore/` | 内存状态：组件、订阅、端点、配置、密钥存储、状态存储等的并发安全存储 |
| `hotreload/` | SIGHUP / operator 驱动的资源重协调（differ/loader/reconciler） |
| `pubsub/` | 发布适配器、流式发布、outbox、CloudEvents、批量发布/订阅、订阅管理 |
| `registry/` | 组件注册表（按类别）与 `NewOptions` 链式注入 |
| `scheduler/` | scheduler 客户端 manager |
| `wfengine/` | 工作流引擎（基于 `durabletask-go`，含 inprocess 执行器、状态、MCP 注册） |
| `mcp/` | MCP 鉴权 |
| `authorizer/` | 资源对象级授权 |
| `channels/` | 应用通道（HTTP/gRPC）管理 |
| `meta/` | 组件实例化元数据与资源辅助 |
| `subscription/` | 订阅抽象（含 bulk、resiliency） |

---

## 5. API 层（pkg/api）

`pkg/api` 实现 daprd 对外暴露的全部 Dapr API，分为三种调用形态：

```
pkg/api/
├── http/         # HTTP REST API 实现（/v1.0/...）
├── grpc/         # gRPC API 实现（dapr.proto）
├── universal/    # 与协议无关的通用业务逻辑（HTTP 与 gRPC 共享）
├── listen/       # 监听器（Unix/Windows 平台差异）
└── errors/       # API 错误分类（pubsub/scheduler/state）
```

### 5.1 设计模式：universal + 协议适配

`universal/` 包含与协议无关的核心业务逻辑（actors、conversation、crypto、jobs、lock、metadata、secrets、shutdown、state_query、subtlecrypto、workflow）。`http/` 与 `grpc/` 各自实现协议层（路由、序列化、错误码映射），调用 `universal` 完成实际工作。这避免了逻辑重复，保证 HTTP 与 gRPC 行为一致。

### 5.2 HTTP API（pkg/api/http）

| 文件 | 对应 API |
|------|---------|
| [http.go](file:///workspace/pkg/api/http/http.go) | HTTP server 主结构与 API 注册 |
| [actors.go](file:///workspace/pkg/api/http/actors.go) | Actor 调用/状态/提醒 |
| [directmessaging.go](file:///workspace/pkg/api/http/directmessaging.go) | 服务调用 |
| [config.go](file:///workspace/pkg/api/http/config.go) | 配置 API |
| [conversation.go](file:///workspace/pkg/api/http/conversation.go) | LLM 对话 |
| [crypto.go](file:///workspace/pkg/api/http/crypto.go) | 加密/解密 |
| [jobs.go](file:///workspace/pkg/api/http/jobs.go) | 作业调度 |
| [lock.go](file:///workspace/pkg/api/http/lock.go) | 分布式锁 |
| [metadata.go](file:///workspace/pkg/api/http/metadata.go) | 元数据 |
| [secrets.go](file:///workspace/pkg/api/http/secrets.go) | 密钥 |
| [healthz.go](file:///workspace/pkg/api/http/healthz.go) | 健康端点 |
| [shutdown.go](file:///workspace/pkg/api/http/shutdown.go) | 关闭 API |
| [workflow.go](file:///workspace/pkg/api/http/workflow.go) | 工作流 |
| [subtlecrypto.go](file:///workspace/pkg/api/http/subtlecrypto.go) | Subtle 加密 |
| [middlewares.go](file:///workspace/pkg/api/http/middlewares.go) | 中间件链 |
| [server.go](file:///workspace/pkg/api/http/server.go) | HTTP server 构造 |
| [errors.go](file:///workspace/pkg/api/http/errors.go) | HTTP 错误处理 |
| [universal.go](file:///workspace/pkg/api/http/universal.go) | universal 适配 |

### 5.3 gRPC API（pkg/api/grpc）

| 文件 | 对应功能 |
|------|---------|
| [grpc.go](file:///workspace/pkg/api/grpc/grpc.go) | gRPC server 主结构 |
| [server.go](file:///workspace/pkg/api/grpc/server.go) | server 构造与注册 |
| [daprinternal.go](file:///workspace/pkg/api/grpc/daprinternal.go) | 内部 sidecar-to-sidecar gRPC |
| [actorcallbacks.go](file:///workspace/pkg/api/grpc/actorcallbacks.go) | Actor 回调流 |
| [subscribe.go](file:///workspace/pkg/api/grpc/subscribe.go) | 流式订阅 |
| [endpoints.go](file:///workspace/pkg/api/grpc/endpoints.go) | 端点定义 |
| [auth.go](file:///workspace/pkg/api/grpc/auth.go) | gRPC 鉴权 |
| [config.go](file:///workspace/pkg/api/grpc/config.go) | 配置 gRPC |
| [crypto.go](file:///workspace/pkg/api/grpc/crypto.go) | 加密 gRPC |
| [workflow_acl.go](file:///workspace/pkg/api/grpc/workflow_acl.go) | 工作流 ACL |
| [stream_response_writer.go](file:///workspace/pkg/api/grpc/stream_response_writer.go) | 流式响应写入 |

### 5.4 universal（pkg/api/universal）

[universal.go](file:///workspace/pkg/api/universal/universal.go) 定义 `Universal` 结构，持有运行时引用与公共配置，被 HTTP/gRPC 层共享。其余文件按 API 域划分（actors/conversation/crypto/jobs/lock/metadata/secrets/shutdown/state_query/subtlecrypto/workflow）。

---

## 6. 支撑模块（pkg/*）

### 6.1 pkg/messaging — 服务间调用

- **文件**：[direct_messaging.go](file:///workspace/pkg/messaging/direct_messaging.go)、[grpc_proxy.go](file:///workspace/pkg/messaging/grpc_proxy.go)，子包 `method/`、`v1/`（invoke 请求/响应类型）。
- **关键类型**：`directMessaging`（实现）、`NewDirectMessagingOpts`、`NewDirectMessaging(opts) invokev1.DirectMessaging`、`remoteApp`、`Proxy` 接口、`NewProxy(opts)`。
- **职责**：服务调用底层——基于名字解析的远程 Dapr 应用直接调用（含 mTLS、弹性、转发头），以及 gRPC 透明流代理（按 callee metadata 转发未知 gRPC 方法）。

### 6.2 pkg/actors — Actor 系统

- **文件**：[actors.go](file:///workspace/pkg/actors/actors.go) 及子包 `api/`、`router/`、`table/`、`state/`、`timers/`、`reminders/`、`targets/`、`hostconfig/`、`callbackstream/`、`errors/`、`fake/`。
- **关键类型**：`Interface`（`Init`/`Run`/`Router`/`Table`/`State`/`Timers`/`Reminders`/`Placement`/`RegisterHosted` 等）、`Options`、`InitOptions`、`New(opts) Interface`、`actors`。
- **职责**：顶层 Actor 子系统运行时——装配 actor 路由、实例表、actor 状态存储、定时器、提醒、placement client、scheduler 集成，管理托管 actor 类型的注册/生命周期，使运行时可在集群间调用、停用、路由 actor 调用与提醒。

### 6.3 pkg/security & pkg/sentry — mTLS 与身份

- **pkg/security**（[security.go](file:///workspace/pkg/security/security.go) 等）：运行时侧 mTLS/身份 provider。关键类型 `Handler`、`Provider`、`Options`、SPIFFE ID 解析（`spiffe/`）、token 获取（`token.go`、`token/token.go`）、与 Sentry 交互签发 SVID（`sentry.go`）。
- **pkg/sentry**（[sentry.go](file:///workspace/pkg/sentry/sentry.go) 等）：控制平面 CA 服务。`CertificateAuthority` 接口、`New(ctx, opts)`、`Options`、`OIDCOptions`；子包 `config/`、`server/ca/`（含 kube/selfhosted 实现与校验）、`server/oidc/`、`server/validator/`、`monitoring/`。

### 6.4 pkg/resiliency — 弹性策略

- **文件**：[resiliency.go](file:///workspace/pkg/resiliency/resiliency.go)、[policy.go](file:///workspace/pkg/resiliency/policy.go)、[retry.go](file:///workspace/pkg/resiliency/retry.go)、[noop.go](file:///workspace/pkg/resiliency/noop.go)，子包 `breaker/`。
- **关键类型**：`Provider` 接口（`EndpointPolicy`/`ActorPreLockPolicy`/`ActorPostLockPolicy`/`ComponentOutboundPolicy`/`ComponentInboundPolicy`/`BuiltInPolicy` 等）、`Resiliency`（超时/重试/熔断 + per-actor & per-service 熔断缓存）、`PolicyDefinition`、`Operation[T]`、`Runner[T]`、`NewRunner[T]`、`Retry`、`CodeError`（HTTP/gRPC 状态码范围匹配）、`NoOp`。
- **职责**：封装 Dapr 弹性配置（超时、重试、熔断）供应用、actor、组件使用，返回 `PolicyDefinition` 包装操作进通用 `Runner` 执行策略，并支持按 HTTP/gRPC 状态码匹配重试条件。

### 6.5 pkg/diagnostics — 可观测性

- **文件**：[metrics.go](file:///workspace/pkg/diagnostics/metrics.go)（`InitMetrics` + 各默认监控单例）、[tracing.go](file:///workspace/pkg/diagnostics/tracing.go)（W3C trace context 传播）、各 `*_monitoring.go`（service/grpc/http/component/resiliency/workflow/errorcode）、`*_tracing.go`、`tracing_sampler.go`，子包 `consts/`、`utils/`。
- **职责**：集中可观测层——OpenCensus 指标（`InitMetrics` 初始化）、OpenTelemetry 链路追踪（W3C 传播）、各子系统监控钩子（gRPC/HTTP server、组件、弹性、工作流、actor、mTLS、错误码）。

### 6.6 pkg/components — 组件分类与版本

- **文件**：[category.go](file:///workspace/pkg/components/category.go)（`Category` 类型与常量：bindings/pubsub/secretStore/stateStore/workflow/workflowBackend/middleware/configuration/cryptoProvider/lock/nameResolution/conversation）、[versioning.go](file:///workspace/pkg/components/versioning.go)（`Versioning`、`IsInitialVersion`、`CheckDeprecated`，常量 `UnstableVersion="v0"`、`FirstStableVersion="v1"`），以及各类别 `registry.go` 与 `pluggable/`（可插拔组件发现）。
- **职责**：定义组件分类法与版本辅助，供运行时注册、查找、弃用组件实现。

### 6.7 pkg/config — 全局配置

- **文件**：[configuration.go](file:///workspace/pkg/config/configuration.go)（`Configuration`/`ConfigurationSpec`/`AccessControlList`/`Feature` 及特性开关常量如 `ActorStateTTL`/`HotReload`/`WorkflowsClusteredDeployment`/`WorkflowHistorySigning`）、`app_configuration.go`、`app_connection.go`、`acl_trie.go`，子包 `env/`、`modes/`（`kubernetes_config.go`、`standalone_config.go`）、`protocol/`。
- **职责**：持有全局运行时配置模型（Configuration CRD spec、特性开关、mTLS/ACL/tracing/metric spec、app-connection 与 pipeline spec）。

### 6.8 pkg/messages — 错误处理

- **文件**：[api_error.go](file:///workspace/pkg/messages/api_error.go)（`APIError` 结构：message、`errorcodes.ErrorCode` tag、httpCode、grpcCode；方法 `Message/Tag/HTTPCode/GRPCStatus/Error/Is/Unwrap/JSONErrorValue`）、[predefined.go](file:///workspace/pkg/messages/predefined.go)（大量预置 `APIError` 如 `ErrBadRequest`/`ErrMalformedRequest`/`ErrDirectInvoke`/`ErrSecretStoreNotFound`/`ErrActorReminderOpActorNotHosted` 等），子包 `errorcodes/`。
- **职责**：统一 `APIError` 类型（同时是 `error` 与 gRPC `status`），携带 HTTP/gRPC 码与稳定错误码 tag，以及跨所有 API 表面的预置错误实例注册表。

### 6.9 pkg/operator — K8s Operator

- **文件**：[operator.go](file:///workspace/pkg/operator/operator.go)（`Operator` 接口、`Options`、`NewOperator`、`Start`）、[watchdog.go](file:///workspace/pkg/operator/watchdog.go)（`DaprWatchdog`：定期轮询 Pod 确保 daprd 已注入，重启异常 Pod，leader 选举），子包 `api/`（gRPC server，提供 components/configurations/subscriptions/resiliencies/httpendpoints/mcpservers/workflowaccesspolicies 查询）、`cache/`、`client/`、`handlers/`、`meta/`、`monitoring/`。
- **职责**：Dapr K8s 控制平面 operator——controller-runtime manager，reconcile Dapr 资源，运行服务/webhook，watchdog 保证 sidecar 注入。

### 6.10 pkg/placement — Actor 放置

- **文件**：[placement.go](file:///workspace/pkg/placement/placement.go)（`Options`、`Placement`、`New`、`Run`、`StatePlacementTables`），子包 `hashing/consistent_hash.go`（一致性哈希）、`peers/`、`monitoring/`、`internal/leadership` + `internal/server`。
- **职责**：维护 actor 类型/实例的一致性哈希放置表，peer 间选主，向 daprd 分发放置更新（LOCK → UPDATE → UNLOCK）使 actor 调用路由到正确 host。

### 6.11 pkg/acl & pkg/scopes — 访问控制与范围

- **pkg/acl**（[acl.go](file:///workspace/pkg/acl/acl.go)）：`ParseAccessControlSpec`、`ApplyAccessControlPolicies`（按 trust domain、app 级 allow/deny、HTTP verb，基于 trie）。子包 `workflow/` 管理跨 app 工作流 caller 身份与操作授权（`Compile`、`Holder`、`CompiledPolicies`、`SetCallerIdentity` 等）。
- **pkg/scopes**（[scopes.go](file:///workspace/pkg/scopes/scopes.go)）：`GetScopedTopics`、`GetAllowedTopics`、`GetProtectedTopics`，常量 `SubscriptionScopes`/`PublishingScopes`/`AllowedTopics`/`ProtectedTopics`。解析 pubsub 组件元数据确定每 app 订阅/发布主题范围。

### 6.12 pkg/metrics、pkg/healthz、pkg/apphealth

- **pkg/metrics**（[exporter.go](file:///workspace/pkg/metrics/exporter.go)）：`Exporter` 接口、`New(opts)`、`Start(ctx)`；常量 `DefaultMetricNamespace="dapr"`。运行 Prometheus/OpenCensus 指标 HTTP 导出器。
- **pkg/healthz**（[healthz.go](file:///workspace/pkg/healthz/healthz.go)、[target.go](file:///workspace/pkg/healthz/target.go)）：`Healthz` 接口（`IsReady`/`GetUnhealthyTargets`/`AddTarget`）、`Target`（`Ready`/`NotReady`）。就绪注册表：所有子系统注册 `Target`，聚合 `IsReady()` 仅当全部就绪才为 true。子包 `server/`（HTTP healthz server）、`fake/`。
- **pkg/apphealth**（[health.go](file:///workspace/pkg/apphealth/health.go)、[status.go](file:///workspace/pkg/apphealth/status.go)）：`AppHealth`、`New(config, probeFn)`、`OnHealthChange(cb)`、`StartProbes(ctx)`、`ProbeFunction`、`ChangeCallback`、`Status`。周期性探测用户应用（通过 `ProbeFunction`）并发状态变更回调，用于门控订阅与入站流量。

### 6.13 pkg/proto — Protobuf

- [proto.go](file:///workspace/pkg/proto/proto.go) 仅有包声明；真正内容在生成的 `.pb.go`。
- 子包：`common/v1/`、`components/v1/`（bindings/pubsub/secretstore/state/common）、`internals/v1/`（apiversion/jobs/reminders/service_invocation/status + 手写 `service_invocation_additional.go`）、`operator/v1/`、`placement/v1/`、`runtime/v1/`（actors/ai/appcallback/binding/configuration/crypto/dapr/invoke/jobs/lock/metadata/pubsub/secret/state/workflow + 手写 `dapr_additional.go`、`dapr_tracing.go`）、`scheduler/v1/`、`sentry/v1/`、`workflows/v1/mcp.pb.go`。
- **职责**：所有 Dapr API 的生成 protobuf Go 类型与 gRPC 服务定义 + 少量手写辅助。

### 6.14 其他重要包

| 包 | 职责 |
|----|------|
| `pkg/apis/` | CRD 类型定义（components/configuration/httpEndpoint/mcpserver/resiliency/subscriptions[含 v2alpha1]/workflowaccesspolicy 的 v1alpha1，含 `zz_generated.deepcopy.go`） |
| `pkg/modes/` | `DaprMode` 枚举：`KubernetesMode`、`StandaloneMode` |
| `pkg/cors/` | CORS 来源常量（`DefaultAllowedOrigins`、`AllowAllOrigins`） |
| `pkg/middleware/` | 中间件抽象（`http/` 管道、`store/`） |
| `pkg/outbox/` | Outbox 模式接口（事务性发布） |
| `pkg/encryption/` | 状态加密 |
| `pkg/expr/` | 表达式求值 |
| `pkg/ports/` | `GetStablePort`（基于 key 的稳定端口分配） |
| `pkg/retry/` | 通用重试 |
| `pkg/responsewriter/` | HTTP 响应写入器抽象 |
| `pkg/sse/` | Server-Sent Events |
| `pkg/validation/` | 资源校验（如 WorkflowAccessPolicy） |
| `pkg/buildinfo/` | 版本/提交信息（构建时 ldflags 注入） |
| `pkg/internal/loader/` | 资源加载器：`disk/`（standalone）、`kubernetes/`、`validate/` |
| `pkg/injector/` | injector 实现：`annotations/`、`consts/`、`patcher/`（sidecar/services/containers/volumes/components patch）、`service/`（handler/config/metrics/pod_patch） |
| `pkg/scheduler/` | scheduler 实现：`server/`（api/server）、`client/`、`monitoring/` |

---

## 7. 组件系统（cmd/daprd/components + pkg/components）

### 7.1 组件注册目录

[cmd/daprd/components/](file:///workspace/cmd/daprd/components) 含约 141 个 `.go` 文件，是 daprd 可实例化全部构建块的**编译期注册表**。`app.go` 通过一行空白导入触发所有 `init()`：

```go
_ "github.com/dapr/dapr/cmd/daprd/components"
```

每个文件遵循统一三段式：

1. **Go build 约束**选择组件集。
2. 从 `github.com/dapr/components-contrib/<category>/<name>` 导入真实实现（上游 contrib 仓库）。
3. 从 `github.com/dapr/dapr/pkg/components/<category>` 导入对应 loader，访问包级 `DefaultRegistry`。
4. `init()` 调用 `DefaultRegistry.RegisterComponent(<factory>, "<name>")`（或 `RegisterOutputBinding`/`RegisterInputBinding`）。

### 7.2 Build Tag 系统（关键机制）

四类模式：

| Build Tag | 含义 |
|-----------|------|
| `//go:build allcomponents \|\| stablecomponents` | 同时属于 stable 与 all 集（成熟常用，如 state_redis、pubsub_kafka、bindings_http） |
| `//go:build allcomponents` | 仅属于 all 集（较不成熟或依赖重，如 bindings_apns、conversation_openai、lock_redis） |
| `//go:build allcomponents \|\| <组件专属 tag>` | 可在 stable 之外单独追加某组件（如 `crypto_localstorage`、`conversation_echo`、`state_etcd`） |
| `//go:build !(linux && arm) && allcomponents` | 平台条件排除（如 `bindings_kitex.go_disabled`，且 `.go_disabled` 扩展名使其永不编译） |

### 7.3 安全网：zz_notag.go

[zz_notag.go](file:///workspace/cmd/daprd/components/zz_notag.go) 含 `//go:build !allcomponents && !stablecomponents`，其 `init()` **panic**：

```go
func init() {
    panic("When building github.com/dapr/dapr/cmd/daprd, you must use either '-tags stablecomponents' or `-tags allcomponents`")
}
```

确保无法意外构建出零组件的 daprd；必须显式选择 `-tags stablecomponents`（精简）或 `-tags allcomponents`（全量）。

### 7.4 组件类别

通过文件名前缀与 `pkg/components/...` 对应：

- **bindings**（input/output）：Redis、Kafka、RabbitMQ、AWS S3/SQS/SNS/Kinesis/DynamoDB/SES、Azure Blob/CosmosDB/EventHubs/EventGrid/ServiceBus/StorageQueues/SignalR/OpenAI、GCP PubSub、HTTP、Cron、MQTT3、Postgres、MySQL、SMTP、Twilio、SFTP、Kubernetes、LocalStorage、WebAssembly、Zeebe、RocketMQ、KubeMQ、Cloudflare Queues、Influx、GraphQL、Dubbo、AliCloud（OSS/SLS/TableStore/DingTalk）、Huawei OBS、Postmark、Commercetools、RethinkDB、APNS 等。
- **configuration**：Redis、Postgres、Kubernetes、Azure AppConfig。
- **conversation**（LLM）：OpenAI、Anthropic、AWS Bedrock、DeepSeek、Echo、GoogleAI、HuggingFace、Mistral。
- **crypto**：Azure KeyVault、JWKS、Kubernetes Secrets、LocalStorage。
- **lock**：Redis。
- **middleware/http**：Bearer、OAuth2、OAuth2ClientCredentials、OPA、RateLimit、RouterAlias、RouterChecker、Sentinel、Uppercase、WebAssembly。
- **nameresolution**：Kubernetes、mDNS、HashiCorp Consul、AWS CloudMap、SQLite、NameFormat。
- **pubsub**：Redis、Kafka、RabbitMQ、AWS SNS/SQS、Azure EventHubs、Azure ServiceBus Queues & Topics、GCP PubSub、JetStream、MQTT3、Pulsar、RocketMQ、KubeMQ、Solace AMQP、in-memory。
- **secretstores**：Kubernetes、local env、local file、Azure KeyVault、AWS ParameterStore/SecretsManager、GCP SecretManager、HashiCorp Vault、AliCloud ParameterStore、HuaweiCloud CSMS、TencentCloud SSM。
- **state**：Redis、MySQL、Postgres、Azure CosmosDB/BlobStorage/TableStorage、AWS DynamoDB、GCP Firestore、MongoDB、Cassandra、CockroachDB、SQLServer、SQLite、etcd、Memcached、Hazelcast、Zookeeper、Couchbase、Aerospike、RavenDB、RethinkDB、Coherence、HashiCorp Consul、Cloudflare WorkersKV、AliCloud TableStore、OCI ObjectStorage、OracleDatabase、in-memory、JetStream、SPIFFE Probe。

---

## 8. 安全与 mTLS（pkg/security、pkg/sentry）

### 8.1 身份模型：SPIFFE

Dapr 使用 SPIFFE ID 标识工作负载，格式 `/ns/<namespace>/<appID>`。

- `pkg/security/spiffe/`：`Parsed` 结构、`FromGRPCContext`、`FromStrings`、`SentryID`（解析/构建 SPIFFE ID）。
- `pkg/security/security.go`：`Handler` 接口（提供 TLS 配置、当前信任锚、SVID 上下文）、`Provider` 接口（`Run`）、`Options`（SentryAddress、ControlPlaneTrustDomain、TrustAnchors、AppID、MTLSEnabled 等）。
- `pkg/security/sentry.go`：构建 SPIFFE CSR 请求函数，拨号 Sentry 签发 SVID（含重试与监控拦截器）。
- `pkg/security/token.go` / `token/token.go`：API/app token 获取、Sentry 认证（JWKS 或 K8s SA token）。

### 8.2 Sentry CA

- `pkg/sentry/sentry.go`：`CertificateAuthority` 接口、`New(ctx, opts)`、`Options`、`OIDCOptions`。
- `pkg/sentry/server/ca/`：`ca.go`、`kube.go`（K8s 模式）、`selfhosted.go`（自托管）、`validate.go`（CSR 校验）、`bundle`（JWT 签名算法默认值）。
- `pkg/sentry/server/oidc/`：OIDC HTTP server，暴露 JWKS。
- `pkg/sentry/server/validator/`：CSR validator。
- `pkg/sentry/config/`：从 Configuration 名称加载配置。

### 8.3 信任锚轮换

injector 持续监听 Sentry 信任锚变更，并通过 JSONPatch 更新 `MutatingWebhookConfiguration` 的 `caBundle`，保证 CA 轮换期间 webhook 仍可信。Sentry 自身通过 `fswatcher` 监听凭证文件并热重载 CA server。

---

## 9. 可观测性（pkg/diagnostics、pkg/metrics）

### 9.1 指标

- `pkg/metrics/exporter.go`：Prometheus/OpenCensus 指标 HTTP 导出器，默认端口 9090。
- `pkg/diagnostics/metrics.go`：`InitMetrics(meter, appID, namespace, metricSpec)` 初始化各默认监控单例。
- 监控单例：`DefaultMonitoring`（组件加载/初始化、mTLS、actor、ACL、服务调用、工作流 ACL）、`DefaultGRPCMonitoring`（server/client 字节、延迟、RPC 计数、健康探针）、`DefaultHTTPMonitoring`（请求/响应字节、延迟、计数）、`DefaultComponentMonitoring`（pubsub ingress/egress、input/output binding、state、configuration、crypto、job-trigger）、`DefaultResiliencyMonitoring`、`DefaultWorkflowMonitoring`、`DefaultErrorCodeMonitoring`。

### 9.2 链路追踪

- `pkg/diagnostics/tracing.go`：W3C trace context 传播（`SpanContextToW3CString`、`SpanContextFromW3CString`）。
- `pkg/diagnostics/tracing_sampler.go`：自定义采样器。
- `pkg/runtime/trace.go`：OpenTelemetry tracer provider 构造抽象（`tracerProviderStore` 接口、`opentelemetryTracerProviderStore` 实现、`fakeTracerProviderStore` 测试替身）。
- `pkg/runtime/runtime.go` 的 `setupTracing`：注册 stdout/Zipkin/OTel（http 或 grpc）exporter、OTel resource、Dapr 采样器，构建并存储 `tracerProvider`。

### 9.3 Grafana

仓库提供预置 dashboard：[grafana/grafana-actor-dashboard.json](file:///workspace/grafana/grafana-actor-dashboard.json)、[grafana-sidecar-dashboard.json](file:///workspace/grafana/grafana-sidecar-dashboard.json)、[grafana-system-services-dashboard.json](file:///workspace/grafana/grafana-system-services-dashboard.json)。

---

## 10. 弹性能力（pkg/resiliency）

### 10.1 三大策略

1. **超时（Timeouts）**：限制操作最长执行时间。
2. **重试（Retries）**：失败后按策略重试，支持按 HTTP/gRPC 状态码范围匹配重试条件（`CodeError`、`RetryConditionMatch`）。
3. **熔断（Circuit Breakers）**：连续失败后熔断，子包 `breaker/` 提供 `CircuitBreaker`。

### 10.2 作用域

弹性策略可作用于：
- **应用/端点**：`EndpointPolicy`（服务调用）
- **Actor**：`ActorPreLockPolicy`、`ActorPostLockPolicy`（锁前/锁后）
- **组件**：`ComponentOutboundPolicy`（出站）、`ComponentInboundPolicy`（入站）
- **内置策略**：`BuiltInPolicy`（如服务调用默认重试）

### 10.3 关键类型

- `Provider` 接口：运行时通过它获取 `PolicyDefinition`。
- `PolicyDefinition` + `Runner[T]`：泛型 Runner 把操作包装进策略执行。
- `NoOp`：旁路实现，当未配置弹性时使用。
- `LoadLocalResiliency`：从本地配置加载。
- SPIFFE 身份上下文 decorator（`SetComponentContextDecorator`）：把调用方身份注入策略上下文。

---

## 11. 依赖关系总览

### 11.1 内部模块依赖（简化）

```
cmd/daprd/app
   │
   ├─► cmd/daprd/components (空白导入，注册组件)
   │       └─► pkg/components/* (DefaultRegistry)
   │              └─► github.com/dapr/components-contrib/* (真实实现)
   │
   ├─► pkg/runtime
   │      ├─► pkg/api/{http,grpc,universal}        (API 表面)
   │      ├─► pkg/actors                            (Actor 系统)
   │      ├─► pkg/messaging                         (服务调用)
   │      ├─► pkg/security                          (mTLS)
   │      ├─► pkg/resiliency                        (弹性)
   │      ├─► pkg/diagnostics                       (可观测)
   │      ├─► pkg/components                        (组件分类/版本)
   │      ├─► pkg/config                            (全局配置)
   │      ├─► pkg/messages                          (错误)
   │      ├─► pkg/metrics, pkg/healthz, pkg/apphealth
   │      ├─► pkg/modes, pkg/cors, pkg/acl, pkg/scopes
   │      ├─► pkg/proto/*                           (生成类型)
   │      └─► pkg/runtime/{processor,compstore,hotreload,pubsub,
   │                       registry,scheduler,wfengine,mcp,
   │                       authorizer,channels,meta,subscription}
   │
   └─► pkg/security (provider) ─► pkg/sentry (CA) [运行时侧依赖控制平面签发]

cmd/operator/app ─► pkg/operator ─► pkg/client (CRD clientset), k8s client-go
cmd/placement/app ─► pkg/placement ─► pkg/security, hashicorp/raft
cmd/sentry/app ─► pkg/sentry ─► pkg/security, kit/fswatcher
cmd/injector/app ─► pkg/injector ─► pkg/client, pkg/security, k8s admission
cmd/scheduler/app ─► pkg/scheduler ─► pkg/security, etcd
```

### 11.2 关键外部依赖（[go.mod](file:///workspace/go.mod)）

| 依赖 | 用途 |
|------|------|
| `github.com/dapr/components-contrib` v1.18.1 | 所有组件实现（state/pubsub/bindings/...） |
| `github.com/dapr/kit` v0.18.2 | 共享基础库（logger/concurrency/signals/fswatcher/crypto/spiffe/ptr 等） |
| `github.com/dapr/durabletask-go` | 工作流 durable 执行核心 |
| `github.com/diagridio/go-etcd-cron` | 基于 etcd 的 cron（scheduler） |
| `go.etcd.io/etcd/*` v3.5.21 | scheduler 内嵌/外部 etcd |
| `hashicorp/raft` v1.7.3 | placement Raft 共识 |
| `google.golang.org/grpc` v1.80.0 | gRPC |
| `google.golang.org/protobuf` v1.36.11 | protobuf |
| `connectrpc.com/connect` v1.19.1 | Connect RPC |
| `k8s.io/*`（api/apimachinery/client-go/apiserver/code-generator/controller-runtime 等） | K8s 集成、CRD、controller-runtime |
| `sigs.k8s.io/controller-runtime` v0.19.0 | operator 控制器框架 |
| `sigs.k8s.io/yaml` | YAML 处理 |
| `go.opentelemetry.io/otel` v1.43.0 + exporters | 链路追踪 |
| `go.opencensus.io` v0.24.0 | 指标（legacy） |
| `contrib.go.opencensus.io/exporter/prometheus` | Prometheus 导出 |
| `github.com/prometheus/client_golang` | Prometheus 客户端 |
| `github.com/spiffe/go-spiffe/v2` v2.6.0 | SPIFFE 身份 |
| `github.com/lestrrat-go/jwx/v2` v2.1.6 | JWT/JWKS（depguard 强制用此而非 golang-jwt） |
| `github.com/cloudevents/sdk-go/v2` v2.15.2 | CloudEvents（pubsub） |
| `github.com/redis/go-redis/v9` | Redis 客户端 |
| `github.com/IBM/sarama` | Kafka 客户端 |
| `github.com/rabbitmq/amqp091-go` | RabbitMQ 客户端 |
| `github.com/jackc/pgx/v5` | Postgres 客户端 |
| `go.mongodb.org/mongo-driver` | MongoDB 客户端 |
| `modernc.org/sqlite` v1.34.5 | 纯 Go SQLite（state/nameresolution） |
| `github.com/google/cel-go` | CEL 表达式（OPA 中间件等） |
| `github.com/open-policy-agent/opa` | OPA 中间件 |
| `github.com/alibaba/sentinel-golang` | Sentinel 限流中间件 |
| `github.com/tetratelabs/wazero` | WebAssembly 运行时（middleware/binding） |
| `github.com/modelcontextprotocol/go-sdk` v1.6.0 | MCP（Model Context Protocol） |
| `github.com/tmc/langchaingo` | LangChain Go（conversation） |
| `github.com/sony/gobreaker` | 熔断器 |
| `github.com/cenkalti/backoff/v4` | 退避重试（depguard 强制 v4） |
| `github.com/spf13/pflag` | CLI 标志（daprd/placement/sentry/injector/scheduler） |
| `github.com/gorilla/mux`、`github.com/gorilla/websocket` | HTTP 路由/WebSocket |
| `github.com/go-chi/chi/v5`、`github.com/go-chi/cors` | HTTP 路由/CORS |
| `github.com/mitchellh/mapstructure` | 配置解码 |
| `go.uber.org/automaxprocs` | 容器内 GOMAXPROCS 修正 |
| `go.uber.org/ratelimit` | 速率限制 |
| `github.com/argoproj/argo-rollouts` | Argo Rollouts 支持（operator） |

> 注：[go.mod](file:///workspace/go.mod) 含 `replace` 指令处理 fork 与许可证问题；本地开发可取消注释把 components-contrib/kit/durabletask-go 指向相邻目录。

---

## 12. 构建与运行方式

### 12.1 Makefile 关键目标

[Makefile](file:///workspace/Makefile) 是顶层构建入口，参数化大量环境变量，包含子 makefile（`tools/codegen.mk`、`docker/docker.mk`、`tests/dapr_tests.mk`）。

关键变量：`BINARIES ?= daprd placement operator injector sentry scheduler`、`CGO ?= 0`（竞态测试需 1）、`DAPR_SIDECAR_FLAVOR ?= allcomponents`、`DAPR_VERSION`（默认 `edge`）、输出目录 `./dist/{GOOS}_{GOARCH}/{release|debug}/`。

| 目标 | 用途 |
|------|------|
| `make build` | 为本机 OS/arch 构建全部二进制到 `./dist/{os}_{arch}/release/` |
| `make build-linux` | 交叉编译 Linux 二进制（Docker 构建前用） |
| `make archive` / `archive-flavor` | 打包 `.tar.gz`/`.zip` |
| `make release` / `release-flavor` | `build` + `archive` |
| `make test` | 用 `gotestsum` 跑 `./pkg/... ./utils/... ./cmd/... ./tests/...` 单测 |
| `make test-race` | 跑 `-race` 竞态测试（CGO=1） |
| `make test-integration` / `test-integration-parallel` | `./tests/integration` 集成测试（30m 超时） |
| `make lint` / `lint-fix` | `golangci-lint`（需 v2.10.1），20m 超时 |
| `make check-linter` | 校验本地 golangci-lint 版本与 CI 一致 |
| `make format` | `modtidy-all` + `gofumpt` + `goimports`（local 前缀 `github.com/dapr/`） |
| `make modtidy` / `modtidy-all` | 根模块/所有 `go.mod` 跑 `go mod tidy` |
| `make check` | 一键门禁：`format` + `test` + `lint` + 干净 `git status` |
| `make init-proto` | 安装 `protoc-gen-go`、`protoc-gen-go-grpc`、`protoc-gen-connect-go` |
| `make gen-proto` | 从 `dapr/proto/*/v1/*.proto` 重新生成 Go gRPC/Connect 代码 |
| `make check-proto-version` / `check-proto-diff` | 校验 protoc 工具链版本与生成文件无漂移 |
| `make code-generate` | 用 `controller-gen` 生成 CRD 与 deep-copy（`tools/codegen.mk`） |
| `make manifest-gen` | 渲染 Helm manifest 到 `./dist/install/<release>.yaml` |
| `make docker-build` | 构建 Docker 镜像（需 `DAPR_REGISTRY`、`DAPR_TAG`） |
| `make docker-push` | 推送镜像 |
| `make docker-push-kind` | 把镜像加载进本地 kind 集群 |
| `make docker-manifest-create` | 创建并推送多架构 manifest |
| `make docker-deploy-k8s` | `helm upgrade --install` 部署 Dapr 到当前 k8s context |
| `make build-dev-container` | 构建开发容器镜像 |

`DEBUG=1` 切换到 `Dockerfile-debug`，移除 ldflags 的 `-s -w`，加 `-gcflags="all=-N -l"`，输出到 `debug/` 目录。

### 12.2 Lint 配置

[.golangci.yml](file:///workspace/.golangci.yml) 使用 golangci-lint v2 schema（Makefile 锁定 v2.10.1）。
- build tags：`unit`、`allcomponents`、`subtlecrypto`；并发 4；`tests: true`。
- `linters.default: all` 加显式禁用列表。
- **depguard** 强制规范包选择：`dapr/kit/logger`（非 logrus/labstack）、`dapr/kit/ptr`（非 k8s utils/pointer）、`lestrrat-go/jwx/v2`（非 golang-jwt）、`google.golang.org/protobuf`（非 gogo）、`gopkg.in/yaml.v3`（非 v2）、`sigs.k8s.io/yaml`（非 ghodss）、`cenkalti/backoff/v4`。
- 阈值：`lll` 120、`gocyclo`/`gocognit` 10、`funlen` 60 行/40 语句、`dupl` 100、`goconst` 最小长度 3/最小出现 5。
- 格式化器：`gofmt`(simplify)、`gofumpt`、`goimports`（`local-prefixes: github.com/dapr/`）。
- 排除路径：`pkg/proto`、生成 clientset/informers、`third_party`、`builtin`、`examples`。

### 12.3 Docker 构建

- [docker/Dockerfile](file:///workspace/docker/Dockerfile)（release）：`FROM gcr.io/distroless/static:nonroot`，复制预构建二进制，`USER 65532:65532`。镜像内不构建——必须先 `make build-linux`。
- [docker/Dockerfile-debug](file:///workspace/docker/Dockerfile-debug)：`FROM golang:1.26.5`，装 Delve 到 `/dlv`，复制二进制。`DEBUG=1` 时用。
- [docker/docker.mk](file:///workspace/docker/docker.mk)：镜像名参数化（`DAPR_RUNTIME_IMAGE_NAME`/`DAPR_PLACEMENT_IMAGE_NAME` 等）。
  - `ONLY_DAPR_IMAGE`（默认 false）：true 时构建单个"大杂烩" `dapr` 镜像含全部二进制；false 时每服务一镜像。
  - `docker-build`：本架构用 `docker build --output type=docker`；跨架构用 `docker buildx` + `tonistiigi/binfmt`，平台 `linux/arm/v7, linux/arm64/v8, linux/amd64`，tag 格式 `<tag>-<os>-<arch>`。
  - 多架构 manifest：`DOCKER_MULTI_ARCH = linux-amd64 linux-arm linux-arm64 windows-1809-amd64 windows-lsc2022-amd64`。

### 12.4 Helm Chart

[charts/dapr/Chart.yaml](file:///workspace/charts/dapr/Chart.yaml)：`apiVersion: v2`、`name: dapr`，umbrella chart 含本地子 chart 依赖：`dapr_rbac`、`dapr_operator`、`dapr_placement`、`dapr_sidecar_injector`、`dapr_sentry`、`dapr_scheduler`、`dapr_config`。即部署 Dapr 控制平面 + RBAC + 默认配置。

[charts/dapr/values.yaml](file:///workspace/charts/dapr/values.yaml) 关键键：
- `global.registry`: `ghcr.io/dapr`；`global.tag`: `edge`；`global.dnsSuffix`: `.cluster.local`；`global.logAsJson`: false；`global.imagePullPolicy`: `IfNotPresent`。
- `global.ha`: `enabled: false`、`replicaCount: 3`、`topologyKey: topology.kubernetes.io/zone`、podAntiAffinity、disruption budgets。
- `global.prometheus`: `enabled: true`、`port: 9090`。
- `global.mtls`: `enabled: true`、`workloadCertTTL: 24h`、`allowedClockSkew: 15m`、`controlPlaneTrustDomain: cluster.local`、`mountSentryVolume: true`。
- `global.actors`: `enabled: true`、`serviceName: "placement"`。
- `global.scheduler`: `enabled: true`。
- 控制平面 Pod 定制钩子：`extraVolumes`、`extraVolumeMounts`、`extraContainers`、`initContainers`（按 sentry/placement/operator/injector/scheduler 键）。
- `global.operator.watchdogCanPatchPodLabels`: false。

部署：`make docker-deploy-k8s` 跑 `helm upgrade --install dapr -n dapr-system`。

### 12.5 代码生成

两条路径：

**A. Go 侧（Makefile + tools/codegen.mk）**
- `PROTOS = operator placement sentry common runtime internals components`。
- `code-generate` 目标用 `controller-gen` v0.17.0：从 `./pkg/apis/...` 生成 CRD（`crd:crdVersions=v1`）到 `config/crd/bases`，生成 deep-copy/object 方法（含 boilerplate `./tools/boilerplate.go.txt`）。
- `protoc-gen` 目标对 `PROTOS` 跑 `protoc --go_out=plugins=grpc:.`。
- Makefile 的 `gen-proto`（现代路径）：对 `dapr/proto/*/v1/*.proto` 跑 `protoc --go_out`、`--go-grpc_out`、`--connect-go_out`（模块根 `github.com/dapr/dapr`），`require_unimplemented_servers=false`。依赖 `check-proto-version`（强制 protoc 34.1、protoc-gen-go v1.32.0、protoc-gen-go-grpc 1.3.0、protoc-gen-connect-go 1.18.1）。
- `check-proto-diff`：CI 门禁，断言 `pkg/proto/{common,internals,operator,runtime,sentry}/v1` 下生成文件无漂移。

**B. SDK 侧（tools/proto/generate.sh）**
- 下载 protoc 3.10.0 与 Java gRPC 插件，为兄弟 SDK 仓库（`../js-sdk`、`../java-sdk`、`../python-sdk`、`../dotnet-sdk`）生成客户端代码。面向 SDK 维护者，非本仓库构建。

### 12.6 构建 CLI 工具（.build-tools）

[.build-tools/main.go](file:///workspace/.build-tools/main.go) + [cmd/root.go](file:///workspace/.build-tools/cmd/root.go)：Cobra CLI 名为 `dapr-build-tools`，由 Makefile 以 `cd .build-tools; go run .` 调用。三个子命令：
- `check-linter`：解析 `.github/workflows/dapr.yml` 的 `GOLANGCILINT_VER`，比对本地 `golangci-lint --version`，不匹配退出 1。
- `e2e`：构建/推送 e2e 测试应用（`build`/`push`/`build-and-push`）。用 app 目录 SHA-256 作镜像 tag，支持 `--cache-registry`。`build-and-push` 优先 `crane.Copy` 直接拷贝（3 次重试），失败回退本地 build+push。
- `perf`：同 e2e 机制，但限定 `<appdir>/perf`。

---

## 13. 开发与贡献流程

### 13.1 环境搭建

三种方式（见 [docs/development/developing-dapr.md](file:///workspace/docs/development/developing-dapr.md)）：
1. **GitHub Codespaces**（预配置，最快）。
2. **VS Code Dev Container**（见 [.devcontainer/devcontainer.json](file:///workspace/.devcontainer/devcontainer.json)）。
3. **手动安装** Go、protoc、make、kubectl、helm、docker 等。

Dev Container 细节：
- 镜像 `ghcr.io/dapr/dapr-dev:latest`；features：sshd、github-cli、azure-cli。
- DinD 卷 + 主机 docker socket 挂载；`remoteUser: dapr`；runArgs 启用 `--cap-add=SYS_PTRACE`、`--privileged`。
- `containerEnv`: `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=ignore`。
- VS Code 扩展：markdownlint、Go、Dapr、Docker、Kubernetes。
- Go 设置：`go.buildTags="e2e,perf,conftests,unit,integration_test,certtests,allcomponents"`、`git.alwaysSignOff=true`。

### 13.2 本地构建与测试

```bash
make build                      # 输出 ./dist/{os}_{arch}/release/
make build GOOS=windows GOARCH=amd64   # 交叉编译
cd cmd/daprd && go build -tags=allcomponents -v   # 仅构建 daprd
make test                       # 单测
make check                      # 一键门禁：format + test + lint + 干净 git status
make DEBUG=1 build              # 调试构建
```

### 13.3 K8s 开发循环

```bash
export DAPR_REGISTRY=docker.io/<account>
export DAPR_TAG=dev
export ONLY_DAPR_IMAGE=true     # 单镜像快速迭代
make build-linux
make docker-build
make docker-push
kubectl create namespace dapr-system
make docker-deploy-k8s
kubectl get pod -n dapr-system  # 期望 dapr-operator/placement/sidecar-injector
```

### 13.4 调试

- `DEBUG=1` 构建产出未优化二进制到 `./dist/{os}_{arch}/debug/`，Docker 用 `Dockerfile-debug`（含 Delve）。
- Delve CLI：`dlv debug . --build-flags=--tags=allcomponents`（从 `cmd/daprd`），`break main.main`、`continue`；或 `dlv attach <PID>`。
- VS Code Go 扩展推荐；Goland 亦支持。

### 13.5 贡献

见 [CONTRIBUTING.md](file:///workspace/CONTRIBUTING.md)：
- **DCO 必需**：每次提交须 sign off（`git commit -s`），DCO-bot 在 PR 强制。
- **Issue 类型**：Bug、Discussion、Proposal、Question。提交前先搜已有 issue。
- **PR 流程**：先开 issue → fork + 分支 → 实现并写测试 → `make lint`（Go）+ `make prettier-format`（JS/JSON）→ DCO 签 off 提交 → 开 PR 等 CI + 维护者评审。
- **WIP PR**：标题前缀 `[WIP]` 并加 `do-not-merge` 标签。
- **行为准则**：Contributor Covenant（见 `dapr/community`）。

---

## 14. 关键设计模式与约定

### 14.1 模式感知加载

`pkg/runtime` 的 `components.go`、`subscriptions.go`、`httpendpoints.go`、`mcpservers.go`、`workflowaccesspolicy.go` 遵循统一形态：按 `runtimeConfig.mode` 选择 disk 或 kubernetes `loader.Loader[T]` → `Load` → 经 `authz` 过滤 → 经 `processor` 入队 → `processor.Flush` 屏障等待。

### 14.2 IgnoreErrors 约定

`initComponentBlocking` 与 `addMCPServerBlocking` 都遵守 `Spec.IgnoreErrors`：失败时若 set 则记录日志继续；否则上抛错误触发 `runnerCloser` 优雅关闭。

### 14.3 编译期组件选择

通过 build tags 在编译期决定组件集（`stablecomponents` / `allcomponents` / 单组件 tag），无运行时反射；`init()` 副作用注册，实例化为按 YAML 组件名的 map 查找。

### 14.4 RunnerManager 并发协调

所有服务用 `concurrency.RunnerManager`（或 `RunnerCloserManager`）并发运行多个 goroutine（metrics、healthz、security、主服务）并统一优雅退出。Sentry 更用嵌套 manager 实现 CA 轮换。

### 14.5 universal + 协议适配

`pkg/api/universal` 持有协议无关业务逻辑，`http/` 与 `grpc/` 仅做协议层，避免重复、保证一致性。

### 14.6 热重载

- `pkg/runtime/hotreload`：operator（K8s）或 disk（standalone）驱动的资源重协调。
- SIGHUP 信号触发 WorkflowAccessPolicy 重编译（`reconciler.WorkflowAccessPolicyOptions`）。
- Sentry `fswatcher` 监听凭证文件变更热重载 CA server。
- injector 监听信任锚变更重新 patch `MutatingWebhookConfiguration`。

### 14.7 SPIFFE 身份贯穿

弹性 provider 通过 `SetComponentContextDecorator(cfg.Security.WithSVIDContext)` 把调用方身份注入策略上下文；gRPC/HTTP server 通过 `Handler` 获取 TLS 配置；ACL 基于解析后的 SPIFFE ID 强制执行。

### 14.8 严格初始化顺序

`initRuntime` 的顺序（tracing → 名字解析 → proxy/direct messaging → 可插拔组件 → 内置 secret store → 组件[先 secret store] → HTTP 端点 → 声明式订阅 → channels refresh → secrets config → universal+grpc API → 工作流 ACL → gRPC API server → HTTP server → 内部 gRPC server → actors → MCP servers → 健康探测）保证依赖正确性，如 MCP servers 必须在 actors 之后（因 MCP server 注册工作流 actor）。

---

## 附录：快速命令速查表

| 目标 | 命令 |
|------|------|
| 构建全部二进制（本机） | `make build` |
| 交叉编译 Linux | `make build-linux` |
| 调试构建 | `make DEBUG=1 build` |
| 单测 | `make test` |
| 集成测试 | `make test-integration` |
| 竞态测试 | `make test-race` |
| Lint | `make lint`（需 golangci-lint v2.10.1） |
| 自动修复 lint | `make lint-fix` |
| 格式化代码 | `make format` |
| 完整 PR 门禁 | `make check` |
| 整理所有模块 | `make modtidy-all` |
| 安装 proto 工具链 | `make init-proto` |
| 重新生成 Go proto | `make gen-proto` |
| 重新生成 CRD/deep-copy | `make code-generate` |
| 渲染 Helm manifest | `make manifest-gen` |
| 构建 Docker 镜像 | `make docker-build`（需 `DAPR_REGISTRY`、`DAPR_TAG`） |
| 推送 Docker 镜像 | `make docker-push` |
| 加载镜像到 kind | `make docker-push-kind` |
| 多架构 manifest | `make docker-manifest-create` |
| 部署到 k8s | `make docker-deploy-k8s` |
| 构建开发容器 | `make build-dev-container` |
| 运行构建工具 CLI | `cd .build-tools && go run . <command>` |

---

> 本 Wiki 基于 `/workspace` 仓库当前磁盘状态生成。版本与提交信息见 `pkg/buildinfo`（构建时 ldflags 注入）。
