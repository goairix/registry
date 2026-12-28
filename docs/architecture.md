# goairix/registry 架构与多后端设计说明

## 1. 分层架构

```
                  ┌──────────────────────────────────────┐
                  │      github.com/goairix/registry     │
                  │  (Zero-dep Core Contracts & Types)   │
                  │  Registrar · Discovery · Pinger      │
                  └──────────────────┬───────────────────┘
                                     │
         ┌───────────────────────────┼───────────────────────────┐
         │                           │                           │
┌────────▼─────────┐      ┌──────────▼──────────┐     ┌──────────▼──────────┐
│  Backend Modules │      │  gRPC Resolver      │     │  Ecosystem Clients  │
│  - backend/etcd  │      │  - registry/grpc    │     │  - goairix/gateway  │
│  - backend/consul│      │                     │     │  - goairix/rpc      │
│  - backend/nacos │      │                     │     │  - goairix/app      │
│  - backend/k8s   │      │                     │     │                     │
└──────────────────┘      └─────────────────────┘     └─────────────────────┘
```

- **单向零循环依赖**：核心模块仅依赖 Go 标准库；每个后端模块与 `grpc` 适配器仅单向依赖核心模块与自身最小客户端 SDK。
- **共享 Watch 多路复用**：同一 `Backend` 上相同 `registry.Scope` 的多个订阅者共享一条底层监听连接/轮询组，最后一个订阅者关闭时自动释放底层 Watch。
- **故障容忍与缓存保留**：所有后端在首次同步失败时直接返回错误；首次同步成功后遇到注册中心抖动，通过 `Snapshot{Instances: cached, Err: err}` 上报异常并保留最后一次确认的快照，避免级联雪崩。

## 2. 四后端特性与数据模型对照

| 维度 | `backend/etcd` | `backend/consul` | `backend/nacos` | `backend/k8s` |
| --- | --- | --- | --- | --- |
| 接口支持 | `Registrar` + `Discovery` + `Pinger` | `Registrar` + `Discovery` + `Pinger` | `Registrar` + `Discovery` + `Pinger` | 仅 `Discovery` + `Pinger` |
| 外部客户端注入 | `NewWithClient(*clientv3.Client, ttl)` | `NewWithClient(*consulapi.Client, cfg)` | `NewWithClient(INamingClient, cfg)` | `NewWithClient(kubernetes.Interface, cfg)` |
| 命名空间映射 | `Scope.Namespace` -> Key 前缀（HTTP 默认 `/services/`，gRPC 默认 `/grpc/`） | `Scope.Namespace` -> Consul Enterprise Namespace（默认 `Config.Namespace`） | `Scope.Namespace` -> Nacos GroupName（默认 `Config.GroupName` / `DEFAULT_GROUP`） | `Scope.Namespace` -> K8s Namespace（默认 `Config.Namespace`） |
| 存活与摘流机制 | 租约 Lease + `KeepAliveOnce` + CAS 事务所有权保护 | Agent TTL Check + `DeregisterCriticalServiceAfter` | Ephemeral 临时实例 + `UpdateInstance(Enable)` | Pod ReadinessProbe + EndpointSlice Conditions（`Ready`/`Terminating`/`Serving`） |
| 实时推送机制 | etcd Watch Revision + 定期范围探活 | Blocking Query（`WaitIndex`）+ 全目录 8 并发 Health 池 | Nacos gRPC `Subscribe` 推送 + 目录定时刷新 | `EndpointSlice` `SharedIndexInformer` + `ResourceVersion` 空更新过滤 + 1-buffer 合并重建 |
| 状态语义 | 完整上报 `up` / `draining` / `down` | 完整上报 `up` / `draining` / `down` | 完整上报 `up` / `draining` / `down` | 完整上报 `up` / `draining` / `down` |

## 3. Kubernetes 跨命名空间隔离与注解约定

- **注解支持**（优先读取 `registry.goairix.io/*`，依次兼容 `gateway.goairix.io/*` 与 `rpc.goairix.io/*`）：
  - `registry.goairix.io/weight` / `gateway.goairix.io/weight` / `rpc.goairix.io/weight`：实例权重（正整数，默认 `1`）
  - `registry.goairix.io/version` / `gateway.goairix.io/version` / `rpc.goairix.io/version`：版本标签
- **Consul / Nacos 跨生态元数据兼容**：读侧在标准键（`version` / `env` / `weight` / `registered_at`）为空时，自动兜底解析 `goairix/rpc` 原生命名后端写入的 `rpc_version` / `rpc_env` / `rpc_weight` / `rpc_register_time`，确保混合滚动升级时无损互通。
- **双栈安全 ID**：实例 ID 包含地址与端口（`<ns>/<pod>/<addr>:<port>`），避免 IPv4/IPv6 双栈 Pod 冲突。
- **跨命名空间防劫持**：
  - 指定 `Config.Namespace` 或 `Scope.Namespace` 时，仅返回该命名空间内的服务。
  - 全集群监听且未指定命名空间时，按 `Scope.Name = "service.namespace"` 精确匹配；按裸名 `"service"` 查询仅在该服务全集群唯一存在时生效，多命名空间同名服务返回空集，防止跨租户流量劫持。

## 4. 版本发布流程（两阶段 GA 发布）

由于 `grpc` 与 `backend/*` 子模块通过 `go.mod` 显式依赖根模块 `github.com/goairix/registry`，发布新的主/次版本时必须遵循两阶段流程：

1. **Phase 1（发布核心模块）**：合并主分支后，为根模块打标并推送 `v1.0.0`，等待 GitHub Release 完成且 `proxy.golang.org` 索引生效。
2. **Phase 2（发布子模块）**：将 `grpc/go.mod` 与 `backend/{etcd,consul,nacos,k8s}/go.mod` 中的 `github.com/goairix/registry` 升级为 `v1.0.0` 并执行 `go mod tidy`，提交后依次推送 `grpc/v1.0.0`、`backend/etcd/v1.0.0`、`backend/consul/v1.0.0`、`backend/nacos/v1.0.0`、`backend/k8s/v1.0.0`。
