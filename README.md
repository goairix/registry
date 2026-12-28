# goairix/registry

GoAirix 生态统一的服务注册与发现组件。服务就绪后发布实例，消费者按协议与服务名订阅实时快照；HTTP 流量由 `goairix/gateway` 选址转发，服务间 gRPC 调用由 `goairix/rpc` 或原生 gRPC 客户端直连。

## 模块矩阵

核心包保持**零第三方依赖**，所有注册中心后端与 gRPC 适配层按独立 Go 子模块发布，按需引入，避免依赖膨胀：

| Go 模块 | 能力 | 底层依赖 | 发布标签 |
| --- | --- | --- | --- |
| [`github.com/goairix/registry`](./registry.go) | 核心接口、常量与哨兵错误（`Registrar` / `Discovery` / `Pinger`） | 仅 Go 标准库 | `vX.Y.Z` |
| [`github.com/goairix/registry/backend/etcd`](./backend/etcd) | etcd v3 注册 + 发现 + 租约续期 + Watch 共享订阅 | `etcd/client/v3 v3.7.x` | `backend/etcd/vX.Y.Z` |
| [`github.com/goairix/registry/backend/consul`](./backend/consul) | Consul 注册 + TTL 心跳 + Blocking Query 发现 | `hashicorp/consul/api v1.35.x` | `backend/consul/vX.Y.Z` |
| [`github.com/goairix/registry/backend/nacos`](./backend/nacos) | Nacos v2/v3 注册 + 探活 + Subscribe 推送发现 | `nacos-sdk-go/v2 v2.3.x` | `backend/nacos/vX.Y.Z` |
| [`github.com/goairix/registry/backend/k8s`](./backend/k8s) | Kubernetes EndpointSlice **只读发现**（仅实现 `Discovery` / `Pinger`） | `k8s.io/client-go v0.37.x` | `backend/k8s/vX.Y.Z` |
| [`github.com/goairix/registry/grpc`](./grpc) | 将任意 `registry.Discovery` 适配为 gRPC-Go `resolver.Builder` | `google.golang.org/grpc` | `grpc/vX.Y.Z` |

> **Kubernetes 后端设计说明**：在 K8s 中，Pod 注册、就绪与摘流由 kubelet readinessProbe 和 EndpointSlice Controller 原生托管，因此 `backend/k8s` 仅实现 `registry.Discovery` 与 `registry.Pinger`，编译期即阻止误调用 `Register`。

## 安装

按实际选用的注册中心按需安装对应子模块：

```sh
# 选用 etcd
go get github.com/goairix/registry/backend/etcd@v1.0.0

# 选用 Consul
go get github.com/goairix/registry/backend/consul@v1.0.0

# 选用 Nacos
go get github.com/goairix/registry/backend/nacos@v1.0.0

# 选用 Kubernetes EndpointSlice（只读发现）
go get github.com/goairix/registry/backend/k8s@v1.0.0

# gRPC 客户端直连适配
go get github.com/goairix/registry/grpc@v1.0.0
```

## 快速上手

### 1. 注册一个服务实例（以 etcd / Consul / Nacos 为例）

应用启动并在监听器就绪后调用 `Register`：

```go
package main

import (
	"context"
	"time"

	"github.com/goairix/registry"
	registryetcd "github.com/goairix/registry/backend/etcd"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func publishOrders(ctx context.Context, registrar registry.Registrar, id, address string) (registry.Registration, error) {
	return registrar.Register(ctx, registry.Instance{
		Scope:   registry.Scope{Protocol: registry.HTTP, Name: "orders"},
		ID:      id,
		Address: address,
		Weight:  1,
		Status:  registry.StatusUp,
	})
}

func openEtcd(cfg clientv3.Config) (*registryetcd.Backend, error) {
	return registryetcd.New(cfg, 10*time.Second)
}
```

- 首次写入成功后，即使注册上下文结束，句柄也会持续后台续租/心跳。
- 可通过 `registry.WithHealthCheck(probe, interval)` 配置业务探活，故障时自动摘流，恢复后自动重新上线；探活回调在独立协程运行，允许安全调用 `Close()`。
- 优雅停机时，先调用 `Update` 置为 `registry.StatusDraining` 或直接调用 `Revoke(ctx)` 摘除实例，最后调用 `Backend.Shutdown(ctx)` / `Backend.Close()`。

### 2. 订阅服务快照（gateway / 自定义消费者）

```go
// 订阅整个 HTTP 命名空间（gateway 用法）
sub, err := discovery.Subscribe(ctx, registry.Scope{Protocol: registry.HTTP})

// 或仅订阅单个服务
sub, err := discovery.Subscribe(ctx, registry.Scope{Protocol: registry.HTTP, Name: "orders"})
defer sub.Close()

initial := sub.Initial()
for snap := range sub.Updates() {
	if snap.Err != nil && snap.Instances == nil {
		// 后端不可用且无缓存快照，保留消费者现有实例集
		continue
	}
	// snap.Instances 为完整有序快照；消费端按 inst.Status == registry.StatusUp 过滤可路由实例
}
```

### 3. 配合 `goairix/rpc` 实现 gRPC 服务间直连

```go
builder := registrygrpc.NewBuilder(source, "/grpc/", endpoint.WithEndpointWeight)
sd := rpc.NewServiceDiscovery(builder)
conn, err := sd.ServiceConn("orders",
	rpc.WithServiceDiscoveryLB(rpc.WeightedRoundRobin),
	rpc.WithServiceDiscoveryBreaker(breaker.NewCircuitBreaker()),
	rpc.WithServiceDiscoveryRetry(retry.DefaultRetryPolicy),
)
```

更多架构细节、四后端数据映射与选型指南，见 [docs/architecture.md](./docs/architecture.md)。
