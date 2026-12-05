# goairix/registry

Go 服务注册与发现组件。服务就绪后发布实例，消费者按协议和服务名订阅实例列表。HTTP 请求由 gateway 选址并转发，服务间的 gRPC 请求由客户端直连目标实例。

## 模块选择

| Go 模块 | 何时引入 |
| --- | --- |
| [`github.com/goairix/registry`](./registry.go) | 发布端依赖 `Registrar`，发现端依赖 `Discovery`。核心模块仅依赖 Go 标准库。 |
| [`github.com/goairix/registry/backend/etcd`](./backend/etcd) | 使用 etcd v3 存储实例、维护租约和监听变更。一个 `Backend` 同时实现注册与发现。 |
| [`github.com/goairix/registry/grpc`](./grpc) | gRPC 客户端需要按服务名直连时引入。提供 `resolver.Builder`，把快照中的可用地址交给 gRPC-Go。 |

gateway 的 `discovery` 包直接订阅 HTTP 实例，路由匹配、负载均衡和转发都由 gateway 负责，因此无需额外的 `registry/gateway` 模块。gRPC 客户端需要适配 gRPC-Go 的解析接口，所以单独提供 `registry/grpc`。

三个模块均要求 Go 1.26.11 或更高版本，可按需安装。使用 etcd 的服务端安装第一个依赖即可，按服务名直连的 gRPC 客户端再安装第二个。

```sh
go get github.com/goairix/registry/backend/etcd
go get github.com/goairix/registry/grpc
```

三个模块独立发布，Git 标签分别为 `vX.Y.Z`（核心）、`backend/etcd/vX.Y.Z`（etcd 后端）和 `grpc/vX.Y.Z`（gRPC 适配器）。

## 注册一个服务实例

应用启动时创建并复用 etcd 后端。连接地址、认证和 TLS 参数通过 `clientv3.Config` 传入，第二个参数是实例租约的 TTL。

```go
import (
	"context"
	"time"

	"github.com/goairix/registry"
	registryetcd "github.com/goairix/registry/backend/etcd"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func openRegistry(cfg clientv3.Config) (*registryetcd.Backend, error) {
	return registryetcd.New(cfg, 10*time.Second)
}

func publishOrders(ctx context.Context, registrar registry.Registrar, id, address string) (registry.Registration, error) {
	return registrar.Register(ctx, registry.Instance{
		Scope:   registry.Scope{Protocol: registry.HTTP, Name: "orders"},
		ID:      id,
		Address: address,
		Weight:  1,
	})
}
```

在 handler 已绑定、监听器首次进入 `Accept` 后调用 `publishOrders`。`id` 应能区分同一服务的各个实例，`address` 填消费者可达的 `host:port`。同时提供 gRPC 的服务在其监听器就绪后，以 `registry.GRPC` 和对应地址单独注册，并持有各自的句柄。

首次写入成功后，即使启动上下文结束，句柄也会持续续租。正常停机时，先用有超时的清理上下文调用 `Registration.Revoke(ctx)` 摘除实例，再排空请求并关闭监听器。单独调用 `Stop()` 只停止续租和重试，记录会保留至租约到期。使用结束后调用 `Backend.Close()`，或用 `Backend.Shutdown(ctx)` 指定清理时限。

## gateway 如何发现 HTTP 服务

gateway 调用 `Discovery.Subscribe(ctx, registry.Scope{Protocol: registry.HTTP})` 订阅整个 HTTP 命名空间。只关心订单服务的消费者可以在同一个 `Scope` 中指定 `Name: "orders"`。

先读取 `Subscription.Initial()`，再从 `Updates()` 接收完整实例快照，用完调用 `Close()`。收到确认的空集合时应摘除所有旧实例。若 `Snapshot.Err` 非空，非 nil 的 `Instances` 是最近一次确认的集合，可能为空。若此时 `Instances` 为 nil，则保留消费者已有的实例列表。

## gRPC 客户端如何直连

假设服务端以 `registry.GRPC` 和发现名 `orders` 发布。把 resolver 安装到当前连接，生成的业务客户端即可复用这个连接调用服务。

```go
import (
	"github.com/goairix/registry"
	registrygrpc "github.com/goairix/registry/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func dialOrders(discovery registry.Discovery, creds credentials.TransportCredentials) (*grpc.ClientConn, error) {
	builder := registrygrpc.NewBuilder(discovery, "", nil)
	return grpc.NewClient("goairix:///orders",
		grpc.WithResolvers(builder),
		grpc.WithTransportCredentials(creds),
	)
}
```

`orders` 必须与发布端的发现名一致，protobuf 服务名由生成的客户端决定。resolver 将状态为 `up` 的实例交给 gRPC。示例使用默认命名空间。如需使用 `goairix/rpc` 的加权轮询，从 `github.com/goairix/rpc/endpoint` 引入 `endpoint.WithEndpointWeight`，将它作为 `NewBuilder` 的第三个参数传入，并在客户端启用加权轮询策略。用完先关闭 `ClientConn`，再关闭后端。

## etcd 存储与兼容

| 协议 | 默认 key 示例 | 兼容的实例格式 |
| --- | --- | --- |
| HTTP | `/services/orders/instance-1` | gateway SDK 使用的 `host`、`port`、`metadata` 等字段 |
| gRPC | `/grpc/orders/instance-1` | rpc 使用的 `address`、`weight`、`properties` 等字段 |

滚动升级时，沿用已有的发现名和命名空间。例如原 gRPC 前缀为 `/app/`，发布端的 `Scope.Namespace` 和客户端 `NewBuilder` 的第二个参数都应填 `/app/`。同一 etcd 集群的 HTTP 与 gRPC 前缀要避免相同或互相嵌套，可在启动时用 `registryetcd.ValidatePrefixes(httpPrefix, grpcPrefix)` 检查。
