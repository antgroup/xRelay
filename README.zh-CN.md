# xRelay

[English](README.md) | 简体中文

[![平台：Linux](https://img.shields.io/badge/platform-Linux-blue)](docs/Build.md)
[![许可证：MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

xRelay 是一个 [Media over QUIC](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-14) 转发服务，基于 C++17 和 [xquic](https://github.com/alibaba/xquic) 构建，支持原生 QUIC、WebTransport 和 WebSocket（WS/WSS）接入。

发布端和订阅端可以使用不同的传输协议收发同一条音频、视频或数据 Track。在[实时数据 Track 演示](docs/GettingStarted.zh-CN.md#实时数据-track-演示)中，原生 QUIC 客户端和 WebSocket 客户端互相订阅对方的 Track，每秒交换一次带时间戳的消息。

**[在 Linux 上验证首次收发](docs/GettingStarted.zh-CN.md)** · [用 Docker 启动 Relay](docs/build-with-docker.md) · [查看客户端兼容性](docs/GettingStarted.zh-CN.md#客户端接入与协议版本)

## 核心能力

- **发布与订阅。** 将音频、视频或数据发布到具名 Track，xRelay 把对象转发给订阅该 Track 的客户端。
- **Track 发现。** 客户端可以订阅 Namespace 前缀，发现已有和新发布的 Track。
- **对象获取。** 客户端可以通过 MoQ Fetch 从已连接的发布端获取指定范围的对象。
- **双向消息。** 在同一房间内打开同名通道的客户端可以通过 xRelay 的 BIDI 扩展发送单播或广播消息。

xRelay 实现了 MoQ Transport draft-14 的部分语义。互通测试验证了 xRelay 与 Cloudflare `moq-rs`、`aiomoqt` 和 Meta `moxygen` 的控制消息交互，并使用 OpenMOQ 测试套件验证对象转发。所有互通测试均通过原生 QUIC 进行。

## 整体架构

xRelay 将传输层 I/O 与 MoQ 路由逻辑分离。

- **QServer 和 WebSocketServer。** QServer 管理原生 QUIC 和 WebTransport 连接，WebSocketServer 管理 WS/WSS 连接。每条连接的网络 I/O 由其所属的传输线程处理。
- **QService。** QService 在应用 Reactor 上将收到的事件分发给对应的 MoQ Session，并将待发送的数据投递到连接所属的传输线程。
- **MoQ 层。** 该层管理 MoQ Session，根据 Namespace 和 Track 名称匹配发布与订阅关系，并将对象转发给下游 Session。

![xRelay 整体架构，展示信令和媒体数据在传输线程与 MoQ 层之间的收发路径](docs/xrelay-architecture.drawio.png)

## 路线图

- **升级至 MoQ Transport draft-22。** 使用独立的 MoQ 客户端验证会话建立、发布订阅和对象转发。
- **发布容器运行镜像。** 将带版本标签的 xRelay 运行镜像发布到 GitHub Container Registry（GHCR），方便用户直接用 Docker 启动。
- **公开性能基准。** 提供可复现的基准测试，记录不同订阅者数量下的对象转发吞吐和资源占用。
- **支持大规模组网。** 通过共享控制面发现发布源所在的 Relay，由多个 xRelay 节点协同转发 MoQ 对象。

## 文档

- [配置与部署](docs/GettingStarted.zh-CN.md#配置与部署)：配置监听、TLS 和访问范围。xRelay 接受未经鉴权的客户端连接，部署时应限制在可信网络范围内。
- [互通测试](tests/interop/README.zh-CN.md)：查看与其他 MoQ 实现之间的信令互通和对象转发用例。
- [传输线程](docs/TransportThreads.md)：了解连接归属、队列和事件分发。

## 参与贡献

开发和测试流程见[贡献指南](CONTRIBUTING.zh-CN.md)。如需私下反馈安全漏洞，请参阅[安全策略](SECURITY.zh-CN.md)。

## 许可证

xRelay 采用 [MIT 许可证](LICENSE)。[依赖清单](docs/Dependencies.md) 中的第三方组件保留各自的许可证。
