# xRelay

[English](README.md) | 简体中文

[![平台：Linux](https://img.shields.io/badge/platform-Linux-blue)](docs/Build.md)
[![许可证：MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

xRelay 是一个 [Media over QUIC](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-22) 转发服务，基于 C++17 和 [xquic](https://github.com/alibaba/xquic) 构建，支持原生 QUIC、WebTransport 和 WebSocket（WS/WSS）接入。

## 快速入门

按照[入门指南](docs/GettingStarted.zh-CN.md)在 Linux 上安装依赖、构建并启动 xRelay，再用两个原生 QUIC 客户端完成首次发布与订阅。

## 核心能力

- **发布与订阅。** 发布端通过指定名称的 Track 发布音频、视频或数据。xRelay 将对象转发给订阅该 Track 的客户端。
- **Track 发现。** 客户端可以订阅 Namespace 前缀，发现该前缀下已有及后续发布的 Track。
- **对象获取。** 客户端可以通过 MoQ Fetch 从已连接的发布端获取指定范围的对象。
- **双向消息。** 在同一房间内打开同名通道的客户端可以通过 xRelay 的 BIDI 扩展发送单播或广播消息。

xRelay 支持 MoQ Transport draft-22 的部分语义。[互通测试](tests/interop/README.zh-CN.md)使用 `aiomoqt` 验证原生 QUIC 和 WebTransport 下的会话建立、命名空间发现、发布订阅和对象转发。此外，xRelay 还通过原生 QUIC 与 `moq-go`、OpenMOQ 的 `moqx` 和 Meta 的 `moxygen` 进行互通测试。独立的集成测试负责验证 xRelay 的 WS/WSS 适配协议。

## 互通情况

[Draft-22 互通矩阵](docs/Interoperability.zh-CN.md)按客户端和传输协议列出测试结果、已知限制和本地复现步骤。

## 整体架构

xRelay 将网络 I/O 与 MoQ 路由逻辑分离。传输线程负责收发数据、解析 MoQ 信令和媒体对象，并通过 Transport 将事件投递到应用 Reactor。MoQ 层在这里维护 Track 的发布订阅关系，并将媒体对象转发给相应的下游 Session。

- **QuicServer 和 WebSocketServer。** QuicServer 管理原生 QUIC 和 WebTransport 连接，WebSocketServer 管理 WS/WSS 连接。
- **Transport。** Transport 在应用 Reactor 上将收到的事件分发给对应的 MoQ Session，并将待发送的数据投递到连接所属的传输线程。
- **MoQ 层。** 管理 MoQ Session，根据 Namespace 和 Track 名称将订阅请求与已发布的 Track 匹配。

![xRelay 整体架构，展示信令和媒体数据在传输线程与 MoQ 层之间的收发路径](docs/xrelay-architecture.drawio.png)

## 路线图

- **发布容器镜像。** 将带版本标签的 xRelay 镜像发布到 GitHub Container Registry（GHCR），方便用户直接用 Docker 启动 xRelay。
- **支持大规模组网。** 通过共享控制面发现发布源所在的 Relay，由多个 xRelay 节点协同转发 MoQ 对象。

## 文档

**协议与传输**

- [查看 xRelay 支持的 MoQ 功能及限制](docs/Protocol.md)
- [在原生 QUIC 和 WebTransport 都不可用时使用 WebSocket](docs/WebSocket.md)

**部署**

- [配置监听地址和 TLS](docs/Configuration.md)
- [使用 Docker 构建并运行 xRelay](docs/build-with-docker.md)

**测试**

- [查看原生 QUIC 转发性能和复现步骤](docs/Performance.zh-CN.md)
- [使用自带客户端验证对象转发](tests/integration/README.md)
- [与其他 MoQ 实现进行互通测试](tests/interop/README.zh-CN.md)

**开发**

- [在 Linux 上构建 xRelay 并运行测试](docs/Build.md)
- [了解传输线程如何将事件分发给应用 Reactor](docs/TransportThreads.md)

## 参与贡献

开发和测试流程见[贡献指南](CONTRIBUTING.zh-CN.md)。如需私下反馈安全漏洞，请参阅[安全策略](SECURITY.zh-CN.md)。

## 许可证

xRelay 采用 [MIT 许可证](LICENSE)。[依赖清单](docs/Dependencies.md) 中的第三方组件保留各自的许可证。
