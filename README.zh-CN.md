# xRelay

> **开发分支（P2）** 原生 QUIC 已切换到 `moqt-22`，支持 SETUP 和独立请求流。当前请求返回 `NOT_SUPPORTED`，原生 QUIC 对象转发与 QUIC ↔ WebSocket 演示暂不可用。WebTransport 和 WS/WSS 仍使用 draft-14。下方 draft-14 示例适用于 `main`。

[English](README.md) | 简体中文

[![平台：Linux](https://img.shields.io/badge/platform-Linux-blue)](docs/Build.md)
[![许可证：MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

xRelay 是一个 [Media over QUIC](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-14) 转发服务。发布端可以通过原生 QUIC 发布视频 Track，订阅端通过 xRelay 的 WebSocket 适配协议接收同一条 Track。[试用 QUIC ↔ WebSocket 数据 Track 演示](docs/GettingStarted.zh-CN.md#实时数据-track-演示)

xRelay 基于 C++17 和 [xquic](https://github.com/alibaba/xquic) 构建，支持原生 QUIC、WebTransport 和 WS/WSS 接入。

**[在 Linux 上验证首次收发](docs/GettingStarted.zh-CN.md)** · [用 Docker 启动 Relay](docs/build-with-docker.md) · [查看客户端兼容性](docs/GettingStarted.zh-CN.md#客户端接入与协议版本)

## 核心能力

- **发布与订阅。** 将音频、视频或数据发布到具名 Track，xRelay 把对象转发给订阅该 Track 的客户端。
- **发现与获取。** 按 Namespace 前缀订阅可以发现已有和新发布的 Track。通过 Fetch 可以从已连接的发布端获取指定范围的对象。
- **双向业务消息。** 除了媒体对象，客户端还可以通过 xRelay 的 BIDI 扩展，在同一房间内已打开的同名通道上发送单播或广播消息。

xRelay 实现了 MoQ Transport draft-14 的部分语义。在原生 QUIC 上，互通测试覆盖与 Cloudflare `moq-rs`、`aiomoqt`、Meta `moxygen` 的控制消息交互，以及 OpenMOQ 测试套件中的对象转发用例。

## 整体架构

传输线程解析 MoQ 信令和媒体对象，QService 将事件交给应用 Reactor。xRelay 在应用 Reactor 上维护 Track 的发布订阅关系，并将对象转发给下游 Session。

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

xRelay 采用 [MIT 许可证](LICENSE)。第三方组件及其许可证见[依赖清单](docs/Dependencies.md)。
