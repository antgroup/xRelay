# xRelay 快速入门

[English](GettingStarted.md) | 简体中文

在本机启动一个 Relay，让 Alice 和 Bob 两个客户端通过原生 QUIC 接入。每个客户端每秒发送一条问候消息，并在自己的终端显示对方发来的消息。

## 环境准备

在同一台 Linux 机器上准备三个终端。推荐使用 Ubuntu 24.04 LTS（x86_64），与项目的 CI 环境一致。

在 Ubuntu 或 Debian 上运行以下命令，安装构建工具、OpenSSL 和[示例客户端](../examples/data-track.js)所需的 Node.js。如果在容器中以 root 用户运行，请省略 `sudo`。

```bash
sudo apt-get update
sudo apt-get install build-essential cmake git perl patch openssl python3 iproute2 nodejs
```

## 构建 xRelay

在**终端 1** 中克隆仓库并构建 xRelay。如果已有本地仓库，直接在仓库根目录运行 `./build.sh` 即可。

```bash
git clone https://github.com/antgroup/xRelay.git
cd xRelay
./build.sh
```

脚本会拉取仓库指定版本的子模块，构建 Relay 和示例客户端使用的原生 QUIC 辅助程序。

## 启动 Relay

在**终端 1** 中生成用于本地测试的自签名证书，然后启动 Relay。如果已有有效证书和私钥，脚本会复用它们。

```bash
./scripts/make_cert.sh
cd build
./relay --config ../etc/relay_example.cfg
```

使用[示例配置](../etc/relay_example.cfg)时，Relay 监听 `127.0.0.1:8800`（UDP）。请保持 Relay 运行。

## 用两个 QUIC 客户端互发消息

在 `xRelay` 仓库根目录打开**终端 2 和终端 3**。两个客户端可以按任意顺序启动。

### 启动 Alice

在**终端 2** 中运行 Alice 的客户端。即使 Bob 还没接入，也能看到 `sent` 输出。

```bash
node examples/data-track.js quic alice
```

### 启动 Bob

在**终端 3** 中运行 Bob 的客户端。

```bash
node examples/data-track.js quic bob
```

### 查看收发结果

两端都连上后，对照一个终端的 `sent` 和另一个终端对应的 `received`。同一条消息的组号、对象 ID、时间戳和正文应一致。

**Alice 的终端**

```text
sent group=3 object=0 "2026-12-21T04:50:04.919Z Hello from alice"
received group=2 object=0 "2026-12-21T04:50:05.888Z Hello from bob"
```

**Bob 的终端**

```text
received group=3 object=0 "2026-12-21T04:50:04.919Z Hello from alice"
sent group=2 object=0 "2026-12-21T04:50:05.888Z Hello from bob"
```

在这个示例中，每条问候消息都是一个 MoQ 对象，单独占用一个组。两个客户端各自从 1 开始为组编号，对象 ID 始终为 0。后加入的客户端只会收到订阅生效后的新消息，因此第一条 `received` 的组号可能大于 1。

演示结束后，在两个客户端终端分别按 Ctrl+C 退出，再到终端 1 按 Ctrl+C 停止 Relay。

## 工作原理

命名空间和 Track 名称共同标识一条 Track。本示例用 `demo/alice/data` 表示命名空间 `["demo", "alice"]` 下名为 `data` 的 Track。

| 客户端 | 发布的 Track | 订阅前缀 | 接受的 Track |
| --- | --- | --- | --- |
| Alice | `demo/alice/data` | `demo/bob` | `demo/bob/data` |
| Bob | `demo/bob/data` | `demo/alice` | `demo/alice/data` |

Alice 先连接到 xRelay。她用 [`SUBSCRIBE_TRACKS`](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.6) 订阅 `demo/bob` 下的 Track，随后发布 `demo/alice/data` 并开始发送问候消息。

Bob 连接到 xRelay 后，订阅 `demo/alice` 下的 Track。xRelay 回复 `REQUEST_OK` 确认请求后，图中 `par` 框内的两个流程可以并行执行。

- **Bob 向 Alice 发送数据。** Bob 发布自己的 Track 时，xRelay 向 Alice 发送 `PUBLISH demo/bob/data`。
- **Alice 向 Bob 发送数据。** Alice 的 Track 已经存在，因此 xRelay 向 Bob 发送 `PUBLISH demo/alice/data`。

示例客户端收到 `PUBLISH` 后，回复 `REQUEST_OK` 接受对方的 `data` Track，无需另发 `SUBSCRIBE`。随后，xRelay 开始转发这条 Track 上的新消息。

```mermaid
sequenceDiagram
    participant A as Alice
    participant R as xRelay
    participant B as Bob

    A->>R: SUBSCRIBE_TRACKS demo/bob
    R-->>A: REQUEST_OK
    A->>R: PUBLISH demo/alice/data
    R-->>A: REQUEST_OK

    B->>R: SUBSCRIBE_TRACKS demo/alice
    R-->>B: REQUEST_OK

    par Bob 向 Alice 发送数据
        B->>R: PUBLISH demo/bob/data
        R->>A: PUBLISH demo/bob/data
        R-->>B: REQUEST_OK
        A-->>R: REQUEST_OK<br/>（Alice 接受 Bob 的 Track）
        B->>R: Hello from bob (组号 2)
        R->>A: Hello from bob (组号 2)
    and Alice 向 Bob 发送数据
        R->>B: PUBLISH demo/alice/data
        B-->>R: REQUEST_OK<br/>（Bob 接受 Alice 的 Track）
        A->>R: Hello from alice (组号 3)
        R->>B: Hello from alice (组号 3)
    end
```

## 下一步

- [接入自己的客户端](Clients.md)，了解原生 QUIC、WebTransport、Track 发现、Fetch 和 BIDI。
- [试用 WebSocket 备用接入](WebSocket.md)，让原生 QUIC 客户端与 WSS 客户端互发消息。
- [配置并部署 xRelay](Configuration.md)。
- [使用 Docker 构建并运行 xRelay](build-with-docker.md)。
- [验证音频、视频和数据对象转发](../tests/integration/README.md)。
- [测试与其他 MoQ 实现的互通性](../tests/interop/README.zh-CN.md)。
