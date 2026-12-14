# xRelay 快速入门

[English](GettingStarted.md) | 简体中文

在 Linux 上启动 xRelay，然后用仓库自带的客户端验证音频、视频和数据 Track 的收发。请从 Git 工作区运行命令，以便构建脚本取得固定版本的子模块。

## 构建、启动和验证

从 Git 检出在 Linux 上构建，要求 C++17 编译器。测试命令需要 CMake 和 CTest 3.21 或更新版本。Ubuntu 和 Debian 可通过以下命令安装开发包。

```bash
sudo apt-get install build-essential cmake git perl patch openssl python3 iproute2
```

克隆仓库并进入项目目录。

```bash
git clone https://github.com/antgroup/xRelay.git
cd xRelay
```

在仓库根目录运行以下命令，构建 xRelay、生成本地测试证书，然后启动 Relay。示例配置使原生 QUIC 和 WebTransport 监听 `127.0.0.1:8800`，WS/WSS 关闭。

```bash
./build.sh
./scripts/make_cert.sh
cd build
./relay --config ../etc/relay_example.cfg
```

`scripts/make_cert.sh` 为本地测试生成短期自签名证书，已有证书和私钥会复用。另开一个终端，在仓库根目录验证两种传输的发布订阅收发。

```bash
RELAY_INTEGRATION_SERVER_PORT=8800 ./run_tests.sh integration
```


集成测试的日志保存在 `build_test_result/integration`。完成后，在运行 Relay 的终端按 Ctrl+C 停止服务。

## 实时数据 Track 演示

两个客户端各发布一条 Data Track，同时订阅对方的 Track。原生 QUIC 端在 `demo/quic/data` 上发送 UTC 时间和 `this is quic client`，WebSocket 端在 `demo/ws/data` 上发送 UTC 时间和 `this is ws client`。两端每秒发送一次。需要上面的 Linux 构建和 Node.js 22。

先停止上面启动的 Relay，在其终端的 `build/` 目录重新启动并开启 WSS：

```bash
../scripts/make_cert.sh
./relay --config ../etc/relay_example.cfg --wsPort 8801
```

在仓库根目录打开两个客户端终端，启动顺序任意。在一个终端运行 QUIC 端：

```bash
node examples/data-track.js quic
```

在另一个终端运行 WSS 端，并信任上面生成的本地测试证书：

```bash
NODE_EXTRA_CA_CERTS="$PWD/cert/certificate.pem" node examples/data-track.js ws
```

两端连上后，每个终端都会显示自己的 `sent` 和对方的 `received`。对照两个终端，同一对象的 group 编号、时间戳和正文一致。按 Ctrl+C 退出各进程。

## 验证 QUIC 与 WebSocket 双向转发

在 Linux 上完成上面的构建，安装 Node.js 22，并确保 `node` 指向该版本。在仓库根目录运行以下命令。脚本会启动独立的本地 Relay 并生成临时证书，无需手动开启示例配置中的 WS/WSS 监听。

```bash
python3 tests/integration/transport/RunTransportIntegration.py
```

脚本分别检查 QUIC → WS、WS → QUIC、QUIC → WSS 和 WSS → QUIC。每个方向成功时会输出 `PASS`，完整结果保存在脚本打印的报告目录中的 `result.json`。

## 启动参数与订阅顺序

`relay` 接受 `--config <文件>`、`--ip <UDP 监听地址>`、`--port <UDP 端口>`、`--wsPort <TCP 端口>` 和 `--relayId <本机日志标识>`。配置中的证书和日志相对路径以进程工作目录为基准。
`--port` 和 `--wsPort` 接受 `0..65535` 的整数，`0` 禁用对应监听。参数缺失、格式错误或越界时以退出码 `2` 拒绝启动。

Standalone、Relative Joining 和 Absolute Joining Fetch 均从连接到当前 Relay 的发布端获取对象。xRelay 不缓存对象。

响应 Relay 发起的 Fetch 时，须沿用 Relay 提供的请求 ID。只有发起 Fetch 的一端可以取消该请求。

具体 Track 的基础用例先等待发布成功再订阅。Namespace 可以先订阅，等待后续发布。如果 Relay 尚无该 Track 的发布者，会先尝试宣告了精确 Namespace 的发布者。没有精确匹配时才查找匹配的前缀。所有候选都失败后，Relay 拒绝订阅。Fetch 要求 Relay 已知该 Track 的发布者。

## 客户端接入与协议版本

首版（`0.1.0`）的三种接入方式均协商 [MOQT draft-14](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-14)。客户端须在 `CLIENT_SETUP` 中提供版本 `0xff00000e`。Relay 会忽略无法识别的 SETUP 参数。

xRelay 实现了 draft-14 的部分语义。已知缺项包括 `TRACK_STATUS`、授权令牌处理、按 Request ID 额度限制新请求，以及按订阅者指定的位置范围过滤对象。

下表使用示例配置中的 UDP 端口和 WebSocket 路径，TCP `8801` 是显式启用时的示例端口。

| 接入方式 | 连接地址和启动配置 | 推荐测试客户端与已验证范围 |
| --- | --- | --- |
| 原生 QUIC | `moqt://<host>:8800`，使用 UDP，ALPN 为 `moq-00`。通过 `QServer.listenAddress` 和 `QServer.listenPort` 配置，也可用 `--ip` 和 `--port` 指定。 | 优先使用仓库自带的 draft-14 `stress_pubsub_client`。冒烟测试检查音频、视频和 Data 对象的序号及每个字节。原生 QUIC 互通套件还覆盖固定 draft-14 版本的 Cloudflare `moq-rs`、`aiomoqt`、Meta `moxygen` 控制面互通，以及 OpenMOQ 测试工具的对象转发用例。 |
| WebTransport | `https://<host>:8800/moq`，通过 `h3` 使用 HTTP/3 extended CONNECT，与原生 QUIC 共用 UDP 监听及 TLS 配置。`/moq` 是冒烟客户端使用的路径。 | 仓库自带的 draft-14 `stress_pubsub_client -w` 校验 Stream 对象和 Datagram 载荷。Chrome 157 已验证 CONNECT、MoQ draft-14 SETUP 和会话关闭。 |
| WS/WSS | 通过 `--wsPort 8801` 启用 `wss://127.0.0.1:8801/ws`。本地测试可设置 `WebSocket.tls = false` 使用 `ws://`。 | 使用仓库自带的 draft-14 [JavaScript 测试客户端](../tests/integration/transport/WebSocketMoqClient.js)，联调脚本使用 Node.js 22。已验证 WS、WSS 各自与原生 QUIC 双向转发媒体、Datagram、Namespace、Fetch 和 BIDI。 |

WS 和 WSS 要求客户端声明 `xlink-moq14-wss-v1` 子协议。这是 xRelay 的 WebSocket 适配约定。每条 WebSocket 消息携带一个二进制封装，使用逻辑流 ID 承载控制和对象数据，并用独立消息表示 FIN 和重置。MoQ Datagram 也通过同一条可靠 TCP 连接以二进制消息传输。发送对象或 Datagram 前先完成 MOQT SETUP。WS/WSS 客户端需要实现这套映射，具体见 [二进制编解码实现](../src/quic_server/websocket/WebSocketCodec.cpp)。

首版固定 draft-14，以沿用现有 Relay 的协议基线，并复用可重复运行的独立实现互通测试。首版外部对接目标为 [互通配置](../tests/interop/docker-compose.yml) 中固定的 draft-14 客户端构建。后续计划选择目标客户端共同支持的草案，按接入方式验证 SETUP、发布订阅和对象转发，再在发布说明中列明支持的草案、客户端构建和接入方式。只提供更新草案的客户端无法与 `0.1.0` 完成 MOQT SETUP。

## BIDI 消息路由

通过 xRelay 的 BIDI 扩展实现双向业务消息路由。单播和广播都只投递到同房间、同名且已打开的通道。同一连接的成员名由首个成功打开的通道确定。BIDI Namespace 至少两段，最后一段是成员名，前面的段组成房间路径，例如 `room/alice` 或 `tenant/app/room/alice`。

## 配置与部署

客户端直连，无需票据即可完成 MoQ SETUP。服务不提供客户端鉴权或 Relay 级联。Namespace、Track 和 BIDI 成员名仅用于路由，部署时应限制网络访问。

样例：[etc/relay_example.cfg](../etc/relay_example.cfg)。

| 分组 | 配置项 | 作用 |
| --- | --- | --- |
| QServer | listenAddress / listenPort | 原生 QUIC 和 WebTransport 共用的 UDP 监听地址、端口 |
| QServer | certFile / certKey | TLS 证书和私钥路径 |
| WebSocket | listenAddress / listenPort / path | TCP 监听地址、端口和 Upgrade 路径。端口为 `0` 时禁用 WS/WSS。示例绑定 `127.0.0.1`，路径为 `/ws`。 |
| WebSocket | tls | `true`（示例默认值）启用 WSS 并使用 `QServer.certFile` 和 `QServer.certKey`，`false` 启用明文 WS。 |
| WebSocket | allowedOrigins | 精确匹配的 HTTP Origin 列表，空列表允许任意 Origin。 |
| Relay | relayId | 本机日志标识 |
| Relay | logDir / logKeepTime / logMaxCount | 本地日志目录及清理策略 |
| Relay | logRelayLevel / logXquicLevel | 日志级别 |
| Relay | maxConnections / maxSessionResources | 连接数 / 每 Session 状态条目上限，默认均为 256 |

部署时请显式设置监听地址，并将网络访问限制在可信客户端范围内。启用浏览器接入时，请在 `WebSocket.allowedOrigins` 中列出可信 Origin。服务在启动时读取配置和 TLS 文件，更换证书和私钥后需要重启。

使用容器运行服务请参阅 [Docker 指南](build-with-docker.md)。单元测试和 ASan 命令见 [Linux 构建与测试](Build.md#tests)。
