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

FETCH 可以按组号升序或降序从已连接的发布端获取对象。xRelay 不缓存对象。

响应 Relay 发起的 Fetch 时，须沿用 Relay 提供的请求 ID。只有发起 Fetch 的一端可以取消该请求。

具体 Track 的基础用例先等待发布成功再订阅。也可以先用 `SUBSCRIBE_TRACKS` 订阅命名空间前缀，等待后续发布。如果 Relay 尚无该 Track 的发布者，会先尝试宣告了精确 Namespace 的发布者。没有精确匹配时才查找匹配的前缀。默认情况下，没有可用发布者时 Relay 会拒绝订阅。可设置 `RENDEZVOUS_TIMEOUT`（毫秒）等待发布者，最长等待 10 秒。到期仍无发布者接受订阅时，Relay 返回 `TIMEOUT`。

## Draft-22 回环测试

使用 `BUILD_TESTING=ON` 构建，然后在仓库根目录运行以下命令。

```sh
cmake --build build --target relay_lifecycle_tests
ctest --test-dir build -R 'NativeQuicTest|NativeSetupAndIndependentRequestsOverQuic' --output-on-failure --no-tests=error
```

测试启动本地 Relay 和两个原生 QUIC 客户端，使用 ALPN `moqt-22`，验证发布订阅、暂停恢复、Alias 改写、对象属性、数据报和 PUBLISH_DONE。

- SUBSCRIBE_NAMESPACE 返回匹配命名空间的后缀。SUBSCRIBE_TRACKS 通过独立的 PUBLISH 流推送匹配的 Track。没有本地发布者时，Relay 将 SUBSCRIBE 路由给命名空间发布者，优先精确匹配。
- TRACK_STATUS 查询本地已知的 Track。FETCH 将请求指定的组顺序转发给已连接的发布者。测试覆盖数据先于 FETCH_OK 到达、取消请求和上游报错。

## 客户端接入与协议版本

三种接入方式均使用 [MOQT draft-22](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html)。双方各用一条单向控制流发送 SETUP，每个请求使用独立的双向流。每个会话对同一 Track 支持一个直接订阅。

- `SUBSCRIBE` 支持全部六种位置过滤类型，包括相对起点、包含首尾的范围和 Next Object。每个订阅者独立过滤实时对象。调低起点不会回放历史对象。
- 订阅的 `REQUEST_UPDATE` 可以同时修改转发开关、订阅优先级和位置过滤条件。Relay 记录优先级，暂不保证调度顺序。变更从下一个对象开始生效。
- 没有已建立的订阅需要实时对象时，Relay 通过 `REQUEST_UPDATE` 发送 `FORWARD=0`，保留发布关系。再次有订阅需要实时对象时，Relay 发送 `FORWARD=1`。
- 独立 `FETCH` 优先发给当前 Track 的发布者。若尚未绑定，Relay 先从宣告了完整命名空间的在线发布者中选择一个。没有精确匹配时，Relay 选择宣告了最长匹配前缀的在线发布者。同一会话宣告的多个前缀都参与匹配。`FETCH` 不会建立实时订阅。可在同一条 FETCH 请求流上通过 `REQUEST_UPDATE` 修改 `SUBSCRIBER_PRIORITY`。
- `SUBSCRIBE_NAMESPACE` 和 `SUBSCRIBE_TRACKS` 可通过 `REQUEST_UPDATE` 中的 `TRACK_NAMESPACE_PREFIX` 更换前缀。Relay 会通知新前缀下已有的匹配项，保留已建立的 Track 订阅。若新前缀与同一会话中的其他同类请求重叠，Relay 会返回 `PREFIX_OVERLAP` 并关闭本次更新的请求。
- 通过 `SUBSCRIBE_TRACKS` 订阅时，如果发布者在下游确认 `PUBLISH` 前被替换，xRelay 会取消旧请求，并为仍符合订阅条件的 Track 发送新的 `PUBLISH`。旧请求的迟到应答不会触发其他 `PUBLISH`。
- Relay 发起上游订阅时会携带 `NEW_GROUP_REQUEST`。订阅建立后，仅当发布者声明 `DYNAMIC_GROUPS=1` 时才向上游发送新组请求，并合并重复请求。
- xRelay 在 SETUP 中声明最多支持 64 个过滤区间。订阅和 FETCH 可以按子组、对象 ID、发布优先级和数值型对象属性过滤。`SUBSCRIBE_TRACKS` 可以按数值型 Track 属性过滤。
- 在 SUBSCRIBE、TRACK_STATUS、FETCH 或 SUBSCRIBE_TRACKS 中设置 `INCLUDE_PROPERTIES=0`，可省略响应或匹配的 PUBLISH 中的 Track 属性。属性过滤仍然生效。
- 在订阅或更新请求中携带 `FILL_PARAMETERS`，可在实时订阅的同时补发历史对象。每次补发使用发起请求的 ID，范围最远到当时已知的最大对象。`PUBLISH_DONE` 的流数量包括该订阅下已开启的实时子组流和补发流。发布者需要在线。Fill 默认最多等待 10 秒。`FILL_TIMEOUT=0` 时，Relay 直接为已知范围内无法立即提供的对象报告超时缺口。若超时时对象只发送了一部分，或剩余缺口无法在最后一组内编码，Relay 只重置补发流，实时订阅继续。
- Relay 在发送对象头、载荷和数据报时检查投递期限。子组计时从收到 FIN 开始。到期后，Relay 对仍存在的流请求重置。在原生 QUIC 和 WebTransport 上，若数据已全部收到 ACK，xquic 会拒绝重置。流关闭回调可能更晚到达。
- 控制流上的 GOAWAY 通知客户端迁移整个会话，客户端需要自行重连并重新发起请求。请求流上的 GOAWAY 只影响当前请求。发送端指定非零超时时间后，到期仍未结束的请求流会以 `GOING_AWAY` 重置。
- 对于 xRelay 主动发起的 SUBSCRIBE 和 PUBLISH，旧请求流关闭后，Relay 在同一会话重新发起请求。FETCH 在首个对象转发前可重新发起。开始转发后，独立 FETCH 会把迁移通知传给下游，进行中的 Fill 则继续到完成或超时。
- 会话仍允许匿名接入。xRelay 解析令牌格式，每个会话有 16 KiB 的令牌别名缓存。当前没有身份校验和访问控制。

下表使用示例配置中的 UDP 端口和 WebSocket 路径，TCP `8801` 是显式启用时的示例端口。

| 接入方式 | 连接地址和启动配置 | 推荐测试客户端与已验证范围 |
| --- | --- | --- |
| 原生 QUIC | `moqt://<host>:8800`，使用 UDP，ALPN 为 `moqt-22`。通过 `Transport.Quic.listenAddress` 和 `Transport.Quic.listenPort` 配置，也可用 `--ip` 和 `--port` 指定。 | 使用 `stress_pubsub_client` 检查音频、视频和 Data 对象的序号和载荷。 |
| WebTransport | `https://<host>:8800/moq`，通过 `h3` 使用 HTTP/3 extended CONNECT，与原生 QUIC 共用 UDP 监听及 TLS 配置。`/moq` 是冒烟客户端使用的路径。 | 在 CONNECT 中通过 `WT-Available-Protocols` 提供 `"moqt-22"`。使用 `stress_pubsub_client -w` 检查流和数据报。 |
| WS/WSS | 通过 `--wsPort 8801` 启用 `wss://127.0.0.1:8801/ws`。本地测试可设置 `Transport.WebSocket.tls = false` 使用 `ws://`。 | 使用仓库自带的 [JavaScript 测试客户端](../tests/integration/transport/WebSocketMoqClient.js)，联调脚本使用 Node.js 22。已验证 WS、WSS 各自与原生 QUIC 双向转发媒体、Datagram、Namespace、Fetch 和 BIDI。 |

WS 和 WSS 要求客户端声明 `xlink-moq22-wss-v1` 子协议。这是 xRelay 的 WebSocket 适配约定。每条 WebSocket 消息携带一个二进制封装，使用逻辑流 ID 承载控制和对象数据，并用独立消息表示 FIN 和重置。MoQ Datagram 也通过同一条可靠 TCP 连接以二进制消息传输。发送对象或 Datagram 前先完成 MOQT SETUP。WS/WSS 客户端需要实现这套映射，具体见 [二进制编解码实现](../src/transport/websocket/WebSocketCodec.cpp)。

使用 [aiomoqt 互通测试](../tests/interop/README.zh-CN.md) 验证原生 QUIC 和 WebTransport。

## BIDI 消息路由

通过 xRelay 的 BIDI 扩展实现双向业务消息路由。单播和广播都只投递到同房间、同名且已打开的通道。同一连接的成员名由首个成功打开的通道确定。BIDI Namespace 至少两段，最后一段是成员名，前面的段组成房间路径，例如 `room/alice` 或 `tenant/app/room/alice`。

## 配置与部署

客户端直连，无需票据即可完成 MoQ SETUP。服务不提供客户端鉴权或 Relay 级联。Namespace、Track 和 BIDI 成员名仅用于路由，部署时应限制网络访问。

样例：[etc/relay_example.cfg](../etc/relay_example.cfg)。

| 分组 | 配置项 | 作用 |
| --- | --- | --- |
| Relay | id | 本机日志标识 |
| Relay | maxConnections / maxSessionResources | 连接数 / 每 Session 状态条目上限，默认均为 256 |
| Transport | certFile / certKey | TLS 证书和私钥路径 |
| Transport.Quic | listenAddress / listenPort | 原生 QUIC 和 WebTransport 共用的 UDP 监听地址、端口 |
| Transport.Quic | threads | QUIC 工作线程数，0 为自动选择，最多 16 个 |
| Transport.WebSocket | listenAddress / listenPort / path | TCP 监听地址、端口和 Upgrade 路径。端口为 `0` 时禁用 WS/WSS。默认绑定 `127.0.0.1`，默认路径为 `/ws`。 |
| Transport.WebSocket | tls | `true`（示例默认值）启用 WSS 并使用 `Transport.certFile` 和 `Transport.certKey`，`false` 启用明文 WS。 |
| Transport.WebSocket | allowedOrigins | 精确匹配的 HTTP Origin 列表，空列表允许任意 Origin。 |
| Transport.WebSocket | threads | WS/WSS 服务线程数，0 为自动选择，最多 32 个 |
| Transport.WebSocket | maxConnections | WS/WSS 接入上限，默认 1023。连接同时受 Relay 全局上限约束 |
| Transport.WebSocket | maxMessageBytes | 单条完整 WebSocket 消息的大小上限，含封装头。默认 1 MiB，最小 10 字节。 |
| Transport.WebSocket | maxPendingBytes | 每条连接的待处理字节数上限，发送和接收分别计数。默认 2 MiB，不能小于 `maxMessageBytes`。 |
| Transport.WebSocket | maxPendingMessages | 每条连接每个方向的待处理消息数上限，包含空消息。默认 128，最小 2。 |
| Transport.WebSocket | maxStreams | 每条连接的并发流上限，本端与对端创建的流合计。默认 256，最小 1。 |
| Transport.WebSocket | maxStreamPendingBytes | 每条流每个方向的待处理字节数上限。默认 256 KiB，最小 1 字节。 |
| Transport.WebSocket | timeoutSecs | 握手、消息接收不完整或写入停滞时的超时时间。默认 30 秒，范围 1–3600 秒。 |
| Log | dir / keepDays / maxFiles | 日志目录、保留天数（≥ 0）和文件数上限（≥ 1）。`keepDays = 0` 关闭按天清理，文件数上限仍生效。 |
| Log | relayLevel / xquicLevel | Relay 日志级别为 0–6，xquic 日志级别为 1–5。 |

字节数限制请填写以字节为单位的整数，例如 1 MiB 填 `1048576`。

未知配置项、类型错误或取值越界会导致启动失败，错误信息会标明配置项路径和行号。启动成功后，查看启动摘要即可确认命令行覆盖后的 `Relay.id`、监听地址和实际线程数。

升级时请从示例重新生成配置，再填入原有值。必须提供 `Relay`、`Transport` 和 `Transport.Quic`，旧版顶层 `QServer` 配置无法启动。`Transport.WebSocket` 和 `Log` 可以省略。

部署时请显式设置监听地址，并将网络访问限制在可信客户端范围内。启用浏览器接入时，请在 `Transport.WebSocket.allowedOrigins` 中列出可信 Origin。服务在启动时读取配置和 TLS 文件，更换证书和私钥后需要重启。

使用容器运行服务请参阅 [Docker 指南](build-with-docker.md)。单元测试和 ASan 命令见 [Linux 构建与测试](Build.md#tests)。
