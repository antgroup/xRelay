# Draft-22 互通测试

[English](README.md) | 简体中文

## aiomoqt

先[在本地启动 xRelay](../../docs/GettingStarted.zh-CN.md)，再用独立客户端 [aiomoqt](https://github.com/gmarzot/aiomoqt) 分别通过原生 QUIC 和 WebTransport 连接同一个 UDP 端口。脚本只连接回环地址，使用本地测试证书时跳过证书校验。

在 Ubuntu 24.04 上准备 Python 3.12 和 `python3-venv`，然后在仓库根目录执行以下命令。

```bash
python3 -m venv /tmp/xrelay-interop
source /tmp/xrelay-interop/bin/activate
python -m pip install --only-binary=:all: aiomoqt==0.14.1 aiopquic==0.7.1
./tests/interop/run.sh 8800
```

每种传输跑 10 个用例。FETCH 和 JOIN 从在线发布者获取历史对象。其余用例覆盖 SETUP、无发布者时等待 500 毫秒后返回 TIMEOUT、命名空间发布、订阅路由、命名空间发现、直接发布 Track、直接发布后接收 5 个对象，以及分 3 组接收 15 个对象。

客户端返回非零、超时、跳过用例、缺少 TAP 成功记录或未检测到 `moqt-22` 会话，脚本都会报错。报告默认保存在 `build_test_result/interop`，可通过 `RELAY_INTEROP_REPORT_DIR` 修改目录。

## 使用 Docker 测试原生 QUIC

在安装了 Docker 的 Linux amd64 环境中，用以下命令让另外三个客户端连接同一个本地 UDP 端口。

```bash
./tests/interop/run-quic.sh 8800
```

脚本使用宿主机网络，按镜像摘要拉取固定的 linux/amd64 版本，依次运行 [moq-go](https://github.com/floatdrop/moq-go)（8 个用例）、[moqx](https://github.com/openmoq/moqx)（7 个）和 [moxygen](https://github.com/facebookexperimental/moxygen)（7 个）。固定版本的 moq-go 只提供 `moqt-22`。另外两个客户端使用 `--versions=22`，每个用例都必须报告协商版本为 draft-22。每个客户端限时 180 秒，包含拉取镜像的时间。脚本核对 TAP 计划和每个预期用例，并在同一报告目录下分别生成 `<客户端名>-moqt.tap`。

Docker 工作流只构建一次运行镜像。内置客户端输出 `SELF_CHECK: PASS` 后，两个脚本连接同一个容器，共执行 32 个原生 QUIC 用例和 10 个 WebTransport 用例。xRelay 的 WS/WSS 适配协议由[跨传输集成测试](../../docs/WebSocket.md#verify-forwarding-between-quic-and-websocket)单独验证。
