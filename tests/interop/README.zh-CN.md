# MoQ 互通测试

[English](README.md) | 简体中文

该目录通过两个相互独立的测试套件验证 xRelay：

- **Protocol control interoperability**：使用
  [englishm/moq-interop-runner](https://github.com/englishm/moq-interop-runner)
  接口兼容的 Cloudflare `moq-rs`、`aiomoqt` 和 Meta `moxygen` draft-14
  客户端，验证 xRelay 能否与多套独立 MOQT 实现完成控制面交互。
- **Object forwarding**：使用
  [openmoq/moq-relay-test](https://github.com/openmoq/moq-relay-test)
  发布的 OpenMOQ/moxygen conformance tests，验证 Object、Group、Subgroup 和
  Datagram 等数据面转发行为。

测试环境包含以下 Compose 服务：

- `runtime`：运行待测的 xRelay 镜像。
- `protocol-control-cloudflare`：运行 Cloudflare `moq-rs` draft-14 客户端。
- `protocol-control-aiomoqt`：运行 Python/aiopquic `aiomoqt` draft-14 客户端。
- `protocol-control-moxygen`：运行 Meta C++/mvfst `moxygen` draft-14 客户端。
- `object-forwarding-test`：运行 OpenMOQ object forwarding tests。

测试服务分别属于 Compose profile。三个 protocol-control 客户端使用相同的测试
Namespace，必须顺序执行，不能并行运行。

## 构建 xRelay

以下命令均在 Git checkout 的仓库根目录执行。宿主机需要 Git、Bash、`tar`、
`patch`、`sha256sum`，以及支持 Compose 的 Docker。

先初始化固定版本的 submodule，并准备依赖源码快照。Dockerfile 从宿主机复制
`build_deps/xquic-src` 和 `build_deps/libwebsockets-src`，不会在镜像内拉取或
准备这些源码。

```bash
git submodule update --init \
  third_party/boringssl \
  third_party/xquic \
  third_party/gtest \
  third_party/libwebsockets \
  third_party/libconfig

./scripts/prepare_xquic.sh
./scripts/prepare_libwebsockets.sh
```

切换分支或更新依赖版本后，应重新执行上述准备步骤。如果准备脚本失败，应先处理
错误再构建镜像；缺少源码快照会导致 Docker `COPY` 报错。详见
[Docker 构建说明](../../docs/build-with-docker.md)。

然后构建 runtime 镜像。`XRELAY_GIT_SHA` 只记录源码版本，不负责准备依赖。

```bash
source_sha="$(git rev-parse HEAD)"
if ! git diff-index --quiet HEAD --; then
  source_sha="${source_sha}-dirty"
fi

docker build \
  --build-arg XRELAY_GIT_SHA="${source_sha}" \
  --platform linux/amd64 \
  --target runtime \
  -t xrelay:local \
  .
```

## Protocol control interoperability

顺序运行 xRelay 和三个 draft-14 客户端：

```bash
./tests/interop/run-protocol-control-matrix.sh
```

脚本只启动一个 xRelay runtime，然后依次创建并删除三个客户端容器。测试失败
不会中断后续客户端，脚本在全部客户端执行结束后返回非零状态。

三个客户端均按照 `moq-interop-runner` 的 TAP 接口执行以下六个标准用例：

- `setup-only`
- `announce-only`
- `subscribe-error`
- `announce-subscribe`
- `subscribe-before-announce`
- `publish-namespace-done`

`aiomoqt` 客户端还实现了 `namespace-discovery`、`fetch` 和 `join`，但它们
不属于当前矩阵默认执行的六个标准用例，后续可作为扩展测试单独接入。

如需只运行一个客户端，先启动 runtime，再运行相应服务：

```bash
docker compose -f tests/interop/docker-compose.yml up -d runtime

docker compose -f tests/interop/docker-compose.yml \
  run --rm --no-deps protocol-control-aiomoqt
```

服务名可替换为：

- `protocol-control-cloudflare`
- `protocol-control-aiomoqt`
- `protocol-control-moxygen`

历史报告保存在：

```text
build_test_result/interop/protocol_control_<client>_report_*.txt
```

本次结果同时复制到仓库中的固定位置：

```text
build_test_result/interop/protocol-control-cloudflare-report.txt
build_test_result/interop/protocol-control-aiomoqt-report.txt
build_test_result/interop/protocol-control-moxygen-report.txt
```

该测试验证 xRelay 与三套独立 draft-14 客户端之间的互操作性，不代表完整的
MOQT 规范符合性认证，也不覆盖畸形消息等对抗性测试。

## Object forwarding

运行 xRelay 和 OpenMOQ object forwarding tests：

```bash
docker compose -f tests/interop/docker-compose.yml \
  --profile object-forwarding \
  up --abort-on-container-exit --exit-code-from object-forwarding-test
```

OpenMOQ 生成的历史报告保存在：

```text
build_test_result/interop/moqtest_conformance_report_*.txt
```

本次结果同时复制到：

```text
build_test_result/interop/object-forwarding-report.txt
```

## 查看日志和清理环境

查看 xRelay 日志：

```bash
docker compose -f tests/interop/docker-compose.yml logs runtime
```

测试完成后删除容器和网络：

```bash
docker compose -f tests/interop/docker-compose.yml down
```

## 配置

| 环境变量 | 默认值 | 作用 |
| --- | --- | --- |
| `XRELAY_IMAGE` | `xrelay:local` | 待测试的 xRelay runtime 镜像 |
| `MOQ_RUNNER_DRAFT14_CLIENT_IMAGE` | 固定 digest 的 Cloudflare draft-14 客户端 | Protocol control 测试客户端 |
| `AIOMOQT_INTEROP_IMAGE` | 固定 digest 的 `aiomoqt` 客户端 | Protocol control 测试客户端 |
| `MOXYGEN_INTEROP_IMAGE` | 固定 digest 的 `moxygen` 客户端 | Protocol control 测试客户端 |
| `OPENMOQ_INTEROP_IMAGE` | `ghcr.io/openmoq/moq-interop:v0.1.1` | Object forwarding 测试镜像 |
| `XRELAY_MOQT_DRAFT` | `14` | OpenMOQ object forwarding 测试使用的 Draft |

此矩阵使用 xRelay 的 Raw QUIC endpoint：`moqt://runtime:8800`；OpenMOQ
的 `Q` 参数同样选择 Raw QUIC。这里的测试不覆盖 WebTransport 或 WS/WSS。

报告是运行产物，保存在已被 Git 忽略的 `build_test_result` 目录，不随源码提交。
