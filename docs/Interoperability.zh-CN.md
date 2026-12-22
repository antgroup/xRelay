# MoQT draft-22 互通测试

[English](Interoperability.md) | 简体中文

按各组合最近一次实测统计，**原生 QUIC 通过 13/14，WebTransport 通过 7/14，合计通过 20/28**。

| 传输协议 | 通过 | 失败 | 客户端不支持 | 未运行 |
|---|---:|---:|---:|---:|
| 原生 QUIC | 13 | 0 | 1 | 1 |
| WebTransport | 7 | 6 | 1 | 1 |

分母包含客户端不支持的组合，不含未运行的组合。

## 各客户端结果

数字为**通过数 / 已执行数**，加粗表示有用例失败，跳过的用例单独标注。

| 客户端 | 原生 QUIC | WebTransport |
|---|---:|---:|
| aiomoqt | 37/37 | 37/37 |
| imquic | 7/7 | **0/1** |
| moq-dev-js | 不支持 | 8/8 |
| moq-dev-rs | 6/6（跳过 2） | 6/6（跳过 2） |
| moq-go | 8/8 | **0/8** |
| moq-mbt | 37/37 | 不支持 |
| moqlivemock | 6/6 | **0/6** |
| moqx | 7/7 | **0/7** |
| moqxr | 未运行 | 未运行 |
| moxygen | 7/7 | **0/7** |
| stitcher-moq | 5/5（跳过 2） | 5/5（跳过 2） |
| stitcher-moq-media | 11/11 | 11/11 |
| moq-net-media-ts | 21/21 | 21/21 |
| xquic-client | 40/40 | 40/40 |
| quic-zig | 18/18 | **17/18** |

## WebTransport 失败原因

| 客户端 | 阶段 | 观察结果 |
|---|---|---|
| moqx、moxygen | HTTP/3 SETTINGS | 初始流数量 `2^62 − 1` 超过 xquic 的 `2^60` 上限，连接因 `H3_SETTINGS_ERROR` 关闭。 |
| moq-go | CONNECT | 客户端发送 `webtransport`，xquic 在 WebTransport draft-16 下要求 `webtransport-h3`。 |
| moqlivemock | CONNECT | 客户端启用了旧版标识，报 `H3_MESSAGE_ERROR`。未单独采集握手记录。 |
| imquic | 会话建立 | `setup-only` 失败，原因尚未确认。 |
| quic-zig | 命名空间保留 | `publish-namespace-multi-publisher-retention` 超时，原因尚未确认。 |

## 测试环境
moq-mbt 原生 QUIC 采用 xRelay `e8d9559` 的实测结果，其余组合来自 [2026-12-21 完整矩阵](https://github.com/WeiStaring/moq-interop-runner/actions/runs/50789393818)（xRelay `e7d3df4`）。


runner 在 Ubuntu 24.04（AMD64）上从源码构建 xRelay。各客户端自行定义场景，媒体客户端的计数包含嵌套 TAP 检查。部分客户端遇到首次错误后就会停止。

本轮 moq-dev-js 客户端仅支持 WebTransport，moq-mbt 客户端要求使用原生 QUIC。测试环境缺少 moqxr 本地镜像。

测试使用 runner 提交 `79ccb0c`，相比下方复现用的 `d1aa059` 仅增加了 GitHub Actions 工作流。报告中的 `target_version: draft-18` 是分类基准，30 个组合的 `version` 均为 `draft-22`。

## 在本地运行矩阵

使用 Linux AMD64，准备 Git、Bash、Docker（含 Compose 和 Buildx）、jq 和 OpenSSL。先在待测的 xRelay 提交上按 [Docker 构建指南](build-with-docker.md#prepare-dependencies)生成 `xrelay:local` 镜像，再在一个新目录中执行以下命令。指定的 Fork 版本已包含 xRelay 适配器。

```bash
git clone https://github.com/WeiStaring/moq-interop-runner.git
cd moq-interop-runner
git checkout --detach d1aa059ade0f500d769e9543deee9a755433d2b2
sed '1s|^FROM .*|FROM xrelay:local|' adapters/xrelay/Dockerfile.relay |
  docker build --pull=false -t xrelay-interop:latest -f - adapters/xrelay
./generate-certs.sh ./certs
jq -r '.implementations[] | select(.draft_versions | index("draft-22")) |
  .roles.client.docker.image // empty' implementations.json |
  grep '^ghcr.io/' | sort -u | while read -r image; do
    docker pull "$image" || echo "Unavailable: $image" >&2
  done
./run-interop-tests.sh --docker-only --relay xrelay
```

在最后一条命令后追加 `--client aiomoqt`，即可只测试该客户端的两种传输方式。查看 `results/*/summary.json` 和同目录下的客户端日志。客户端镜像标签可能指向新版本，建议每次记录 xRelay 提交号和客户端镜像摘要。

## 相关文档

[moq-interop-runner](https://github.com/englishm/moq-interop-runner) 分别测试原生 QUIC 和 WebTransport。xRelay 支持的功能和连接参数见[客户端接入与协议版本](GettingStarted.zh-CN.md#客户端接入与协议版本)。[仓库内的互通测试](../tests/interop/README.zh-CN.md)使用独立的测试用例。
