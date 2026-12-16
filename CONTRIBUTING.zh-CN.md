# 参与贡献

[English](CONTRIBUTING.md) | 简体中文

感谢参与 xRelay。提交修改前，请先阅读 [README](README.zh-CN.md)，确认改动符合 xRelay 的功能范围。参与者应遵守[社区行为准则](CODE_OF_CONDUCT.md)。

## 提交问题与改动

- 普通缺陷请提供运行环境、复现步骤、预期与实际结果，以及删去密钥、地址和个人信息后的日志。
- 提议新行为时，说明要解决的实际问题及对现有协议、配置或运行边界的影响。
- 方法和字段的命名与排列请遵循[代码组织规范](docs/SourceStyle.md#code-organization)。
- 一个 Pull Request 尽量解决一个问题；说明改动内容、验证方法和结果。若改变用户可见行为，同步更新相关文档。
- 不要把证书、私钥、内部地址、构建产物或未经授权的第三方源码加入提交。
- 安全漏洞请按 [安全策略](SECURITY.zh-CN.md) 私密报告，勿发布为公开 Issue。

## 分支命名

建议从最新的 `main` 创建工作分支，并按改动类型选用以下前缀。

- `dev/<feature>` 用于新增功能。
- `fix/<function-or-module>` 用于修复缺陷。
- `refactor/<function-or-module>` 用于在保持行为不变的前提下重构代码。
- `perf/<optimization>` 用于性能优化。
- `doc/<documentation>` 用于文档改动。

## 提交消息

修复缺陷时使用 `fix(scope): ...`，新增功能时使用 `feat(scope): ...`。
`scope` 填写受影响的模块或领域，标题用简短的英文说明改动。

```text
fix(moq): prefer exact namespace publishers
feat(interop): add WebTransport coverage
```

## 构建与验证

在 Linux 上按[快速开始](docs/GettingStarted.zh-CN.md)安装依赖并构建。xquic 和其他源码依赖均从公开仓库获取，
构建使用仓库记录的固定提交。

```bash
./scripts/run_ci.sh --integration
```

此命令运行构建、单元测试和本地真实收发测试。若只改文档，无需重新构建；
修改代码时按影响范围运行相应检查，并在 PR 中注明未运行的部分。

项目自有 C/C++ 文件使用 MIT SPDX 声明和 clang-format 22.1.1。
参见[格式基线](docs/SourceStyle.md#format-baseline)。格式化本次修改的行后运行以下检查。

```bash
CLANG_FORMAT=/path/to/clang-format-22.1.1 ./scripts/check_source.sh
```

第三方源码应保留上游许可证和版权声明。
