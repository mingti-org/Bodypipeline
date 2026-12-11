# 项目开发约定

## 多机器人适配的核心设计原则

**Client 的调用接口保持统一，接入新机器人只需适配底层机器人接口。**

- Client 页面、API 和通用业务流程不应包含机器人型号分支、厂商 SDK 调用、固定关节数量或特定机器人数据字段。
- 机器人差异集中在底层 Adapter / Provider 和 Profile：包括采集接口、数据格式、动作语义、关节顺序、单位、时间戳、执行工具及进度与错误解析。
- 采集通过 `CaptureAdapter` 适配，数据回放通过 `ReplayProvider` 适配；Server 的数据转换与质检通过独立的 `RobotProvider` 适配，各层职责分离。
- 新增机器人时，优先新增或复用底层适配器，并补充配置、注册项和测试，不为单个机器人复制页面、API 或通用任务流程。
- 适配器由可信部署配置与机器人 Profile 显式绑定；未知型号或不匹配的适配器不得静默回退到其他机器人的实现。
- 若现有统一接口无法表达新机器人的必要能力，应先扩展公共接口契约，再由各适配器实现，不在上层加入临时的型号特例。
- 验证扩展性时，应覆盖不同数据格式、关节维度和执行协议；测试适配器通过不等于对应真机已经完成适配或现场验证。

回放适配契约与接入步骤见 [多机器人回放适配](docs/robots/replay-adaptation.md)；完整机器人接入范围见 [新机器人适配指南](docs/robots/new-robot-adaptation.md)。

## Grus Client 修改前检查

后续 agent 修改 Grus Client 前，必须先在服务器 `/home/wzq/Bodypipeline-next` 检查 `git status --short`、`git log -8 --oneline`、`git diff` 和 `git diff --cached`，然后读取 `CLIENT_HANDOFF.md`。服务器当前版本是合并依据，保留已有未提交改动，逐文件修改。
