![BodyPipeline · From teleoperation to LeRobot datasets](docs/assets/bodypipeline.svg)

<p align="center">
  <strong>机器人数据处理与质检工作台</strong><br>
  把多台机器人的采集记录转成 LeRobot 数据集，在同一工作台中预览、裁剪、评分和交付。
</p>

<p align="center">
  <a href="#快速开始">快速开始</a> ·
  <a href="docs/server-workbench.md">工作台</a> ·
  <a href="#机器人适配">机器人适配</a> ·
  <a href="docs/server-deployed-snapshot.md">部署说明</a>
</p>

## 从现有数据开始

| 数据来源 | 工作台操作 |
| --- | --- |
| 新采集的 Episode | [批量转换](docs/server-workbench.md#21-创建转换任务) · 选择同一任务的记录，核对采集清单，对齐相机和关节时间戳。 |
| 历史 HDF5 | [原地登记](docs/server-workbench.md#13-导入历史数据) · 选择允许导入的目录，指定匹配的机器人类型。 |
| LeRobot 数据集 | [版本转换](docs/server-workbench.md#23-已有-lerobot-版本转换) · 直接登记预览，或在 `v2.1` 和 `v3.0` 之间转换并保留原版。 |
| LeRobot v3 批次 | [增量登记](docs/lerobot-deliveries.md) · 按批次完成协议接收交付，查看已登记的批次。 |

**质检时**，先在批量预览里对照多路视频，再打开单条 Episode 核对动作与指令。可按需裁剪、评分或提交[自动标注](docs/annotation-implementation.md)。转换完成只说明产物已生成，仍需查看 [Doctor 报告](docs/server-workbench.md#31-运行-doctor)和人工复核结果。

## 快速开始

在 Linux 或 macOS 上准备 [uv](https://docs.astral.sh/uv/) `>=0.13.1,<0.14`。本地演示使用 Python 3.12 和模拟采集，无需机器人、ROS 2 或 PostgreSQL。

```bash
git clone --branch server https://github.com/mingti-org/Bodypipeline.git
cd Bodypipeline
uv sync --locked
uv run --locked python scripts/demo.py
```

保持演示运行，在同一目录打开第二个终端。

```bash
uv run --locked python scripts/smoke.py
```

看到 `job_state` 为 `DEMO_READY`、`discard_test` 为 `passed`，说明采集、上传、对齐和丢弃流程已跑通。默认演示不生成真实 LeRobot 文件，也不运行 Doctor。

打开 [采集端](http://127.0.0.1:8080) 和 [服务端](http://127.0.0.1:8081) 查看记录。提示登录时，使用 `.runtime/local-credentials.json` 中的 `PIPELINE_TOKEN`。按 `Ctrl+C` 停止演示。

<details>
<summary><strong>使用 LeTools 进行真实转换</strong></summary>

停止默认演示后，在仓库根目录安装[独立工具链](docs/letools-integration.md)，再重新启动。

```bash
bash scripts/install_letools.sh
uv run --locked python scripts/demo.py --real-processing
```

重新录制一条模拟数据并选择「保留并上传」。在服务端核对对齐报告、转换结果和质量报告。真实转换使用模拟输入，仍需单独验证真机数据。

</details>

## 部署与存储

| 环境 | 任务状态 | 预览入口 |
| --- | --- | --- |
| 本地演示 | JSON | 独立 Viewer，端口 `8082` |
| [8081 部署快照](docs/server-deployed-snapshot.md) | PostgreSQL | 内置 Viewer，复用服务端口 |

PostgreSQL 保存任务状态、索引和操作记录。HDF5、Parquet 和视频文件留在文件系统中，备份时要同时覆盖两处。已有 JSON 状态的环境应先备份、迁移并核对记录，再切换后端。

[部署与运维](docs/deployment.md) · [脱敏配置示例](configs/server.deployed.example.json) · [数据库迁移脚本](pipeline/server/postgres/migrations) · [内置 Viewer 构建](scripts/build_viewer_frontend.py)

## 机器人适配

采集使用 `CaptureAdapter`，回放使用 `ReplayProvider`，服务端转换与质检使用 `RobotProvider`。服务端根据受信任的设备绑定和 Profile 选择实现。新增设备时需逐项验证关节顺序、单位、时钟和动作语义。

| 数据来源 | 接入资料 |
| --- | --- |
| AgileX ALOHA | [采集契约](docs/robots/agilex-aloha.md) · [真机回放](docs/robots/agilex-replay.md) |
| ARX X5 | [直接示教与动觉数据](docs/robots/arx-direct-teaching.md) · [夹爪闭合度](docs/robots/gripper-closure.md) |
| Unitree G1 | [采集端与现场验收](docs/robots/g1-client.md) · [SONIC 数据](docs/robots/g1-sonic.md) |
| 仿真数据 | [成品登记、预览与质检](pipeline/server/providers/sim.py) · [Profile 示例](configs/sim-sarm-v1.json) |

[全部已注册的 Provider](pipeline/server/providers/registry.py) · [新增机器人](docs/robots/new-robot-adaptation.md) · [接入回放](docs/robots/replay-adaptation.md)

> **真机安全**　停止采集不会触发机器人急停。采集、回放和预览入口应限制在受控网络内。Provider 测试通过后仍需真机验收。

## 开发与验证

```bash
uv run --locked python -m pipeline.server.postgres --help
uv run --locked pytest -q
```

数据库集成测试只应连接带有隔离标记的专用测试库。缺少测试库或独立工具链时，部分测试会跳过。转换、Doctor 和 Visualizer 使用 [XieWeikai/letools](https://github.com/XieWeikai/letools) 及其上游项目。

[返回主分支](https://github.com/mingti-org/Bodypipeline/tree/main) · [原版详细指南](https://github.com/mingti-org/Bodypipeline/blob/fe0e20d733aa2c510c224caa741b957fd32b352c/README.md)
