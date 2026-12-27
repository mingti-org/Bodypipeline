![BodyPipeline · From teleoperation to LeRobot datasets](docs/assets/bodypipeline.svg)

<p align="center">
  <strong>从机器人遥操作采集到 LeRobot 数据集</strong><br>
  录制多视角视频与关节轨迹，按任务归集，完成时间对齐、批量转换和质量检查。
</p>

<p align="center">
  <a href="#快速开始">快速开始</a> ·
  <a href="docs/server-workbench.md">工作台</a> ·
  <a href="docs/robots/new-robot-adaptation.md">接入机器人</a> ·
  <a href="docs/deployment.md">部署指南</a>
</p>

## 选择版本

| 入口 | 适用场景 |
| --- | --- |
| **`main`** | 体验模拟采集，或接入 AgileX ALOHA。任务状态保存在 JSON 中，Viewer 独立运行。 |
| **[`server` ↗](https://github.com/mingti-org/Bodypipeline/tree/server)** | 使用 PostgreSQL 管理任务，在内置 Viewer 中批量预览、裁剪和评分。 |

## 快速开始

在 Linux 或 macOS 上准备 [uv](https://docs.astral.sh/uv/) `>=0.13.1,<0.14`。仓库指定 Python 3.12。模拟演示无需机器人、ROS 2 或 GPU。

```bash
git clone https://github.com/mingti-org/Bodypipeline.git
cd Bodypipeline
uv sync --locked
uv run --locked python scripts/demo.py
```

保持演示运行，在同一目录打开第二个终端，完成一次模拟采集和上传。

```bash
uv run --locked python scripts/smoke.py
```

看到 `job_state` 为 `DEMO_READY`、`discard_test` 为 `passed`，说明上传、对齐和丢弃流程已跑通。演示模式不生成真实 LeRobot 数据集，也不运行 Doctor。

**想手动操作？** 打开 [采集端](http://127.0.0.1:8080)，录制至少两秒，停止后选择「保留并上传」。在 [服务端](http://127.0.0.1:8081) 的「原始数据」中查看新记录。登录时使用 `.runtime/local-credentials.json` 中的 `PIPELINE_TOKEN`。在第一个终端按 `Ctrl+C` 停止演示。

<details>
<summary><strong>用模拟数据生成真实的 LeRobot 文件</strong></summary>

停止默认演示后，安装独立的 [LeTools 工具链](docs/letools-integration.md)，再启动真实处理模式。

```bash
bash scripts/install_letools.sh
uv run --locked python scripts/demo.py --real-processing
```

重新采集并上传，或再次运行 `scripts/smoke.py`。使用 Visualizer 还需按[部署指南](docs/deployment.md)准备 Bun。演示占用本机 `8080`、`8081` 和 `8082` 端口，运行文件保存在 `.runtime/`。

</details>

## 从采集到质检

以双臂抓取任务为例，每次示范录成一条 Episode。同一任务的多次示范可以合并成一个数据集。

1. **采集**　在 Client 预览多路相机。录制后选择保留，生成 `episode.hdf5` 和采集清单。
2. **上传**　客户端分块上传，支持断点续传。服务端校验 SHA-256 后返回回执。
3. **转换**　选择同一数据集的示范，填写任务指令，生成对齐报告和 LeRobot `v2.1` 或 `v3.0` 数据集。
4. **质检**　执行结构检查、深度校验和 Doctor。对照多视角视频和报告定位异常 Episode。

已有原始采集或 LeRobot 数据集，可通过[历史数据导入](docs/server-workbench.md#13-导入历史数据)在允许的目录中原地登记，无需再次上传。

## 机器人适配

| 接入环节 | 接口 | 参考 |
| --- | --- | --- |
| 采集 | `CaptureAdapter` | [AgileX ALOHA 数据契约](docs/robots/agilex-aloha.md) |
| 回放 | `ReplayProvider` | [真机回放](docs/robots/agilex-replay.md) · [回放接入步骤](docs/robots/replay-adaptation.md) |
| 转换与质检 | `RobotProvider` + Profile | [接入与验收清单](docs/robots/new-robot-adaptation.md) |

部署时由服务端将设备绑定到受信任的 Provider 和 Profile。新设备需要核对关节顺序、动作语义、单位和时钟。模拟回放及自动化测试无法替代真机验收。

> **真机安全**　停止采集不会触发机器人急停。运动控制和急停由机器人端负责。请将采集、回放与预览入口限制在受控网络内。

## 开发与运维

[系统架构](docs/architecture.md) · [代码导读](docs/code-tour.md) · [服务配置](configs/server.json) · [部署与备份](docs/deployment.md) · [采集器排障](docs/robots/agilex-recorder-fix.md) · [原版详细指南](https://github.com/mingti-org/Bodypipeline/blob/00670a620e1f5a3d94a41576a3cac832b3a31bff/README.md)

```bash
uv run --locked pytest -q
uv run --locked ruff check pipeline scripts tests
```

未安装独立工具链时，部分集成测试会跳过。数据转换、Doctor 和 Visualizer 基于 [XieWeikai/letools](https://github.com/XieWeikai/letools) 及其上游项目。
