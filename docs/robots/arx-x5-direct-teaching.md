# ARX X5 双臂直接示教接入

本适配复用现场 `ROS2_AC-one_Play/act/utils/ros_operator.py` 的 `RosOperator` 读取双臂和相机，提供 BodyPipeline 的统一采集接口。Client 页面、API、上传队列和 Server 作业编排共用原实现。

本节描述采集接口与数据格式，机器人当前运行版本以部署记录为准；2026-10-21 新增的共用驱动回放仍仅在本地实现，见 [ARX 真机回放](arx-replay.md)。随附 Profile 的 `semantics_approved` 与 `clock_verified` 均为 `false`，仅记录现场核实状态，不作为人工审批门槛。用户直接通过原有页面完成采集、封存、上传和转换；这两个标记随作业血缘保留，不影响转换按钮可用性。离线测试结果不代表现场验收。

## 现场证据与边界

2026-10-20 只读检查确认：

- 当前入口是 `ROS2_AC-one_Play/tools/01_collect.sh`，采集进程为 `act/collect.py --frame_rate 30`。
- 两只实体机械臂使用 can1/can3，驱动节点叫 `arm_master_l/r`；没有因此假设另有两只从臂。
- 两路状态类型为 `arx5_arm_msg/RobotStatus`，状态话题为 `/arm_master_l_status`、`/arm_master_r_status`。
- 相机为 `head / left_wrist / right_wrist`，订阅三个 RealSense `CompressedImage` 话题。
- `collect.py:145–147` 将同帧 `qpos` 复制为 `action`，`eef` 复制为 `action_eef`。样本中的 14 维 action 与 qpos 一致。
- 原脚本依赖按键开始、回到起始姿态结束、后台线程保存；它没有与 BodyPipeline 等价的 HTTP 启停与排空契约。
- 原 HDF5 不保存 FPS/时间戳。当前新格式不接受这些文件冒充带时间戳录制；历史数据需独立、显式迁移，不能补造时间信息。

Bridge 不运行 `collect.main()` 或 `01_collect.sh`，也不初始化 Python SDK。它复用采集模块的订阅、队列、快照和观测提取，自己管理录制起止、增量 HDF5 写入和完成确认。不会触发原脚本中的按键删数据、自动回起点结束、语音或运动控制。

## 组件

| 层 | 实现 | 职责 |
| --- | --- | --- |
| 通用 Client | `CaptureService` | 会话、保留/丢弃、封存、上传 |
| 采集后端注册 | `client/adapters/registry.py` | 明确绑定 `arx_ros2` 与 `arx_x5`，选择打包器与 Bridge |
| 通信 | `HttpCaptureAdapter` | 统一 HTTP 协议；旧 `Ros2Adapter` 保留兼容名称 |
| ARX Bridge | `client/arx_bridge.py` | 幂等启停、owner、状态持久化、首帧确认、断流失败、writer 关闭 |
| 观测来源 | `client/capture_sources/arx_ros2.py` | 复用受信任现场仓库 `RosOperator`，只使用观测 |
| 数据契约 | `shared/arx.py` | ARX HDF5 增量写入、验证、独立封存 |
| Server | `server/providers/arx.py` | 验证、时间重采样、LeTools 字段映射、质量元数据 |

`capture_backend` 必须由部署配置指定。未知机器人不会回退到 AgileX。仅启用回放的设备可以显式设为 `disabled`；采集与回放能力独立。

## 配置与启动

1. Client 使用 `configs/client.arx-x5.json`，修改设备身份、Server URL、受管数据目录和 `capture.repository`。
2. Server 单机原配置已注册 ARX Runtime，可在尚无上传数据时显示机器人类型。真正同时接收设备时，参考 `configs/server.multi-robot.json` 为每台设备绑定 Runtime 与独立设备密钥。下拉框选择不改变设备的绑定。
3. Client 和 Bridge 必须使用内容相同的 Profile。ARX HTTP 适配器会核验 Bridge 返回的 Profile 摘要。
4. `capture.repository` 应指向现场仓库，内含已核查的 `act/utils/ros_operator.py` 与 `setup_loader.py`；需要 `_take_observation_messages` 和 `observation_lock` 接口。不同上游版本明确报错，不静默兼容。

密钥沿用环境变量 `PIPELINE_TOKEN`、`PIPELINE_DEVICE_TOKEN`、`PIPELINE_BRIDGE_TOKEN`。Server 多设备例子使用 `AGILEX_DEVICE_TOKEN` 与 `ARX_DEVICE_TOKEN`；Client 的 `PIPELINE_DEVICE_TOKEN` 应与对应设备一致。

在已经具备 ROS2 和 BodyPipeline 依赖的机器人环境中，Bridge 的启动入口为：

```bash
bash scripts/run_arx_bridge.sh configs/client.arx-x5.json
```

脚本默认用现场 `tools/.collect_venv/bin/python`，设置 `PYTHONNOUSERSITE=1`，加载 ROS Jazzy 环境并监听 `127.0.0.1:8091`。可通过 `ARX_CAPTURE_PYTHON` 指定兼容的 Python 3.12 环境。`capture.repository` 是实际模块来源；脚本的 `ARX_CAPTURE_REPOSITORY` 仅用于定位默认 Python。Bridge 环境需具备 FastAPI、Uvicorn、HTTPX、Pillow、h5py，以及原 `RosOperator` 的 ROS/CV/SciPy/Matplotlib 依赖。避免升级现场 ROS 绑定的 NumPy ABI；依赖安装属于部署步骤，本次未修改现场环境。

Client 仍在普通项目环境运行：

```bash
uv run --locked embodied-pipeline client --config configs/client.arx-x5.json
```

采集部分只订阅现有驱动与相机，不启动或停止控制器。示例配置现已启用 `capture_bridge` 回放后端，需要既有执行工具、硬件参数文件和可选驱动补丁，详见 [ARX 真机回放](arx-replay.md)；仅部署采集时可设置 `replay.enabled=false`。切换生产采集入口时，应由现场操作者结束旧 `collect.py` 的录制并等待其文件保存完成；不要用 `01_collect.sh` 作为新 Client 的 start 命令，它同时会启动硬件进程。

## 启停与恢复

- 页面操作不增加步骤。默认 `capture.start_trigger=arx_buttons`：点击采集后只进入等待，操作者先按起臂/归位键（`/arx_joy.data[1]`），再按重力补偿键（`data[0]`）。这两个按钮的映射来自现场 `X5Controller::arxJoyCB`；Bridge 只观察事件，不发布动作命令。
- 只接受点击之后的新按键上升沿，忽略之前的操作、一直按住的键，以及两个键同时按下时的歧义状态。两键同时为 1 时现场驱动最终执行 GO_HOME，不能作为开始录制信号。
- 等待按键期间不创建 HDF5，网页请求立即返回 `STARTING`，由后台查询同一 session 的状态。等待时可用原来的停止/丢弃操作取消，不产生空 episode。
- 收到重力补偿事件后，每路图像及双臂反馈都必须是在该事件之后收到的新消息，才能创建 writer、写入第一帧并进入 `RECORDING`；之前缓存的观测不会被写入。计时从第一帧开始，不计准备阶段。
- 这是收到与驱动相同的按键事件后的录制触发，不等价于控制器对实际模式的回执；当前 `RobotStatus` 未包含实际控制模式或电机错误。操作者仍需按既有方式完成起臂，再切重力补偿。没有改写关节数据、自动推断准备动作区间或事后裁剪。
- start 的 session、目录、instruction 相同则幂等；参数不同、已结束会话、其他 owner 或覆盖目录均拒绝。
- `started=true` 前必须至少写入一个完整观测；等待按键返回 `started=false,pending=true`，重复 start 不重置按键序列。`start_timeout` 只约束重力补偿事件后的首帧等待，不限制人工准备时间。超时或写入失败会锁定故障，不能自动重试 start。`immediate` 触发仅用于明确配置的离线/外部已准备采集场景。
- stop 与写入使用同一把锁，关闭 HDF5 并 fsync 后才返回 `stopped=true`；重复 stop 保留失败标记。
- 断流超过 `stale_timeout` 会锁定失败。预览从独立缓存读取，预览失败不停止采样。
- Bridge 重启将未结束会话标为 `RECOVERY_REQUIRED`，stop 可以确认其 recorder 已结束，但 `fail=true`，不能封存为正常数据。
- Bridge 关闭仅结束自身订阅与录制；不调用机械臂停止、复位或急停。
- 封存复制已关闭的原文件，原始数据保持不变；上传 ACK 前不清理原始目录。

## HDF5 与时间语义

原始格式为 `arx_direct_teaching_hdf5_v1`，根 schema 为 `bodypipeline.arx.direct_teaching.raw.v1`。

```text
observations/qpos       [N,14]  左 J1..J6,gripper；右 J1..J6,gripper
observations/qvel       [N,14]
observations/effort     [N,14]  保留上游 joint_cur，不重新解释成扭矩
observations/eef        [N,14]  每臂 end_pos[6] + gripper
observations/images/{head,left_wrist,right_wrist}  可变长 JPEG
action                 [N,14]  同帧 qpos 的副本
action_eef             [N,14]  同帧 eef 的副本
timestamps/monotonic    [N]     完整观测取出时的主机单调时间
timestamps/source/{camera_id,left_arm,right_arm} [N]  ROS header 秒
```

根属性保存 schema、raw_format、complete、session_id、fps、profile_hash、capture_contract_hash。源时间戳不能为零、重复或倒退；数值必须有限，维度和相机帧数必须完整。HDF5 外部链接、软链接、虚拟数据集与外部存储均拒绝。

Server 在记录的单调时间上按配置 FPS 做有界最近邻快照采样，同一输出帧的图像、state/action 始终来自同一快照；独立检查各路 ROS header 时间偏差。它不会声称上游快照已经硬件同步。输出保留选中的源帧索引和单调时间，报告复用帧数及最大偏差。采样缺口、不同时间域、坏帧不会通过补零或放宽阈值掩盖。

示例的 20 ms 偏差阈值是待现场确认的配置；夹爪单位、时钟域、真实采样频率和 action 用于训练的时序关系均需核实。这些核实状态只写入后台元数据，不需要用户在页面增加审批操作。后续仅修改核实证据时，数据契约摘要不变；Server 的设备与 Profile 绑定仍用于避免不同格式混用。修改关节单位、相机话题或时间策略等数据契约后，旧文件不会自动兼容。

## 离线验证

```bash
uv run --locked pytest -q tests/test_arx_capture.py tests/test_multi_runtime.py
PIPELINE_TEST_LETOOLS_BIN=/path/to/letools uv run --locked pytest -q tests/test_arx_capture.py
```

测试使用独立 fixture，实际 LeTools 转换测试覆盖两个核实标记均为 false 的情况，不修改部署 Profile。覆盖采集生命周期、故障与重启、路径/会话绑定、自包含 HDF5、格式与 Runtime 隔离、旧 AgileX 回归、实际 LeTools 转换与质量工具。安装工具链时运行真实转换；缺少工具时的 skip 不代表通过。

2026-10-20 本地验证记录：

- 全量测试 199 项通过；最后的会话绑定和故障状态改动后，相关定向回归 44 项通过。
- 使用提交 `1c417cc9c205f85cd01a5e5860646f1594738354` 的真实 LeTools，v2.1 / v3.0 转换与 deep validate 均通过；两种格式各三路视频全部逐帧解码成功。
- 短合成 fixture 的 Doctor 结果均为 WARN，作业正确进入 `QUARANTINED`，没有将它们标成质量通过的真机数据。
- Ruff、Python 格式、JavaScript/Shell 语法和 `git diff --check` 通过。
- 本机 uv 0.9.4 低于项目要求 0.13.1，`uv sync --locked` 与 `uv lock --check` 被版本检查阻断。测试使用现有 Python 3.13 环境及临时目录中的 pytest-asyncio；未改项目依赖或锁文件，未宣称在锁定环境或现场 ROS Python 3.12 中完成验证。

真机验收仍包括：所有流的真实新鲜度、录制启停与排空、夹爪含义与单位、源时钟域、实际帧率及长期落盘负载。ARX 已增加独立的 Client 回放 Provider，复用原回放页面；使用方法与现场驱动衔接见 [ARX 真机回放](arx-replay.md)。
