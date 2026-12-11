# ARX 双臂真机轨迹回放

Client 继续使用已有的“数据回放”页面。采集停止并选择保留后，可从采集记录的“回放”入口进入，也可在回放页选择数据集和 Episode。无需先上传或等待 Server 转换。本轮不修改页面、按钮和统一 `/api/replay/*` 接口，也不增加人工审批步骤。

**2026-10-21 状态：共用采集驱动的回放实现已写入本地，使用模拟反馈验证；尚未部署、未编译现场 ROS 驱动、未执行真机回放。** 旧的独立回放工具后端仍兼容，但不能在采集驱动占用同一 CAN 时启动。

## 使用流程

1. 点击开始采集，依次按实体起臂/归位键、重力补偿键；按键准备阶段不录制。
2. 点击“结束录制”，等页面进入采集结果状态，再保留数据。
3. 从原回放入口选择这条 Episode，点击原有的“开始真机回放”。执行器从实时反馈位置平滑对齐第一帧，再重放两臂和夹爪轨迹。
4. 正常完成后持续保持末帧目标；页面停止回放后保持停止时的位置。反馈丢失或执行异常会停止推进目标并报告失败。
5. 再次点击开始采集时，Bridge 停止发送回放目标并等待 DDS 发送确认，然后等待新的实体按键序列。它不自动执行回零、重力补偿或电机停机；实际控制模式仍由实体按键切换。

录制期间不能启动回放；回放运动期间不能启动采集。这些约束在底层执行，不增加页面操作。

## 实现与边界

```text
已保留的 episode.hdf5
→ Client 原有 /api/replay/* 与 ReplayService
→ arx_tool ReplayProvider
→ 独立 arx_runner.py 进程
→ 本机持久化运行的 ARX Bridge /replay/*
→ 复用 arx-data-studio/ros_motion.py 的 Motion
→ 专用 JointControl 命令话题
→ 同一套 remote_master 双臂驱动 / CAN / SDK
```

两臂持续从 `/arm_master_l_status`、`/arm_master_r_status` 发布真实反馈。回放命令单独使用 `/bodypipeline/replay/left/joint_control` 与 `/bodypipeline/replay/right/joint_control`，不把命令话题伪装成反馈，也不改变原采集 Profile 与数据契约。

驱动补丁只在 `remote_master` 分支、且显式配置 `direct_teaching_replay_topic` 时，注册现有 `JointControlCallback`。回调复用原来的关节位置控制与夹爪接口。未配置该参数时驱动行为保持原样。消息的前七位是单臂六个关节加夹爪；第八位是原消息定义中的未用槽位。

Bridge 加载已安装工具的 `Motion`、`validate_motion` 和 `validate_feedback_position`，沿用首帧对齐、连续反馈到位确认、心跳超时和运动范围检查。它不创建 SDK、不启停驱动、不切换 CAN 占用者。底层读取 ROS 图，确认命令订阅者与实际反馈发布者来自预期的两个控制器。

回放控制与 recorder 共用互斥锁。重新采集前清空发布目标，再等待可靠 DDS 发送确认；确认失败则不进入录制，保留可停止恢复的 session。DDS 确认不是实际模式切换回执，当前 `RobotStatus` 也没有控制模式字段，现场仍需验证按键切换与目标停止的时序。延迟到达的旧回放 stop 不会重新取得位置发布权。

## 配置与后续部署

`configs/client.arx-x5.json` 已提供新后端示例：

```json
{
  "replay": {
    "enabled": true,
    "provider": "arx_tool",
    "backend": "capture_bridge",
    "bridge_url": "http://127.0.0.1:8091",
    "hardware_profile": "/home/ey/arx-data-studio/runtime/robot-profile-x5-2025.json",
    "controller_nodes": ["arm_master_l", "arm_master_r"],
    "command_topics": [
      "/bodypipeline/replay/left/joint_control",
      "/bodypipeline/replay/right/joint_control"
    ],
    "tool_root": "/home/ey/arx-data-studio",
    "python": "/home/ey/ROS2_AC-one_Play/tools/.collect_venv/bin/python",
    "speed": 1,
    "alignment_duration": 5
  }
}
```

Client 与 Bridge 使用相同配置与 `PIPELINE_BRIDGE_TOKEN`。Runner 从环境读取令牌，不把令牌放进命令行。`hardware_profile` 是既有执行工具的硬件参数文件，与数据采集 Profile 分工不同；左、右臂对应 `can1`、`can3`。Bridge 的 ROS 环境必须能导入 `arm_control` 消息及原执行工具的依赖。

远端恢复后需要完成以下部署工作，本轮未执行：

1. 在实际驱动仓库检查并应用 [可选回放入口补丁](../../patches/arx-x5/0001-direct-teaching-replay-input.patch)，在 ROS 工作区重新编译 `arx_x5_controller` 及所需依赖，加载新 install 环境。补丁已在本地 `ARX_X5` 源码上通过 `git apply --check`；现场版本仍需核对。
2. 在操作者安排的驱动重启窗口，将原采集驱动的启动入口替换为 [共用驱动 launch](../../deploy/arx_capture_replay.launch.py)，使用 [双臂配置](../../configs/arx-x5-capture-replay-controller.yaml)。它沿用原有 CAN、节点名称、起臂姿态和反馈话题，增加两个专用命令话题。原厂 `v2_collect.launch.py` 虽声明 `params_file`，其 Node 却使用硬编码路径，因此不能只传一个参数期待生效。
3. 该 launch 可由现场现有驱动服务调用 `ros2 launch /实际路径/Bodypipeline/deploy/arx_capture_replay.launch.py`，或显式传 `params_file:=/实际配置路径`。只能替换原启动入口，不能与另一套占用 `can1/can3` 的驱动同时运行。按键和相机服务沿用已有部署。
4. 更新 Client、Bridge 的代码与配置，确认 Bridge 运行环境可加载硬件参数和 `arx-data-studio` 模块。先查询 `/replay/health` 与 `/replay/status`，再由现场操作者验证实际回放、停止和回放后采集。

`backend` 未配置时仍使用原 `installed_tool` 后端，由 `arx-data-studio/ros_client.py` 连接旧回放服务。它的目标/反馈话题约定与当前采集驱动不同，不支持上述自动交接。仅需要原采集功能、还未准备共用驱动时，可以将 `replay.enabled` 设为 `false`；没有补丁时，新回放后端会明确报告缺少入口。

## 数据来源与时序

- 新采集包回放 `observations/qpos`，顺序为左 J1..J6、左夹爪、右 J1..J6、右夹爪。ARX 对齐 HDF5 使用 `observation.state`。
- 训练用 `action` 保持原样，不作为默认回放输入。不重复应用编码器夹爪映射，不改变单位或裁剪原值。
- 新采集包使用记录的单调时间戳，将轨迹线性插值到文件声明的 FPS，以适配已有工具的固定频率接口。首末位置保持，末帧停留最多延长不足一个采样周期。
- 有 FPS 属性的旧 `observations/qpos` HDF5 可以读取；没有 FPS 的旧文件必须在部署配置显式设置 `replay.legacy_fps`，不猜测旧文件帧率。
- 准备缓存只保存位置与帧率，不复制相机，不改源文件。这里的执行限位不参与 Server 的转换与数据质检。

## 进度与停止协议

Client 的公开接口保持不变。Bridge 内部新增认证后的 `GET /replay/health`、`GET /replay/status` 和 `POST /replay/start`、`/replay/heartbeat`、`/replay/stop`，仅通过 loopback HTTP 访问。

同一 owner 的相同启动请求幂等，不同轨迹不能覆盖同一 owner。Runner 将 Motion 的轨迹进度转换为原 Client 帧进度，只有实际末帧反馈满足容差后才报告完成。页面停止、Client 关闭或 runner 退出时，仅停止本任务 owner；启动响应丢失时尝试停止同一个 owner，不重发启动。进程被强制结束时由既有 3 秒心跳超时停止推进目标。

这些停止操作不等于硬件急停，也不退出 SDK。新一轮采集须从页面发起，Bridge 才会停止发布保持目标并交回实体按键准备流程。

## 本地验证

```bash
uv run --locked pytest -q tests/test_arx_replay_bridge.py tests/test_arx_replay.py tests/test_replay.py tests/test_arx_capture.py tests/test_arx_buttons.py
```

测试覆盖双臂夹爪顺序、格式与时间重采样、源文件不变、原 Client 回放接口、owner 和异常停止、采集/回放互斥、发送确认失败恢复、回放后实体按键准备，以及 runner → HTTP backend → Bridge → 既有 Motion 的离线完整执行。ROS 传输用替身，既有 `ros_motion.py` 存在时运行其真实状态机；缺少相邻工具仓库时对应测试明确 skip。

2026-10-21 本地结果：新增专项测试 20 项通过；在现有 Python 3.12 环境运行全量回归 245 项全部通过、无 skip，包含通过 `PIPELINE_TEST_LETOOLS_BIN` 指定的真实 LeTools 转换检查。Ruff 检查与格式、JS/Shell 语法、launch Python 语法、`git diff --check`、驱动补丁 `git apply --check` 均通过；uv 0.13.1 的 `lock --check --offline` 通过。本轮未改依赖或锁文件。

本地通过不能证明驱动已成功编译、ROS 发布订阅时序符合实机要求或机械臂已完成运动。这三项留待远端恢复后验证。
