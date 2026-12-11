# 推理页 Rollout 录制

保留原推理页布局。在推理/RLT/DAgger 三个操作卡下增加完整任务录制面板，记录开关由服务端保存，默认启用；开始推理先等待录制器拿到所有必要相机与关节流，再提交执行请求。页面刷新或切换标签不停止后台记录。

暂停、接管、接回保留在同一 Episode 中。原有 DAgger 片段采集、保留、丢弃和上传保持原流程；DAgger 丢弃只将对应 Rollout 人工段标为不用于训练，不删除完整任务的原始数据。新增“结束本轮并保存”先等待执行器确认停止，再封存；原有 DAgger 结束采集、关闭策略也会结束关联 Rollout。复位、预备、切换后端或修改参数前需先结束本轮。

RLT 原有 Success/Failed/弃用回合的成功回执会封存关联 Rollout 并保存相同结果，不额外停止或重启训练任务。新增结束按钮通过既有 quiesce 停止当前执行，RLT 活跃时也会结束其当前训练会话。普通用户继续训练时应使用原有 RLT 结果入口。

## 数据和边界

目录为 `<Client root>/rollouts/<episode_id>/`：

- manifest.json：模型配置、Profile、任务、结果、来源片段、完整性、原始数据位置。
- observations.raw：复用 ARX RawJournal 的 SQLite 原始消息库；各路压缩图像原始字节、双臂位置/速度/电流/末端数据、ROS 时间和主机单调接收时间。保留实际采样率，不补帧或用浏览器预览替代。
- executor-events.jsonl：复制已授权目录中的 Enactive 原始执行日志，带来源文件、偏移和接收时间。首次附着跳过历史事件，再放行开始推理。
- events.jsonl：Client 请求事件，与执行器生效事件分开。
- worker-status.json：各路计数、最近接收年龄、队列拒收数、日志错误与动作覆盖范围。

普通 Enactive / 纯 DAgger 的片段边界来自执行器 control 事件。人工拖动不虚构 teacher action；仅记录实测状态。Enactive 现有动作日志是实际发送的插值终点，不包含每条高频插值命令，也不保证模型观测与所有原始相机帧已有精确引用。`action_complete` 固定为 false，不宣称已经得到完整训练格式。

PhyAI 记录相同机器人原始观测，但动作日志尚未接入。RLT 动作日志覆盖不完整；这些模式的控制来源来自状态采样并明确标注 `sampled_status_not_exact_boundary`。`complete` 表示观测写入正常结束，不等于全部动作标签齐全。新记录先保存在本地，可下载原始 ZIP；未加入既有 DAgger 上传队列。

重启时将未封存回合标为 INTERRUPTED，不恢复运动，不拼接出虚假的连续回合。开始失败不放行推理；执行请求超时后继续保留录制，因为超时不证明动作未执行。录制进程失败、传感器持续中断、磁盘低水位或 manifest 写入失败时请求执行器停止；停止失败明确保留错误。该路径依赖既有执行服务，不替代独立急停。

## 配置

在 capture.rollout 显式绑定 provider、可信进程命令、仓库和执行日志源：

```json
{
  "enabled": true,
  "provider": "arx_ros2",
  "command": ["bash", "/path/to/pipeline/client/rollout_providers/run_arx.sh", "/path/to/ros/python"],
  "cwd": "/path/to/project",
  "repository": "/path/to/ROS2_AC-one_Play",
  "startup_timeout_s": 20,
  "stale_seconds": 3,
  "min_free_bytes": 5368709120,
  "max_queue_bytes": 134217728,
  "journal": {
    "dashboard_url": "http://127.0.0.1:8080",
    "allowed_roots": ["/path/to/Enactive/outputs/dagger"]
  }
}
```

Provider 校验 ARX_X5 Profile，并从 Profile 读取相机和双臂反馈 topics。必须配置实际执行臂反馈 topics。采集进程仅订阅既有 ROS 消息，不打开相机、不创建控制节点、不发布机器人命令；可与既有纠偏 recorder 同时运行。新增机器人应新增 Provider，禁止在通用页面和 RolloutService 中加入机器人分支。

## 接口

- GET /api/inference/rollouts：录制设置、当前回合和最近 100 条记录。
- POST /api/inference/rollouts/settings：`{"enabled": true}`；仅在回合外切换。
- POST /api/inference/rollouts/{id}/end：`{"result":"unknown|success|failed|aborted"}`；幂等停止与封存。
- POST /api/inference/rollouts/{id}/result：结束后标注任务结果。
- GET /api/inference/rollouts/{id}/download：原始 ZIP，包含恢复所需的 WAL（如果存在）。

start / dagger / stage1 复用原 API，可用可选 record_rollout 覆盖新回合的默认录制设置。暂停后重新开始继续同一回合；已有回合不可通过该参数停录。开始请求 ID 持久化，重试不重复执行。新脚本和样式公开加载，数据和写操作沿用工作台认证与 Origin 校验。
