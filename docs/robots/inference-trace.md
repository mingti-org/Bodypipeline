# 推理闭环记录

模型推理页新增“推理闭环 · 目标与实测”。开始普通 Enactive 推理或纯 DAgger 策略段时自动形成独立 run；暂停、人工接管、结束和执行异常结束该段。页面关闭不影响记录。组件不调用任何机器人控制接口，也不依赖 `/api/joints` 的浏览器轮询来补造历史。

## 当前数据源

`enactive_arx_journal` 只读现有执行器 `GET /state` 和允许目录内的 `events.jsonl`：

- `student_prediction.input_proprio_state`：这一请求实际使用的模型输入，按同一 control revision 绑定到后续动作。现有执行日志在预测返回后才写入它；请求失败或被取消、尚无此事件时不能补造输入。
- `action_executed.execution.last_joint_target`：实际发送给驱动的插值终点；与记录中的 target 校验一致。中间约 200 Hz 的逐条插值命令不在现有日志中，因此不伪装成已记录的全频率命令。
- `feedback_trace[target_index=1]`：单步执行窗口末尾的实测状态。不是命令确认或“已到位”回执。只接受该步开始之后、完成之前且未过期的每臂反馈；否则该臂的 measured/error 留空，原始值保存在 raw_measured_state。

该入口支持当前常驻 Enactive ARX 普通推理和纯 DAgger 策略执行；PhyAI 和 RLT 租约执行暂不提供同样的日志合同，页面明确显示记录源未接入，不拿普通推理的旧记录冒充这些模式的新执行。

执行耗时和反馈 age 均由执行器主机的单调时钟计算。`arrival_latency_ms` 固定为空：未记录驱动确认/达到目标事件，不能推断物理到达延迟。策略请求起始时刻仅为 `event.time - request_elapsed_s` 估计；精确观测采样时刻、真实 request ID 和 trajectory ID 缺失时留空。追踪 command ID 使用来源日志字节偏移，保证可追溯，绝不声称它是驱动下发的确认 ID。

## 配置

在 Client 配置的 capture 中增加：

```json
{
  "inference_trace": {
    "enabled": true,
    "provider": "enactive_arx_journal",
    "dashboard_url": "http://127.0.0.1:8080",
    "allowed_roots": ["/home/gzq/Enactive/outputs/dagger"],
    "max_samples_per_run": 1000000,
    "min_free_bytes": 536870912
  }
}
```

配置只属于 Client，不修改机器人 Profile/hash、Bridge、控制器或 Enactive。来源目录切换和截断形成新的来源 generation；首次接入跳过已有日志，不把历史动作误标成现场正在执行。断线后从持久游标恢复，重复动作不重复计数。磁盘不足或达到单段容量限制时停止追加并显示原因，不影响机器人执行。

记录位于 `<client root>/inference-traces/<run_id>/`：`run.json` 保存边界、模型说明和源路径，`samples.jsonl` 保存原始三路数字、时间和有效性掩码。`cursor.json` 保存来源文件位置。已保存记录不自动删除。

## 接口与可视化

- `GET /api/inference-traces`：来源状态和最近 100 段记录。
- `GET /api/inference-traces/{id}/samples?after=0&limit=1000`：原始顺序样本，最多 3000 条/页。
- `GET /api/inference-traces/{id}/overview`：有界历史概览，每个时间桶保留起点和最大误差样本，首末样本保留。完整原始数据不被降采样覆盖。
- `GET /api/inference-traces/{id}/download`：manifest + 原始样本 JSONL；下载开始时截取有限长度。
- `WS /api/inference-trace-stream?after=...&cursor_run=...`：每约 200 ms 推送新增记录，可从游标续传。必须通过用户凭据或登录 cookie，cookie 连接验证同源 Origin，并持续检查有效期。该通道不接受运动指令。

实测为蓝色实体模型，目标为橙色幽灵模型，红色连线表示法兰空间差异。灰色点显示对应模型请求的输入。三维、关节曲线、热力图、数值表共用时间游标。暂停画面仅冻结显示，后台继续记录。实时窗口保留最近 2400 步；历史段使用概览回放，原始样本可查询、导出。

坐标来自现有 x5_2025 URDF。双臂安装间距和工具 TCP 仍未现场标定，不能把法兰误差当作已标定的 TCP 误差。夹爪维度是原始电机角，不换算为开口米数。
