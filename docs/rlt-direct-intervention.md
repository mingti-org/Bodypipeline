# Stage 2 执行中人工干预

此功能与 DAgger 自由拖动接管独立。进入 Stage 2 后 VLA（预热中）或 Actor 继续输出；人工干预后点击“成功”或“失败”，机械臂停止并确认后，浮层选择“人工干预”。独立的“标记本段人工干预”按钮已移除。标记覆盖本次 Stage 2 整段，原控制来源仍保留。

来源选择本身不发送 takeover/resume/stop，也不修改机械臂控制模式、力矩或执行保护。支持当前 ARX mixed / insertion_v1 任务，新 worker 声明 result_annotation_supported 与 direct_intervention_supported。等待来源期间不入池；可稍后标注、断线重连后继续，不能开始下一回合绕过标注。

逐执行步的关节反馈从 native receipt 的 feedback_trace 提取，要求左右臂时间戳在实际执行起止之间且新鲜、维度和数值有效。预测、下发目标和实测反馈分别保存，不用目标补缺。操作标记以 rlt_concurrent_drag_v1、run_id、episode_uuid、segment_id 和 request_id 持久化到 episode journal。人工干预的控制来源仍保留 VLA/Actor，另设 direct_intervention 标签。

回合结束后，对标记阶段的合格模型执行块校验完整实测数据，统一经当前 checkpoint action encoding 的 encode_robot 转成训练动作。Critic 使用实测轨迹；成功片段的 Actor BC 也以实测轨迹为目标，失败片段用于 TD 而不作为成功示范。VLA reference、原始模型请求和奖励不改写。任何合格块实测缺失时，整段标记模型块拒收，并报告 direct_intervention_admission；原始证据保留。

旧 DAgger 接管、记录和入池规则保持。其 human_bc 开关并非本功能的开关。旧 Replay 没有标记时逐样本语义不变；本功能不为旧样本补人工标签，不改变旧快照契约或张量字段集合。成功标记通过既有 intervene_flags / source_human 张量参与学习。

本次离线测试不代表真机并行受力已经验证。机械臂原有跟踪误差、限位和 Actor 执行保护仍然生效。
