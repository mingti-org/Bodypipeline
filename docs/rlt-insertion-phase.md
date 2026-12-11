# 插入阶段预热与 Stage 2

新建论文式预热使用 `training.replay_scope: insertion_v1`。权重、指令、Profile、动作块和动作编码仍沿用原任务绑定。

1. 服务端预热 YAML 配置 `training.vla_warmup` 的 Loss、EMA 与连续 Joint Update 门槛；Client 不再要求设置回合数。
2. 操作者开始推理后，前段始终使用 VLA，前段动作不进入本次训练回放。
3. 到达插入位置后点击“开始插入阶段”。请求携带 run_id、episode_id 和 request_id；从下一个动作块开始生效，正在执行或已经选出的动作块不追溯入库。
4. 预热时仍由 VLA 执行插入段。点击 Success/Failed 标记本次插入尝试；未开始插入时只能弃用，不能计为成功或失败。
5. Replay 达到 `min_replay_episodes` 后立即执行 Joint Update。Critic 使用原始 Q loss，Actor 使用 BC-only loss；两项 Loss EMA 连续满足阈值后，操作者可选择 Stage 2。选择只授权 Actor 在插入段执行；前段仍为 VLA。下一回合保留 Stage 2 选择，但必须重新点击“开始插入阶段”。
6. 回放仅保存插入段。可靠、完整、实际入库的插入回合作为采集诊断计数，不再参与预热门控。前段、未开始插入、空回合、弃用、不可靠或入库被过滤的回合不影响 Loss 门控。

页面显示插入阶段是否开始、等待动作块边界、Stage 2 是否已选择、插入完整/成功诊断数、Critic EMA、Actor BC EMA 和连续达标 Joint Update 次数。阶段选择与预热就绪不代表真实任务能力验收通过。

旧整流程回放与新插入回放使用不同契约。旧任务、日志、数据不改写；旧论文式预热不能直接恢复为插入阶段任务，需要新建预热。恢复新快照验证范围、回合计数与任务契约，不自动开始回合或打开插入阶段。

测试覆盖 Client API/前端、原生 mock 收集、真实 CPU Actor/Critic 更新和快照恢复。测试不连接机器人，不启动真实策略。
