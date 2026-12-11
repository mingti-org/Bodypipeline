# 分阶段 Training-Time RTC

适用：支持 Training-Time RTC 的 Stage 1 checkpoint、`replay_scope: insertion_v1` 的 RLT 会话。

1. 启用 RLT 与 Training RTC，准备匹配 checkpoint / instruction 的策略。Inference RTC 仍不能与 RLT 联用。
2. 开始推理：VLA 使用 Training RTC 完成抓取、搬运和接近。
3. 点击进入 Stage 2：按钮先显示等待当前动作段完成。预热未达标时只在完整 RTC 周期之间打开记录标记，VLA、Training RTC、预测前缀均保持；退出 Stage 2 同样不重置。预热达标后真正交给 Actor 时才清空旧预测、获取新观测，并使用普通 Actor 动作块。
4. 点击成功或失败：立即结束本轮执行并等待执行器停止回执，然后显示来源弹窗。选择 VLA / Actor / 人工干预后才持久化结果并允许入池。未选择时保留待标注记录，不训练、不自动开始下一轮。
5. 人工干预覆盖本次 Stage 2 整段，使用实测关节反馈；VLA/Actor 来源必须与实际控制源一致。额外的 RTC 回放特征在停止后整理，最后不足一块的动作按实际步数记录。

普通“结束 Stage 2”仍只关闭记录区间，预热 VLA 和 Training RTC 连续执行；成功/失败则按新的操作要求停止。旧原生 stage2_success / stage2_failure 协议保留兼容，新 Client 使用 stage2_result → label_source。

同一个执行会话只允许一个插入区间；原 DAgger 接管和保留纠偏流程不变。弹窗可稍后标注，页面会显示“选择来源”，刷新/断线重连从服务器恢复；不选择不会入池。停止超时不弹出可选弹窗，允许显式重试。

## 交接与记录

- 用户 Training RTC 偏好保留；`rl_training.effective_rtc_mode` 报告实际阶段模式，`phase_handoff_pending` 报告交接状态。前端不会把“设置开关仍选中”显示为 Actor 正在使用 RTC。
- `env.<backend>.vla_rtc_mode: training_prefix` 写入当前 job 的配置与请求身份。旧训练执行端缺少协议或模式不匹配时拒绝交接。
- RTC 的重叠 d 不超过 checkpoint 训练最大 delay、C−1 和 H−C。推理超过重叠预算时等待模型，绝不继续吃旧队列。新预测的前 d 步已经执行，不重复下发。
- 最多一个模型请求与一个执行请求并行。真正交给 Actor 或人工接管时才作废待用预测、重取观测；预热期间的 Stage 2 记录标记保留 RTC 预测。普通 Actor 的参考块仍关闭 RTC，从新状态计算。
- `phase-*.pt` 保存阶段标记或真实交接事实；`rtc-*.intent.pt` / `.receipt.pt` 保存所有 RTC 执行动作审计。预热 Stage 2 内，一个 RTC 周期的已执行旧前缀和新后缀合成一个训练样本，重复前缀和未执行预测不计入。周期长度来自任务配置，短块通过 valid mask 处理。
- `rtc-replay-*.pt.gz` 后台保存区间观测、下发动作、回执和可用实测反馈。磁盘写入积压或回执缺失时明确拒绝该回合入池。机械臂停止后才计算普通 VLA 的特征及参考动作，写入标准 `chunk-*`；Critic 的执行动作与 Actor 的普通 VLA 模仿参考独立。现有人工标记仍使用实测动作。
- 旧兼容协议的 `stage2-sealed.pt` 在预热成功/失败边界持久化结果，`rtc-replay-state.pt` 报告整理进度。未整理完整的崩溃残留不会进入训练；旧数据读取格式不变。
- 新流程以 `source_annotation.pt` 持久化停止中、等待来源、已提交状态；原始 `source` 保留控制事实，`operator_source` 记录选择。先写来源再解除采集等待，最后整理完整写 `outcome.pt`。未标注、回执缺失或实测缺失不冒充有效训练数据。历史数据与日志不改写。

## 验证边界

实现与回归测试使用 CPU、模拟模型、模拟执行器及临时日志。没有启动机械臂动作或进行实机验收。本次来源弹窗发布需要保存并重载空闲 RLT 训练会话、重启 Client 并恢复当前权重及最新训练快照；Bridge 和普通机械臂执行器不重启。
