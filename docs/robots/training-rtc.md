# Training RTC 开关

模型配置中增加 Training RTC，与 Inference RTC 并排且互斥。两个开关都关闭时为普通串行推理；Inference RTC 使用 inference_guidance，Training RTC 使用 training_prefix。开关选的是当前权重的运行方式，不会自动换成另一个目录中的 checkpoint。

Training RTC 开启时要求提供当前权重路径，检查 config.json 的 dit_config.generator_cfg.pi0_use_training_rtc=true、rtc_train_max_delay 为正整数。策略启动时再检查一次，防止开关开启后改成不匹配权重。Enactive 模型加载后保留训练配置的能力元数据，禁止给未训练 RTC 的模型强行开启 training_prefix。

三个端点/状态层一致：
- POST /api/inference/training-rtc：enabled 布尔值，checkpoint_path 为当前权重绝对路径；开启 Training RTC 自动关闭 Inference RTC。
- 既有 POST /api/inference/rtc 仍控制 Inference RTC，开启时自动关闭 Training RTC。
- 启动模型显式传递 ENACTIVE_MANIPULATION_USE_RTC=1、ENACTIVE_MANIPULATION_RTC_MODE=training_prefix。
- 执行器 /settings 接受 rtc_mode=off|inference_guidance|training_prefix；旧 inference_rtc 布尔字段仍兼容，但不能与 rtc_mode 同时传入。
- /api/inference/status 的 inference_rtc 对象兼容保留 enabled（任一 RTC 开启）、active（模型和执行器精确匹配）、executor_enabled，并新增 inference_enabled、training_enabled、mode、executor_mode、training_supported、train_max_delay_steps、trained_checkpoint、model_hz。
- 执行器与模型都报告 training_prefix 才显示“已生效”。

模式只在无活动任务、无活动 Rollout、策略关闭后修改，切换不会自行发送机器人动作。设置文件保存明确 mode，并兼容历史只存 enabled 的格式。普通推理与纯 DAgger 均可使用 Training RTC；在线 RLT Actor 仍不支持这一模式。

调度沿用已验证 RTC 重叠算法，Training RTC 的下一次 D 被限制到 min(S,H-S,rtc_train_max_delay)，与下一段实际跳过的前缀步数一致。暂停/接管/重配清空旧队列与尾段；接回第一帧从新的 observation、reset 和 episode identity 开始。

页面显示训练延迟范围（步数及毫秒）、实际重叠步数和推理耗时。若推理比训练允许的重叠窗口更慢，仍会等待模型，不能通过扩大到训练范围外或执行旧动作来保证不停顿。当前 checkpoint-9639 的上限为 5 步，30 Hz 时约 167 ms。

Rollout manifest 与上传 HDF5 已有 metadata.rollout 中增加 training_rtc 和 rtc_mode，不改变标准采集数据集字段或 action 定义。
