# Inference RTC 与推理工作区标签页

模型配置增加 Inference RTC 开关，与执行步长并排。默认关闭；开关保存到 Client root/inference-rtc.json，只能在结束 Rollout/任务并关闭模型策略后修改。开启开关不启动机器人，也不加载模型。下次“启动策略”或普通推理冷启动时，显式启动 Enactive inference_guidance 模式，并等待执行器 settings 确认。两端均确认才显示“已生效”。

开关使用 POST /api/inference/rtc，body 为严格布尔 enabled。通用路由转发到支持该能力的推理 Provider；其他后端明确显示暂不支持。运行期间、人工接管、RLT 占用、已有 Rollout 时拒绝切换。Rollout manifest 记录 inference_rtc，执行日志保留 RTC 开关、实际重叠步数和完整模型动作块。

Enactive 模型加载传递 ENACTIVE_MANIPULATION_USE_RTC=1 和 ENACTIVE_MANIPULATION_RTC_MODE=inference_guidance，并移除部署命令中的 --disable-rtc。新 mode 参数只在显式配置时覆盖 checkpoint 的 training RTC 标志；原有 use_rtc 行为保持兼容。关闭时强制 use_rtc=0 / mode=off。模型不支持 RTC 或报告模式不匹配时不放行执行。

常驻执行器实现与 Enactive RTC 合同一致的逐步重叠调度：

1. 第一段动作执行到 S 步时获取新观测，启动下一次模型请求。
2. 请求携带 rtc_delay=D；同时逐步执行旧动作块的 [S,S+D) 尾段。
3. 接受新动作块前必须完成上述尾段；新块跳过实际已覆盖的前 D 步，从 [D,S) 继续。
4. D 从上次实际请求耗时估计，并限制为 0 <= D <= S <= H-D。执行步长必须小于 H；新结果过慢时保持等待，不重复或外推旧动作。
5. D==S 时新块没有非重叠前缀，仍从旧尾段执行后的新反馈发出下一请求，不能重复使用旧观测。
6. 暂停、人工接管、接回、结束、配置切换都清空剩余计划和尾段；迟到预测按控制 revision 丢弃。接回使用新 episode identity 和 reset，清除模型历史 prefix。

当前支持普通 Enactive 推理和纯 DAgger 的模型段。RLT Actor 不支持同样的 RTC 合同，RTC 开启时不准备或进入 RLT；需关闭策略、关闭 RTC 后使用 RLT。状态显示配置、执行器与模型实际模式，不能把勾选等同于执行中。

页面横向标签：推理控制、DAgger 数据、Rollout 记录、推理闭环。默认推理控制；同一浏览器会话保存选中标签。切换不发出推理/机器人写请求，不改变后台录制、保存或上传。推理控制保留相机、机械臂、模型和原有三种执行操作；关节曲线默认折叠。数据、录制和闭环模块分别显示，顶部始终显示执行与 Rollout 摘要。

非控制页暂停浏览器相机/关节轮询；DAgger 数据页按需刷新列表；只有闭环页激活三维场景与记录流。后台 InferenceTraceService 和 RolloutService 继续记录。标签支持左右方向键、Home/End，并具备 tab/tabpanel 与 aria-selected 语义。
