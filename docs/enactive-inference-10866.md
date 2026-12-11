# 10866 采集与推理模式

工作台不再通过全局 `recording_enabled=false` 锁死采集。两页均有独立模式按钮：

- 采集页：切换到采集模式 → 机械臂使能 → 实体按键采集。
- 推理页：切换到推理模式 → 机械臂使能 → 机械臂预备 → 开始推理。
- 切换按钮先暂停 Enactive，结束/保存当前 Episode，再切换驱动；无法确认保存时不切换。
- 打开/切换网页标签只读取状态，不启动设备、不切换驱动。

统一接口为 `GET/POST /api/control-mode`，适配器实现 `control_state/set_control_mode`。
ARX 驱动与反馈话题由底层适配器选择：采集使用 `v2_collect.launch.py` 和 master 反馈；推理使用
`v2_joint_control.launch.py` 和 slave 反馈。切换时关闭旧控制器/手柄，三路相机继续复用。
原始采集的 Profile 保持采集话题，推理的控制指令不会进入采集反馈队列。

## 合拢复位

两页复位均复用原 ARX 控制器 `reset_check/reset`。不使用 Enactive `episode_reset` 作为合拢复位。
目标仍为首次起臂前实测的六个关节角，不新增固定合拢角度：

- 采集：首次 `data[1]` 前通过原 `FoldResetReference` 记录。
- 推理：预备动作前调用同一控制器的 `remember_fold`；已有参考不会覆盖。
- 本用户硬件目录中的 `fold-reference-l/r.txt` 保存测量值，两个模式启动时恢复同一份参考。
- 缺少参考且当前已在预备位置时拒绝猜测。首次应从合拢位置启用并预备。
- Controller 参数由可信 `config/arx-x5-grus-control-profiles.json` 生成。
  `fold_reference_home` 仅复用采集的预备位置用于区分已抬臂状态，不是复位目标。

## 进程

工作台由 wzq 用户的 `bodypipeline-next-client-10866.service`、`bodypipeline-next-bridge-10867.service` 管理。
Enactive 由 gzq 用户的 `bodypipeline-enactive-client.service` 管理，dashboard 为 8080，policy 为 9998。
“启动策略”可在执行服务离线时点击：先按可信配置 `capture.inference.executor_start`
调用服务管理器，等待主执行服务 `/state` 就绪，再按 `policy_start` 加载所选权重并检查 `/health`。
只读状态查询和打开页面不会启动服务；启动策略不发送使能、预备、推理或 DAgger 控制命令。
真正执行仍需切换到推理模式、完成预备后点击“开始推理”。已有服务直接复用，启动失败可重试。
执行服务和模型连接状态独立检测，执行端离线不会把在线模型误报为已关闭。

`executor_start.command` 是由管理员配置的短时服务管理命令，不能直接填写长期运行的执行进程；
进程生命周期及重复启动由服务管理器负责，`startup_timeout_s` 默认 60 秒。
10866 的部署通过固定入口 `/usr/local/libexec/bodypipeline-enactive-start-10866` 启动 gzq 的现有服务；
sudoers 仅允许 wzq 以 gzq 身份无参数调用该入口，不授予任意命令或停止设备的权限。
配置为 `{"command": ["/usr/bin/sudo", "-n", "-u", "gzq", "/usr/local/libexec/bodypipeline-enactive-start-10866"], "startup_timeout_s": 60}`。
执行服务保持原有初始暂停模式；浏览器为策略启动预留 240 秒，覆盖执行服务启动与模型加载。

页面权重字段核对 policy 当前加载路径，不直接重载模型。
推理卡片的“关闭策略”先等待执行端确认暂停，并保留当前 DAgger 纠偏段、结束会话，
再退出由工作台启动的模型进程组以释放模型资源；不关闭机械臂控制器、相机或执行客户端。
关闭后可重新启动策略或改选权重。独立运行的 RLT/DAgger 服务有活动会话时须先结束；
工作台只关闭自己启动的模型进程，不终止外部模型服务。暂停确认失败时保留模型进程并显示错误。
ROS worker 设置 `PYTHONNOUSERSITE=1`，避免用户 NumPy 与系统 OpenCV 的 ABI 冲突。
RLT 保留独立服务配置。DAgger 与普通推理使用同一个 Enactive 控制进程和同一个本机控制地址；不再提供单独 DAgger 页面。

## 执行臂拖动纠偏

在 `#inference` 页选择“启用 DAgger”，完成使能和预备后，点击统一的“开始推理”。
“启用 DAgger”仅选择本次页面的推理模式，不请求执行服务、不创建纠偏会话、不驱动机械臂；
可以在开始前再次点击取消启用。开始推理时才创建 DAgger 会话并启动策略；未启用时使用普通推理。
正在执行推理或已有 DAgger 会话时锁定开关，结束会话后可更改。刷新页面会恢复运行中的 DAgger 状态；
尚未开始的选择需重新启用。策略服务未启动但配置了启动命令时，点击开始推理会先启动策略服务。
策略偏离时点击“拖动接管”，等待状态变为“人工纠偏中”后再拖动执行臂。
使用“保留并接回策略”继续模型控制，或“保留并暂停”“丢弃本段”处理当前纠偏。
“结束采集”保留正在进行的纠偏段并暂停，不关闭推理服务。卡片显示保留/丢弃段数、当前帧数和数据目录。
一次 DAgger 会话从“开始推理”到“结束采集”整段录制为一条 Episode，策略执行、人工接管和暂停都保留在同一条数据里，
并按帧记录控制来源分段；结束时自动转换为采集格式 HDF5 并上传，不再按每次人工纠偏拆段归档。

Client 通过统一 `POST /api/inference/dagger/control` 转发 `action/session_id/request_id`，
支持 `takeover/resume/save/discard/finish`。可用操作和状态由运行服务报告，页面/API 不包含 ARX 型号、SDK 或固定关节维度。
过期会话、只观测模式、正在处理控制操作、同时采集或回放时拒绝纠偏控制。
准备/复位与 DAgger 互斥；切换至采集模式先等待 `robot_quiesce` 的执行确认并结束当前纠偏。

本机 DAgger 复用 `http://127.0.0.1:8080` 的原生 `/state`、`/instruction`、`/control` API，
可信部署配置将 `capture.inference.dagger_dashboard_url` 指向相同地址。该地址只提供控制 API，
操作者始终使用 10866 的推理页。独立 8081 页面和服务已经移除。

ARX 常驻控制器在推理模式下屏蔽 `/arx_joy`。因此底层适配器通过两臂 `health_check/enable`
服务进入重力补偿，等待双侧确认；通过 `remember_fold` 重新开放策略输入后，用实时反馈位置接回。
这复用已有控制器服务，不需要重启驱动或重新初始化 CAN。纠偏数据导出与训练见 Enactive 的 `docs/closed_loop/arx_dagger.md`。

## DAgger 整段录制与上传

2026-11-11 丢弃链路补强：原生 `dagger:start` 的 HTTP 回执早于新 session 创建，
Client 现在等待同一 control revision 成功并确认新 session 后才绑定 Rollout，不能用旧 session 作为开始结果。
网页每次“丢弃本轮”显式提交已核对的 `rollout_id`；服务端验证当前 Rollout 与 backend 后，
先持久化 `discard_requested`，再查询、校验和结束执行端。因此执行端离线、旧 session 绑定或停止失败
不会让已指定本轮在后续正常结束时自动上传；失败仍需确认执行端实际停止，禁止以正常保存兜底。
执行端控制仍严格校验 session，不能靠放宽归属校验去停止另一个会话。
取消同时写入关联 capture 并通知 UploadAgent 中断传输；转换完成、回执同步和重试不得覆盖取消状态。
此操作不会删除先前已经上传的远端数据，历史误上传需另行指定记录后处理。

纯 DAgger 支持“丢弃本轮”：策略执行、人工接管或暂停时都可点击，确认后结束当前 DAgger 会话与整段录制。
Client 在请求执行端结束之前持久化丢弃标记，确保停止失败、重试或重启也不会自动转换、上传这条数据。
原始数据保留，Rollout 列表显示“本轮已丢弃 · 不转换 / 不上传”；不提供重新上传入口。
若结束失败，页面会报错，必须以实际控制状态为准；不要因此认为机械臂已经停止。
原有“丢弃本段”仍只处理当前人工纠偏。RLT 使用训练回合自己的丢弃入口。

DAgger 默认按整段会话归档：从“开始推理”到“结束采集”的所有帧（策略执行、人工接管、暂停）组成一条 Episode，
并记录每帧的控制来源分段。整段数据复用 Rollout 录制与发布管线，结束后转换为采集格式 HDF5 并自动上传，
不再按每次人工纠偏拆成 `correction_XXXXXX` 分段上传。数据集名称在开始推理时输入，留空时回退为
`DAgger-<权重父目录名>__<权重目录名>`。本地目录沿用 `DAgger/<数据集名>/<日期>`，上传名称不带数采员后缀；
HDF5 属性包含 `rollout_operation`、`control_source_segments` 与 `full_trajectory`，训练侧可按控制来源筛选策略帧或人工帧。

“操作”列支持删除整段 Episode：本地 HDF5、原始录制和已上传副本均移入回收站，删除标记跨重启保留。
正在录制的会话须先结束，不通过删除按钮切换机械臂控制状态。原始三路图像和关节反馈持续写盘；
结束采集后整段封装并加入既有 UploadAgent 队列，不等待下一次录制，也不要求浏览器保持打开。尚未正常结束或已丢弃的会话不上传。

历史按段纠偏数据仍保留在 DAgger Episodes 面板供查看和删除。可信配置 `capture.inference.dagger_episode_mode=segments`
可恢复旧行为：由 `capture.inference.episode_provider=enactive_arx_kinesthetic_v1` 通过本机 Enactive 的 `/dagger/episodes`
同步每次人工纠偏的 bundle，并按 `DAgger/<权重父目录名>__<权重目录名>/日期/episodeN` 保存与上传。
默认 `session` 模式不导入这些按段 bundle，避免与整段 Episode 重复。整段模式下 Enactive 仍会按段请求外部录制握手，
Client 只确认纠偏边界（begin/heartbeat/end）并返回整段 Rollout 的当前帧数，不再创建第二份采集、不写按段状态；
丢弃的纠偏段在整段录像里标记为不用于训练，原始帧仍保留。Client 重启后不再确认已丢失的整段录制。
每次启用 DAgger 并开始推理时，
都查询推理服务实际加载的权重，固定写入本次会话的元数据；缺失权重信息时保留原始数据并报错，不猜测归属。

旧按段流程复用采集工作台的 raw 发布、Episode 编号、转换状态、后台上传和回收站流程：先保存 `.raw` 并显示保存路径，
再后台生成 HDF5，转换完成后自动上传。raw 始终保留；转换失败或重启后从已保存 raw 重试，不必重新采集。
纠偏 `.raw` 的内容是带完整标记与校验的 JSONL/PNG ZIP 容器（`enactive_arx_kinesthetic_zip_v1`），
与工作台 ROS 原始流的 SQLite 格式显式区分；不伪造原始采集里未提供的速度、力矩或末端数据。prompt 保留于文件元数据供训练使用。

旧按段文件采用 `arx_kinesthetic_hdf5_v1` 格式，保留 `observation.state`、下一时刻实测位置 `action`、
真实原始图像、原始反馈/时间戳及来源清单，不填造未采集的速度、力矩或末端状态，也不伪装成普通直接示教格式。
原始包不重采样或补帧，使用实测时间轴及 `action_dt`；超过 0.25 秒的标签间隔和末尾缺失未来动作通过 `action_valid_mask` 标记，
不因为训练采样条件阻止原始文件保存/上传。模型训练仍通过明确的重采样与筛选流程构建。
原生 JSONL/PNG 纠偏数据继续保留，原有 LeRobot 导出和 DAgger 混训流程不变。
