# 完整 Rollout → 采集格式 HDF5 → H800

Rollout 封存后自动使用原有 ARX 采集转换器 convert_raw、ArxWriter、validate_capture 和 UploadAgent。一个完整任务生成一个 HDF5，不在 policy/human/hold/transition 边界拆分，也不筛掉暂停或被标记排除训练的原始帧。历史完整 SAVED Rollout 自动补转换、补上传；中断/失败原始包不伪装成完整训练数据。

## 格式契约

与原采集完全相同：bodypipeline.arx.direct_teaching.raw.v1 / arx_direct_teaching_hdf5_v1。字段路径、dtype、形状、JPEG 存储和时间对齐规则不分叉。action 等于同帧 observations/qpos；action_eef 等于同帧 observations/eef。模型预测/发送命令仍在原始执行日志，不替换既有采集训练标签。

源数据按头部相机原始时间轴与其他流的 ROS 时间最近匹配，保留全部头部相机帧，并使用同一对齐报告报告缺帧、源样本重复使用和时间偏差。新录制使用与采集工作台相同的 ROS 订阅队列配置。

同一 HDF5 内包含模型执行和人工接管的全部观测。来源边界、帧范围、模型信息及导出时结果放在标准上传包已有 metadata JSON 的 rollout 子项，不增删训练数据集字段。H800 仍接收一个标准 episode.hdf5，按原单文件协议进行 SHA-256 校验和 COMMITTED 回执。

result_at_export 是封存包的标注快照；上传后的本地结果修改不会悄悄修改远端不可变包。training_excluded 是来源标注，当前兼容 HDF5 不按此删帧，也不自动改变训练加载器的采样或 loss 策略。

## 生命周期与位置

- 录制期间只写原始 ROS 消息与执行事件，推理和接管均不依赖浏览器。
- 结束后，独立低优先级进程转换，避免在机器人控制路径编码/对齐。
- 转换前检查 raw 完整性、会话与 Profile；完成后用采集校验器验证，确认 HDF5 帧数与 raw 头部帧数一致。
- 原始 RAW 保留。发布为普通采集记录，source=rollout，与原 Rollout ID 关联。转换完成才进入原 UploadAgent 队列，自动上传，无需等待下一轮开始。
- 新完成/显式重试优先于历史补转；短的历史记录先处理。默认单个转换进程，上传并发沿用部署配置。
- 数据目录：<capture data_root>/Rollout-<model>-<task hash>/rollout/YYYYMMDD/episodeN.raw 与 episodeN.hdf5。
- 与原采集一样上传到配置的 server_url；本部署为 H800 的现有数据服务。远端路径使用服务器的标准 collection/episode 目录。
- 同一 Rollout 的重试/重启复用 capture_id 和编号，不重复创建任务或上传。删除关联采集后不会自动重建。
- 转换失败保留 RAW 并明确报错；上传失败沿用断点续传和重试。Rollout 页和采集列表均可发起重试。

新增接口 GET /api/inference/rollouts/{id}/hdf5，POST /api/inference/rollouts/{id}/retry。原 RAW ZIP 下载继续提供。列表展示转换状态、上传进度、本地路径、H800 路径。

capture.rollout.publish_hdf5 默认 true；关闭仅停止后台转换上传，不影响已有原始记录。任务指令沿用采集/H800 协议的 2000 字符上限。转换由 Rollout Provider 声明对应 CaptureBackend 和导出入口，通用服务不包含机器人型号分支。
