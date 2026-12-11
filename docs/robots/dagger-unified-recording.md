# DAgger 与普通采集共用录制链路

> 默认归档粒度已调整：Client 现在把一次 DAgger 会话（策略 + 人工接管 + 暂停）整段录制为一条采集格式 Episode，
> 不再按每次人工纠偏拆段上传。本文档描述的按段外部录制链路仅在配置 `capture.inference.dagger_episode_mode=segments` 时启用。
> 整段流程见 [推理页 DAgger 整段录制](../enactive-inference-10866.md)。

本改动在独立工作副本实现。2026-10-28 机器人正在数采，因此未部署、未修改运行配置、未重启服务，也未对运行中的机器人执行启停录制或控制请求。

## 数据与操作

启用后，Enactive 在人工接管成功后请求 Client 开始公共录制，在恢复策略、保存、结束或释放执行权之前请求截断录制。丢弃会截断录制并保留到本地回收目录，不进行 HDF5 转换或上传。

数据路径为 `ArxRos2Source → RawStreamTap → RawJournal → convert_raw → ArxWriter → UploadAgent`。普通采集和 DAgger 使用同一个 Profile、RAW SQLite 格式、头部相机参考时间对齐逻辑、JPEG 字节和 HDF5 打包器。新文件的 `raw_format=arx_direct_teaching_hdf5_v1`，`action[t]=observations/qpos[t]`，包括 qvel、effort、eef、action_eef 和精确源时间戳。数据仍按真实相机时间对齐，不补成均匀 30 Hz。

DAgger 的 checkpoint、source_episode_id、source_session_id、source 同时保存在 RAW 元信息、HDF5 属性及上传 metadata 中。输出目录继续使用 `DAgger/<权重父目录名>__<权重目录名>/<日期>/episodeN.raw|hdf5`。

普通数采仍由按键开始、回位后结束并等待下一条录制触发上传。DAgger 仍以连续人工段为一个 Episode，保留后直接排队上传；只等待输入边界关闭即可恢复策略，RAW 最终落盘和 HDF5 转换在后台完成。下一次接管须等前一段 RAW 完成落盘；无需等 HDF5 转换。

短段遵守普通采集 Profile 的 minimum_frames，不能绕过封包校验。若 Profile 要求 30 帧，少于 30 帧的片段会保留 RAW/HDF5 并显示封包上传失败，不能作为合格包上传。

## 会话与故障

- Client 的机器接口仅接受独立录制 token，用户登录 token 和浏览器 cookie 不可调用；录制 token 也不能调用普通控制 API。
- `session_id + segment_id` 派生固定 Episode ID，重试不重复启动；权重和执行端当前 DAgger 会话必须匹配。
- 停止返回 `boundary_closed=true` 后，Enactive 才退出人工重力补偿和恢复策略。录制服务从不发机械臂控制命令。
- 先结束、后到达的启动请求被持久化取消标记拒绝，避免延迟请求录入策略动作。
- 执行端约每 0.5 秒发送一次心跳。Bridge 的 10 秒租约到期后关闭 RAW 并标记不完整，不转换或自动上传。Client 的普通状态轮询不能续租。
- Client 重启后，仍存活的执行端可通过同一会话心跳核对 Bridge；Bridge 重启会将活动片段标记为需恢复，不重新启动录制。
- 转换失败保留 RAW，沿用普通转换重试；旧 JSONL/PNG ZIP 纠偏继续使用原有导入、回放、删除和上传逻辑。
- 模式切换和关闭策略不能持有 capture.lock 等待 Enactive 完成释放，以免与 Enactive 的结束录制回调互相等待。

## 待空闲时启用的配置

这些配置尚未应用。须在机器人停止数采、推理和回放后，统一更新 Client、Bridge 与 Enactive 的代码及配置。

Client 和 Bridge 共用的配置中设置：

```json
{
  "capture": {
    "recording_mode": "raw_first",
    "external_recording_enabled": true
  }
}
```

保留既有 `capture_backend`、Profile、`start_trigger`、普通数采连续采集设置和上传配置。

Client 服务环境增加独立的随机 `PIPELINE_RECORDING_TOKEN`（至少 24 字符）。将同一值写入仅执行端用户可读的凭据文件；不要复用页面、设备或 Bridge token。

Enactive 服务环境增加：

```ini
BODYPIPELINE_RECORDING_URL=http://127.0.0.1:10866/api/internal/recordings
BODYPIPELINE_RECORDING_TOKEN_FILE=/path/to/private/recording-token
```

未配置这两个变量时，Enactive 保留旧录制器；只配置一个或 token 无效时明确报错，不默默回退。启用 Client 外部录制但未配置有效 token 时，Client 启动会报配置错误。

切换只影响新录制，历史文件不改写。新格式数据应走普通 ARX HDF5 的数据转换和训练入口；旧 `enactive dagger arx-export` 的 JSONL/PNG 导出器只适用于旧原生纠偏数据。新增的 Enactive 本地目录保留控制事件和会话关联信息，图像、反馈与 HDF5 由 Bodypipeline 保存。

## 离线验证

独立测试环境与 `offline_test_guard.py` 拒绝测试进程建立网络连接。所有录制源均为生成的消息，HTTP 使用 MockTransport 或 ASGI 内存客户端，不启动 ROS 或机器人 worker。

覆盖同帧动作、完整反馈字段、原始 JPEG、真实 RAW 转换和上传封包、启停幂等、归属检查、延迟启动、丢弃、租约超时、短段校验、转换重试、删除、机器接口鉴权、跨线程释放及 Enactive/Client 实际请求契约。普通按键、连续采集和旧 DAgger 测试也参与回归。

真机联调尚未进行。
