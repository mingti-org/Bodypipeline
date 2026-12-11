# ARX：独立 raw 采集与离线对齐

## 保存位置与命名

沿用当前的任务、数采员、日期和 episode 递增编号：

```text
<采集根目录>/<任务>/<数采员>/<YYYYMMDD>/
  episode1.raw
  episode1.hdf5
  episode2.raw
  episode2.hdf5
```

raw 正常关闭后发布到此目录；HDF5 转换成功后使用相同编号。编号分配同时检查
raw 和 HDF5 文件，并保留已丢弃会话的编号，避免覆盖。raw 转换失败时仍可保存
raw 文件；失败会话不会作为正常数据上传。

内部继续沿用 UUID 会话目录：

```text
<采集根目录>/.bodypipeline/datasets/<dataset_id>/sessions/<session_id>/raw/episode0/
  episode.raw             # 录制期间保存的独立传感器原始数据，停止后继续保留
  episode.hdf5            # 停止录制并通过时间对齐检查后生成
  alignment-report.json   # 对齐结果；失败时也写入原因
```

`episode.raw` 是 SQLite 3 容器，不是未压缩的像素数组。相机保存 ROS
CompressedImage 消息中的原始压缩字节，不解码或再次 JPEG 编码；双臂分别保存
qpos、qvel、effort、EEF。每条消息包含流名、原始 ROS 时间戳（int64 纳秒）、主机
monotonic 接收时间（int64 纳秒）和 frame_id。数据库 id 是本次记录的消息索引，
不是相机硬件帧号，不能用它推断驱动之前是否丢帧。

SQLite 使用 WAL 与 FULL 同步策略，后台线程分批写入，最长约 250 ms 提交一次。
异常断电仍可能损失尚未提交的尾部消息；未正常结束的文件保持 complete=false。
本实现不自动把异常退出的 raw 宣称为完整轨迹。

## 工作流程

1. 按现有实体按键开始录制。短期缓冲补录按键之后、写盘线程挂接之前的消息；
   缓冲不足则明确失败。准备阶段消息不会写入本条轨迹。
2. 三路相机和双臂独立入队，由专用线程写 raw。控制线程读取的最新状态仅用于
   首帧确认、姿态检测和停止控制，不决定哪些传感器帧被保存。
3. 结束时先脱离原始消息流并排空写盘队列，随后离线按 ROS header.stamp 对齐。
   保留 head 相机的全部帧，其他相机和双臂分别选取源时间戳最近的消息。
4. 相机缺帧时允许复用最近的已有源消息。相机帧间隔超过 50 ms、或五路时间跨度
   超过 Profile 的 max_sensor_skew_ms（现场为 20 ms），只记录到报告，不阻止保存。
   报告包含各路收到的帧数、选中数、复用次数、帧间隔和最大时间偏差。
5. 读写失败、缺失整路数据、原始时间戳倒退或图像无法解码等无法生成有效文件的
   错误仍会中止转换，保留 raw 与错误报告。
6. HDF5 继续使用现有 action/observations 字段；额外保留精确源时间戳、接收时间、
   原始消息 id 和对齐报告。Server 识别新文件，按参考相机源时间轴转换为目标帧率，
   需要重复选帧时也会记录次数。

对齐不再丢弃无法唯一匹配的 head 帧；其余传感器使用时间戳最近的已有消息。
相机帧间隔的报告参考值是目标帧周期的 1.5 倍（30 FPS 时 50 ms）。
双臂的多余高频反馈不等于丢失视频帧，报告分别记录接收数、选中数和未选中数。

源时间戳来自各设备；本实现不会自动校准设备时钟或自动把 clock_verified 设为 true。
设备时钟域不一致会导致较大的匹配时间偏差，需核实时钟后重新转换。驱动或传输之前丢失的帧
无法恢复；可以通过已收到的源时间戳缺口发现部分异常，但不能给出完整硬件丢帧计数。

## 配置和启用

在 ARX Client 的 capture 配置中设置：

```json
{
  "recording_mode": "raw_first",
  "raw_ros_queue_depth": 128,
  "raw_queue_bytes": 134217728
}
```

采集队列的内存和消息数均有限制；溢出会报错，不阻塞 ROS 回调或静默覆盖旧帧。
raw_ros_queue_depth 控制传感器订阅的历史深度，不能保证驱动和 DDS 永远不丢消息。
可通过 raw_max_gap_ms 调整相机原始帧间隔的报告参考值，不作为保存门槛。

修改部署时需同时使用新版 Bridge 和 Server，以便 Server 识别源时间轴字段。
本次配置写入 Bodypipeline-next，不重启正在采集的既有服务。
旧文件仍按原格式读取。若显式选择 recording_mode=snapshot，则采用旧的在线快照路径。

当前上传协议继续传输完整 HDF5；episode.raw 和 alignment-report.json 保留在本机。
HDF5 中内嵌对齐报告及消息索引。删除会话前应按需备份 raw；它是重新对齐的原始依据。
离线转换在独立后台线程运行。停止接口返回 pending，Client 保持 STOPPING，
可以继续查询状态；转换成功后才进入 SAVED 并重新准备下一条，失败则进入恢复状态。

## 查看或重新转换

从项目根目录运行：

```bash
.venv/bin/python -m scripts.convert_arx_raw \
  /path/to/raw/episode0/episode.raw \
  --profile /home/wzq/Bodypipeline-next/config/arx-x5-grus.json
```

已有 episode.hdf5 不会被覆盖。需要对比结果时使用 --output 指向一个新文件名。
未正常关闭或已标记为采集失败的 raw 不会被自动当作完整数据转换。

使用 Python 内置 sqlite3 可以按 stream 查询 samples 表，metadata 表的 value
为 JSON。读取进行中的文件应保持只读，不修改数据库、WAL 或 SHM 文件。
