# RLT 训练任务接入

推理页面的 RLT 操作与独立训练任务服务配合使用。机器人差异由 Enactive 注册的环境和执行端处理，Client 页面不选择关节单位或设备 SDK。

## 配置

在可信 Client 配置的 `capture.inference` 下设置 `stage2_dashboard_url` 及 `training`。未配置 profiles 时页面只显示未配置，不创建训练进程。示例路径需替换为实际安装位置。

```json
{
  "stage2_dashboard_url": "http://127.0.0.1:18097",
  "training": {
    "root": "<training-root>/jobs",
    "supervisor": "systemd_user",
    "profiles": {
      "unscrew": {
        "label": "拧大螺丝 RLT",
        "python": "<training-venv>/bin/python",
        "cwd": "<enactive-repo>",
        "config": "<configs>/arx-online.yaml",
        "checkpoint": "<checkpoints>/checkpoint-7299",
        "instruction": "Unscrew the big screw.",
        "data_config": "<configs>/actor-data.yaml",
        "imitation_config": "<configs>/actor-imitation.yaml",
        "dashboard_url": "http://127.0.0.1:18097",
        "minimum_free_gpu_mib": 18000,
        "gpu_index": 0,
        "require_prepared": true,
        "environment": {"ENACTIVE_RAY_INCLUDE_DASHBOARD": "0"}
      }
    }
  }
}
```

在线配置需要已验证的 actor 初始化组件。可从完成的初始化 job 选择产物，也可在可信 profile 显式设置 `actor_init_dir`。初始化 YAML 必须选择完整留出 episode 及物理误差/响应阈值；验证失败不列为可用 actor。

## 接口

| 接口 | 行为 |
|---|---|
| `GET /api/training/jobs` | 已配置任务与持久化 job 状态 |
| `POST /api/training/jobs` | `profile/kind/request_id`；可选 `source_job/artifact` |
| `GET /api/training/jobs/{id}` | 单任务状态与输出目录 |
| `GET /api/training/jobs/{id}/logs` | 日志末尾最多 64 KiB |
| `GET /api/training/jobs/{id}/artifacts` | 已验证 actor、完整训练快照、部署 policy |
| `POST /api/training/jobs/{id}/cancel` | 请求结束；在线任务先发送绑定当前 job 的 finish |
| `POST /api/inference/rlt/control` | actor/vla、takeover/resume、episode_reset、stop/finish |
| `GET /api/inference/rlt/sources` | 按 checkpoint 与指令列出初始 Actor 和已登记的完整历史快照，只读 |
| `POST /api/inference/stage1` | 在已加载的训练模型中开始基础 VLA 回合 |
| `POST /api/inference/stage2` | 运行中标记 Stage 2 区间，VLA 或具备资格的 Actor 执行；此接口不创建任务或加载模型 |
| `POST /api/inference/dagger/control` | 复用现有纠偏入口；训练中 takeover/resume 绑定 run_id 和 episode |

训练任务只允许可信 profile 的固定 CLI 命令，不接受浏览器提交 shell、可执行程序或任意产物路径。源产物必须来自同 profile 的已登记 job。每个训练根目录一次运行一个 job。请求 ID 幂等，重复提交不同参数会被拒绝。

`initialize` 调用 Enactive actor-init prepare/train；`train` 启动三 worker；`resume` 沿用来源 job 的完整配置，只更新输出与恢复路径；`export` 使用不连接机器人的快照导出入口。

配置 `supervisor=systemd_user` 后，每个 job 在独立用户 service 中运行，持续写入 job/status/log 文件，Client 重启不会终止训练。未配置时使用独立子进程，浏览器关闭不影响任务，但宿主 service 的进程组清理仍可能终止它。Client 重启后恢复任务列表和活动训练 dashboard 地址。进程退出且没有终态时显示 INTERRUPTED，不宣称训练完成。结束请求优先正常收尾；超过等待期限才终止该 job 自己的进程组，保留已有完整快照。

`minimum_free_gpu_mib` 是该 profile 的启动资源要求，页面和创建 API 都检查实际可用显存；不会停止其他 GPU 作业。`require_prepared` 要求在创建在线任务前完成工作台机械臂预备，避免租用执行端后无法进行初次准备。

## 页面流程

页面保留普通推理、在线强化学习和现有 DAgger 模块，不显示训练任务管理面板。

1. 输入普通 checkpoint 与任务指令，点击“启动策略”。基础策略加载完成后，匹配的强化学习模型在后台预加载。准备期间不申请机器人租约，不暂停基础推理、DAgger 或机械臂预备/复位；页面显示“Stage 2 准备中”。完成机械臂预备后可直接点击“开始推理”。
2. 显示“Stage 2 已就绪”且基础策略正在推理时，点击“进入 Stage 2”。后端核对当前训练任务、回合、checkpoint 和指令，确认基础执行队列暂停后，由常驻 Actor 在当前位置申请租约并接管。点击路径不启动 Ray、不加载模型，不执行预备或复位；未就绪时返回明确错误。
3. 回合结束后点击 Failed 或 Success。Enactive 记录终局执行证据和标注，按原 Replay、预热及验收条件更新 Actor/Critic。
4. 更新完成后释放机器人租约，训练模型、Actor/Critic、优化器和 Replay 在原进程中保留。使用现有机械臂复位/预备按钮，再次“开始推理”使用普通 checkpoint，随后切入 Stage 2 使用已接纳 Actor；不会重复创建训练任务。关闭策略会结束自动训练会话并保存完整快照。同一 checkpoint 和任务再次启动策略时，后台从最近的完整回合快照恢复；预加载失败且未产生新快照时仍保留上一来源，待验收候选快照不会被自动选中。

后台任务、回合记录和训练快照仍由 TrainingService 与原 Enactive Runner 持久化，原始 checkpoint 不覆盖。普通暂停仅暂停推理，预加载继续；关闭策略才结束常驻训练进程并释放显存。预加载完成不会自动启动动作。关闭或刷新页面不自动发起动作；Client 重启期间中断的交接也不自动恢复。首次加载耗时提前到启动策略阶段，Stage 2 仍需等待执行队列暂停确认及首个 Actor 推理。

可信训练 profile 必须与实际加载的 checkpoint、任务指令匹配，且具有通过验证的同源 Actor 初始化产物。未配置兼容产物时，普通推理保持可用，Stage 2 不会静默重训初始化。普通推理模型和强化学习执行模型由原有各自进程管理，启动前检查可用显存；不会通过关闭其他 GPU 作业获取资源。

`start_actor` 为绑定 run/episode 的显式当前位置接管，`start_vla` 用于后续基础策略回合。执行端 `continue` 仅在机器人已使能、执行队列静止且租约有效时开放，不调用预备或复位；动作执行继续经过原有观测、编码、限幅及回执检查。

现有 DAgger 入口保留。人工纠偏与 RL 成功标注不是同一操作，ARX 合格成功片段用于 Actor BC。回合内固定权重，通过验收的更新供后续回合使用。

## 部署验证

升级 Client 前保存原配置与修改文件摘要，合并部署目录中的额外改动。Enactive 执行端需要支持 `/rlt/health`，其配置摘要、单位与执行长度必须和训练配置匹配。服务部署不应自动使能机器人或启动回合。模拟测试和离线训练验证不能替代现场任务验收。

常驻任务通过内部 `standby=True` 标记将 `training.defer_environment_claim=true` 写入本次生成配置，包括从旧快照恢复的配置。此标记只改变执行端租约生命周期，不改变训练契约、夹爪限幅、奖励、Replay 或更新规则。待机状态报告 `standby=true/session_active=false`；显式接管后报告 `session_active=true`。训练输出仍在 `<training-root>/jobs/<job_id>/runs/<日期>/online_<时间>/`，每轮快照在该目录的 `checkpoints/round-XXXXXX/`。

RLT 人工接管可在可信训练 YAML 的 `training.human_bc.gripper_closure` 显式配置闭合 action 转换。每次保留 DAgger 片段后生成独立转换文件，原始图像及实测状态不覆盖；成功且合格的窗口进入原 Actor BC。自动常驻任务从旧配置恢复时，仅将当前 profile 配置中的该转换规则应用到今后新录制片段，历史片段、Replay、更新约束和验收规则不变。转换来源随片段索引与缓存绑定，不重写旧示范。详见 Enactive 的 ARX RLT 文档。

## 在线训练起点

“在线训练起点”位于在线强化学习 RLT 卡片下方，在启动策略时生效；普通 checkpoint 输入仍决定基础模型。下拉框显示“日期时间 · 合格回合数 / 累计采纳动作块数 · 快照序号”，完整绝对路径在“完整保存路径”详情中查看；页面默认选择当前训练链最近的完整快照；没有历史完整快照时选择初始 Actor。

- `rlt_source=continue` 保留为旧 API 的兼容值，沿当前训练链最近的完整回合恢复；页面显示解析后的保存路径。
- **从初始 Actor 重新训练**（`rlt_source=initial`）：从同源已验证 Actor 开始，建立独立 job、journal 和输出目录；Critic、优化器、Replay、计数和暂停状态重新初始化，不继承 profile 中旧 journal/replay import。保留全部历史任务和原始 checkpoint，不重新进行离线 Actor 初始化。
- **历史完整快照**（`rlt_source=snapshot:<job_id>:<artifact_id>`）：只接受同 checkpoint/指令/profile 的已登记 `round-N` 完整产物，不接受任意路径或待验收候选。恢复全部训练状态，暂停状态也会恢复。

页面允许在训练常驻时展开查看、预选其他保存路径，预选结果仅在下次启动策略时生效。运行中的实际训练起点保持锁定，后端拒绝直接切换；页面单独显示当前训练来源与预选提示。重复启动同一常驻会话不会清空进度；关闭后再次选择“从初始 Actor 重新训练”会创建另一条新训练。读取起点列表不会启动模型或操作机器人。运行中任务已经保存完整的快照也可浏览、预选，仍需等原训练结束后才能应用。快照统计通过可信训练解释器读取其保存的 native_state.pt 并缓存，不使用当前 Replay 计数代替历史快照计数；缺少统计时只显示时间和快照序号。UUID 继续作为内部标识，现有目录和恢复引用保持有效。

选择“新建论文式预热”时，可打开“Critic 使用实测关节角”。开关默认关闭。开启后，插入阶段的 VLA 和 Actor 块都按每步实测关节角构造 Critic 动作。预热按服务端 Critic loss 和 Actor BC loss 的门槛判断。恢复快照沿用任务保存的动作定义。实测模式要求 Enactive 在策略就绪前确认生效。

新建初始 Actor 训练会自动分配 `<training-root>/<job_id>/dataset/`，写入数据集标识与来源清单；`episode_journal`、RLT DAgger 的 `human_raw` 分别保存在该目录下。快照与模型运行日志仍位于本 job 的 `runs` 中。从保存快照恢复会继续使用其原数据集，原 Replay/示范路径保持可追溯。既有任务继续使用原来的 run 目录，不迁移或重命名历史数据。

纯 DAgger 的工作台归档继续使用 `<capture-root>/DAgger/<checkpoint名称>/<日期>/episodeN.raw|hdf5`，不进入 RLT 的 `human_raw`。外部录制入口在执行端存在 RLT 租约时拒绝写入纯 DAgger 数据集。页面的“纯 DAgger 采集数据”可按保存目录筛选；Episode 编号以实际归档文件的 N 为准，保留原始会话片段序号作为来源字段，避免每个原生会话又显示 Episode 1。

### RLT 复用独立 DAgger 录制

ARX profile 的 `env.arx.human_recording` 配置本机录制 API 的 `url`、独立凭据文件 `token_file` 与 `finalize_timeout_s`。从旧快照恢复时，工作台会将当前可信 profile 的这一录制配置应用到新回合，不改变旧 Replay 或学习契约。

RLT 使用与纯 DAgger 相同的 `ExternalCorrectionRecorder` 开始、心跳及结束协议，经公共 CaptureAdapter 录制独立 ROS RAW，再由既有转换器生成 HDF5。RLT 开始请求还必须匹配当前工作台的训练 job、run、硬件回合、训练回合 UUID、checkpoint、instruction，以及执行端已确认的人工接管。接回策略只等待录制输入边界关闭；回合结束后等待 HDF5 转换并生成训练窗口，不用推理 RPC 逐帧拉图。

独立原始归档位于 `<capture-root>/RLT/<job_id>/<训练回合UUID>/episodeN.raw|hdf5`，不会混入纯 DAgger 列表，也不进入纯 DAgger 自动上传队列。RLT 的 `human_raw/<训练回合UUID>/correction_N/` 保存 HDF5 副本、原始图像、实测关节和来源清单，供既有 Actor BC 使用。转换后的夹爪动作仍保存在 `gripper_actions.json`，不覆盖实测值。标记 Success 后合格窗口提取特征、注册进原 Actor 的 human sampler，并在后续 Actor 更新中抽样；失败/弃用回合不成为成功示范，不将人工实测关节伪装成 Critic 执行动作。

HDF5 导入核对来源、完整性、主相机样本唯一性、源时间轴和接收时间轴的真实频率，拒绝低频文件仅声明 30 Hz。沿公共录制器的最近源时间对齐语义检查相机/关节同步；对齐样本必须早于下一动作目标，不能混用 ROS 源时钟和主机接收时钟。页面显示本次实际录制频率、处理错误、合格示范窗口数和 Actor 示范抽样次数。旧的约 9 Hz 接管记录不补帧、不改写，也不自动重新加入训练。

暂停后的普通 DAgger 会话若已确认 `mode=hold`、没有活动人工片段且执行队列空闲，可以使用原机械臂预备/复位入口。执行准备前仍先确认 quiesce；原有纠偏文件保留，常驻 RLT 模型及 Replay 不因这次机械臂准备被关闭。正在执行、人工接管、片段未结束、控制状态未知或 RLT 正在执行或更新时，机械臂操作继续阻止。此例外只用于选中后端的机械臂操作，不放宽后端切换或其他后端的互斥。

### 弃用回合与暂停后预备

误切入 Stage 2 的回合可点击“弃用本回合”，无需标记 Failed 或 Success。弃用沿用 Enactive 原生 discard：保留审计文件，但排除该回合的 Replay 与训练样本，不增加合格回合数，不更新 Actor/Critic。

在当前工作台拥有的常驻 Stage 2 回合已暂停、等待标注、没有人工接管时，也可直接点击“机械臂预备”。该操作明确弃用当前未标注回合，绑定 run/episode 等待 Runner 回到 standby 且执行端租约释放，再确认 quiesce 并执行原有预备。既有回合、Replay、优化器及常驻训练进程保留；不执行关闭策略，不创建新训练任务。等待超时、回合变化、仍在人工接管或采集/回放占用时不会发送预备动作。使能、复位及后端切换不适用这一例外。机械臂预备仅由用户点击触发，弃用本身不复位或开始推理。


## 论文式预热入口

可信训练 Profile 或 runtime_template 可配置 `paper_warmup`，包含独立 Enactive `cwd`、专用 `config`，可覆盖 `python`、`dashboard_url`、`environment`。Grus 的配置片段位于 `configs/grus-paper-warmup.fragment.json`。该片段供后续合并到部署配置，专用执行配置位于 `configs/arx-rlt-paper-warmup.yaml`。预热门槛统一由服务端 YAML 的 `training.vla_warmup` 提供。

页面从 `/api/inference/rlt/sources` 获取能力后显示“准备论文式预热”。点击后沿既有策略准备接口发送 `rlt_source=paper_warmup`，加载基础模型并创建 `kind=warmup` 的独立训练任务。每次新建使用新的 Actor、双 Q、Replay 和任务数据目录。准备期间使用 `defer_environment_claim` 等待显式开始回合。

当前协议为 `replay_chunks_critic_updates_v1`。真实部署模板使用 220 条可训练 chunk transition 启动 Replay、3000 次 Critic 更新开放 Actor 资格。前 3000 次更新保持初始 BC/Q 权重，随后用 8000 次 Critic 更新完成过渡（累计第 11000 次更新达到终值）。初次 Replay 达标后补足 `warmup_post_collect_updates: 3000`，后续每回合 `updates_per_episode: 160`（160 次 Critic / 80 次 Actor）；Critic:Actor 为 2:1。上述数值来自服务端配置，模拟部署可使用其他合法整数，页面不内置门槛。

Actor 从首次更新即优化 `BC × bc_weight − Q × q_weight`。BC 权重从 7.0 线性降至 2.8，Q 权重从 0.05 升至 0.5，资格开放时不重置权重调度。网络为两层 256/ReLU，输出 identity；Actor/Critic 学习率均为 0.0001，Critic 学习率恒定，使用 chunk TD。动作编码及维度继续由机器人配置决定。

`actor_weight_schedule.warmup_updates` 接受非负整数；0 仍表示立即开始过渡。当前模板设为 3000，保持期内权重为 `7.0 / 0.05`，并非 BC-only。网页文字及进度条均显示 `clamp(critic_updates - warmup_updates, 0, ramp_updates)`；未知计数显示未知。调度依据累计 Critic 更新数，不以实际 Actor 接管或墙钟时间触发；获得资格仍需路由和执行门控放行。

这组 `3000 + 8000` 与每回合 160 次更新是待实机验证的部署参数，不代表与并行仿真等价，也不保证 40 分钟收敛或消除动作抖动。模板只应用于新建任务；已有任务和快照保留冻结策略、计数及 Replay，恢复时不静默替换调度。要评估新配置，应新建预热任务。

准备完成后点击“开始推理”，通过绑定 run/episode 的 `start_vla` 开始。3000 次更新之前和之后都可进入/结束 Stage 2 记录区间。`stage2_segment_active` 表示记录范围，`actor_control` 分别报告资格、路由、策略同步、gate 和实际控制来源；处于 Stage 2 时即使 VLA 执行，`rlt_stage` 也为 `stage2`。资格达标不会触发浏览器自动切换。新协议禁止 Preview/人工验收和无资格的直接 Actor 切换。

Success/Failure、End Episode、停止确认及 `source-dialog` 来源选择（VLA / Actor / 人工干预）保留；来源标签不改变真实执行来源。合格 VLA、Actor、人工干预块均进入 mixed/insertion_v1 Replay，成功人工干预继续用于 Actor BC。takeover/resume、RTC 连续性及离线回放处理保持既有流程。

主卡片显示 Replay、Critic/Actor 更新与权重三条进度。未知计数显示“—”；回合数、成功数和 Loss 仅作诊断。新 Loss 曲线从明确的 replay_seeded、actor_eligible、schedule/progress 事件标记阶段，分别使用真实 Critic/Actor 横轴；截断日志不会反推早期事件。Q 曲线保留负加权贡献。历史 Loss 协议继续显示原始阈值。

创建 job 时保存 `schema`、完整 `training_policy` 和 `training_policy_digest`，启动前复核生成配置。standby 握手核对执行端上报的有效设置，再绑定原生 `training_contract.digest`（原生摘要还包含模型/机器人身份，与 Client 策略摘要分开）。之后状态必须同时匹配 job、schema 和原生摘要。旧 `loss_threshold_warmup_v1/v2` 任务/快照只读展示，不补造新字段；恢复明确提示“历史 Loss 预热协议快照，请新建任务”。同协议快照沿用原任务策略和 Replay，由 Enactive 最终核验完整恢复契约。

预热需要真实执行 VLA 回合才能产生交互数据。此代码接入的测试使用 mock Provider、临时目录和合成状态，实机收集及学习效果需在后续授权的运行中验证。

### RTC 接口对齐（2026-11-18）

Client 与原 Enactive 预热分支共用明确的 RTC 模式契约。模型启动配置片段见
configs/grus-rtc.fragment.json；合并其中 policy_start 字段时保留本机日志等配置，
不要整文件覆盖实际配置。启动命令显式使用现有 Enactive checkout 和 Python，
避免控制器与模型加载不同代码版本。

开关只保存互斥的模式选择，不加载模型或执行动作。未加载模型时也可应用执行
步长；模型启动后再次验证动作块长度、精确模式和 Training RTC 训练标记/延迟
上限，再允许执行。RTC 用于普通基础策略，DAgger 与 RLT 仍要求关闭 RTC。

缺失能力字段显示“执行器待更新”，连接失败显示“执行器未连接”，显式不支持
才显示“当前后端暂不支持”。旧执行器不支持步长接口时，在加载模型前拒绝启动。
仅重启 Client 不会使已运行的 Enactive 执行器加载新接口；本次未重启执行器。

跨仓库 CPU 联调：
ENACTIVE_RTC_TEST_ROOT 指向现有 Enactive 分支，
ENACTIVE_RTC_TEST_PYTHON 指向其测试 Python，
运行 tests/test_native_rtc_contract.py。测试使用随机本机端口、假机械臂和离线
模型，验证两种 RTC 模式及步长的 HTTP 请求/确认；不连接线上执行器。
