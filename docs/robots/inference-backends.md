# 推理后端选择

推理页面可选择 Enactive 或 PhyAI。选择只改变后续请求的路由，不加载模型、不连接机械臂。权重路径与任务文本按后端分别保留，默认选择可通过 `capture.inference.default_backend` 设置。未配置 `backends` 的部署继续使用原有 Enactive 接口。

```json
{
  "capture": {
    "inference": {
      "default_backend": "enactive",
      "backends": {
        "enactive": {},
        "phyai": {
          "control_url": "http://127.0.0.1:10868",
          "token": "REPLACE_WITH_THE_PRIVATE_CONTROL_SERVICE_TOKEN",
          "default_checkpoint": "/srv/phyai-checkpoints/arx-export",
          "service_start": {
            "command": ["/usr/local/libexec/start-phyai-workbench"],
            "startup_timeout_s": 30
          }
        }
      }
    }
  }
}
```

这里仅展示新增配置；部署时应保留原有 Enactive、预备位和采集配置。PhyAI 控制服务使用独立进程及模型环境，前端不导入 ROS、厂商 SDK 或推理引擎。控制服务配置、令牌和启动脚本由部署管理员管理，不接受浏览器提供的任意启动命令。

使用顺序为：选择后端和权重，点击「启动策略」加载模型，切换到推理模式，点击「机械臂预备」，再填写任务并开始推理。「暂停」保留模型；「关闭策略」先确认执行结束，再卸载模型。PhyAI 需要包含模型、分词器和预处理文件的完整导出目录，不能直接加载未经转换的 Enactive 训练目录。

后台根据当前实测关节位置判断是否已预备，排除配置中不参与检查的夹爪维度。准备状态不会因模型加载或切换页面而丢失。PhyAI 当前只支持普通推理，DAgger 和 RLT 控件会显示暂不支持；历史纠偏数据仍由原有 Enactive 导入器管理。

采集、回放、推理、预备或模型加载期间禁止切换后端。修改请求携带后端 ID，旧页面不能把命令发送给新选择的后端。执行服务失联时保留最近的活动记录；未确认停止前不交接控制权。加载模型时状态轮询保持响应。

部署时先确认采集和回放均已结束，只更新 Client 页面及服务。无需重启 Bridge、机械臂驱动或 Enactive。接口单测、模拟设备测试和模型离线输出检查不代表真机任务已验收。
