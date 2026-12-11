# Grus Client 通过 SSH 归档到 Orion

新建采集回合完成保存和转换后，Client 将 HDF5、RAW 和清单归档到 Orion 的 `/mnt/orion/data/gyh/grus-capture/<任务>/<采集员>/<日期>/episodeN/`。NAS 校验 SHA-256 后原子提交。若回执丢失，重试时核验已提交的文件再补记回执。Grus 本地副本保留，Server 上传按原流程独立运行。

## 在 Grus 生成正式密钥

由管理员在 Grus 执行。私钥由 Client 服务账号 `wzq` 持有。

```bash
sudo -u wzq -- ssh-keygen -t ed25519 -N '' \
  -C grus-orion-archive -f /home/wzq/.ssh/grus_orion_archive
sudo -u wzq -- sed -n '1p' /home/wzq/.ssh/grus_orion_archive.pub
```

如果该密钥已经存在，直接读取公钥即可。将公钥交给负责 Orion 的人。Orion 已安装接收程序 `/mnt/orion/data/gyh/.ssh/grus-capture-receive.py`。在 Orion 的 `gyh` 用户 `~/.ssh/authorized_keys` 中，将以下单行的公钥占位符替换为 Grus 生成的完整公钥行，再追加。

```text
restrict,from="172.30.1.146",command="/usr/bin/python3 -I /mnt/orion/data/gyh/.ssh/grus-capture-receive.py /mnt/orion/data/gyh/grus-capture" <完整公钥行>
```

## 验证并启用

在 Grus 以实际服务账号测试。预期返回 `{"state": "READY", "path": "/mnt/orion/data/gyh/grus-capture"}`。

```bash
printf '%s\n' '{"probe":true}' |
  sudo -u wzq -- ssh -F /dev/null -T \
    -i /home/wzq/.ssh/grus_orion_archive \
    -o BatchMode=yes -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes \
    -o UserKnownHostsFile=/home/wzq/Bodypipeline-next/configs/orion-archive.known_hosts \
    -o GlobalKnownHostsFile=/dev/null \
    gyh@172.30.80.1 grus-capture-archive-v1
```

探针通过后，在实际配置 `/home/wzq/Bodypipeline-next/config/client-10866.json` 中，用 `configs/grus-nas-archive.fragment.json` 的 `capture.nas_archive` 整段替换对应字段，保留其他配置。先备份实际配置，等采集、执行和训练空闲后只重启 Client。

```bash
wzq_uid=$(id -u wzq)
sudo -u wzq -- env XDG_RUNTIME_DIR="/run/user/$wzq_uid" \
  DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/$wzq_uid/bus" \
  systemctl --user restart bodypipeline-next-client-10866.service
curl -fsS http://127.0.0.1:10866/healthz
```

首个新采集回合转换完成后，检查采集记录的 `nas_state`。成功应为 `ACKED`，且 `nas_receipt.transport` 为 `ssh-archive`。检查 `nas_path` 下的文件和清单。需要排查重试时查看 `nas_error`。

## Grus 本地自动清理

先部署支持 `verify` 和 `restore` 的 Orion 接收器，再将配置片段中的
`capture.nas_archive.local_cleanup` 合并到 Grus 实际配置。初始设为
`"mode": "preview"`，保留窗口为 24 小时，每 1800 秒扫描一次。
重启空闲的 Client 后，通过已认证的 `GET /api/nas-cleanup/status` 检查
候选与预计释放空间。确认一条新采集的归档回执和恢复通路，再将模式设为
`delete` 并重载 Client。移除该配置或设为 `off` 可暂停后续扫描。

清理仅处理发布目录和会话目录各有一个硬链接、且 NAS 回执完整的 HDF5/RAW。
Orion 会在清理前回读并校验 SHA-256。本地保留采集记录与归档回执，
能够恢复中断的暂存及清理操作。采集文件正在被 Client 回放、导出视频或
客户端管理的训练任务使用时，任务等待下一轮检查。外部训练脚本应在打开
数据前调用 `PUT /api/captures/{cid}/nas-keep-local?keep=true`，完成后调用
同一接口并设为 `false`。有额外硬链接、缺少有效回执及历史批量迁移的数据
不会自动清理。

已清理的回合通过已认证的 `POST /api/captures/{cid}/nas-restore` 恢复。
恢复同时重建公开路径和会话中的硬链接，完成后重新计算保留窗口。
清理期间的状态可通过采集记录的 `nas_local_state` 查看。
