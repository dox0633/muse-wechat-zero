---
name: "muse_wechat_zero"
description: "零空转、零重复唤醒的 Meta Muse 官方 iLink 微信桥接插件。用于将个人微信安全接入 Muse、从既有 JSON 旧桥零重扫码热迁移、收发微信消息/图文/主动推送与排查桥接健康状态。"
metadata: { "includeInPrompt": false }
---

# muse-wechat-zero（零空转微信桥）

## 架构特点
- **腾讯官方 iLink 协议**：扫码授权独立机器人，零封号风险，仅本人白名单生效。
- **彻底解耦（轻 Daemon + 10ms 纯本地 Hook）**：后台 `setsid` Python 常驻进程负责 `getupdates` 长轮询落盘 SQLite WAL（无需 `systemd`/D-Bus）；Muse Hook 仅做 10ms 纯本地 SQLite 查询，0 网络请求、0 空转。
- **零重复唤醒 + 1 轮极速直投（v1.1）**：Hook 触发唤醒时同事务预认领上租约锁并将消息正文直投进载荷（0 暴露 wxid/token），省掉独立 `inbox claim`；单命令 `reply <lease_id> -` 一炮三响完成「0ms 查连发 → 支持 `---` 多气泡幂等发送 → 自动 `ack`」，把回复往返从 4~5 轮压缩为 **1 轮**。
- **零退避风暴**：Daemon 18s 主动续连避开 20s 网关空闲断链，正常断链 0.2s 极速重连不退避；异步预热并秒亮“对方正在输入...”。

## 常用命令（均通过 `PYTHONPATH=<REPO> python3 -m muse_wx_zero.cli --data-dir <DATA_DIR>` 调用）
- **首次登录绑定**：`qrcode` → 发图给用户扫码 → `login <qrcode>` → `bind` → `daemon start`
- **从既有 JSON 旧桥零重扫码迁移**：`migrate --from <legacy_data_dir>` → `daemon start`
- **极速 1 轮回复（推荐）**：
  - 唤醒载荷已带 `lease_id` 与 `combined_text` / `messages`；直接运行：
    `printf '%s' "回复正文（多气泡用单独一行 --- 分隔）" | ... reply <lease_id> -`
  - 若返回 `NEW_MESSAGES_ARRIVED`，合并补充消息后追加 `--force` 再发 1 次即可。
  - 若需查看完整原文或发图：`inbox show <lease_id>` / `send-media <to> <ctx> image <path>`
- **兼容分步命令**：`inbox claim --lease 300` → `inbox peek <lease_id>` → `send <to> <ctx> - --key <id>` → `inbox ack <lease_id>`
- **主动推送提醒**：`printf '%s' "提醒内容" | ... proactive - --key <unique_key>`
- **健康自检**：`doctor`（离线快照） / `doctor --online`（真实在线探活）
