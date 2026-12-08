# 安全边界说明（Security Policy）

1. **官方安全协议**：本项目仅调用腾讯官方微信 iLink / ClawBot 接口（`ilinkai.weixin.qq.com`），不逆向个人微信客户端、不挂机个人微信号、不要求用户输入任何密码。
2. **仅限本人私聊白名单**：代码层强制校验 `owner.json`；任何陌生人发给机器人的消息不会进入 SQLite 收件箱，也不会唤醒 AI，仅记录 ID 到本地 `unknown_senders.json`，且仅允许在 Muse 主聊天人工批准。
3. **凭据本地最小权限存储**：`session.json`、`owner.json`、`state.db` 与下载的媒体文件均默认强制设置 `0600` 权限，且已被 `.gitignore` 严格排除，**严禁提交到任何 Git 仓库或发送给第三方**。
4. **纯出站零端口监听**：Daemon 仅向外发起 HTTPS 长轮询，不在本机或公网开放任何监听端口。
