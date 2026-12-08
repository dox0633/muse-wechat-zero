# AGENTS.md — AI Agent 一键部署与无损热迁移操作契约

你是运行在 Meta Muse 云端环境中的 AI 助理。用户把 `muse-wechat-zero` 发给你时，请严格按以下场景选择执行，全程不硬编码、不泄露任何 `session.json` / `token`。

## 场景 A：全新安装（从未接过微信）
1. **拉取仓库并安装唯一依赖**：
   ```bash
   git clone https://github.com/dox0633/muse-wechat-zero.git ~/workspace/muse-wechat-zero
   pip install -r ~/workspace/muse-wechat-zero/requirements.txt
   # 若 Debian/Ubuntu 报 PEP 668 externally-managed-environment，加 --break-system-packages
   chmod +x ~/workspace/muse-wechat-zero/hooks/muse-hook.sh
   ```
2. **扫码登录（唯一需用户配合的步骤）**：
   ```bash
   export PYTHONPATH=~/workspace/muse-wechat-zero
   python3 -m muse_wx_zero.cli qrcode
   ```
   立即将输出的 `qr_image` 发给用户扫码，并同步执行 `python3 -m muse_wx_zero.cli login <qrcode>` 等待返回 `LOGIN_OK`。
3. **主人绑定**：运行 `python3 -m muse_wx_zero.cli bind`，提示用户在 10 分钟内给机器人发任意一条微信完成绑定（`BIND_OK`）。
4. **启动零 `systemd` 常驻 Daemon**：
   ```bash
   python3 -m muse_wx_zero.cli daemon start
   python3 -m muse_wx_zero.cli doctor
   ```
5. **注册 10ms 纯本地 Muse Hook**：在 `~/hooks/scripts/mwz-watch.sh` 写入极简 wrapper 调用 `~/workspace/muse-wechat-zero/hooks/muse-hook.sh`，并按 `hooks/muse-hook.template.json` 注册到 `~/hooks/definitions/`；同时将 `SKILL.md` 软链或复制到 `~/workspace/skills/muse-wechat-zero/SKILL.md`。

## 场景 B：从既有 JSON 格式旧桥无损热迁移（无需重扫码！）
1. **先完整备份旧桥与旧 Hook**（例如备份 `~/hooks/definitions/ilink-wechat-watch.json` 与 `~/hooks/scripts/ilink-watch.sh`）。
2. **停用旧 Hook，防止双驱动争抢同一个 `cursor`**：先将旧 `ilink-wechat-watch.json` 设为 `"enabled": false`（或替换为指向新 wrapper 的定义）。
3. **零重扫码迁移凭证与游标**：
   ```bash
   export PYTHONPATH=~/workspace/muse-wechat-zero
   python3 -m muse_wx_zero.cli --data-dir ~/workspace/muse-wechat-zero/data \
     migrate --from <legacy_bridge_data_dir>
   ```
4. **启动新 Daemon、重载平台 Hook 调度并双校验**：
   ```bash
   python3 -m muse_wx_zero.cli --data-dir ~/workspace/muse-wechat-zero/data daemon start
   python3 -m muse_wx_zero.cli --data-dir ~/workspace/muse-wechat-zero/data doctor --online
   HATCH_HOOK_DRY_RUN=1 ~/hooks/scripts/mwz-watch.sh
   ```
   - **重要**：修改 `~/hooks/definitions/*.json` 时务必保留 `created_at_ms` / `updated_at_ms` 字段并通过 Muse 原生 `hooks.update` + `hooks.enable` 更新注册，否则平台调度器会因解析失败或缓存未刷新而停摆；确认 `~/hooks/logs/ilink-wechat-watch.jsonl` 在 10 秒内持续出现新调度记录。
   - 若此前曾配置过检查旧 `~/hooks/state/ilink-heartbeat` 的看门狗定时任务，请一并暂停或改用 `muse_wx_zero.cli doctor`，防止旧心跳停更误报。
5. **验收标准**：`doctor` 返回 `HEALTHY`、`~/hooks/logs/` 持续产出耗时 `< 150ms` 的 0 失败调度日志；请用户发 1 条微信验证「秒级收信、只唤醒 1 次、准确回复」。
