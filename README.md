# muse-wechat-zero（零空转微信桥）

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](pyproject.toml)
[![Protocol: WeChat Official iLink](https://img.shields.io/badge/WeChat-Official%20iLink-07C160.svg)](SECURITY.md)

[简体中文](README.md) | [English](README.en.md)

> **零 Hook 空转 · 零重复唤醒 · 极限 1 轮回复 · 零 `systemd` 依赖 · 零重扫码迁移**
>
> 专为 **Meta Muse (`muse.ai`)** 打造的轻量级微信官方 iLink 桥接插件：独立 Python 常驻 Daemon + SQLite WAL 租约锁 + Zero-Claim 预认领直投 + 一炮三响 `reply` 命令，彻底解决传统长轮询 Hook 空转、重复唤醒烧额度与多轮串行回复延迟问题。

---

## 核心特性

| 维度 | 传统长轮询 Hook | 重型 `systemd` 方案 | **`muse-wechat-zero`** |
| :--- | :--- | :--- | :--- |
| **Hook 耗时与空转** | 35s 网络轮询塞进 5s Hook，高占比空跑 | 依赖重型运行时与 `systemd`（无 D-Bus 容器难装） | **纯 Python `setsid` 轻常驻 Daemon + 纯本地 SQLite Hook（0 网络请求，实测 `<170ms`）** |
| **长轮询稳定性** | 易遇网关空闲断链退避卡死 | 依赖常驻服务 | **18s 主动续连 + 正常空闲断链 `0.2s` 零退避重连 + 后台异步预热并秒亮“正在输入...”** |
| **防重复唤醒与速度** | 无租约锁，冷启动期可能连续重复唤醒 | 多轮工具往返偏慢 | **Zero-Claim 预认领直投 + Lease 租约锁 + `reply` 一炮三响（4~5 轮往返压缩至极限 1 轮）** |
| **连发合并与幂等** | 易漏合并或重发 | 逐条机械回复 | **`reply` 发前 0ms 自动检测连发合并 + 支持 `---` 多气泡同进程幂等发送 + 自动 `ack`** |
| **依赖与迁移成本** | 重依赖或需重扫 | 需重扫码配置 | **纯文本零第三方依赖（加密媒体仅需 `cryptography`）；`migrate` 兼容既有 JSON 目录零重扫码导入** |

---

## 架构一览

```text
微信手机端 ──▶ 腾讯官方 iLink (ilinkai.weixin.qq.com)
                    ▲  18s 主动续连 getupdates（仅后台 1 个 setsid 进程，正常断链零退避）
                    │
         [ daemon.py (纯 Python, 零 systemd) ]
                    │  原子写入 + 去重 + 后台异步秒亮“正在输入...”
                    ▼
          [ SQLite WAL 收件箱 (state.db) ]
                    ▲  <15ms 纯本地查询（0 网络请求）
                    │  Zero-Claim 预认领直投（0 暴露 wxid/token）+ Lease 租约锁
         [ hooks/muse-hook.sh (每 5s 轻检测，平台最小间隔) ]
                    │  严格只触发 1 次 wake（载荷自带 lease_id + 消息正文）
                    ▼
         [ Meta Muse Worker (极限 1 轮工具调用) ]
           └─ reply <lease_id> - ──▶ 0ms 查连发 + 多气泡(---)幂等发送 + 自动 ack
```

---

## 一句话接入你的 Muse

### 1. 全新安装
直接把下面这句话发给你的 Muse：
```text
请读取 https://github.com/dox0633/muse-wechat-zero 的 AGENTS.md（场景 A），帮我安装 muse-wechat-zero 把微信接入你。
```

### 2. 已有 JSON 格式旧桥目录？一键零重扫码热迁移
把下面这句话发给你的 Muse（完整复用既有 `session.json` 与 `owner.json`，**无需重新扫码**）：
```text
请读取 https://github.com/dox0633/muse-wechat-zero 的 AGENTS.md（场景 B），先备份现有配置与 hook，再用 migrate 无损热迁移到 muse-wechat-zero。
```

---

## 常用命令行速查

```bash
export PYTHONPATH=/path/to/muse-wechat-zero
export MWZ_DATA_DIR=~/.muse-wechat-zero

# 1. 登录与主人绑定（全新安装）
python3 -m muse_wx_zero.cli qrcode
python3 -m muse_wx_zero.cli login <qrcode_id>
python3 -m muse_wx_zero.cli bind

# 2. 或从既有 JSON 数据目录零重扫码无损迁移
python3 -m muse_wx_zero.cli migrate --from <legacy_data_dir>

# 3. 启停零 systemd 常驻守护进程
python3 -m muse_wx_zero.cli daemon start
python3 -m muse_wx_zero.cli daemon status
python3 -m muse_wx_zero.cli daemon stop

# 4. 极速 1 轮回复（支持用单独一行 --- 拆分为多气泡并自动 ack）
printf '%s' "第一条气泡
---
第二条气泡" | python3 -m muse_wx_zero.cli reply <lease_id> -

# 5. 兼容分步命令与主动推送
python3 -m muse_wx_zero.cli inbox show <lease_id>
python3 -m muse_wx_zero.cli inbox claim --lease 300
python3 -m muse_wx_zero.cli inbox peek <lease_id>
printf '%s' "你好，已收到" | python3 -m muse_wx_zero.cli send <to_user_id> <ctx_token> - --key <msg_id>
python3 -m muse_wx_zero.cli inbox ack <lease_id>
printf '%s' "定时提醒测试" | python3 -m muse_wx_zero.cli proactive - --key remind-001

# 6. 真·双模健康自检
python3 -m muse_wx_zero.cli doctor           # 离线快照
python3 -m muse_wx_zero.cli doctor --online  # 真实在线探活
```

---

## 本地测试

```bash
pip install -r requirements.txt
python3 -m unittest discover -s tests -v
```

## 安全与协议

- 安全边界详见 [SECURITY.md](SECURITY.md)：仅调用腾讯官方 iLink 接口、代码层强制本人白名单、纯出站零开放端口、所有凭据 `0600` 本地存储。
- 本项目基于 [MIT License](LICENSE) 开源发布。
