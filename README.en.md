# muse-wechat-zero

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](pyproject.toml)
[![Protocol: WeChat Official iLink](https://img.shields.io/badge/WeChat-Official%20iLink-07C160.svg)](SECURITY.md)

[简体中文](README.md) | [English](README.en.md)

**Zero-idle, zero-duplicate-wake, 1-turn low-latency, systemd-free WeChat official iLink bridge for Meta Muse (`muse.ai`).**

## Highlights

- **Decoupled Architecture (`setsid` Daemon + Local SQLite Hook)**: Long-polling (`getupdates`, `18s` active refresh with zero-backoff reconnect on normal idle resets) runs in a single lightweight Python daemon with no `systemd`/D-Bus required. The Muse hook makes **zero network calls** and checks only a local SQLite WAL database (`~60–170ms` end-to-end).
- **Zero-Claim Pre-Claimed Wake & 1-Turn `reply`**: On wake, the hook atomically acquires a SQLite Lease Lock and embeds `lease_id` + message text directly into the wake payload (without exposing `wxid` or `context_token`). The worker replies in a single tool call via `reply <lease_id> -`, which performs a `0ms` burst check, sends multi-bubble replies (`---`), and auto-acks the lease.
- **Instant Typing Indicator**: Background `typing_ticket` pre-warming and asynchronous typing notifications keep polling completely unblocked.
- **Reliable Delivery & Proactive Push**: Transactional idempotency ledger (`--key`), `message_id` receipt verification (`channel_version 2.4.10`), automatic freshest `context_token` lookup with tokenless fallback, plus AES-128-ECB encrypted media with HTTP Range resume.
- **Zero-Rescan Hot Migration**: `muse-wx-zero migrate --from <legacy_data_dir>` seamlessly imports existing JSON-format `session.json`, `owner.json`, `contacts.json`, and `seen_ids.json` without rescanning.

## Quick Start

Send this to your Meta Muse agent:

- **Fresh Install**: `Read AGENTS.md (Scenario A) from https://github.com/dox0633/muse-wechat-zero and connect my WeChat.`
- **Zero-Rescan Migration**: `Read AGENTS.md (Scenario B) from https://github.com/dox0633/muse-wechat-zero, back up my existing bridge, and hot-migrate without rescanning.`

## License

Released under the [MIT License](LICENSE).
