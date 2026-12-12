---
name: wechat-clawbot-bridge
description: 把 Muse 本人接入个人微信官方 ClawBot 插件：用腾讯官方 iLink 协议桥接收发微信消息，唤醒 Muse 本人回复，不接第三方大模型。用户想在微信里和 Muse 聊天、微信 ClawBot 连不上/回复慢、桥接掉线需恢复或重新绑定时使用。
---

# 微信 ClawBot 桥接（Muse 本人接入）

## 原理

微信 ClawBot 只当官方消息通道，中间一个桥接程序把消息转给 Muse 本人：

```
微信 ClawBot → iLink 长轮询 (bridge.py serve) → queue.jsonl
→ hook 5 秒轮询唤醒 Muse → Muse 本人处理 → bridge.py send 回微信
```

不给 OpenClaw 配任何第三方模型（DeepSeek/通义等），回复者是 Muse 本人，用 Muse 自己的额度。OpenClaw 只用来完成首次扫码绑定，绑定后网关必须停掉，桥接是唯一消息消费者。

## 已部署实例（本用户，2026-12-11 实测通）

- 桥接：`~/workspace/wechat-bridge/bridge.py`（Python 标准库），`serve` / `send --id <id> --text <回复>` / `status`
- 服务：systemd `wechat-bridge.service`（enabled，Restart=on-failure）；unit 副本和 `start.sh` 在同目录，VM 更换后 `/etc/systemd/system/` 里的 unit 会丢，从副本恢复
- Hook：`wechat-bridge`，脚本 `~/hooks/scripts/wechat-bridge.sh`，5 秒轮询（工具最小值）
- OpenClaw：`~/workspace/openclaw/`，网关已停，不要重启（会和桥接抢消息）
- 凭证：插件保存在 `~/.openclaw/openclaw-weixin/accounts/`，桥接只读，**永不打印/记录 token 或 context_token**

## 从零搭建步骤

1. **确认插件**：用户微信「我 → 设置 → 插件」里有 ClawBot（灰度中，没有先升级微信）。启用插件。
2. **装 OpenClaw + 腾讯插件**（本地安装，不用 curl|bash）：
   - `npm/bun install openclaw` 到 `~/workspace/openclaw/`
   - 插件走 npm 源装（ClawHub 在本 VM 可能被拦）：`openclaw plugins install "npm:@tencent-weixin/openclaw-weixin@2.4.10" --force --accept-capabilities`
   - 第三方代码安全检查未通过时，先停下向用户说明并取得明确确认再继续运行。
3. **扫码绑定**：`openclaw channels login --channel openclaw-weixin`，把输出的二维码链接（`https://liteapp.weixin.qq.com/q/...`）发给用户点开确认；链接几分钟过期，过期重新生成。绑定成功显示「已将此 OpenClaw 连接到微信」。
4. **停网关**：确认 OpenClaw gateway 进程全停、端口释放，避免双消费者。
5. **部署桥接**：把本 skill `scripts/bridge.py` 放到 `~/workspace/wechat-bridge/`，按 `scripts/wechat-bridge.service` 建 systemd 服务（注意：直连 iLink 可能被拦，unit 里可能需要出口代理环境变量，见已部署 unit）。启动后 `bridge.py status` 应显示 `polling`。
6. **建 hook**：脚本见 `scripts/hook-wechat-bridge.sh`（查 queue.jsonl 未处理消息 → wake）。hook prompt 要速度优先：简单聊天把 `bridge.py send` 作为第一个工具调用，不做记忆搜索/调研；真正需要时才用其他工具。新建 hook 先 dry_run 再 enable，轮询 5 秒。
7. **验收**：用户在微信发「测试」，应收到 Muse 本人回复；再发正经问题确认能干活。

## 协议要点（据腾讯官方插件源码 v2.4.10）

- Base：`https://ilinkai.weixin.qq.com`
- 收：`POST /ilink/bot/getupdates`，body `{get_updates_buf, base_info}`，游标持久化到 state.json
- 发：`POST /ilink/bot/sendmessage`，`msg.message_type=2`，必须带原消息 `context_token`
- 启停：`POST /ilink/bot/msg/notifystart|notifystop`
- 头：`Authorization: Bearer <bot token>`、`AuthorizationType: ilink_bot_token`、`X-WECHAT-UIN`、`iLink-App-Id: bot`、`iLink-App-ClientVersion`（插件版本编码）
- 只接收绑定用户本人（`from_user_id == userId`）消息，忽略机器人回声（message_type=2），按 message_id 去重
- `errcode -14` = token 过期，退出并请用户重新扫码绑定

## 媒体 / 正在输入 / 长消息（2026-12-12 合并）

用户选定：保留本桥接（Muse 本人回复，不接第三方模型），把 Mango123-oss/WeChat-bridge（MIT）的三样功能合并进来，在 Muse 自己的环境执行：

- **收媒体**：入站图片/文件/视频自动从微信 CDN 下载、AES-128-ECB 解密（openssl 实现，无新依赖；aes_key 四种格式全解析，`image_item.aeskey` 优先，视频走 encrypt_query_param）落盘 `~/workspace/wechat-bridge/media/YYYYMMDD/`（0600），queue entry 带 `media_paths`，hook payload 透传，worker 先读文件再按内容回复。下载失败保留占位文本，不丢消息；原始消息和媒体密钥不落盘不进日志。
- **发媒体**：`bridge.py send-media --id <id> --file <abs-path> --text '<配文>'` 回复图片/视频/文件（配文先发，≤100MB）；`push-media --file ... [--with-context]` 主动发。上传 media_type：图片1/视频2/文件3/语音4；item type：图片2/文件4/视频5。
- **正在输入**：消息入队立刻 `getconfig` 取 typing_ticket + `sendtyping` status=1，未回复期间每约 12 秒续（5 分钟封顶），回复发送后 status=2 停止。`WECHAT_BRIDGE_TYPING=0` 禁用。失败不阻塞队列和正式回复。
- **长消息分片**：`send_text` 对 >2000 字按段落自动分片，片间约 1.5 秒；任一片被拒即停并返回失败，不标记已处理。

验收状态：离线测试通过；2026-12-12 微信端到端实测：用户发图→桥接下载解密→Muse 看图正确描述并回复，已通。出站发图服务端已接受，手机端到达与正在输入可见性待用户确认。

## 回复速度（实测）

- iLink 长轮询收消息近乎即时；正式回复约 8–12 秒，慢在唤醒 Muse 的回合，hook 5 秒已是最小轮询。
- 即时确认：消息入队立刻发「收到啦，正在想…」（约 1 秒，60 秒节流一次；`WECHAT_BRIDGE_ACK=0` 禁用）。
- 简单招呼秒回：你好/哈喽/在吗/哈哈哈/谢谢/好的/晚安/拜拜/测试等由桥接脚本即时回复并标记 processed，不唤醒 Muse（用户已批准；`WECHAT_BRIDGE_QUICK=0` 禁用）。其他消息一律 Muse 本人回。
- 不要承诺秒回正式回复；更快只能接其他模型或套话，与「Muse 本人」目标冲突，先向用户说明取舍。

## 故障排查

- **微信显示「暂无法连接 OpenClaw」**：多半是双账号记录/旧消费者。查 `openclaw channels status --probe` 和桥接 status，确保只有一个消费者在跑；重启桥接服务。
- **没回复**：依次查 `bridge.py status`（polling？last_poll_ok 新不新）、queue.jsonl 有无未处理、hook 是否 enabled、journalctl 服务日志。
- **解除关联后重绑**：重新跑 login 生成新链接发用户；重绑后重启桥接。
- **VM 更换后**：从 `~/workspace/wechat-bridge/` 副本恢复 systemd unit 并启动；hook 定义和脚本在 `~/hooks/`，确认仍 enabled。
- **改桥接代码后**：`systemctl restart wechat-bridge.service`，再看 status 回到 polling、旧消息无重复处理。

## 红线

- 不用微信 Hook、非官方登录、会话劫持等规避风控的方法；只走官方 ClawBot/iLink。
- 不把 token、context_token、完整聊天内容写入日志、记忆或聊天回复。
- 不替用户注册任何账号；扫码绑定、解除关联只能用户本人在微信里操作。

## 自动恢复（守护）

环境重启/更换后桥接可能掉线且 systemd 单元丢失。必须配守护：
每 1 分钟运行 `scripts/watchdog.sh`（Muse 定时任务或 cron）：桥接存活则静默；不在则从 `~/workspace/wechat-bridge/wechat-bridge.service` 副本恢复单元、`systemctl daemon-reload`、`enable --now` 拉起并确认 polling；日志 `errcode -14` 时停止重启，请用户重新扫码绑定。恢复成功后简短告知用户，正常时不打扰。
即时确认语为多句轮换、不连着重复（`WECHAT_BRIDGE_ACK_TEXT` 可固定一句）。

## Round-2 merge (2026-12-12, from gfydfhcf/wechat-ilink-muse-bridge, MIT)

User chose deep-comparing the top Muse-in-WeChat bridge and merging
its best features, still Muse herself replying, no other model:
pre-send burst re-check (`send`/`send-media` exit 3 NEWER_PENDING when
newer unprocessed messages arrived while composing; worker merges and
resends to latest id, `--force` skips), quote restoration (quote_cache.json
id->text/media for inbound + bot echo + confirmed sends, 30d/10000 cap,
`[引用：...]` prepended), media Range resume-download (4 attempts),
send-text guard (empty / `--`-leading bodies refused), `health` command
(exit 0/1/2), `prune-media` (30d / 500MB, quote-referenced kept),
unknown_senders.json pending list (id+count only, still ignored),
single-instance serve flock, typing-ticket 9-min cache expiry.
Skipped: warm-wait worker, update subscription, --llm daemon, short-bubble
splitting. Offline tests passed; restarted, health healthy/polling.
Round-1 media verified end-to-end 2026-12-12 15:09 CST: user sent an
image, bridge downloaded+decrypted it, worker described it correctly and
replied; outbound test image push-media accepted by server same day,
phone-side arrival + typing visibility pending user confirmation.
