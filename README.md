# wechat-clawbot-bridge


## 这个技能的作用

把 **Muse 本人**接入个人微信的官方 **ClawBot** 插件，让用户直接在微信聊天窗口里和 Muse 对话、给 Muse 下任务，Muse 用自己的工具执行后把结果回复到微信。

关键点：**不接任何第三方大模型**（不用 DeepSeek、通义千问等 API），微信里回复的就是 Muse 本人，用 Muse 自己的额度。OpenClaw 只用来完成首次扫码绑定，绑定后网关停掉，桥接程序是唯一消息消费者。

## 原理

```
微信 ClawBot → 腾讯官方 iLink 协议长轮询 (bridge.py serve) → queue.jsonl
→ hook 5 秒轮询唤醒 Muse → Muse 本人处理 → bridge.py send 回微信
```

- 只走腾讯官方 ClawBot / iLink 通道，不用微信 Hook、非官方登录等规避风控的方法
- 协议实现依据腾讯官方插件 `@tencent-weixin/openclaw-weixin` 源码
- 只接收绑定用户本人的消息，忽略机器人回声，按 message_id 去重
- 凭证只从插件已保存的账号文件读取，永不打印或记录

## 回复速度

- 消息入队立刻发「收到啦，正在想…」（约 1 秒，60 秒节流）
- 简单招呼（你好/哈喽/在吗/哈哈哈/谢谢/好的/晚安/拜拜/测试）由桥接脚本秒回
- 其他消息 Muse 本人回复，实测约 8–12 秒（唤醒回合的固有开销）

## 仓库结构

| 文件 | 作用 |
| --- | --- |
| `SKILL.md` | Muse 技能说明：从零搭建步骤、协议要点、故障排查、红线 |
| `scripts/bridge.py` | 桥接程序（Python 标准库）：`serve` 长轮询收消息 / `send` 回复 / `status` 查状态 |
| `scripts/hook-wechat-bridge.sh` | Muse hook 脚本：有新微信消息时唤醒 Muse |
| `scripts/wechat-bridge.service` | systemd 服务模板（路径和代理按自己环境改） |
| `scripts/start.sh` | 启动/重启脚本（含 systemd 丢失时的 nohup 兜底） |

## 使用

把 `SKILL.md` 作为 Muse 自定义技能安装，然后让 Muse 按技能里的步骤搭建：确认微信有 ClawBot 插件 → 装 OpenClaw + 腾讯插件 → 扫码绑定 → 停网关 → 部署桥接 → 建 hook → 微信发「测试」验收。

## 注意

- ClawBot 插件处于灰度阶段，微信里没有先升级微信
- Bot token 过期（errcode -14）需重新扫码绑定
- 扫码绑定、解除关联只能用户本人在微信里操作

## 自动恢复（守护）

运行环境会不定期重启/更换，重启后 systemd 单元可能丢失、桥接进程可能不在，微信消息就会没人回。为此加了守护：

- `scripts/watchdog.sh`：检查桥接是否存活；正常时静默退出，断了就从副本恢复 systemd 单元并 `enable --now` 拉起；日志出现 `errcode -14`（令牌过期）时不反复重启，提示用户重新扫码绑定。
- 建议每 **1 分钟**跑一次（Muse 定时任务或 cron 均可），断线最多约一分钟自动恢复。
- 即时确认语改为 8 句同义轮换、不连着重复同一句（`WECHAT_BRIDGE_ACK_TEXT` 仍可强制固定一句）。

## 可靠性修复（2026-12-11）

- 主动推送（`bridge.py push`）不再带 `context_token`：复用同一入站凭证约 9 次后会返回 `ret=-2 prepare failed` 被限流；不带凭证可连续发送。回复具体消息（`send`）仍带该消息的凭证。
- 长轮询按服务器下发的 `longpolling_timeout_ms` 节奏（官方插件一致），客户端超时视为正常空轮询。
- 消息先入队再推进 `get_updates_buf` 游标，崩溃重放不丢消息。
- systemd 单元改为 `Type=notify` + `WatchdogSec=120` + `Restart=always`，桥接每轮轮询报平安，卡死自动重启。
- hook 对超过 2 分钟未回复的消息自动重新唤醒补回，避免漏回。

## 连续对话（2026-12-11）

- 默认关闭即时确认（`WECHAT_BRIDGE_ACK=0`）和快捷回复（`WECHAT_BRIDGE_QUICK=0`）：三套回复叠加会重复、不连贯。只保留 Muse 本人回复。
- hook 唤醒时先读 queue.jsonl 最近约 10 条上下文，接着对话回复，不重复已说过的话；多条未处理消息合并成一条连贯回复。

## 主动消息节奏（2026-12-12）

- 微信对主动连发有上限（约 9 条后 ret=-2），不要凑条数：每小时讲一个完整故事/趣事，每条内容充实一点，分 3–4 条发完即可。
- 发送加了连接断开自动重试，避免故事发一半中断。
- 用户回复后额度刷新，可继续连续对话。
