# Changelog

本插件的版本变更记录。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)。

## [2.5.1] - 2026-11-29

### 修复
- **按钮交互回复无法发送**：QQ 官方机器人对按钮交互（Interaction）的回复，AstrBot 核心分支会丢弃媒体，
  再用 `markdown=None + msg_type=2` 发送，服务端必然返回「无效 markdown content」，最终变成
  `[ERRO] Failed to send the message chain`。
  - 新增钩子 `takeover_interaction_media`（`on_decorating_result`，priority=5，早于回复转发钩子）：
    在核心之前接管**含媒体的交互回复**，用 `interaction.id` 作为被动回复凭据、以 `msg_type=7` 上传图片发送。
  - 发送成功或失败都会清空原消息链，避免核心再发一次必然失败的请求；纯文字交互回复不接管，仍由核心处理。

### 变更
- `metadata.yaml`：`author` 改为 `苏月晅`，新增 `repo` 字段指向 GitHub 仓库。

## [2.5.0] - 2026-11-24

### 新增
- **官方平台被动回复守卫**（`_install_official_send_guard`）：包装官方适配器的 `send_by_session`。
  第三方插件（如 gscore_adapter）直接调用 `context.send_message` 发到官方群时，若该群在
  `passive_reply_window_seconds` 内有新鲜的 msg_id，会临时关闭 `_allow_group_proactive_send`，
  强制走被动回复，规避「主动消息失败, 无权限」。

### 修复
- **官方群 msg_id 记录时机**：记录逻辑前移到「是否已绑定 / 桥接开关」判定之前。
  此前未绑定的群永远记不到 msg_id，导致该群只能走主动消息、一遇无权限就发不出。
- **`MessageType` 类型判断**：`session.message_type` 是枚举而非字符串，守卫内改为取 `.value` 比较。

## [2.4.1] - 2026-11-23

### 修复
- **流式输出与回复代发冲突**：流式回复由核心逐段直接发出，代发钩子若再处理会造成重复。
  现在 `forward_group_reply` 检测到 `STREAMING_RESULT` / `STREAMING_FINISH` 直接跳过并记录 skip 原因。

### 说明
- 流式回复不会由官方 bot 发出（从原端逐段发出），这是流式与「统一官方出口」的固有矛盾。

## [2.4.0] - 2026-11-21

### 新增
- **官方回复发送优先级**：每个群独立维护最近一条消息的 `msg_id` 与时间戳。
  - ① `passive_reply_window_seconds`（默认 300 秒）内：用 `msg_id` 走**被动回复**，不占主动额度；
  - ② 超时或被动失败：改用**主动群消息**；
  - ③ 仍然失败：退回非官方 bot 原路径，**绝不丢消息**。
- 新增配置项 `passive_reply_window_seconds`。

## [2.3.0] - 2026-11-21

### 新增
- **官方机器人备用入口**：官方端不再只是「回复出口」，非官方机器人掉线时由官方端接管群消息处理。
- **内容对比去重**：两端同群收到的同一条消息，按「统一群号 + 统一发送者(openid) + 规范化文本」生成指纹，
  先到者认领进管线、后到者静默，保证只处理一次、只回一条。
- **@官方机器人独占**：非官方端识别到 `At.qq ∈ ignore_sender_ids` 时主动让位，由官方端独占处理。
- 新增配置项 `enable_official_fallback`、`message_dedup_window_seconds`。

### 变更
- 移除配置项 `drop_official_duplicates`（已成为死配置，实际逻辑不再读取）。
- 全部配置文案重写，使其符合内容对比架构。

## [2.2.2] - 2026-11-19

### 变更
- 合并 `astrbot_plugin_reply_forward`：安装本插件后**不要**再安装该插件，否则重复注册钩子导致多次拦截。
- 数据文件 `id_mapping.json` 改为 `groups` / `members` 双区块结构；旧版平铺结构启动时自动迁移
  （只保留群聊绑定，个人映射重置，需用真实 QQ 号重新粘贴身份码）。

## [2.2.0] - 2026-11-19

### 新增
- **群成员个人绑定**：群会话绑定完成后，成员再发 `/数据迁入` 可获取「个人身份码」，
  登记 QQ号 ↔ 官方 openid（按 QQ 号全局唯一、跨群通用）。
- 迁移脚本新增 `--user-ids`，可把消息/记忆里的 `sender_id`（QQ 号）改写为官方 openid。

## [2.1.0] - 2026-11-19

### 新增
- **三层拦截**：
  - 第 1 层：包装 `Platform.commit_event`，在事件进管线**之前**丢弃官方端重复群消息；
  - 第 2 层：`priority=9999` 自定义过滤器 + `stop_event()` 兜底；
  - 第 3 层：包装 `bot.send_group_msg`，拦截绕过管线的协议端直发（如 gscore_adapter）。
- **官方平台 id 自动迁移**：官方适配器在 Webhook / WebSocket 之间切换导致平台 id 变更时，
  自动把绑定记录迁到当前实际运行的平台 id，无需重新绑定。

## [2.0.1] - 2026-11-19

### 新增
- 合并「身份绑定/数据迁移」与「双 bot 回复转发」为单一插件。
- 身份码流程：官方 bot 发 `/数据迁入` 生成身份码 → 把说明消息发给非官方 bot → 完成绑定。
- 管理指令：`/绑定列表`、`/解绑`、`/导出映射`、`/转发状态`。

---

## 配置项速查（v2.5.1）

| 配置键 | 默认 | 说明 |
|---|---|---|
| `code_expire_minutes` | 15 | 身份码有效期（分钟） |
| `code_length` | 8 | 身份码长度（6–16） |
| `admin_only_bind` | false | 仅管理员可生成身份码 |
| `enable_member_bind` | true | 允许群成员绑定个人 id |
| `onebot_platform_names` | aiocqhttp | 非官方 bot 适配器名 |
| `official_platform_names` | qq_official,qq_official_webhook | 官方 bot 适配器名 |
| `enable_forward` | true | 同群双 bot 桥接总开关 |
| `enable_dedup` | true | 跨端内容对比去重（**强烈建议开启**） |
| `drop_self_messages` | true | 丢弃非官方 bot 自身消息回灌 |
| `intercept_direct_sends` | true | 拦截协议端直发并转官方代发 |
| `official_only_commands` | 数据迁入 | 仅由官方端执行的指令 |
| `ignore_sender_ids` | 空（自动学习） | 官方 bot 在 NapCat 侧的 UIN |
| `echo_guard_seconds` | 10 | 代发回环防护窗口（秒） |
| `enable_official_fallback` | true | 官方端备用入口 |
| `message_dedup_window_seconds` | 1.5 | 内容对比去重窗口（秒） |
| `passive_reply_window_seconds` | 300 | 被动回复 msg_id 有效期（秒） |
| `verbose_debug` | false | 输出去重调试探针日志 |

## 已知限制

- 官方平台无法呈现 QQ 号 @ 和引用回复，转发时这类组件会被丢弃。
- 群主动消息有频控（单关系 20 条/分钟、每群每天 1000 条），超限会失败并退回。
- 被动回复 `msg_id` 约 5 分钟有效、每条消息最多回复 5 次（管理员 50 次）。
- 流式输出时回复不走官方代发（由原端逐段发出）。
- 按钮交互回复的媒体是否能真正送达，取决于 QQ 服务端是否允许交互回复携带媒体，插件已做失败降级。
