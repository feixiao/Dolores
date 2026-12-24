# Dolores 实时语音机器人设计

## 1. 目标与边界

Dolores 是一个基于 LiveKit 的实时语音对话机器人。客户端只支持 macOS，客户端与服务端均使用 Go。服务端接收用户音频，调用可配置的模型服务完成语音识别、语言模型推理和语音合成，并将机器人的语音发布回 LiveKit 房间。

系统必须支持多轮对话、短期上下文和跨会话长期记忆。模型服务不绑定 OpenAI 或任何单一厂商；每个 STT、LLM、TTS（以及可选 Embedding）provider 可配置独立 endpoint、认证、模型标识及协议参数，并按各家实际 HTTP 请求、响应和流式协议实现适配器。

首版不保存原始音频。客户端不持有模型密钥、数据库凭据或 LiveKit API secret。macOS 音频采集/回声消除与 Go LiveKit SDK 能力须先做技术验证。

### 首版范围与假设

- **房间模型**：一个房间只有一个用户和一个 Agent（私密 1:1 房间），不支持多人房间。
- **规模**：首版单实例部署，目标单机支撑 ≥ 20 路并发会话（以验证结果修正）。多实例会话所有权作为后续阶段，但数据模型从首版起预留。
- **客户端形态**：首版为命令行/TUI 客户端，支持选择输入/输出设备、静音和退出；GUI 与按键说话（PTT）不在首版范围。
- **配置格式**：YAML，敏感值通过环境变量展开注入。

### 性能目标（Phase 1 验证后修订）

| 指标 | 目标 | 验证备注 |
| --- | --- | --- |
| 用户停止说话 → 机器人首段音频开始播放（P50 / P95） | ≤ 1.5s / ≤ 2.5s | 纯基础设施开销约 220ms（上行+拖尾 ~180ms，下行 ~40ms）；500ms 静音阈值下要求 `STT final + LLM 首子句 + TTS TTFB ≤ 780ms`（需流式 STT + 首子句提前切分） |
| 用户插话 → 客户端停止播放旧回答 | ≤ 300ms | 实测取消+`playback.flush`+VPIO flush 合计 ~15ms（不含可配置的语音确认窗口） |
| 端点检测静音阈值 | 默认 450–500ms，可配置 | 实测 WebRTC 上行与 VAD 拖尾会额外增加 ~180ms，高于 500ms 会挤压模型延迟预算 |

## 2. 架构

```mermaid
flowchart LR
  Client["macOS Go 客户端"] <-->|"WebRTC 音频 + DataChannel 事件"| LK["LiveKit SFU"]
  Agent["Go Agent Worker"] <-->|"订阅与发布音轨 / DataChannel"| LK
  Client -->|"HTTPS: 认证、申请 token、记忆管理"| API["Go 服务 API"]
  API -->|"进程内派发"| Agent
  Agent --> Orch["会话编排器"]
  Orch --> Pipe["服务端音频管线"]
  Orch --> STT["STT Provider"]
  Orch --> LLM["LLM Provider"]
  Orch --> TTS["TTS Provider"]
  Orch <--> Mem["记忆服务"]
  Mem --> EMB["Embedding Provider（可选）"]
  Mem <--> PG[("PostgreSQL + pgvector")]
```

### 模块职责

- **macOS 客户端**：麦克风采集（含系统级回声消除）、扬声器播放、LiveKit 房间连接、处理 DataChannel 控制事件（如清空播放缓冲）、显示连接/会话状态。
- **Token/API 服务**：认证账号、创建或恢复会话、签发短时 LiveKit token、派发 Agent 加入房间、提供会话重置与记忆删除接口。LiveKit API secret 仅留在服务端。
- **Agent Worker**：以独立参与者加入房间，订阅用户音轨、发布机器人音轨，收发 DataChannel 事件。
- **服务端音频管线**：Opus 解码、重采样、VAD/端点检测、TTS 音频解码/重采样、Opus 编码与实时节拍（pacing）推流。
- **会话编排器**：每个会话一个状态机，协调端点检测、STT、记忆上下文、LLM、分句、TTS、打断和收尾。
- **Provider adapters**：封装各厂商的鉴权、请求响应映射、流式处理、超时和取消。provider 不直接改写记忆。
- **记忆服务**：短期上下文预算、滚动摘要、持久化、长期事实提炼与检索、清理和用户隔离。

## 3. 身份、房间与 Agent 派发

1. 客户端以账号凭据调用 API 认证（首版：服务端签发的长期 API key 换取短时访问令牌；认证模块保持可替换，以便后续接入 OAuth）。
2. 客户端请求 `POST /sessions`，可选携带 `session_id`：
   - 为空：新建会话，返回新的 `session_id`。
   - 非空：校验该会话属于当前账号且仍在保留窗口内，否则拒绝或新建（策略可配置）。
3. API 为该会话生成唯一房间名，签发短时 LiveKit token：
   - participant identity 由服务端设定为 `user:<account_id>`，并在服务端签名的 participant metadata 中写入 `account_id` 与 `session_id`；
   - 权限仅限加入该房间、发布麦克风音轨、订阅、发布 DataChannel 消息；
   - token 有效期短（默认 10 分钟），客户端在过期前通过 API 续签，重连时使用新 token。
4. API 在进程内通知 Agent Manager 派发一个 Agent 加入该房间（首版单体部署）。多实例阶段改用 LiveKit Agent Dispatch 或 webhook，并结合第 5 节的会话租约。
5. Agent 只信任 LiveKit 验签后的 participant identity/metadata 和 API 传入的会话上下文；客户端在 DataChannel 或其它通道中自报的 user ID 一律不作为授权依据。

`session_id` 是对话记忆的边界，与房间名解耦：同一会话断线重连可使用新房间，但沿用同一 `session_id` 恢复短期上下文。

## 4. 实时语音链路

### 4.1 客户端音频与回声消除

Pion/LiveKit Go SDK 不包含 libwebrtc 的音频处理模块（AEC/NS/AGC），而插话打断要求机器人播放时麦克风仍开放，因此回声消除必须在客户端完成：

- **已验证（S1）**：通过 cgo 使用 macOS `VoiceProcessingIO` AudioUnit（`AudioComponent` / `AudioOutputUnitStart`）同时进行 48kHz 单声道 int16 采集与播放，C 层以无锁 SPSC 环形缓冲区衔接 Go（避免实时线程触发 Go 调度/GC 抖动），播放缓冲 flush 实测 7–11ms。终端运行可继承宿主终端麦克风权限；打包 `.app` 时须配置 `NSMicrophoneUsageDescription`。
- 客户端采集 48kHz 单声道 PCM，编码为 Opus（20ms 帧）后发布；LiveKit/Pion SDP 须按 RFC 7587 声明 `Channels: 2`（`opus/48000/2`），实际 payload 保持单声道。播放侧维护可被立即清空的本地播放缓冲。

### 4.2 服务端上行管线

```mermaid
flowchart LR
  A["LiveKit Opus 音轨"] --> B["Opus 解码 48kHz PCM"]
  B --> C["重采样 16kHz"]
  C --> D["VAD / 端点检测"]
  D -->|"语音帧"| E["STT 流式输入或分段缓冲"]
  D -->|"发言开始/结束事件"| F["会话编排器"]
  E -->|"partial / final 文本"| F
```

- WebRTC 音轨读取在独立 goroutine 中进行，通过有界 channel 交给后续处理；下游变慢时丢弃并计数，而不阻塞读循环。
- **已验证（S3）**：Opus 编解码使用 `libopus`（cgo，20 路全双工 ~11.9% 单核 CPU）；重采样选用 `libsoxr`（`SOXR_MQ`，48k→16k 6.6µs、24k→48k 5.5µs、抗混叠 84 dB、20 路 ~1.2% CPU）；VAD 首版采用 `go-webrtcvad`（1.8µs/帧、内置 C 源码无额外系统依赖；监听使用 mode 2，播放期打断使用 mode 3 + RMS 能量门限），通过 `VAD` 接口隔离以便后续在噪声敏感场景切换 Silero VAD（ONNX）。
- 服务端构建与容器镜像明确依赖 `libopus-dev` 与 `libsoxr-dev`（无需默认打包 ONNX Runtime）。

### 4.3 服务端下行管线

```mermaid
flowchart LR
  L["LLM 流式文本"] --> S["分句与口语化清洗"]
  S --> T["TTS 请求（有限并发）"]
  T --> Q["按句序号排序的播放队列"]
  Q --> R["解码 / 重采样 48kHz"]
  R --> P["20ms Opus 帧 + 实时节拍"]
  P --> K["LiveKit 机器人音轨"]
```

- **分句**：按中英文句末标点和最大字符数切分；避免在小数点、缩写、URL 中误切；首句允许在较短长度（如逗号处）提前切出以降低首段延迟。
- **口语化清洗**：去除 Markdown 符号、代码块、表情符号，URL 等不朗读内容替换或跳过。系统提示同时约束 LLM 输出适合口语播报的纯文本。
- **保序**：TTS 可按句有限并发请求，但发布严格按句序号进行。
- **实时节拍**：TTS 返回快于实时，推流器按 20ms 节拍发送帧，避免在 SFU/客户端堆积缓冲，使打断后残留音频最少。
- **播放进度**：推流器记录每句开始/结束发送的时间，用于打断时确定"已播出内容"（见 4.5）。

### 4.4 轮次与打断

1. VAD 判定发言开始；若机器人正在说话，进入"疑似插话"状态。
2. 插话确认条件（可配置）：连续语音时长 ≥ 阈值（默认 300ms），可选要求 STT partial 产生非空文本。机器人播放期间可使用更高的 VAD 门槛，以抵御残余回声。
3. 确认插话后：
   - 取消当前轮次的 LLM/TTS 上下文，HTTP 请求随 context 取消；
   - 清空服务端播放队列，停止推流；
   - 通过 DataChannel 向客户端发送 `playback.flush`，客户端立即清空本地播放缓冲；
   - 当前轮次版本号递增，所有迟到的 provider 响应和音频帧按轮次 ID 丢弃。
4. VAD 判定发言结束（静音超过端点阈值）后提交 STT final 文本，开始新一轮。

### 4.5 打断后的记忆语义

- 助手轮次只记录**已实际发送给客户端的句子**，未发送部分丢弃。
- 被打断的助手轮次在短期上下文中标记为 `interrupted`，向 LLM 呈现时附加简短标注（如"（回答被用户打断）"），使模型知道用户没有听完。
- LLM 未产生任何已发送内容即被取消时，不写入助手轮次。

### 4.6 STT 模式

STT 接口同时支持两种适配器：

- **流式**：发言期间持续推送音频，端点检测后发送结束信号并取得 final 文本，延迟最低（首选）。
- **分段**：发言期间缓冲 PCM，端点检测后整段提交。为控制成本和延迟，单轮最长发言时长可配置（默认 60s），超时强制截断提交。

## 5. 控制与事件信令

会话内实时事件走 LiveKit DataChannel（可靠模式，JSON 消息带 `type`、`session_id`、`turn_id`、`seq`）；账号和会话管理走 HTTPS API。

| 方向 | 事件 | 用途 |
| --- | --- | --- |
| Agent → 客户端 | `state.changed` | `listening` / `thinking` / `speaking` / `error` |
| Agent → 客户端 | `transcript.user` | 用户发言识别结果（partial/final） |
| Agent → 客户端 | `assistant.text` | 助手文本，用于 TTS 失败时的文本回退 |
| Agent → 客户端 | `playback.flush` | 打断时清空本地播放缓冲 |
| Agent → 客户端 | `error` | 可展示的错误（如 STT 失败请重说） |
| 客户端 → Agent | `session.reset` | 重置当前会话短期上下文 |
| 客户端 → Agent | `response.cancel` | 手动打断当前回答 |

HTTPS API：`POST /sessions`、`POST /sessions/{id}/token`（续签）、`DELETE /sessions/{id}`、`DELETE /memory`（清空账号长期记忆）、`GET /healthz`。所有接口按认证账号限定范围。

## 6. 记忆管理

### 6.1 短期上下文

- 以 `account_id + session_id` 为边界，保存当前会话近期用户与助手文本。
- **预算**：按 token 预算控制，token 数按字符启发式估算（中文字符与英文单词分别计权），并用 LLM 响应中的 `usage`（若有）校准。
- **滚动摘要**：上下文超过高水位（默认预算 80%）时，将最早的轮次压缩进滚动摘要，压缩至低水位（默认 50%），避免每轮反复压缩。摘要保留核心事实、未完成事项和对话偏好。摘要在后台进行，不阻塞当前轮回答；摘要可配置使用独立的轻量 LLM provider。
- **串行化**：每个会话一个编排 goroutine/队列，轮次按 `turn_seq` 严格有序提交。
- **恢复**：轮次和摘要写入 PostgreSQL；重连或服务重启后在会话保留窗口内恢复。会话超时或用户重置时按策略清理。

### 6.2 长期记忆

- 跨会话保留两类数据：会话记录（可配置是否保存完整文本）与从对话提炼的用户事实/偏好条目。
- **提炼**：在会话结束或每 N 轮后异步执行，使用可配置的 LLM provider 输出结构化事实（类别、内容、置信度）。提炼失败不阻塞实时回答。
- **更新与冲突**：新事实与同账号既有事实做相似度匹配；高度相似时更新内容与时间戳，矛盾时以新事实替换旧事实并保留来源，避免事实无限累积。
- **检索**：首版使用 `pgvector` + 可配置 Embedding provider，每轮按当前用户发言检索 Top-K（默认 5）且相似度高于阈值的条目注入上下文。未配置 Embedding provider 时，降级为按更新时间和置信度注入少量最近事实。检索失败时继续使用短期上下文并记录可诊断错误。
- **删除一致性**：账号维护 `memory_cleared_at` 水位线。异步提炼任务写回前校验来源轮次时间晚于该水位线，否则丢弃，防止删除后旧事实被在途任务写回。
- 默认不写入原始音频。日志不记录完整对话文本、凭据或敏感记忆内容。

### 6.3 持久层

首版使用 PostgreSQL（启用 `pgvector` 扩展），通过 `MemoryStore` 等仓储接口隔离数据库实现。核心表：

| 表 | 关键字段 |
| --- | --- |
| `accounts` | `id`, `memory_cleared_at` |
| `sessions` | `id`, `account_id`, `status`, `owner_instance`, `lease_expires_at`, `created_at`, `last_active_at` |
| `turns` | `session_id`, `turn_seq`, `role`, `text`, `status`（`complete`/`interrupted`）, `created_at`；唯一约束 `(session_id, turn_seq, role)` |
| `session_summaries` | `session_id`, `summary`, `covers_until_seq`, `updated_at` |
| `memory_facts` | `id`, `account_id`, `category`, `content`, `embedding`, `confidence`, `source_session_id`, `source_turn_seq`, `created_at`, `updated_at` |

- 所有读写必须携带经认证的 `account_id`，删除操作按账号边界执行。
- `(session_id, turn_seq, role)` 唯一约束使重试写入幂等，避免重复轮次。
- `sessions.owner_instance` 和 `lease_expires_at` 首版即写入；多实例阶段通过条件更新获取/续租，确保同一会话只被一个 Agent 处理。

## 7. 模型接入与配置

STT、LLM、TTS、Embedding 使用独立 provider 配置，不假设统一协议。传输以 HTTP 为基础，支持普通请求响应、分块传输、SSE，以及 provider 要求时的 WebSocket（经 HTTP 升级）。每个 provider 配置包含：

- 服务 endpoint、鉴权方式和模型/声音标识
- 请求/响应格式、音频编码/采样率、流式模式及 provider 扩展参数
- 连接/首字节/整体超时、最大响应大小及取消行为

Go provider 接口表达业务能力和流式事件（如 STT 的 partial/final、LLM 的文本增量、TTS 的音频块），不向编排器暴露某家 API 的 JSON 结构。HTTP 客户端使用连接复用、context 取消和有限超时；错误为带 provider 与阶段信息的类型化错误（可重试/不可重试），日志脱敏。重试只用于可安全重试的请求，避免重复计费或重复轮次。

服务配置使用 YAML，敏感值由环境变量展开注入，启动时校验。配置项包括：LiveKit、PostgreSQL、认证、各 provider、上下文预算与摘要水位、记忆保留与提炼开关、VAD 与插话阈值、超时、护栏（见第 9 节）和日志级别。

## 8. 账号与安全边界

长期记忆按稳定账号 ID 归属，而不是 LiveKit 临时 SID 或房间名。服务端认证身份后签发短时 LiveKit token，账号 ID 由服务端写入 participant identity/metadata 并传入会话层。数据库查询、更新和删除都按账号范围限制。数据库、模型服务凭据和 LiveKit API secret 仅在服务端配置。

## 9. 错误、护栏与生命周期

- **STT 失败**：当前轮不进入 LLM；通过 `error` 事件提示用户重说。
- **LLM 超时/失败**：不写入助手回答；保留已识别用户轮次，允许重试。
- **TTS 失败**：通过 `assistant.text` 发送文本回退，不重复调用 LLM；按已发送句子记录助手轮次。
- **用户插话**：按 4.4 传播取消，迟到数据按轮次 ID 丢弃。
- **Agent/网络断连**：停止该会话的活动任务并释放资源；在会话保留窗口（默认 10 分钟）内允许以同一 `session_id` 恢复。
- **PostgreSQL 暂时不可用**：内存中的短期上下文继续服务当前会话；未持久化写入进入有界重试队列，依赖唯一约束幂等补写，状态显式标记并告警，不能报告为已持久化。
- **会话关闭或超时**：取消未完成任务，提交一致的轮次状态，触发长期记忆提炼，按保留策略清理短期数据。

护栏（均可配置）：

- 单轮最长发言时长（默认 60s）、最长回答长度（LLM max tokens 与 TTS 字符上限）。
- 房间无语音空闲超时（默认 5 分钟）后 Agent 退出并关闭会话。
- 单账号最大并发会话数（默认 1）和会话创建频率限制。
- 每会话 provider 调用并发上限，防止异常循环放大成本。

## 10. 项目布局

```text
cmd/
  client/                 # macOS Go 客户端入口
  server/                 # API + Agent 服务入口
internal/
  audio/                  # 编解码、重采样、VAD、pacing；macOS 设备采集/播放（含 VoiceProcessingIO）
  livekit/                # room、track、token、DataChannel 适配
  api/                    # HTTPS API 与认证
  conversation/           # 会话状态机、轮次编排、分句、打断
  memory/                 # 短期上下文、摘要、长期记忆接口
  storage/postgres/       # PostgreSQL repository 与迁移
  provider/stt/           # STT adapters
  provider/llm/           # LLM adapters
  provider/tts/           # TTS adapters
  provider/embedding/     # Embedding adapters
  config/                 # YAML 配置加载与校验
```

依赖方向：`cmd` 组装依赖；`conversation` 面向 provider、memory、音频管线接口；PostgreSQL、HTTP provider、LiveKit 和 CoreAudio 具体实现留在边界包。避免把数据库、厂商协议或音频设备 API 放进会话领域逻辑。macOS 专用代码使用构建标签（`//go:build darwin`）隔离，保证服务端可在 Linux 构建。

## 11. 技术验证与 QA

### 最先验证的风险

1. macOS `VoiceProcessingIO` 经 cgo 实现采集+播放，验证回声消除效果、设备切换和麦克风权限（终端继承权限 vs `.app` 的 `NSMicrophoneUsageDescription`）。
2. LiveKit Go SDK：客户端发布 Opus 音轨与订阅播放；Agent 订阅解码 PCM、发布自编码音轨、DataChannel 收发；participant metadata 传递。
3. 服务端 cgo 依赖：libopus 与 VAD 方案的准确率、CPU 成本和容器化构建。
4. 目标 STT/LLM/TTS 服务的流式能力、取消行为、音频格式和首段延迟，确认能否达到第 1 节性能目标。
5. 多实例阶段：LiveKit Agent 派发与 PostgreSQL 会话租约的协调方式（首版不实现，仅验证可行性）。

若 Go 客户端的平台音频或 SDK 能力不满足需求，应尽早评估平台音频边界方案（如 Swift/Objective-C 音频层 + Go 主程序）；不得把服务端 Go 约束误解为客户端必须用自研 WebRTC。

### 测试层级

- **单元测试**：会话状态机、轮次顺序、打断取消与迟到丢弃、分句与清洗、上下文预算/摘要水位、打断记忆语义、记忆隔离、删除水位线、provider 请求响应映射、配置解析。
- **集成测试**：使用 mock HTTP/SSE/WebSocket provider 验证流式、取消和错误路径；使用真实 PostgreSQL 验证恢复、事务、幂等写入、账号隔离和删除。
- **端到端测试**：macOS 真实设备（外放与耳机）加入 LiveKit 房间，验证双向音频、连续多轮、插话停止时延、无自打断、会话重连与记忆恢复。
- **观测指标**：首段响应延迟、STT/LLM/TTS 各阶段耗时、插话到静音时延、误打断率、provider 错误率、音频帧丢弃数、记忆读写失败率、每会话活跃任务数。

## 12. 分阶段实施

1. **技术验证**：第 11 节风险 1–4 的最小原型，产出 AEC、VAD、编解码方案结论和实测延迟。
2. **骨架与连接**：Go modules、YAML 配置、认证与 token API、Agent 派发与房间接入、DataChannel 事件、健康检查。
3. **单轮语音闭环**：上下行音频管线、可配置 STT/LLM/TTS provider、分句与 pacing。
4. **多轮、打断与短期记忆**：会话状态机、插话与 `playback.flush`、上下文预算与滚动摘要、重置/超时。
5. **PostgreSQL 持久记忆**：轮次持久化与恢复、长期事实提炼、pgvector 检索、删除水位线。
6. **可靠性与观测**：超时、可控重试、护栏、指标、日志脱敏。
7. **多实例**：LiveKit Agent 派发、会话租约与所有权转移。
