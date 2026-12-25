# Task Plan: Dolores 实时语音机器人实现

## Goal

按 [dolores-design.md](../../docs/plans/dolores-design.md) 实现 macOS Go 客户端和 Go API + Agent 服务：多轮实时语音对话，支持插话打断、短期上下文和基于 PostgreSQL 的长期记忆，并达到设计 §1 的性能目标。

## Next Step

按 [e2e-checklist.md](../../docs/qa/e2e-checklist.md) 执行真机硬件端到端验收；后续可进入 Phase 7（多实例派发与会话租约）。

## Current Phase

Phase 7

## Phases

### Phase 1: 技术验证（Spikes）

目标：在写正式代码前，确认设计 §11 列出的风险 1–4。每个 spike 都是放在 `spikes/<name>/` 的一次性代码，结论写进 findings.md。

- [x] S0 初始化仓库：`go mod init`、`.gitignore`、`docker-compose.yml`（LiveKit dev server + PostgreSQL 16 + pgvector）
- [x] S1 macOS 音频：cgo 封装 `VoiceProcessingIO`，同时采集和播放 48kHz 单声道；外放时验证回声消除效果、设备切换、麦克风权限（终端运行 vs `.app` bundle）
- [x] S1 降级方案：如果 S1 失败，评估 Swift/ObjC 音频层 + Go 主程序，或 PortAudio + 只支持耳机（S1 验证可行，无需降级）
- [x] S2 LiveKit Go SDK：客户端发布 Opus 音轨并订阅播放；Agent 订阅、解码出 PCM、发布自编码的音轨；DataChannel 收发；读取服务端签名的 participant metadata
- [x] S3 服务端 cgo：libopus 编解码、重采样库选型；WebRTC VAD 与 Silero VAD（ONNX）对比准确率、CPU 占用和容器构建难度
- [x] S4 模型服务：针对实际选用的 STT/LLM/TTS 厂商各做最小流式调用，测首字节/首段延迟、取消行为和音频格式（流式协议与取消已用 mock 验证；真厂商首字节延迟待选定厂商后用 `-real-llm-url` 补测）
- [x] S5 端到端粗测：把 S1–S4 串起来测一次首段音频延迟，与 P50 ≤ 1.5s 目标对比
- [x] 根据结论修订设计文档（AEC 方案、VAD 选型、STT 模式、性能目标）
- **退出标准：** 每个风险都有“可行/不可行 + 选定方案 + 实测数据”，记录在 findings.md
- **Status:** complete

### Phase 2: 骨架与连接

- [x] `internal/config`：YAML 加载、环境变量展开、启动校验（provider、LiveKit、PG、预算、护栏、超时）；附示例 `config.example.yaml`
- [x] `internal/storage/postgres`：迁移工具选型（goose + pgx/v5）；建立 `accounts`、`sessions`、`turns`、`session_summaries`、`memory_facts` 表，以及 pgvector 扩展和 `(session_id, turn_seq, role)` 唯一约束
- [x] `internal/api`：API key 换短时访问令牌；`POST /sessions`（新建/恢复）、`POST /sessions/{id}/token`（续签）、`DELETE /sessions/{id}`、`DELETE /memory`、`GET /healthz`；按账号限流和并发会话上限
- [x] `internal/livekit`：token 签发（identity `user:<account_id>`，metadata 写入 `account_id`/`session_id`，最小权限，10 分钟有效期）；房间、音轨、DataChannel 适配
- [x] Agent Manager：API 在进程内派发 Agent 加入房间；Agent 校验 participant metadata；房间空闲超时后退出
- [x] DataChannel 事件编解码：统一信封 `type`/`session_id`/`turn_id`/`seq`，覆盖设计 §5 全部事件
- [x] `cmd/server`：依赖注入组装、优雅关闭
- [x] `cmd/client`：认证、建会话、加入房间、发布麦克风、播放远端音频、到期前续签 token
- **退出标准：** 客户端加入房间后，Agent 把收到的音频原样回送（echo bot），客户端能听到；集成测试覆盖 API 认证和账号隔离
- **Status:** complete

### Phase 3: 单轮语音闭环

- [x] `internal/audio`：Opus 编解码、重采样、`VAD` 接口及选定实现、20ms 节拍推流器（记录每句发送进度）
- [x] 上行管线：WebRTC 读取 goroutine → 有界 channel（满了就丢帧并计数）→ 解码 → 16kHz → VAD → STT
- [x] `internal/provider/stt`：接口（流式 partial/final 事件 + 分段模式）、注册表、第一个厂商适配器、单轮最长发言截断
- [x] `internal/provider/llm`：接口（流式文本增量、usage）、注册表、第一个厂商适配器
- [x] `internal/provider/tts`：接口（流式音频块、格式声明）、注册表、第一个厂商适配器
- [x] 公共 HTTP 层：连接复用、连接/首字节/整体超时、最大响应大小、context 取消、SSE 和 WebSocket 辅助工具、类型化错误（可重试/不可重试）、日志脱敏
- [x] `internal/conversation` 分句器：中英文标点切分，避开小数点/缩写/URL，首句提前切，Markdown/emoji/URL 清洗
- [x] 下行管线：有限并发 TTS → 按句序号排序 → 解码/重采样 48kHz → 推流器 → 机器人音轨
- [x] 事件：`state.changed`、`transcript.user`、`assistant.text`、`error`
- [x] TTS 失败时发送文本回退
- **退出标准：** 说一句话能听到回答；mock provider 集成测试覆盖流式、超时和错误路径；记录首段延迟指标
- **Status:** complete

### Phase 4: 多轮、打断与短期记忆

- [x] 会话状态机：`listening` / `thinking` / `speaking`，每个会话单独一个 goroutine 串行处理，`turn_seq` 严格递增
- [x] 插话：播放期间提高 VAD 门槛；确认条件为语音持续时长（可选再要求 STT partial 非空）；取消 LLM/TTS context，清空服务端队列，发送 `playback.flush`，轮次版本号递增，迟到数据丢弃
- [x] 客户端：可清空的播放缓冲，处理 `playback.flush`；支持 `response.cancel` / `session.reset`
- [x] 打断后的记忆语义：只记录已发送的句子，标记 `interrupted`，向 LLM 呈现时加标注
- [x] `internal/memory` 短期上下文：字符启发式估算 token 并用 usage 校准；高水位 80% / 低水位 50% 后台滚动摘要；摘要可使用独立的 LLM provider
- [x] 会话重置、超时清理、断连后在保留窗口内恢复（暂时只在内存中）
- [x] 护栏：最长回答长度、每会话 provider 调用并发上限
- **退出标准：** 单元测试覆盖状态机、顺序、取消和迟到丢弃、摘要水位、打断语义；真机外放测试中没有自打断，插话到静音 ≤ 300ms
- **Status:** complete

### Phase 5: PostgreSQL 持久记忆

- [x] `MemoryStore` 仓储：轮次/摘要写入（唯一约束保证幂等）、所有查询都带 `account_id`
- [x] 重连或重启后从 PG 恢复会话
- [x] PG 不可用时：有界重试队列、状态标记为"未持久化"、告警
- [x] `internal/provider/embedding`：接口和第一个适配器
- [x] 长期事实提炼：会话结束或每 N 轮异步执行，输出结构化事实；相似匹配后更新，矛盾时用新事实替换
- [x] 检索：pgvector Top-K + 相似度阈值；未配置 embedding 时降级为按时间/置信度注入；检索失败时降级为只用短期上下文
- [x] 删除：`DELETE /memory` 设置 `memory_cleared_at`，提炼任务写回前检查这个水位线；`DELETE /sessions/{id}`
- **退出标准：** 用真实 PG 的集成测试覆盖恢复、事务、幂等、账号隔离、删除和删除后不被写回；跨会话测试中能回忆起用户偏好
- **Status:** complete

### Phase 6: 可靠性与观测

- [x] 指标：首段延迟、STT/LLM/TTS 各阶段耗时、插话到静音时延、误打断率、provider 错误率、丢帧数、记忆读写失败率、每会话活跃任务数
- [x] 结构化日志并脱敏（不记录完整对话文本、凭据）
- [x] 只对可安全重试的请求做有限重试
- [x] 补齐护栏：无语音空闲超时、会话创建频率限制
- [x] 服务端容器镜像（包含 cgo 依赖）
- [x] 端到端测试清单：外放/耳机、连续多轮、插话、重连、记忆恢复
- **退出标准：** 自动化单元/mock-server 集成测试与脱敏/重试/护栏验证全部通过；真机端到端清单见 [e2e-checklist.md](../../docs/qa/e2e-checklist.md)
- **Status:** complete

### Phase 7: 多实例（后续）

- [ ] 改用 LiveKit Agent Dispatch 或 webhook 派发
- [ ] 会话租约：通过条件更新 `owner_instance` / `lease_expires_at` 获取和续租，支持所有权转移
- [ ] 多实例集成测试：同一会话不会被两个 Agent 同时处理
- **Status:** pending

## Key Questions

1. ~~首批对接哪家 STT / LLM / TTS / Embedding 厂商？~~ **已确认（Mac Studio M4 Max 128G 开源本地栈）**：STT 采用 `sherpa-onnx` WS 流式（Paraformer 双语）+ 分段 HTTP 兜底；LLM 采用标准 SSE Chat Completions（对接 LM Studio，兼容 llama-server / vLLM）；TTS 采用标准 HTTP Chunked PCM（路线 B，兼容 Kokoro-FastAPI / mlx-audio 等）；Embedding 采用标准 `/v1/embeddings`（LM Studio 同实例常驻 `bge-m3`）
2. ~~`VoiceProcessingIO` 经 cgo 是否可行？~~ **已解决（S1）**：可行，采用 Go + cgo `VoiceProcessingIO` + C 无锁 SPSC 环缓冲，无需降级
3. ~~VAD 选 WebRTC VAD 还是 Silero？~~ **已解决（S3）**：首版选 `go-webrtcvad`（监听 mode 2，播放打断 mode 3 + 能量门槛），经 `VAD` 接口保留升级 Silero VAD 路径
4. ~~Go module 路径最终用什么？~~ **已确认**：`github.com/feixiao/Dolores`
5. ~~模型服务是否允许 WebSocket（经 HTTP 升级）？~~ **已确认**：必须支持流式 STT 使用 WebSocket（作为默认/首选模式，同时保留分段 HTTP 兼容）

## Decisions Made

| Decision | Rationale |
|----------|-----------|
| 先做技术验证，再写正式代码 | 客户端回声消除和 Go SDK 能力是最大风险，失败会推翻客户端方案 |
| Phase 2 用 echo bot 作为退出标准 | 先打通连接和音频链路，再接模型，便于定位问题 |
| 首版单实例，但从 Phase 2 起建好租约字段 | 避免 MVP 过度设计，同时不在后期迁移表结构 |
| 本地开发用 docker-compose 起 LiveKit + PG(pgvector) | 统一开发与集成测试环境 |
| 流式 STT 必须支持 WebSocket（首选） | 用户确认；S5 实测证明流式 WS STT 是满足 P50 ≤ 1.5s 的关键前提 |

## Errors Encountered

| Error | Attempt | Resolution |
|-------|---------|------------|
| 沙箱内无法执行 `init-session.sh`（Operation not permitted） | 1 | 按脚本的目录约定手动创建 `.planning/2026-12-24-dolores-implementation/` 和 `.active_plan` |

## Notes

- 每完成一个阶段，更新状态（`pending` → `in_progress` → `complete`）并在 progress.md 记录。
- 做重大决策前，先重新阅读 Goal 和 Next Step。
- spike 结论和厂商协议细节写进 findings.md。
