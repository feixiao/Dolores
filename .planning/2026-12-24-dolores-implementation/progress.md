# Progress Log

## Session: 2026-12-24 ~ 2026-12-25

### Current Status
- **Phase:** 6 - 可靠性与观测（已完成，准备进入 Phase 7 / 真机 E2E 验收）
- **Started:** 2026-12-24

### Actions Taken
- 评审并修订 `docs/plans/dolores-design.md`（音频管线、回声消除、打断语义、信令、记忆检索、护栏、性能目标）
- 同步 `AGENTS.md` 的目录布局、重要文件和流式协议说明
- 创建实现计划：`task_plan.md`、`findings.md`、`progress.md`
- **S0 完成**：初始化 `go.mod`、`.gitignore`、`docker-compose.yml` 与 `spikes/` 目录
- **S1 完成**：`spikes/s1-audio/` 用 cgo 封装 macOS `VoiceProcessingIO`（无锁 SPSC 环缓冲，48kHz 单声道全双工），验证设备枚举、显式设备选择、采集/播放无丢帧、6.8–11.1ms 播放缓冲 flush、VPIO 降噪对比与终端麦克风权限
- **S2 完成**：`spikes/s2-livekit/` 对接本地 `livekit-server --dev`，验证 JWT 签名 participant metadata、`CanUpdateOwnMetadata=false`、Opus 双向音轨回环（发现并修复 RFC 7587 `Channels: 2` SDP 要求）与可靠 DataChannel 往返
- **S3 完成**：`spikes/s3-codec/` 对比 `libopus`、`libsoxr` vs `libsamplerate` vs 纯 Go sinc 重采样、以及 `go-webrtcvad` vs 能量 VAD 的延迟、CPU 占用、抗混叠与噪声误触发特征
- **S4 完成**：`spikes/s4-models/` 实现流式 mock 服务与探测客户端，验证 WS STT、分段 HTTP STT、SSE LLM、Chunked HTTP TTS 及 `context.Cancel` 亚毫秒级取消传播
- **S5 完成**：`spikes/s5-e2e/` 串联 LiveKit + libopus + libsoxr + WebRTC VAD + WS STT + SSE LLM + 首子句切分 + Chunked TTS + 20ms 推流器 + `playback.flush`，测出纯基础设施延迟与模拟真实云模型端到端延迟
- 根据 S1–S5 结论同步修订 `docs/plans/dolores-design.md`
- **Phase 2 完成**：
  - `internal/config`：YAML 配置加载、`${VAR:-default}`/`$VAR` 环境变量展开、启动校验与 [config.example.yaml](../../config.example.yaml)
  - `internal/memory` & `internal/storage/postgres`：`memory.Store` 领域接口 + 内存实现；`goose` 嵌入迁移 `00001_init.sql`（`accounts`/`sessions`/`turns`/`session_summaries`/`memory_facts` + `pgvector` + `(session_id, turn_seq, role)` 唯一约束）+ `pgxpool` 账号隔离仓储
  - `internal/livekit`：短时用户/Agent JWT 签发（`user:<account_id>`、签名 metadata、`CanUpdateOwnMetadata=false`）、Opus track 构造（RFC 7587 `Channels: 2`）与可靠 DataChannel 事件信封编解码（覆盖设计 §5 全部事件）
  - `internal/audio`：跨平台 `libopus` 编解码 + `//go:build darwin` 隔离的 `VoiceProcessingIO` cgo 封装
  - `internal/api`：可替换 `Authenticator`（API key 换短时 HS256 JWT）、每账号限流、并发会话上限、`POST /auth/token`、`POST /sessions`、`POST /sessions/{id}/token`、`DELETE /sessions/{id}`、`DELETE /memory`、`GET /healthz`
  - `internal/conversation`、`cmd/server`、`cmd/client`：`AgentManager`、`EchoWorker`（校验 metadata、Opus 解码→重编码回声、`response.cancel`/`session.reset`→`playback.flush`、空闲超时退出）、服务端优雅关闭与 macOS 客户端
- **Phase 3 完成**：
  - Go module 路径统一迁移至 `github.com/feixiao/Dolores`
  - `internal/audio`：`SoxrResampler`（`SOXR_MQ` + 同采样率 passthrough）、`VAD` 接口 + `WebRTCVAD` / `EnergyVAD`、`Pacer`（20ms 节拍 Opus 推流 + `SentenceProgress` 进度记录 + `Flush`/`ResetTurn`）
  - `internal/provider/httpx`：共享 HTTP 连接池、连接/首字节/整体超时、最大响应大小、context 取消、大行无 64KB 限制的 `ReadSSE`、`DialWS`、类型化 `ProviderError`（可重试/不可重试）、`SanitizeString`/`RedactURL`/`RedactHeaders` 日志脱敏
  - `internal/provider/stt`：`Transcriber` 接口 + 注册表、`WSClient`（`sherpa-onnx-ws` float32/int16 流式 + 实时 partial 回调 + `MaxUtteranceDuration` 截断）、`HTTPClient`（`segmented-http` 标准 44B WAV multipart / raw PCM 上传 + 轮次后重置缓冲）
  - `internal/provider/llm`：`Client` 接口 + 注册表、`SSEClient`（标准 OpenAI 兼容 SSE Chat Completions + usage 解析 + 流式取消）
  - `internal/provider/tts`：`Client` 接口 + 注册表、`HTTPClient`（`Synthesize`/`SynthesizeStream` HTTP Chunked PCM 流式 + WAV 头自动剥离与采样率识别 + 奇数字节对齐）
  - `internal/conversation`：`SentenceSplitter`（中英文流式分句、首子句提前切分、小数点/缩写/URL/省略号保护）、`TextCleaner`（去代码块/Markdown/URL/emoji）、`Pipeline` 单轮语音闭环（有界上行队列丢帧计数 → Opus 解码 → 16kHz → VAD → STT → LLM SSE → 有限并发有序 TTS → 48kHz → 20ms Pacer → LiveKit 音轨；TTS 失败文本回退；`state.changed`/`transcript.user`/`assistant.text`/`error`/`playback.flush` 事件；首段延迟与分阶段 `TurnMetrics`）
  - `cmd/server/main.go` & `internal/config` & `config.example.yaml`：`PipelineConfigFromAppConfig` + `NewPipelineWorker` 接线与配置示例
  - 单元测试 & mock provider 集成测试：`internal/audio/pipeline_audio_test.go`、`internal/provider/httpx/httpx_test.go`、`internal/provider/stt/stt_test.go`、`internal/provider/llm/llm_test.go`、`internal/provider/tts/tts_test.go`、`internal/conversation/pipeline_test.go`
- **Phase 4 完成**：
  - `internal/memory/context.go`：`ShortTermContext`（中英文混合字符启发式 token 估算 + LLM `prompt_tokens` EMA 校准、80%/50% 水位后台滚动摘要、支持独立 `summary_llm`、重置代际防陈旧摘要写回、`[interrupted by user]` 标注与 `Load` 恢复）
  - `internal/conversation/pipeline.go`：串行会话状态机（`listening`/`thinking`/`speaking`，`turn_seq` 严格递增）、播放期自动切换 `VADModeBargeIn` + RMS 门限、`FeedPCM16k` 异步串行轮次执行与 `BargeInDuration` 持续语音打断确认、`turnVersion` 迟到数据丢弃、打断后仅记录 `Pacer.Progress()` 中实际已发句子并标记 `interrupted`、`ResetSession` 与 `Store` 恢复接线
  - `cmd/server/main.go` & `cmd/client/main_darwin.go`：向 `PipelineWorker` 注入 `memory.Store`；客户端手动 `[c]`/`[r]` 时立即本地 `FlushPlayback()` 并发送 `response.cancel`/`session.reset`
  - 单元测试：`internal/memory/context_test.go`、`internal/conversation/phase4_test.go`
- **Phase 5 完成**：
  - `internal/provider/embedding`：`Client` 接口、注册表与标准 `/v1/embeddings` `HTTPClient`（按 `index` 排序、兼容 LM Studio `bge-m3` / OpenAI）+ `embedding_test.go`
  - `internal/memory/store.go` / `memstore.go` / `internal/storage/postgres/store.go`：扩展 `UpsertFact`（`memory_cleared_at` 水位线检查防陈旧写回）、`DeleteFact`、`SearchFacts`（pgvector 余弦相似度 Top-K + 阈值过滤；无 embedding 时降级按置信度/时间排序）
  - `internal/memory/resilient.go`：`ResilientStore`（PG 不可用时有界重试队列、满队丢最旧并告警、`Unpersisted()` 状态、后台周期重试与关闭时 `Flush`）
  - `internal/memory/longterm.go`：`LongTermManager`（结构化 JSON 事实提炼、高相似度 ≥0.85 原位更新/替换、检索失败降级为仅短期上下文）
  - `internal/conversation/pipeline.go` & `cmd/server/main.go`：接入 `LongTermManager`、`Embedding` 配置映射、每 N 轮异步提炼、每轮检索注入与 `ResilientStore` 包装
  - 单元测试：`internal/memory/longterm_test.go`、`internal/provider/embedding/embedding_test.go`
- **Phase 6 完成**：
  - `internal/observability/metrics.go` & `redactor.go`：`Metrics` 注册表（首段/STT/LLM/TTS/总耗时/插话到静音 P50/P95、误打断率、provider 错误率与重试次数、上行/迟到丢帧数、记忆读写失败率与未持久化数、每会话活跃任务数）与 `RedactingHandler`（自动脱敏 API key/token/secret/DSN 密码与完整对话文本）
  - `internal/provider/httpx/client.go` & `stt`/`llm`/`tts`/`embedding`：新增 `DoWithRetry`（仅在流未打开前对 429/5xx/连接与首字节超时做有限指数退避重试）与 `RecordOutcome` 指标埋点
  - `internal/conversation/pipeline.go` & `agent_manager.go` & `internal/api/server.go` & `cmd/server/main.go`：接线 `GET /metrics`（Prometheus + JSON）、`RedactingHandler`、误打断判定、无语音空闲超时检查（`IsIdleTimedOut`）及 `AgentManager` 退出先关会话再摘除活跃映射
  - 容器化与文档：`Dockerfile`（`libopus-dev` + `libsoxr-dev` cgo 多阶段镜像）、`.dockerignore`、`docs/qa/e2e-checklist.md`（端到端测试清单）、`README.md`
  - 单元测试：`internal/observability/observability_test.go`、`internal/provider/httpx/httpx_test.go`（重试）、`internal/api/server_test.go`（`/metrics`）、`internal/conversation/phase6_test.go`（误打断率与空闲超时）

### Test Results
| Test | Expected | Actual | Status |
|------|----------|--------|--------|
| S1 `go run ./spikes/s1-audio -dev` | 枚举 CoreAudio 输入/输出设备与默认标记 | 列出 4 个设备（含默认麦/扬声器/虚拟设备） | PASS |
| S1 `go run ./spikes/s1-audio -seconds 2 -volume 0.0` | 48kHz 单声道全双工采集/播放无丢帧，flush < 50ms | `in_cb=188 out_cb=189 drops=0 last_in_err=0 flush=11.05ms` | PASS |
| S1 `go run ./spikes/s1-audio -in 97 -out 90 -aec-compare` | 显式设备选择 + VPIO 开关切换正常 | VPIO 开 `-66.1 dBFS` vs 旁路 `-52.8 dBFS`（13.3 dB 抑制），`flush=6.83ms` | PASS |
| S2 `go run ./spikes/s2-livekit -url ws://127.0.0.1:7880` | 签名 metadata 校验、Opus 回环、可靠 DataChannel | `signed_metadata_verified=true`, echo RMS `0.2447`, 10 帧 `222.7ms`, DC 单向 `1.94ms` / RTT `2.55ms` | PASS |
| S3 `go run ./spikes/s3-codec` | 测得 libopus、3 种重采样器、WebRTC VAD 延迟与 CPU | opus 98/21µs (11.9% 20x CPU); soxr 6.6/5.5µs (84.1 dB, 1.21% CPU); webrtcvad 1.8µs (0.18% CPU) | PASS |
| S4 `go run ./spikes/s4-models` | WS/SSE/Chunked 流式及 context 取消生效 | LLM/TTS 取消中断 121µs / 134µs，服务端均观测到取消 | PASS |
| S5 `go run ./spikes/s5-e2e -url ws://127.0.0.1:7880` | 端到端首段延迟 ≤ 1.5s，flush ≤ 300ms | infra-only `721.3ms`; realistic `1420.5ms`; `playback.flush` `1.20–2.28ms` | PASS |
| Phase 3 `go vet ./... && go build ./... && go test ./...` | 全部编译、vet、单元测试与 mock provider 集成测试通过 | 覆盖 audio/httpx/stt/llm/tts/conversation/config/api/livekit/memory；mock E2E 记录首段延迟（`stt=16.7ms`, `llm_first_clause=12.0ms`, `tts_ttfb=42.1ms`, `first_audio=71.1ms`）；`TestPostgresStoreIntegration` 未设 DSN 跳过 | PASS |
| Phase 4 `go test -race -count=1 ./internal/memory/... ./internal/conversation/...` | 状态机、多轮串行与恢复、插话打断与迟到丢弃、80%/50% 摘要水位、打断记忆语义无竞态通过 | 全部 PASS，无 race | PASS |
| Phase 5 `go test -race -count=1 ./internal/memory/... ./internal/provider/embedding/... ./internal/conversation/...` | Embedding、ResilientStore 队列/恢复、事实提炼/替换、memory_cleared_at 水位线、检索降级无竞态通过 | 全部 PASS，无 race（12 个包全过） | PASS |
| Phase 6 `go vet ./... && go build ./... && go test -race -count=1 ./internal/...` | 指标、日志脱敏、有限重试、护栏、全部 13 个包测试无竞态通过且 `cmd/server`/`cmd/client` 编译成功 | 全部 PASS，无 race（13 个包全过） | PASS |

### Errors
| Error | Resolution |
|-------|------------|
| 沙箱内无法执行 `init-session.sh` | 按相同目录约定手动创建计划文件 |
| 早期 S1 使用错误 AudioUnit C 符号 | 改用 AudioToolbox 标准 C API 并重写 `vpio.c`/`vpio.h`/`voi.go` |
| 阿里云 GOPROXY 下载 `server-sdk-go/v2` zip 损坏 | 切换 `GOPROXY=https://proxy.golang.org,direct` |
| Opus SDP `Channels: 1` 协商失败 | 遵循 RFC 7587 改为 `Channels: 2` |
| `TestSoxrResamplerDownUpAndPassthrough` 首块输出 1051 samples | `SOXR_MQ` 存在初始滤波器群延迟；改为预热一帧后验证稳态 3:1 / 1:2 比例与 RMS |
| `TestAgentManagerLifecycleAndIdleClose` 在 `-race` 下偶发竞态 | `AgentManager` 空闲退出先从 map 删除再调 `CloseSession`；改为先 `CloseSession` 再删 map |
