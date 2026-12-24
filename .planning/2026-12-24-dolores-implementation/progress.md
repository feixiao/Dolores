# Progress Log

## Session: 2026-12-24

### Current Status
- **Phase:** 2 - 骨架与连接（全部完成，已通过单元测试与 LiveKit Echo Bot 端到端集成测试；待确认首批模型厂商后进入 Phase 3）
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
| `go test ./internal/...` (`config`/`memory`/`livekit`/`audio`/`api`/`conversation`/`postgres`) | 配置校验、账号隔离、JWT、Opus、DataChannel、Echo Bot E2E 全通过 | 7 个包全部 PASS（`TestPostgresStoreIntegration` 因未设 `DOLORES_TEST_PG_DSN` 跳过） | PASS |

### Errors
| Error | Resolution |
|-------|------------|
| 沙箱内无法执行 `init-session.sh` | 按相同目录约定手动创建计划文件 |
| 早期 S1 使用错误 AudioUnit C 符号 | 改用 AudioToolbox 标准 C API 并重写 `vpio.c`/`vpio.h`/`voi.go` |
| 阿里云 GOPROXY 下载 `server-sdk-go/v2` zip 损坏 | 切换 `GOPROXY=https://proxy.golang.org,direct` |
| Opus SDP `Channels: 1` 协商失败 | 遵循 RFC 7587 改为 `Channels: 2` |
