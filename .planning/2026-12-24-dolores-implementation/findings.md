# Findings & Decisions

## Requirements

来源：[dolores-design.md](../../docs/plans/dolores-design.md)、[AGENTS.md](../../AGENTS.md)

- 客户端只支持 macOS（Go + CoreAudio）；服务端为 Go 单体程序（API + Agent），可在 Linux 构建
- STT/LLM/TTS/Embedding 的 provider 都可配置，不假设 OpenAI 协议；传输支持 HTTP、分块传输、SSE，以及 provider 要求时的 WebSocket
- 支持多轮对话：短期上下文（token 预算 + 滚动摘要）+ PostgreSQL 长期记忆（pgvector），按账号隔离
- 支持插话打断：插话到静音 ≤ 300ms；首段音频 P50 ≤ 1.5s / P95 ≤ 2.5s
- 不保存原始音频；客户端不持有任何服务端密钥
- 配置使用 YAML，并通过环境变量展开注入敏感值

## Research Findings

- **macOS `VoiceProcessingIO` cgo 可行**：macOS SDK 27.3 通过 `<AudioToolbox/AudioToolbox.h>`（`AudioComponentFindNext` / `AudioComponentInstanceNew` / `AudioOutputUnitStart` / `AudioOutputUnitStop` / `AudioUnitRender`）完整暴露 C API。实时音频回调在 C 层用无锁 SPSC 环形缓冲区解耦，避免在 CoreAudio 实时线程回调 Go 触发 GC 抖动。
- **Opus WebRTC SDP 陷阱（RFC 7587）**：LiveKit/Pion 的 `webrtc.RTPCodecCapability` 发布 Opus 音轨时必须声明 `Channels: 2`（`opus/48000/2`），否则远端拒绝 SDP 协商（`unable to start track, codec is not supported by remote`）；实际 Opus payload 仍可为 48kHz 单声道。
- **重采样选型**：`libsoxr`（`SOXR_MQ`）直接支持 `int16` I/O，48k→16k 仅 6.6µs、24k→48k 仅 5.5µs，抗混叠抑制 84.1 dB，20 路并发仅占单核 1.21% CPU（比 `libsamplerate` 快 ~8x，比纯 Go 12-tap sinc 快 ~28x）。注意 `libsamplerate` 的 `SRC_DATA` 在 Go 侧传指针会触发 cgo 指针检查 panic，需 C 辅助封装。
- **VAD 选型**：`go-webrtcvad`（内置 WebRTC C 源码，无需额外系统库）仅 1.8µs/帧（20 路占 0.18% CPU），但在 -32 dBFS 平稳低频噪声（HVAC/风扇）下误触发率高达 100%。首版可用 WebRTC VAD（监听 mode 2；播放打断 mode 3 + RMS 能量门槛 + 持续时长确认）配合客户端 VPIO 降噪/AEC，并通过 `VAD` 接口保留后续切换 Silero VAD（ONNX Runtime，~30–50MB 容器增量）的能力。
- **端到端延迟预算**：500ms VAD 静音阈值叠加 WebRTC 上行缓冲 + Opus/soxr/VAD 拖尾后，实际端点触发耗时 ~680ms；下行（soxr 24k→48k + Opus 编码 + 20ms pacer + SFU + 客户端解码）约 33–40ms。若要满足 `P50 ≤ 1.5s`，模型链路（`STT final + LLM 首子句 + TTS TTFB`）总预算约 780ms，要求优先使用流式 WebSocket STT 与首子句提前切分（逗号切分）。
- **S4 真实厂商待确认**：当前环境尚未配置任何 STT/LLM/TTS 厂商密钥，S4 已完成流式协议（WS STT / HTTP 分段 STT / SSE LLM / Chunked HTTP TTS）与 `context.Cancel` 中断实测，并提供 `-real-llm-url` 等真机探测入口，待用户选定首批厂商后补测真实首字节延迟。

## Technical Decisions

| Decision | Rationale |
|----------|-----------|
| 客户端音频采用 Go + cgo `VoiceProcessingIO` + C 无锁 SPSC 环缓冲 | S1 实测稳定、零丢帧、flush 7–11ms，无需退回 Swift/ObjC 或 PortAudio 降级方案 |
| LiveKit Opus 音轨 SDP 固定 `Channels: 2`，payload 使用 48kHz 单声道 | 符合 RFC 7587，Pion/LiveKit v2.20.1 实测双向互通 |
| 服务端编解码采用 `libopus`（cgo），重采样采用 `libsoxr`（`SOXR_MQ`） | 20 路全双工总 CPU 仅 ~13.1% 单核，支持任意 TTS 采样率，Debian 容器仅需 `libopus-dev libsoxr-dev` |
| 首版 VAD 选用 `go-webrtcvad` + 播放期能量门槛，接口可替换 Silero | 1.8µs/帧且无 ONNX Runtime 容器负担；若外放误打断率高再平滑替换 |
| 默认端点静音阈值建议调整为 450–500ms，流式 WebSocket STT 为必选/首选 + 首子句逗号切分 | 用户已确认必支持 WS 流式 STT；实测上行链路+拖尾约 180ms，需为云端模型留出 ~780ms 延迟预算以达成 P50 ≤ 1.5s |
| 房间模型为 1 用户 + 1 Agent，`session_id` 与房间名解耦 | 简化授权；重连可以换房间但保留记忆 |
| 账号 ID 由服务端写入 LiveKit participant identity/metadata | S2 实测 `CanUpdateOwnMetadata=false` 且 Agent 可靠读取验签后的 metadata |
| 打断后只记录已发送的句子，并标记 `interrupted` | 让 LLM 知道用户实际听到了哪些内容 |
| 用 `memory_cleared_at` 水位线 | 防止删除记忆后被在途的提炼任务写回 |
| `(session_id, turn_seq, role)` 唯一约束 | 重试写入保持幂等 |
| 首批模型栈面向 Mac Studio M4 Max 128G 自托管开源方案 | STT：`sherpa-onnx` WS + 分段 HTTP；LLM & Embedding：LM Studio（标准 SSE `/v1/chat/completions` & `/v1/embeddings`，零改代码可迁至 llama-server / vLLM）；TTS：标准 HTTP Chunked PCM |
| Go module 路径定为 `github.com/feixiao/Dolores` | 与 git remote 保持一致 |

## Spike Results

| Spike | 结论 | 选定方案 | 实测数据 |
|-------|------|----------|----------|
| S1 macOS 音频/AEC | **可行** | Go + cgo `VoiceProcessingIO`（C 无锁 SPSC 环缓冲），无需降级 | 48kHz 单声道全双工 2s：`in_cb=188/out_cb=189`、`drops=0`、`last_in_err=0`；`FlushPlayback` **6.8–11.1ms**；显式设备选择（分体麦+扬声器 / 虚拟设备）均正常；终端继承麦克风权限；环境噪底 VPIO 开 `-66.1 dBFS` vs 旁路 `-52.8 dBFS`（降噪 13.3 dB）。*注：外放高音量真实 ERLE 需人工扬声器环境运行 `-volume 0.15 -aec-compare` 复核* |
| S2 LiveKit Go SDK | **可行** | `github.com/livekit/server-sdk-go/v2` v2.20.1 + `LocalSampleTrack`（Opus SDP `Channels: 2`）+ 可靠 `UserDataPacket` | 本地 `livekit-server 1.14.1` 实测：签名 metadata 验证通过；Client→Agent→Client 双向 Opus 编解码回环 RMS=0.2447（理论 0.2475），10 帧耗时 222.7ms（纯链路延迟 ~22.7ms）；DataChannel 单向 **1.94ms** / RTT **2.55ms** |
| S3 cgo / VAD | **可行** | `libopus` + `libsoxr (SOXR_MQ)` + `go-webrtcvad`（`VAD` 接口隔离，预留 Silero） | `libopus` 48kHz/20ms：编码 **98.2µs**、解码 **21.0µs**、51.6kbps，20 路全双工 **11.9% CPU**；`libsoxr MQ`：48k→16k **6.6µs**、24k→48k **5.5µs**、抗混叠 **84.1 dB**、20 路 **1.21% CPU**（`libsamplerate` 45/49µs、`pure-Go sinc` 87/254µs）；`webrtcvad`：**1.8µs/帧**（20 路 **0.18% CPU**），但在 -32 dBFS 平稳噪声下误触发高，需叠加能量门限与客户端 VPIO |
| S4 模型服务流式 | **协议可行（待选真厂商）** | 公共 HTTP/SSE/WS 流式层 + `context.WithCancel` 立即中断 | 模拟云端流式实测：WS STT partial 126ms / finalize→final 123ms；分段 HTTP STT 289ms；SSE LLM TTFT 302ms、取消客户端中断 **121µs**（服务端确认收到取消）；Chunked HTTP TTS（24kHz PCM）TTFB 182ms、取消中断 **134µs**。真厂商首字节延迟待用户确认厂商及密钥后用 `-real-llm-url` 补测 |
| S5 端到端延迟 | **达成目标（模拟模型）** | S2 + S3 + S4 全链路串联（500ms VAD 静音 + 首子句提前切分 + 20ms pacer） | 纯基础设施（0ms 模型延迟）：VAD 触发 679.2ms + 下行 40.1ms = **721.3ms**；模拟真实流式云模型（STT 120ms + LLM 首子句 404ms + TTS 182ms）：总计 **1420.5ms**（≤ 1500ms 目标）；插话 `playback.flush` 送达 **1.20–2.28ms**（叠加 VPIO flush 约 11–15ms，远低于 ≤ 300ms 目标） |

## Issues Encountered

| Issue | Resolution |
|-------|------------|
| 前序尝试错误猜测了不存在的 AudioUnit C 符号（`AudioUnitStart`/`NewAudioUnit`） | 改为使用 macOS SDK 标准 `<AudioToolbox/AudioToolbox.h>` API：`AudioComponentFindNext`、`AudioComponentInstanceNew`、`AudioOutputUnitStart/Stop`、`kAudioUnitProperty_StreamFormat` |
| `GOPROXY=https://mirrors.aliyun.com/goproxy/` 下载 `server-sdk-go/v2` zip 校验失败 | 显式使用 `GOPROXY=https://proxy.golang.org,direct` 拉取成功 |
| LiveKit 发布 Opus 音轨时设置 `Channels: 1` 导致 SDP 协商失败 | 按 RFC 7587 将 `RTPCodecCapability.Channels` 设为 `2`，编码 payload 保持单声道 48kHz |
| `libsamplerate` 的 `C.SRC_DATA` 携带 Go slice 指针触发 cgo 指针检查 panic | 通过内联 C helper 函数封装指针传递（并最终选定性能高 8x 的 `libsoxr`） |

## Resources

- 设计文档：`docs/plans/dolores-design.md`
- LiveKit Go SDK：`github.com/livekit/server-sdk-go/v2` v2.20.1
- Pion WebRTC：`github.com/pion/webrtc/v4` v4.2.26
- WebRTC VAD：`github.com/maxhawkins/go-webrtcvad`
- 本地测试依赖：`/opt/homebrew/bin/livekit-server` 1.14.1、`opus` 1.6.1、`libsoxr` 0.1.3、`libsamplerate` 0.2.2
