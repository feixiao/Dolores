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

- Pion / LiveKit Go SDK 不包含 libwebrtc 的音频处理模块（AEC/NS/AGC），回声消除必须在客户端完成，首选 macOS `VoiceProcessingIO`
- LiveKit 音轨格式为 Opus 48kHz/20ms；VAD 和 STT 一般需要 16kHz PCM，因此服务端需要 libopus（cgo）和重采样
- TTS 返回音频的速度快于实时播放，必须按 20ms 节拍推流，否则打断后会有大量残留音频
- 仓库目前只有文档，还没有任何代码和提交

## Technical Decisions

| Decision | Rationale |
|----------|-----------|
| 房间模型为 1 用户 + 1 Agent，`session_id` 与房间名解耦 | 简化授权；重连可以换房间但保留记忆 |
| 账号 ID 由服务端写入 LiveKit participant identity/metadata | 客户端自报的 ID 不可信 |
| 打断后只记录已发送的句子，并标记 `interrupted` | 让 LLM 知道用户实际听到了哪些内容 |
| 用 `memory_cleared_at` 水位线 | 防止删除记忆后被在途的提炼任务写回 |
| `(session_id, turn_seq, role)` 唯一约束 | 重试写入保持幂等 |

## Spike Results

| Spike | 结论 | 选定方案 | 实测数据 |
|-------|------|----------|----------|
| S1 macOS 音频/AEC | 待验证 | | |
| S2 LiveKit Go SDK | 待验证 | | |
| S3 cgo / VAD | 待验证 | | |
| S4 模型服务流式 | 待验证 | | |
| S5 端到端延迟 | 待验证 | | |

## Issues Encountered

| Issue | Resolution |
|-------|------------|

## Resources

- 设计文档：`docs/plans/dolores-design.md`
- LiveKit Go SDK：`github.com/livekit/server-sdk-go/v2`
- Pion WebRTC：`github.com/pion/webrtc/v4`
