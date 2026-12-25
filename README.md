# Dolores

基于 Go 与 LiveKit 构建的实时全双工语音对话机器人。支持 macOS 原生回声消除采集/播放、可插拔 STT / LLM / TTS / Embedding 服务适配器、实时语音插话打断（barge-in）、短期滚动摘要与 PostgreSQL (`pgvector`) 跨会话长期记忆。

## 核心特性

- **实时全双工语音管线**：
  - **macOS 客户端**（`//go:build darwin`）：基于 CoreAudio `VoiceProcessingIO` + C 无锁 SPSC 环缓冲实现 48kHz 单声道采集/播放与硬件级回声消除（AEC），支持 `playback.flush` 毫秒级清空缓冲。
  - **服务端上行**：有界队列防阻塞 WebRTC 读循环（满队丢帧计数）→ `libopus` 解码 → `libsoxr` 16kHz 重采样 → `go-webrtcvad` 端点检测与播放期高门槛插话检测 → STT 流式/分段识别。
  - **服务端下行**：LLM SSE 流式增量输出 → 中英文智能流式分句（首子句提前切分，保护小数/缩写/URL/省略号）→ 口语化文本清洗 → 有限并发、严格保序 TTS → `libsoxr` 48kHz 重采样 → 20ms 实时节拍 `Pacer` 推流。
- **可配置多厂商协议适配器**：不绑定 OpenAI，支持按服务独立配置 endpoint、鉴权、超时、并发与协议格式：
  - **STT**：`sherpa-onnx-ws`（WebSocket 流式 float32/int16 + partial 回调）、`segmented-http`（WAV multipart / raw PCM 分段上传）
  - **LLM**：`openai` / `openai-compatible` / `lm-studio` / `custom-sse`（标准 SSE Chat Completions + usage 解析）
  - **TTS**：`custom-chunked` / `http-chunked` / `kokoro` / `openai-compatible`（HTTP Chunked 流式 PCM + WAV 头自动剥离与奇数字节对齐）
  - **Embedding**：`openai` / `openai-compatible` / `lm-studio`（`/v1/embeddings`）
- **多轮对话与打断语义**：
  - 单会话串行状态机（`listening` / `thinking` / `speaking`），`turn_seq` 严格递增。
  - 插话确认后立即取消在途 LLM/TTS 请求、递增轮次版本号丢弃迟到响应、发送 `playback.flush` 清空客户端缓冲。
  - 打断记忆语义：仅记录实际已发送给客户端的句子并标记 `[interrupted by user]`。
- **分层记忆与高可用降级**：
  - **短期上下文**：中英文字符启发式 token 估算 + `prompt_tokens` EMA 校准，80%/50% 水位后台滚动摘要（支持独立 `summary_llm`）。
  - **长期记忆**：异步提炼结构化事实、高相似度（≥ 0.85）原位更新/替换、`pgvector` Top-K 语义检索（无 Embedding 时自动降级按置信度/时间排序）、`DELETE /memory` 删除水位线（`memory_cleared_at`）防在途写回。
  - **PG 故障降级**：`ResilientStore` 有界重试队列 + `Unpersisted` 状态追踪，数据库恢复后幂等补写。
- **可靠性与可观测性**：
  - `GET /metrics` 暴露 Prometheus 文本格式与 JSON 指标（首段延迟、STT/LLM/TTS 分阶段耗时、插话到静音时延、误打断率、provider 错误率与重试次数、丢帧数、记忆读写失败率、每会话活跃任务数）。
  - 结构化 JSON 日志自动脱敏（`RedactingHandler` 屏蔽凭据、Bearer token、DSN 密码及完整对话文本）。
  - 仅在流读取前对可安全重试错误（429 / 5xx / 连接与首字节超时）做有限指数退避重试。

## 系统架构

```text
┌────────────────────┐    WebRTC Audio + DataChannel    ┌──────────────────┐
│  macOS Go Client   │◄────────────────────────────────►│   LiveKit SFU    │
│ (VoiceProcessingIO)│                                  └────────┬─────────┘
└─────────┬──────────┘                                           │ WebRTC Audio / DC
          │ HTTPS API (Auth, Sessions, Memory)                   ▼
          └────────────────────────────────────────────►┌──────────────────┐
                                                        │  Dolores Server  │
                                                        │  (API + Agent)   │
                                                        └────────┬─────────┘
                                                                 │
                         ┌───────────────────┬───────────────────┼───────────────────┐
                         ▼                   ▼                   ▼                   ▼
                    STT (WS/HTTP)       LLM (SSE)         TTS (Chunked)     PG + pgvector
```

## 目录结构

```text
.
├── cmd/
│   ├── client/              # macOS 语音客户端入口 (//go:build darwin)
│   └── server/              # HTTP API + LiveKit Agent 服务端入口
├── internal/
│   ├── api/                 # HTTPS API、HMAC JWT 认证、每账号限流
│   ├── audio/               # libopus 编解码、libsoxr 重采样、WebRTC/Energy VAD、20ms Pacer、VPIO
│   ├── config/              # YAML 配置加载、环境变量展开与校验
│   ├── conversation/        # 会话编排管线、分句、清洗、Echo/Pipeline Worker
│   ├── livekit/             # LiveKit Token 签发、Opus 音轨与 DataChannel 信令
│   ├── memory/              # ShortTermContext、ResilientStore、LongTermManager
│   ├── observability/       # Prometheus/JSON 指标注册表与脱敏 slog.Handler
│   ├── provider/            # httpx 公共流式客户端 + stt/llm/tts/embedding 适配器
│   └── storage/postgres/    # PostgreSQL + pgvector 仓储与 goose 内嵌迁移
├── docs/
│   ├── plans/dolores-design.md
│   └── qa/e2e-checklist.md
├── config.example.yaml
├── docker-compose.yml
└── Dockerfile
```

## 环境依赖

- **Go**：1.21+（本仓库 `go.mod` 为 `1.27.5`，开启 cgo）
- **系统音频原生库**（服务端与客户端均需）：
  - macOS (Homebrew):
    ```bash
    brew install opus libsoxr pkg-config
    ```
  - Debian / Ubuntu:
    ```bash
    sudo apt-get install -y gcc pkg-config libopus-dev libsoxr-dev
    ```
- **运行基础设施**：Docker & Docker Compose（用于启动 LiveKit Server 与 PostgreSQL `pgvector`）

## 快速开始

### 1. 启动 LiveKit 与 PostgreSQL

```bash
docker compose up -d
```

服务端口：
- LiveKit HTTP/WS：`127.0.0.1:7880`（dev 默认 key/secret：`devkey` / `secret`）
- PostgreSQL + pgvector：`127.0.0.1:5432`（`dolores` / `dolores`）

### 2. 准备配置文件

```bash
cp config.example.yaml config.yaml
```

根据你的本地或远端模型服务修改 `config.yaml`：
- 仅验证音频回环链路时保持 `session.echo_mode: true`。
- 开启完整语音对话闭环时设置 `session.echo_mode: false`，并配置 `providers.stt`、`providers.llm`、`providers.tts`（以及可选 `providers.summary_llm`、`providers.embedding`）。
- 生产环境建议通过环境变量注入敏感配置（支持 `${VAR:-default}` 语法），例如 `DOLORES_AUTH_SECRET`、`DOLORES_API_KEY_DEMO`、`DATABASE_URL`、`LLM_API_KEY` 等。

### 3. 启动服务端

```bash
go run ./cmd/server -config config.yaml
```

首次启动且 `postgres.auto_migrate: true` 时会自动执行数据库迁移。

### 4. 启动 macOS 客户端

```bash
# 查看可用 CoreAudio 输入/输出设备
go run ./cmd/client -devices

# 连接服务端并开始语音对话（按回车输入命令：m 静音/取消静音，c 打断回答，r 重置会话，q 退出）
go run ./cmd/client -server http://127.0.0.1:8080 -api-key dlk_demo_replace_me

# 指定设备或恢复既有会话
go run ./cmd/client -server http://127.0.0.1:8080 -api-key dlk_demo_replace_me -in 97 -out 90 -session <session_id>
```

> 提示：在终端运行客户端会继承宿主的麦克风权限；若打包为独立 `.app`，需配置 `NSMicrophoneUsageDescription`。

## 构建与容器部署

### 本地构建

```bash
go build ./cmd/server
go build ./cmd/client   # 仅 macOS 支持
```

### Docker 构建服务端镜像（Linux）

仓库根目录提供了多阶段 [Dockerfile](Dockerfile)，已包含 `libopus` 与 `libsoxr` 的 cgo 编译及运行时依赖：

```bash
docker build -t dolores-server:latest .
docker run --rm -p 8080:8080 \
  -v $(pwd)/config.yaml:/app/config.yaml:ro \
  dolores-server:latest
```

## API 与实时信令

### HTTPS 接口

| 方法与路径 | 认证 | 说明 |
| --- | --- | --- |
| `GET /healthz` | 无 | 健康检查，校验数据库连通性与活跃 Agent 数 |
| `GET /metrics` | 无 | Prometheus 指标文本；传 `?format=json` 或 `Accept: application/json` 返回 JSON |
| `POST /auth/token` | API Key | 用账号 API Key 换取短时 Bearer JWT |
| `POST /sessions` | Bearer | 创建会话或携带 `session_id` 在保留窗口内恢复会话，返回 LiveKit Token |
| `POST /sessions/{id}/token` | Bearer | 续租会话并重新签发 LiveKit Token |
| `DELETE /sessions/{id}` | Bearer | 停止 Agent 并关闭会话 |
| `DELETE /memory` | Bearer | 清空当前账号长期记忆并推进 `memory_cleared_at` 水位线 |

### LiveKit DataChannel 事件

- **Agent → 客户端**：`state.changed`（`listening`/`thinking`/`speaking`）、`transcript.user`、`assistant.text`、`playback.flush`、`error`
- **客户端 → Agent**：`response.cancel`（手动打断）、`session.reset`（清空短期上下文）

## 测试与验证

```bash
# 静态检查与单元测试（含 mock provider 集成测试）
go vet ./...
go test ./...
go test -race ./internal/...

# 运行需要真实 PostgreSQL (pgvector) 的存储集成测试
DOLORES_TEST_PG_DSN="postgres://dolores:dolores@127.0.0.1:5432/dolores?sslmode=disable" \
  go test -v ./internal/storage/postgres/...
```

真机硬件与全链路验收请参考 [端到端测试清单](docs/qa/e2e-checklist.md)。
