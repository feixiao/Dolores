# Dolores 端到端测试与验收清单

本清单用于验证 Dolores 在真实设备、LiveKit SFU、PostgreSQL（pgvector）与流式模型服务环境下的功能与性能达标情况（对应设计文档 §1 与 §11）。

## 前置条件

1. 基础依赖已启动：`docker compose up -d`（LiveKit `7880/7881/7882` + PostgreSQL pgvector `5432`）。
2. 模型服务就绪并填入 `config.yaml`（`session.echo_mode: false`）：
   - STT：`sherpa-onnx` WS 流式（或分段 HTTP）
   - LLM：OpenAI 兼容 SSE Chat Completions（LM Studio / llama-server / vLLM）
   - TTS：HTTP Chunked PCM/WAV（Kokoro-FastAPI / mlx-audio / custom-chunked）
   - Embedding（可选）：`/v1/embeddings`（如 `bge-m3`）
3. 服务端与客户端分别构建并运行：
   ```bash
   go run ./cmd/server -config config.yaml
   go run ./cmd/client -server http://127.0.0.1:8080 -api-key <YOUR_KEY>
   ```

---

## 1. 外放与耳机测试（AEC & 防自打断）

- [ ] **设备枚举与选择**：执行 `go run ./cmd/client -devices` 能正确列出麦克风/扬声器与默认标记；通过 `-in <id> -out <id>` 指定输入输出设备正常工作。
- [ ] **耳机单轮闭环**：佩戴耳机说话并在停顿后，客户端输出 `[user] ... (final=true)`、`[state] thinking` → `[state] speaking` → `[state] listening` 并正常播报音频。
- [ ] **外放无自打断**：使用 Mac 扬声器外放（非耳机）播放机器人长回答（≥ 5 秒），保持环境安静不说话：
  - 验证 `VoiceProcessingIO` 回声消除有效；
  - 验证机器人声音**不会**触发 `playback.flush` 或误打断；
  - 检查 `GET /metrics` 中 `dolores_false_barge_in_rate` 保持低位（理想 `0.0`）。

## 2. 连续多轮与记忆一致性

- [ ] **多轮上下文连贯**：连续进行 3 轮以上语音对话，第 2/3 轮指代第 1 轮提及的信息，确认回答准确。
- [ ] **口语化清洗与分段**：引导 LLM 输出包含 Markdown 列表、加粗、代码块或 URL 的内容，验证朗读音频不包含 `#`、`*`、反引号与原始 URL 字符串，且中文小数（如 `3.14`）不被错误断句。
- [ ] **80%/50% 滚动摘要**：调低测试配置 `memory.short_term_token_budget`（如 `300`）连续对话，验证后台触发摘要压缩而不阻塞当前轮次回复。

## 3. 实时插话打断与取消

- [ ] **语音插话**：在机器人 `[state] speaking` 期间直接开口说话 ≥ 300ms：
  - 客户端在 **≤ 300ms** 内清空本地播放缓冲并停止发声（日志出现 `[event] playback.flush`）；
  - 服务端立即中断当前 LLM/TTS 请求并丢弃迟到音频帧（`dolores_dropped_late_chunks_total` 按预期递增或无残留旧句播放）；
  - 插话内容作为下一轮用户输入被 STT 识别并触发新回答。
- [ ] **手动控制指令**：
  - 播放期间在客户端终端输入 `c`（`/cancel`）：立即停止本地播放并发送 `response.cancel`，状态回到 `listening`；
  - 输入 `r`（`/reset`）：立即清空播放并发送 `session.reset`，后续对话不保留本会话之前的短期上下文。
- [ ] **打断后记忆语义**：在机器人说到第 1 句后打断，下一轮追问"刚才你说到哪了"，确认 LLM 上下文仅包含已发出的第 1 句（带 `[interrupted by user]` 标注），不包含未播出的后续句子。

## 4. 断线重连与会话恢复

- [ ] **保留窗口内重连恢复**：客户端退出（或网络中断）后，在 `session.retention_window` 内携带相同 `-session <session_id>` 重启客户端，确认返回 `resumed=true` 且保留此前对话上下文。
- [ ] **Token 自动续签**：将 `livekit.token_ttl` 设为 `2m`，持续会话超过 2 分钟，观察客户端打印 `[token] renewed`，音视频流不中断。
- [ ] **账号隔离**：使用另一账号 API key 尝试恢复或删除前一账号的 `session_id`，确认 API 返回 `403 Forbidden`。

## 5. 长期记忆恢复与清理水位线

- [ ] **跨会话偏好回忆**：在 Session A 中表达稳定偏好（如"以后回答尽量简短，我更喜欢黑咖啡"），完成至少 `FactExtractEveryNTurns`（默认 4）轮对话；新建 Session B 询问相关问题，验证服务端检索长期记忆并正确回忆。
- [ ] **Embedding 降级**：停用 Embedding 服务或置空配置，验证对话不报错，退化为按置信度/更新时间注入事实或仅使用短期上下文。
- [ ] **`DELETE /memory` 清理**：调用 `DELETE /memory` 后重新发起会话，验证历史长期事实不再注入，且在途提炼任务不会将清理时间点之前的数据写回。
- [ ] **PostgreSQL 故障降级**：临时停止 PostgreSQL 容器（`docker compose stop postgres`），继续说话验证当前会话可依靠内存短期上下文正常响应，`GET /healthz` 返回 `503`（`storage: unavailable`），`/metrics` 中 `dolores_memory_unpersisted_writes > 0`；恢复 PG 后队列自动补写并在幂等约束下不产生重复轮次。

## 6. 护栏与观测基准验证

- [ ] **单轮最长发言**：连续说话超过 `audio.max_utterance_duration`（如测试设为 `5s`），验证触发强制截断并提交 STT。
- [ ] **无语音空闲超时**：保持房间静默超过 `session.idle_timeout`（如测试设为 `10s`），验证 Agent 自动退出并关闭会话。
- [ ] **频率与并发护栏**：同一账号连续创建会话超过并发上限返回 `409 Conflict`；超过创建频率限制返回 `429 Too Many Requests`。
- [ ] **性能与观测核查**：访问 `GET /metrics`（或 `GET /metrics?format=json`），核对：
  - `dolores_first_audio_latency_ms`（P50 ≤ 1500ms，P95 ≤ 2500ms）
  - `dolores_stt_latency_ms`、`dolores_llm_first_clause_latency_ms`、`dolores_tts_ttfb_ms`
  - `dolores_barge_in_to_flush_ms`（≤ 300ms，含网络/客户端 flush）
  - 结构化日志无原始对话内容（均已脱敏为 `[REDACTED_TEXT]`）与凭据/密码泄露（`[REDACTED]`）。
