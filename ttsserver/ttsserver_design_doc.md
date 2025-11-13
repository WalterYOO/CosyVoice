# CosyVoice TTS Server 设计文档

## 1. 项目概述

CosyVoice TTS Server 是一个基于 FastAPI 实现的文本转语音服务，使用 CosyVoice2 作为核心 TTS 模型。该服务提供 HTTP 和 WebSocket 两种接口方式，支持零样本（zero-shot）语音合成，能够流式生成高质量的语音输出。

### 1.1 主要功能特性

- **双协议支持**：同时提供 HTTP 和 WebSocket 接口，满足不同场景需求
- **流式合成**：支持实时流式音频生成和传输，减少延迟感
- **零样本语音合成**：支持多种说话人声音，无需针对特定说话人进行模型训练
- **自动重采样**：将模型输出的 24kHz 音频自动转换为标准的 16kHz 格式
- **连接管理**：WebSocket 接口具备心跳机制和空闲超时管理
- **健康检查**：提供服务健康状态查询接口
- **说话人列表**：支持查询可用的说话人 ID 列表

## 2. 系统架构

### 2.1 整体架构

```
┌──────────────┐      ┌─────────────────┐      ┌─────────────────┐
│  客户端应用   │<────>│  FastAPI 服务   │<────>│  CosyVoice2 模型 │
└──────────────┘      └─────────────────┘      └─────────────────┘
```

### 2.2 组件说明

| 组件 | 职责 | 技术实现 |
|-----|------|--------|
| FastAPI 服务 | 处理 HTTP/WebSocket 请求，管理连接生命周期 | FastAPI 框架 |
| CosyVoice2 模型 | 核心语音合成引擎 | 深度学习模型 |
| 音频处理模块 | 音频重采样（24kHz → 16kHz） | torchaudio |
| WebSocket 管理器 | 多线程处理音频流，队列任务管理 | threading + asyncio |
| 客户端工具 | 提供 HTTP 和 WebSocket 调用示例 | Python 脚本 |

### 2.3 数据流

1. **HTTP 接口流**：
   - 客户端发送文本和参数 → FastAPI 路由 → 调用模型 → 流式生成音频 → 实时返回 PCM 数据

2. **WebSocket 接口流**：
   - 客户端建立 WebSocket 连接 → 发送文本和参数 → 服务端多线程处理 → 流式返回音频帧 → 客户端接收并处理

## 3. API 设计

### 3.1 HTTP 接口

#### 3.1.1 TTS 零样本合成接口

**端点**：`/tts/zero_shot`

**方法**：POST, GET

**参数**：
- `tts_text`: 要合成的文本内容（必填）
- `zero_shot_spk_id`: 说话人 ID，默认为 "bella"
- `text_frontend`: 是否使用文本前端处理，默认为 True

**返回**：
- 成功：流式二进制 PCM 数据（16kHz, 16bit, 单声道）
- 失败：JSON 格式错误信息

#### 3.1.2 健康检查接口

**端点**：`/health`

**方法**：GET

**参数**：无

**返回**：
```json
{
  "ok": true  // 服务正常运行时返回 true
}
```

#### 3.1.3 说话人列表接口

**端点**：`/spks`

**方法**：GET

**参数**：无

**返回**：
```json
{
  "spks": ["bella", "other_speaker1", "other_speaker2"]  // 可用说话人 ID 列表
}
```

### 3.2 WebSocket 接口

#### 3.2.1 WebSocket TTS 接口

**端点**：`/ws/tts/zero_shot`

**消息格式**：

**客户端发送**：
```json
{
  "tts_text": "要合成的文本",
  "zero_shot_spk_id": "bella",
  "text_frontend": true
}
```

**客户端心跳**：
```json
{
  "type": "heartbeat"
}
```

**服务端响应**：
- 二进制消息：PCM 音频数据（16kHz, 16bit, 单声道）
- 文本消息：
  - `"synth_complete"`: 当前文本合成完成
  - `"pong"`: 心跳响应
  - `"error: 错误信息"`: 错误提示
  - `"closing: idle timeout"`: 空闲超时关闭通知

#### 3.2.2 双向流式WebSocket TTS 接口

**端点**：`/ws/tts/zero_shot_bi`

**功能说明**：支持双向流式文本输入和实时音频输出，适用于对话系统等需要持续输入文本的场景。该接口特别适合需要即时反馈和实时交互的应用场景，如实时聊天、语音助手等。

**核心特性**：
- 支持客户端流式输入，文本可以分段传输，实现"边输入边合成"效果
- 服务端实时反馈，生成的音频块立即返回，无需等待整个文本处理完成
- 动态配置更新，可在会话过程中调整说话人、最小句长等参数
- 详细的时间戳信息，每个音频片段都包含时间信息，便于同步和精确控制
- 完整的片段完成通知，便于客户端跟踪合成进度

**客户端消息类型**：

1. **文本输入消息**：逐段发送要合成的文本
```json
{
  "type": "text",
  "text": "要合成的文本片段"
}
```

2. **结束标记消息**：指示文本输入完成
```json
{
  "type": "end"
}
```

3. **配置更新消息**：动态更新合成参数
```json
{
  "type": "config",
  "spk_id": "bella",
  "text_frontend": true,
  "min_sentence_length": 8
}
```

4. **说话人列表请求**：获取可用说话人
```json
{
  "type": "list_spks"
}
```

5. **心跳消息**：保持连接活跃
```json
{
  "type": "heartbeat"  // 或 "ping"
}
```

**服务端响应消息类型**：
- 二进制消息：PCM 音频数据（16kHz, 16bit, 单声道）
- 文本消息：`"synth_complete"` - 合成完成通知
- 文本消息：`"pong"` - 心跳响应
- 文本消息：`"error: 错误信息"` - 错误提示
- JSON消息：`{"type": "config_updated", "config": {...}}` - 配置更新确认
- JSON消息：`{"type": "spks_list", "spks": [...]}` - 可用说话人列表
- JSON消息：`{"type": "segment_complete", ...}` - 片段完成消息，包含时间戳和音频块索引等信息

#### 3.2.3 WebSocket 说话人列表接口

**端点**：`/ws/spks`

**服务端响应**：
```json
{
  "type": "spks_list",
  "spks": ["bella", "other_speaker1", "other_speaker2"]
}
```

## 4. 核心功能模块

### 4.1 模型初始化与管理

```python
@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.cosyvoice = _init_model()
    yield
    # teardown if needed

app = FastAPI(title="CosyVoice TTS Server", version="0.1.0", lifespan=lifespan)
```

`_init_model()` 函数负责：
1. 从环境变量读取模型目录配置
2. 初始化 CosyVoice2 模型，支持 JIT、TRT 和 VLLM 加速
3. 执行模型预热，确保服务启动后能快速响应首个请求

### 4.2 音频流式合成

核心函数 `_pcm_stream_zero_shot` 实现流式音频生成：
1. 调用模型的 `inference_zero_shot` 方法，启用流式输出
2. 将模型输出的 24kHz 音频重采样为 16kHz
3. 将音频数据转换为 16 位 PCM 字节流格式
4. 逐块生成音频数据

### 4.2.1 流式文本处理

`StreamTextProcessor` 类是双向流式TTS的核心组件，负责实时缓冲和智能分割文本：

1. **功能特点**：
   - 文本缓冲：实时累积客户端发送的文本片段
   - 智能分割：基于标点符号自动分割完整句子
   - 占位符处理：处理行首编号等特殊模式
   - 缓冲区管理：维护未完成文本的状态

2. **关键方法**：
   - `add_text(text)`：添加新的文本片段到缓冲区
   - `get_sentences()`：从缓冲区提取完整句子，返回可立即合成的文本列表
   - `get_final_sentences()`：获取所有待处理句子，包括缓冲区中的最后部分
   - `get_full_text()`：获取当前处理的完整文本内容
   - `set_min_sentence_length(length)`：设置最短句子长度，小于此长度的句子将被合并处理
   - `reset()`：重置文本处理状态

### 4.3 WebSocket 处理机制

WebSocket 实现了复杂的多线程处理架构，同时支持标准和双向流式两种模式：

#### 4.3.1 标准WebSocket处理流程
1. **接收任务线程**：处理客户端发来的文本合成请求
2. **合成工作线程**：在独立线程中执行模型推理，避免阻塞事件循环
3. **发送线程**：异步发送音频数据到客户端
4. **心跳监控线程**：检测连接空闲状态，实现超时自动关闭

#### 4.3.2 双向流式WebSocket处理流程
1. **文本处理模块**：使用`StreamTextProcessor`类实时缓冲和处理流式文本输入，智能分割句子
2. **多线程协作**：
   - 主线程：处理WebSocket连接，接收文本片段和控制消息
   - 合成工作线程：持续从任务队列获取文本片段进行合成
   - 异步发送线程：将合成的音频帧实时推送给客户端
   - 心跳监控线程：监控连接状态，实现超时自动关闭
3. **文本缓冲与分割**：
   - 使用`get_sentences()`方法根据标点符号智能分割句子，确保合成质量
   - 支持最小句长控制，通过`set_min_sentence_length()`方法设置，小于指定长度的句子将被合并处理
   - 当收到`end`消息时，使用`get_final_sentences()`获取所有待处理文本
4. **音频合成与反馈**：
   - 合成工作线程调用`_pcm_stream_zero_shot()`函数生成音频数据
   - 每个音频片段生成后，发送包含时间戳和音频块索引的`segment_complete`消息
   - 异步发送线程将PCM音频数据实时推送给客户端
5. **结束处理**：当所有文本处理完成，发送`synth_complete`通知

#### 4.3.3 关键设计特点
- 使用线程安全的队列（`queue.Queue`）在接收线程和合成线程间传递任务
- 使用异步队列（`asyncio.Queue`）在合成线程和发送线程间传递音频数据
- 实现活动时间监控，超过 10 秒无活动且无任务时自动关闭连接
- 动态配置支持：客户端可随时更新说话人和文本前端处理设置
- 异常处理：全面的异常捕获和连接清理机制，确保资源正确释放

## 5. 技术实现细节

### 5.1 音频处理

使用 torchaudio 进行音频重采样：
```python
resampler = torchaudio.transforms.Resample(orig_freq=24000, new_freq=16000)
```

音频格式转换：
```python
audio_24k = i['tts_speech']
audio_16k = resampler(audio_24k)
pcm = (audio_16k.numpy() * (2 ** 15)).astype('int16').tobytes()
```

### 5.2 多线程与异步协作

WebSocket 处理中使用多种线程协调机制：
- **Event 对象**：使用 `threading.Event` 控制工作线程状态和信号通知
- **跨线程调用**：使用 `loop.call_soon_threadsafe()` 在工作线程中安全地向异步队列添加数据
- **异常处理**：全面的异常捕获和连接清理机制

### 5.3 客户端实现

服务提供两种客户端示例：
1. **HTTP 客户端**：`client_zero_shot.py`，演示同步请求和流式接收
2. **WebSocket 客户端**：`client_zero_shot_ws.py`，演示异步连接和高级文本分片功能

WebSocket 客户端特别实现了智能文本分片功能，可以根据标点符号和特殊模式（如编号）自动切分长文本，提高合成质量。

## 6. 配置与部署

### 6.1 环境变量配置

- `COSYVOICE2_MODEL_DIR`：指定模型目录，默认为 "pretrained_models/CosyVoice2-0.5B"
- `PORT`：指定服务端口，默认为 8000

### 6.2 启动方式

服务可以通过直接运行 app.py 启动：
```python
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))
```

也可以通过 uvicorn 命令行直接启动：
```bash
uvicorn app:app --host 0.0.0.0 --port 8000
```

## 7. 性能与优化

### 7.1 延迟优化

- **流式合成**：采用流式生成模式，边合成边返回，减少用户等待时间
- **模型预热**：服务启动时执行预热，避免首次请求延迟
- **音频分块**：将音频数据切分为较小的块进行传输，提高实时性

### 7.2 资源管理

- **连接超时**：实现空闲连接自动关闭，避免资源泄露
- **错误处理**：全面的异常捕获和清理机制，提高服务稳定性

## 8. 总结

CosyVoice TTS Server 是一个功能完整、设计良好的文本转语音服务。通过支持 HTTP 和 WebSocket 两种协议，提供了灵活的集成方式；多线程异步架构确保了服务的高性能和可靠性；丰富的错误处理和资源管理机制提高了服务的稳定性。该服务适用于需要高质量语音合成的各种应用场景。