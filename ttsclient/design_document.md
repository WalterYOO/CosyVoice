# CosyVoice TTS Client 设计文档

## 1. 项目概述

CosyVoice TTS Client 是一套用于与 CosyVoice TTS 服务器交互的客户端工具集合，提供多种调用方式和功能扩展。本设计文档详细描述了客户端的架构设计、核心功能模块和技术实现细节。

### 1.1 设计目标

- **多协议支持**：同时支持 HTTP 和 WebSocket 协议与 TTS 服务器通信，包括最新的双向流式WebSocket通信
- **流式处理**：实现音频数据的流式接收和处理
- **模块化设计**：采用模块化架构，便于扩展和维护
- **用户友好**：提供简洁的命令行界面和 API 接口
- **高性能**：通过异步编程和多线程提高性能
- **大模型集成**：支持LLM直接TTS集成，实现文本生成与语音合成一体化

### 1.2 主要功能

- 零样本 TTS 合成（HTTP 和 WebSocket）
- 通用 TTS 合成（WebSocket）
- 文本智能分段
- 音频流式保存和播放
- 大模型与 TTS 结合
- 心跳机制保持连接稳定

## 2. 系统架构

### 2.1 整体架构

```
┌─────────────────┐      ┌────────────────┐      ┌─────────────────┐
│   用户界面层    │ ────> │   客户端核心层  │ ────> │   网络通信层    │
│   (命令行参数)  │ <─── │   (业务逻辑)   │ <─── │   (HTTP/WebSocket) │
└─────────────────┘      └────────────────┘      └─────────────────┘
                              │  ↑
                              ↓  │
                        ┌─────────────────┐
                        │   音频处理层    │
                        │   (保存/播放)   │
                        └─────────────────┘
```

### 2.2 模块划分

| 模块名称 | 主要职责 | 文件位置 |
|---------|---------|--------|
| HTTP零样本客户端 | 通过HTTP调用零样本TTS服务 | client_zero_shot.py |
| WebSocket零样本客户端 | 通过WebSocket调用零样本TTS服务 | client_zero_shot_ws.py |
| WebSocket通用客户端 | 通过WebSocket调用通用TTS服务 | client_ws_tts.py |
| 双向流式WebSocket客户端 | 通过双向流式WebSocket协议调用TTS服务 | client_zero_shot_bi_ws.py |
| LLM直接TTS客户端 | 通过WebSocket实现大模型输出与TTS的实时集成 | llm_direct_tts_client.py |
| 大模型TTS客户端 | 集成大模型与TTS服务 | llm_tts_client.py |
| 音频播放工具 | 播放本地或网络TTS音频 | play_*.py系列文件 |

## 3. 核心组件设计

### 3.1 HTTP客户端模块

**功能说明**：通过HTTP协议调用TTS服务，适用于简单的文本合成需求。

**核心实现**：

```python
def stream_tts_to_wav(url: str, text: str, spk_id: str, outfile: str, text_frontend: bool = True, chunk_size: int = 4096):
    # 构建请求数据
    data = {
        "tts_text": text,
        "zero_shot_spk_id": spk_id,
        "text_frontend": str(text_frontend).lower(),
    }

    # 发送POST请求并流式接收音频数据
    with requests.post(url, data=data, stream=True) as r:
        r.raise_for_status()
        # 保存为WAV文件
        with wave.open(outfile, "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)  # s16le
            wf.setframerate(16000)
            for chunk in r.iter_content(chunk_size=chunk_size):
                if chunk:
                    wf.writeframes(chunk)
```

**设计特点**：
- 使用 `requests.post` 的流式模式接收音频数据
- 边接收边写入文件，减少内存占用
- 完善的错误处理机制

### 3.2 WebSocket客户端模块

**功能说明**：通过WebSocket协议调用TTS服务，支持流式合成和更高级的功能。

**核心实现**：

```python
async def stream_ws_to_wav(
    uri: str,
    text: Union[str, Sequence[str]],
    spk_id: str,
    outfile: str,
    text_frontend: bool = True,
    heartbeat_interval: float = 5.0,
):
    # 文本分段处理
    tasks = split_text_into_slices(text) if isinstance(text, str) else list(text)

    # 建立WebSocket连接
    async with websockets.connect(uri, max_size=None) as ws:
        # 心跳机制实现
        async def heartbeat():
            try:
                while True:
                    await asyncio.sleep(heartbeat_interval)
                    await ws.send(json.dumps({"type": "heartbeat"}))
            except Exception:
                return

        hb = asyncio.create_task(heartbeat())

        # 发送第一个任务
        if tasks:
            await ws.send(json.dumps({
                "tts_text": tasks.pop(0),
                "zero_shot_spk_id": spk_id,
                "text_frontend": text_frontend,
            }))

        # 保存音频数据
        with wave.open(outfile, "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)
            wf.setframerate(16000)

            try:
                while True:
                    msg = await ws.recv()
                    if isinstance(msg, bytes):
                        # 处理音频数据
                        wf.writeframes(msg)
                    else:
                        # 处理文本消息（控制消息）
                        if msg == "synth_complete":
                            # 发送下一个任务或关闭连接
                            if tasks:
                                await ws.send(json.dumps({"tts_text": tasks.pop(0), ...}))
                            else:
                                await ws.close()
                                break
            finally:
                hb.cancel()
```

**设计特点**：
- 采用异步编程模型，提高并发性能
- 实现心跳机制，保持长连接稳定
- 支持文本分段处理，优化长文本合成
- 流式接收和处理音频数据

### 3.3 双向流式 WebSocket 客户端模块

**功能说明**：通过双向流式 WebSocket 协议与 TTS 服务器进行实时交互，支持实时文本输入和音频输出，并提供字幕生成功能。

**核心实现**：

```python
async def stream_bi_ws_to_wav(uri: str, text: Union[str, Sequence[str]], spk_id: str, outfile: str,
                           srtfile: Optional[str] = None, text_frontend: bool = True,
                           heartbeat_interval: float = 5.0, min_sentence_length: int = 30):
    """
    通过双向流式WebSocket调用TTS服务并保存为WAV文件和可选的SRT字幕文件
    
    Args:
        uri: WebSocket服务地址
        text: 要合成的文本或文本序列
        spk_id: 说话人ID
        outfile: 输出WAV文件路径
        srtfile: 可选的SRT字幕文件路径
        text_frontend: 是否启用文本前端处理
        heartbeat_interval: 心跳间隔（秒）
        min_sentence_length: 最小句子长度，用于文本缓冲
    """
    # 初始化WebSocket连接
    # 配置发送逻辑
    # 处理心跳机制
    # 动态配置更新
    # 文本分片和发送
    # 音频接收和处理
    # segment_complete消息处理
    # SRT字幕生成
    # 错误处理和连接关闭
```

**设计特点**：
- 真正的双向流式通信，支持实时文本输入和音频输出
- 内置心跳机制确保连接稳定
- 支持segment_complete消息处理，用于字幕生成
- 实现最小句子长度控制，优化合成效果
- 支持说话人动态切换
- 完善的异常处理和资源清理

### 3.4 LLM 直接 TTS 客户端模块

**功能说明**：实现大模型输出与TTS服务的实时集成，支持大模型生成文本的同时进行语音合成。

**核心实现**：

```python
def producer_zero_shot_ws(text_queue: queue.Queue, audio_queue: queue.Queue, host: str, port: int, 
                         spk_id: str, text_frontend: bool = True):
    """
    通过WebSocket接收音频数据的生产者函数
    
    Args:
        text_queue: 文本队列，用于接收LLM生成的文本
        audio_queue: 音频队列，用于发送合成的音频
        host: WebSocket服务器主机
        port: WebSocket服务器端口
        spk_id: 说话人ID
        text_frontend: 是否启用文本前端处理
    """
    # WebSocket连接管理
    # 心跳任务处理
    # 配置更新
    # 文本接收和发送
    # 音频接收和队列写入
    # 错误处理和清理

def llm_stream_consumer(prompt: str, text_queue: queue.Queue, llm_api_url: str):
    """
    消费大模型API生成的流式文本输出
    
    Args:
        prompt: 发送给大模型的提示文本
        text_queue: 文本队列，用于存储大模型生成的文本
        llm_api_url: 大模型API地址
    """
    # 大模型API调用
    # 流式文本处理
    # 文本队列写入
    # 错误处理
```

**设计特点**：
- 多线程协作模式，分别处理文本生成、语音合成和音频播放
- 流式处理架构，支持边生成文本边合成语音
- 异步WebSocket通信，提高并发性能
- 队列缓冲机制，确保数据流的平稳处理
- 完善的错误处理和资源管理

### 3.5 文本分段处理模块

**功能说明**：智能按标点符号分割文本，优化长文本合成效果。

**核心实现**：

```python
def split_text_into_slices(text: str) -> list[str]:
    """按终止标点（中英文句号、叹号、问号、分号、冒号）与换行分片，保留终止标点。

    特例：当行首包含若干空格/Tab/#/+ 后接数字，再遇到 "数字. 空格" 的编号模式时，不在该点号处断句。
    """
    import re

    # 规范化换行
    text = re.sub(r'(?:\r\n|\r|\n|\\r\\n|\\r|\\n)+', '\n', text)

    # 占位符：暂时替换行首编号中的点号，避免作为终止标点被切分
    placeholder = '<<DOT_PLACEHOLDER>>'
    text = re.sub(r'(?m)(^[ \t#+]*\d+)\.(\s)', r'\1' + placeholder + r'\2', text)

    slices: list[str] = []

    # 按行处理，换行不保留到片段中
    for line in text.split('\n'):
        if not line:
            continue

        last = 0
        # 懒惰匹配直到终止标点
        for m in re.finditer(r'.*?[\.。!！?？;；](?:["\'"'”’])?', line):
            seg = m.group(0).replace(placeholder, '.').strip()
            if seg:
                slices.append(seg)
            last = m.end()

        # 行尾剩余（无终止标点）也作为一个片段
        tail = line[last:].replace(placeholder, '.').strip()
        if tail:
            slices.append(tail)

    return slices
```

**设计特点**：
- 支持中英文标点符号识别
- 智能处理特殊情况（如编号中的点号）
- 规范化各种换行符
- 保留终止标点符号

### 3.6 音频播放模块

**功能说明**：播放本地或通过网络获取的TTS音频数据。

**核心实现**：

```python
def consumer(q: queue.Queue):
    """从队列消费音频数据，使用 sounddevice 原始流持续播放。"""
    stream = None
    fmt: Optional[dict] = None

    try:
        while True:
            item = q.get()
            if item is None:
                break
            kind, payload = item

            if kind == "format":
                # 初始化音频流
                fmt = payload
                import sounddevice as sd
                stream = sd.RawOutputStream(
                    samplerate=fmt["rate"],
                    channels=fmt["channels"],
                    dtype="int16",
                    blocksize=CHUNK_FRAMES,
                )
                stream.start()
            elif kind == "data":
                # 播放音频数据
                if stream is not None:
                    stream.write(payload)
            elif kind == "end":
                break
    finally:
        # 清理资源
        if stream is not None:
            try:
                stream.stop()
                stream.close()
            except Exception:
                pass
```

**设计特点**：
- 使用多线程实现生产者-消费者模式
- 支持边接收边播放
- 使用队列缓存音频数据，平滑播放
- 资源清理确保不会发生内存泄漏

### 3.7 大模型集成模块

**功能说明**：将大模型生成的文本实时转换为语音。

**核心实现**：

大模型TTS客户端结合了大模型API调用和WebSocket TTS功能，实现了文本生成与语音合成一体化。主要特点包括：

- 使用异步调用大模型API
- 将大模型生成的文本实时分割并发送给TTS服务
- 实现边生成文本边合成语音的效果
- 流式播放合成的语音

## 4. API设计

### 4.1 HTTP客户端API

#### 4.1.1 stream_tts_to_wav

```python
def stream_tts_to_wav(url: str, text: str, spk_id: str, outfile: str, text_frontend: bool = True, chunk_size: int = 4096):
    """
    通过HTTP流式调用TTS服务并保存为WAV文件
    
    Args:
        url: TTS服务地址
        text: 要合成的文本
        spk_id: 说话人ID
        outfile: 输出WAV文件路径
        text_frontend: 是否启用文本前端处理
        chunk_size: 数据块大小
    """
```

### 4.2 WebSocket客户端API

#### 4.2.1 stream_ws_to_wav

```python
async def stream_ws_to_wav(uri: str, text: Union[str, Sequence[str]], spk_id: str, outfile: str, 
                         text_frontend: bool = True, heartbeat_interval: float = 5.0):
    """
    通过WebSocket流式调用TTS服务并保存为WAV文件
    
    Args:
        uri: WebSocket服务地址
        text: 要合成的文本或文本序列
        spk_id: 说话人ID
        outfile: 输出WAV文件路径
        text_frontend: 是否启用文本前端处理
        heartbeat_interval: 心跳间隔（秒）
    """
```

#### 4.2.2 tts_ws_client

```python
async def tts_ws_client(uri: str, text: str, outfile: str, reqid: Optional[str] = None,
                      speed_ratio: str = "0", format: str = "pcm", 
                      model_type: str = "big_model", zero_shot_spk: bool = False,
                      prompt_text: Optional[str] = None):
    """
    使用/ws/tts接口合成语音并保存到文件
    
    Args:
        uri: WebSocket服务器地址
        text: 要合成的文本
        outfile: 输出文件路径
        reqid: 请求ID
        speed_ratio: 速度比例
        format: 音频格式 (pcm, mp3等)
        model_type: 模型类型 (big_model, small_model)
        zero_shot_spk: 是否使用零样本说话人
        prompt_text: 提示文本（用于零样本）
    """
```

#### 4.2.3 stream_bi_ws_to_wav

```python
async def stream_bi_ws_to_wav(uri: str, text: Union[str, Sequence[str]], spk_id: str, outfile: str,
                           srtfile: Optional[str] = None, text_frontend: bool = True,
                           heartbeat_interval: float = 5.0, min_sentence_length: int = 30):
    """
    通过双向流式WebSocket调用TTS服务并保存为WAV文件和可选的SRT字幕文件
    
    Args:
        uri: WebSocket服务地址
        text: 要合成的文本或文本序列
        spk_id: 说话人ID
        outfile: 输出WAV文件路径
        srtfile: 可选的SRT字幕文件路径
        text_frontend: 是否启用文本前端处理
        heartbeat_interval: 心跳间隔（秒）
        min_sentence_length: 最小句子长度，用于文本缓冲
    """
```

#### 4.2.4 producer_zero_shot_ws

```python
def producer_zero_shot_ws(text_queue: queue.Queue, audio_queue: queue.Queue, host: str, port: int, 
                         spk_id: str, text_frontend: bool = True):
    """
    通过WebSocket接收音频数据的生产者函数，用于LLM直接TTS集成
    
    Args:
        text_queue: 文本队列，用于接收LLM生成的文本
        audio_queue: 音频队列，用于发送合成的音频
        host: WebSocket服务器主机
        port: WebSocket服务器端口
        spk_id: 说话人ID
        text_frontend: 是否启用文本前端处理
    """
```

#### 4.2.5 llm_stream_consumer

```python
def llm_stream_consumer(prompt: str, text_queue: queue.Queue, llm_api_url: str):
    """
    消费大模型API生成的流式文本输出
    
    Args:
        prompt: 发送给大模型的提示文本
        text_queue: 文本队列，用于存储大模型生成的文本
        llm_api_url: 大模型API地址
    """
```

## 5. 数据结构设计

### 5.1 TTS请求数据结构

HTTP请求数据：
```python
{
    "tts_text": str,        # 要合成的文本
    "zero_shot_spk_id": str,  # 零样本说话人ID
    "text_frontend": str,   # 是否启用文本前端处理 ("true"或"false")
}
```

WebSocket请求数据：
```python
{
    "tts_text": str,        # 要合成的文本
    "zero_shot_spk_id": str,  # 零样本说话人ID
    "text_frontend": bool,  # 是否启用文本前端处理
}
```

双向流式WebSocket配置更新消息：
```python
{
    "event": "config",
    "data": {
        "zero_shot_spk_id": str,  # 零样本说话人ID
        "text_frontend": bool,    # 是否启用文本前端处理
        "min_sentence_length": int  # 最小句子长度
    }
}
```

双向流式WebSocket segment_complete消息（服务器→客户端）：
```python
{
    "event": "segment_complete",
    "data": {
        "text": str,           # 已完成的文本片段
        "audio_length_ms": int # 音频长度（毫秒）
    }
}
```

双向流式WebSocket synth_complete消息（服务器→客户端）：
```python
{
    "event": "synth_complete",
    "data": {
        "msg": str  # 完成消息
    }
}
```

双向流式WebSocket心跳消息：
```python
{
    "event": "ping"  # 心跳消息
}
```

使用原系统 WebSocket 协议的 WebSocket 配置数据：
```python
{
    "event": "config",
    "data": {
        "audio": {
            "voice_type": {
                "clone": {
                    "prompt_text": str  # 提示文本（用于零样本）
                } if prompt_text else None,
                "zero_shot_spk": bool  # 是否使用零样本说话人
            },
            "speed_ratio": str,  # 速度比例
            "explicit_language": str,  # 显式语言设置
            "model_type": str,  # 模型类型
            "format": str  # 音频格式
        },
        "request": {
            "reqid": str,  # 请求ID
            "text": str  # 要合成的文本
        }
    }
}
```

### 5.2 音频格式配置

```python
{
    "channels": int,    # 声道数（通常为1，单声道）
    "sampwidth": int,   # 采样宽度（通常为2，16位）
    "rate": int         # 采样率（通常为16000Hz）
}
```

## 6. 技术实现细节

### 6.1 异步编程模型

WebSocket客户端采用Python的asyncio库实现异步编程，主要优势包括：

- 单线程内处理多个并发连接，提高资源利用率
- 避免线程切换开销，提高性能
- 更简洁的并发代码结构
- 适合I/O密集型任务（如网络通信）

### 6.2 双向流式WebSocket处理机制

双向流式WebSocket客户端实现了完整的双向通信协议，包括：

- **文本分片发送**：将长文本按照标点符号智能分割，分批次发送给服务器
- **实时音频接收**：持续接收并处理服务器返回的音频数据
- **心跳机制**：定期发送ping消息，保持连接活跃
- **配置动态更新**：支持在连接过程中更新TTS参数
- **片段完成通知处理**：接收并处理segment_complete消息，用于生成字幕
- **最小句子长度控制**：通过min_sentence_length参数控制文本缓冲，优化合成效果

### 6.3 LLM直接TTS集成机制

LLM直接TTS客户端实现了大模型与TTS服务的无缝集成，关键技术包括：

- **多线程协作**：
  - 主线程：管理整个流程和用户交互
  - 文本生成线程：调用大模型API获取流式文本输出
  - TTS线程：将文本转换为音频
  - 音频播放线程：实时播放合成的音频
- **队列通信**：使用线程安全队列在不同线程间传递数据
- **流式处理**：支持边生成文本边合成语音，实现近实时响应
- **异步WebSocket通信**：在TTS线程中使用异步WebSocket客户端提高效率
- **资源同步管理**：确保所有线程正确启动和终止，避免资源泄露

### 6.4 文本分段算法

文本分段算法通过正则表达式实现智能分割，主要考虑：

- 识别中英文标点符号作为分割点
- 特殊处理编号中的点号
- 处理各种换行符情况
- 保留终止标点以维持语义完整性

### 6.5 心跳机制

WebSocket客户端实现了心跳机制以保持长连接稳定：

- 定期发送心跳消息（默认为每5秒一次）
- 使用异步任务实现，不阻塞主逻辑
- 异常处理确保心跳任务不会导致客户端崩溃

### 6.6 多线程并发模型

音频播放工具使用多线程实现生产者-消费者模式：

- 生产者线程负责读取或获取音频数据
- 消费者线程负责播放音频数据
- 使用队列作为线程间通信的缓冲
- 实现边读取边播放的效果

## 7. 扩展性设计

### 7.1 模块化设计

客户端工具集采用模块化设计，各组件之间通过清晰的接口进行交互，便于扩展和维护。新增功能或支持新的TTS服务可以通过扩展现有模块或添加新模块实现。

### 7.2 配置参数化

大多数客户端工具支持通过命令行参数或函数参数进行配置，包括：

- 服务器地址和端口
- 模型参数（如说话人ID、语速等）
- 音频格式配置
- 处理行为控制（如文本前端处理开关）

### 7.3 错误处理机制

各模块实现了完善的错误处理机制：

- 捕获并处理网络异常
- 处理无效输入和参数
- 提供详细的错误信息
- 资源清理确保不会发生内存泄漏

## 8. 性能优化

### 8.1 流式处理

所有客户端工具都支持流式处理音频数据，避免一次性加载全部数据：

- HTTP客户端使用`stream=True`参数流式接收数据
- WebSocket客户端实时处理接收到的音频帧
- 边接收边处理，减少内存占用

### 8.2 文本分段优化

通过智能分段，将长文本拆分为多个短片段进行合成：

- 避免单个请求过大导致的超时或内存问题
- 实现更流畅的用户体验，特别是在实时播放场景
- 允许并行处理多个片段（在支持的情况下）

### 8.3 异步并发

WebSocket客户端使用异步编程提高并发性能：

- 单线程处理多个并发任务
- 非阻塞I/O操作
- 高效的事件循环

## 9. 安全考虑

### 9.1 输入验证

客户端工具对用户输入进行基本验证，避免无效输入导致的错误或潜在安全问题。

### 9.2 异常处理

完善的异常处理机制确保客户端在遇到错误时能够优雅地处理，不会导致程序崩溃或泄露敏感信息。

### 9.3 资源管理

所有客户端工具都实现了良好的资源管理，确保网络连接、文件句柄等资源在使用后能够被正确释放。

## 10. 总结与展望

CosyVoice TTS Client 提供了一套完整的客户端工具，支持多种调用方式和功能扩展。当前实现涵盖了基本的TTS调用、音频保存和播放功能，并通过异步编程和多线程优化了性能。

未来的发展方向包括：

- 支持更多音频格式和参数配置
- 增强与大模型的集成，提供更智能化的文本处理
- 支持更多平台和环境
- 增强错误恢复和重试机制

通过持续优化和扩展，CosyVoice TTS Client 将为用户提供更强大、更便捷的TTS服务调用体验。