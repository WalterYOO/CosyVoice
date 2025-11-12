# CosyVoice TTS Client

CosyVoice TTS Client 是一套用于与 CosyVoice TTS 服务器交互的客户端工具集合，支持多种调用方式和功能扩展。

## 目录结构

```
./ttsclient/
├── client_zero_shot.py       # HTTP 零样本 TTS 客户端
├── client_zero_shot_ws.py    # WebSocket 零样本 TTS 客户端
├── client_ws_tts.py          # 使用原系统 WebSocket 协议的 TTS 客户端
├── llm_tts_client.py         # 对大模型响应调用 WebSocket 零样本 TTS 客户端
├── play_zero_shot.py         # 零样本音频播放工具
├── play_zero_shot_net.py     # 网络零样本音频播放工具
├── play_zero_shot_net_ws.py  # WebSocket 零样本音频网络播放工具
├── play_yinmei_tts.py        # 音美 TTS 播放工具
├── play_tts_ws.py            # 使用原系统 WebSocket 协议的 TTS 播放工具
├── tts_audio/                # 音频存储目录
└── yinmei_tts_client.py      # 音美 TTS 客户端
```

## 功能介绍

本客户端工具集提供以下功能：

1. **零样本 TTS**：支持通过 HTTP 或 WebSocket 协议调用零样本 TTS 服务
2. **通用 TTS**：支持通过 WebSocket 调用通用 TTS 服务，提供更多配置选项
3. **文本分段处理**：智能按标点符号分割文本，优化长文本合成效果
4. **边合成边播放**：支持流式获取音频并实时播放
5. **大模型集成**：支持与大模型结合，实现文本生成与语音合成一体化
6. **音频保存**：支持将合成的语音保存为 WAV 文件

## 依赖安装

客户端工具需要以下 Python 库：

```bash
pip install requests websockets sounddevice
```

对于音频播放功能，部分工具可能需要额外安装 PortAudio：

```bash
# macOS
brew install portaudio

# Ubuntu/Debian
sudo apt-get install portaudio19-dev
```

## 使用说明

### 1. HTTP 零样本 TTS 客户端

```bash
python client_zero_shot.py --text "你好，这是一个零样本 TTS 示例" --spk-id bella --outfile output.wav
```

参数说明：
- `--host`：服务器主机地址，默认 127.0.0.1
- `--port`：服务器端口，默认 8000
- `--text`：要合成的文本（必需）
- `--spk-id`：零样本说话人 ID，默认 bella
- `--outfile`：输出 WAV 文件路径，默认 tts.wav
- `--no-text-frontend`：禁用文本前端规范化

### 2. WebSocket 零样本 TTS 客户端

```bash
python client_zero_shot_ws.py --text "这是通过 WebSocket 进行的零样本 TTS 合成" --spk-id bella --outfile output_ws.wav
```

参数与 HTTP 客户端类似。

### 3. WebSocket 通用 TTS 客户端

```bash
python client_ws_tts.py --text "这是通过通用 WebSocket TTS 接口合成的语音" --model-type big_model --speed-ratio "0.5" --outfile output_tts.wav
```

参数说明：
- `--host`：服务器主机地址，默认 127.0.0.1
- `--port`：服务器端口，默认 18000
- `--text`：要合成的文本（必需）
- `--outfile`：输出 WAV 文件路径，默认 tts_output.wav
- `--reqid`：请求 ID
- `--speed-ratio`：语速比例，默认 "0"
- `--format`：音频格式 (pcm, mp3)，默认 pcm
- `--model-type`：模型类型 (big_model, small_model)，默认 big_model
- `--zero-shot`：使用零样本说话人
- `--prompt-text`：零样本提示文本

### 4. 大模型与 TTS 结合的客户端

```bash
python llm_tts_client.py --prompt "你好，你是谁？" --spk-id bella --host 127.0.0.1 --port 8000
```

此客户端会调用大模型生成回答，并通过 WebSocket 实时合成语音并播放。

### 5. 音频播放工具

```bash
# 播放本地零样本音频文件
python play_zero_shot.py /path/to/audio/directory

# 播放网络零样本音频
python play_zero_shot_net.py --text "这是要播放的文本" --spk-id bella
```

## 客户端特性

1. **智能文本分割**：WebSocket 客户端支持按标点符号智能分割长文本，优化合成效果
2. **心跳机制**：WebSocket 客户端实现了心跳机制，保持长连接稳定
3. **流式处理**：支持边接收音频边保存或播放，减少等待时间
4. **错误处理**：完善的异常捕获和错误提示
5. **多线程异步**：部分工具使用多线程和异步处理，提高性能

## 注意事项

1. 使用前请确保 TTS 服务器已正确启动并可访问
2. 对于网络播放功能，需要安装 sounddevice 库
3. WebSocket 客户端提供更好的实时性，建议在需要流式合成时优先使用
4. 零样本 TTS 需要指定有效的说话人 ID

## 常见问题

1. **连接失败**：检查服务器地址和端口是否正确，确保服务器正在运行
2. **音频格式错误**：当前客户端主要支持 16kHz、16-bit 的 PCM 格式音频
3. **依赖安装问题**：如果遇到 PortAudio 相关错误，请确保已正确安装 PortAudio 库

## 示例

### HTTP 零样本 TTS 示例

```python
from client_zero_shot import stream_tts_to_wav

url = "http://127.0.0.1:8000/tts/zero_shot"
text = "这是一个 Python API 调用示例"
spk_id = "bella"
outfile = "api_example.wav"

stream_tts_to_wav(url, text, spk_id, outfile)
print(f"音频已保存到 {outfile}")
```

### WebSocket 零样本 TTS 示例

```python
import asyncio
from client_zero_shot_ws import stream_ws_to_wav

uri = "ws://127.0.0.1:8000/ws/tts/zero_shot"
text = "这是一个 WebSocket API 调用示例"
spk_id = "bella"
outfile = "ws_api_example.wav"

asyncio.run(stream_ws_to_wav(uri, text, spk_id, outfile))
print(f"音频已保存到 {outfile}")
```