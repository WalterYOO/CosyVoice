# CosyVoice TTS FastAPI Server

基于 FastAPI 的 TTS 服务，采用流式合成方式：
- 使用 `CosyVoice2` 进行零样本推理（`stream=True`）
- 将 24k 输出重采样为 16k 原始 PCM 字节流对外输出
- 支持 HTTP API 和 WebSocket API

## 启动方式

- 环境要求：已按仓库根目录的 `requirements.txt` 安装依赖，并准备好 `pretrained_models/CosyVoice2-0.5B`
- 可通过环境变量指定模型目录：`COSYVOICE2_MODEL_DIR`
- 可通过环境变量指定服务端口：`PORT`（默认 8000）

使用 uvicorn 启动服务：

```bash
uvicorn ttsserver.app:app --host 0.0.0.0 --port 8000
```

或：

```bash
python -m ttsserver.app
```

## 健康检查

```bash
curl http://localhost:8000/health
```

返回：`{"ok": true}` 表示模型已加载。

## 获取可用说话人列表

### 当前可用说话人

目前系统中可用的零样本说话人 ID 如下：

```json
{"spks":["cheng","bella","an","xiaoxue","yinping","蔡徐坤","姜文","流萤","派蒙","纳西妲","钟离","胡桃","影视飓风-Tim","新闻播报男","新闻播报女","舌尖上的中国","Donald J. Trump"]}
```

### HTTP API

```bash
curl http://localhost:8000/spks
```

返回：`{"spks": ["bella", "..."]}` 包含所有可用的零样本说话人 ID。

### WebSocket API

```python
import websocket
import json

ws = websocket.create_connection("ws://localhost:8000/ws/spks")
result = json.loads(ws.recv())
print("可用说话人:", result["spks"])
ws.close()
```

## 流式 TTS（零样本） - HTTP API

- 路径：`/tts/zero_shot`
- 方法：`GET` 或 `POST`
- 参数（Form 或 Query）：
  - `tts_text`：待合成文本（必填）
  - `zero_shot_spk_id`：已保存的零样本说话人 ID（默认 `bella`）
  - `text_frontend`：是否启用前端文本处理（默认 `true`）
- 返回：`application/octet-stream`，原始 16k 单声道 s16le PCM 字节流（边生成边返回）

### curl 示例：保存为 PCM 再转 WAV

```bash
curl -X POST \
  -F "tts_text=收到好友从远方寄来的生日礼物，那份意外的惊喜与深深的祝福让我心中充满了甜蜜的快乐，笑容如花儿般绽放。" \
  -F "zero_shot_spk_id=bella" \
  http://localhost:8000/tts/zero_shot \
  --output tts.pcm

# 使用 ffmpeg 封装为 wav（16k, mono, s16le）
ffmpeg -f s16le -ar 16000 -ac 1 -i tts.pcm tts.wav
```

### Python 客户端示例：直接写 WAV

```python
import requests
import wave

url = "http://localhost:8000/tts/zero_shot"
data = {
    "tts_text": "你好，我是通义生成式语音大模型，请问有什么可以帮您的吗？",
    "zero_shot_spk_id": "bella",
    "text_frontend": "true"
}

with requests.post(url, data=data, stream=True) as r:
    r.raise_for_status()
    with wave.open("tts.wav", "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)  # s16le
        wf.setframerate(16000)
        for chunk in r.iter_content(chunk_size=4096):
            if chunk:
                wf.writeframes(chunk)
```

### 使用内置客户端脚本

```bash
python -m ttsserver.client_zero_shot --text "你好，这是一段测试文本。" --spk-id bella --outfile output.wav
```

## 流式 TTS（零样本） - WebSocket API

### 标准 WebSocket TTS

- 路径：`/ws/tts/zero_shot`
- 消息格式：JSON

#### WebSocket 请求消息类型

1. **TTS 合成请求**
   ```json
   {
     "tts_text": "待合成文本",
     "zero_shot_spk_id": "bella",
     "text_frontend": true
   }
   ```

2. **心跳消息**（保持连接活跃）
   ```json
   {"type": "heartbeat"}
   ```

3. **获取说话人列表请求**
   ```json
   {"type": "list_spks"}
   ```

#### WebSocket 响应消息类型

1. **PCM 音频数据**：二进制消息，包含 16k 单声道 s16le PCM 数据
2. **文本状态消息**：
   - `"synth_complete"`：当前合成任务完成
   - `"pong"`：心跳响应
   - `"error: 错误信息"`：错误提示
   - `"closing: 原因"`：连接关闭提示
3. **说话人列表响应**（当请求 `list_spks` 时）
   ```json
   {"type": "spks_list", "spks": ["bella", "..."]}
   ```

### 双向流式 WebSocket TTS

- 路径：`/ws/tts/zero_shot_bi`
- 功能：支持双向流式文本输入和音频输出，适用于实时对话场景

#### WebSocket 请求消息类型

1. **文本输入消息**
   ```json
   {
     "type": "text",
     "text": "要合成的文本片段"
   }
   ```

2. **结束标记消息**
   ```json
   {
     "type": "end"
   }
   ```

3. **配置更新消息**
   ```json
   {
     "type": "config",
     "spk_id": "bella",
     "text_frontend": true,
     "min_sentence_length": 8
   }
   ```
   其中：
   - `spk_id`：说话人ID（默认 "cheng"）
   - `text_frontend`：是否启用前端文本处理（默认 true）
   - `min_sentence_length`：最短句子长度，小于此长度的句子会被合并处理（默认 8）

4. **获取说话人列表请求**
   ```json
   {"type": "list_spks"}
   ```

5. **心跳消息**
   ```json
   {"type": "heartbeat"}
   ```

#### WebSocket 响应消息类型

1. **PCM 音频数据**：二进制消息，包含 16k 单声道 s16le PCM 数据
2. **文本状态消息**：
   - `"synth_complete"`：当前合成任务完成
   - `"pong"`：心跳响应
   - `"error: 错误信息"`：错误提示
3. **配置更新确认**：
   ```json
   {"type": "config_updated", "config": {...}}
   ```
4. **说话人列表响应**：
   ```json
   {"type": "spks_list", "spks": ["bella", "..."]}
   ```
5. **片段完成消息**：当一个文本片段合成完成时发送
   ```json
   {
     "type": "segment_complete",
     "segment_index": 1,
     "content": "文本内容",
     "timestamp": "00:00:00,000 --> 00:00:02,500",
     "start_time": "00:00:00,000",
     "end_time": "00:00:02,500",
     "first_chunk_index": 0,
     "last_chunk_index": 10
   }
   ```

### 使用内置 WebSocket 客户端脚本

```bash
python -m ttsserver.client_zero_shot_ws --text "这是通过WebSocket进行的TTS测试。" --spk-id bella --outfile output_ws.wav
```

该客户端脚本会自动：
- 将长文本按标点符号分片处理
- 维护心跳保持连接活跃
- 处理多段文本的连续合成
- 将结果保存为WAV文件

## 说明

- 服务端将模型的 24k 输出重采样到 16k，以达到与示例脚本一致的保存/传输格式。
- 如需复现官方网页 demo 的音色细节，可将 `text_frontend=false`（取决于你的模型和数据）。
- WebSocket API 相比 HTTP API 具有更低的延迟和更好的连接管理，适合需要连续合成多段文本的场景。
- WebSocket 连接会在 10 秒无活动（无消息交互且无合成任务）后自动关闭。
- 双向流式 WebSocket 接口 (`/ws/tts/zero_shot_bi`) 支持文本实时输入和音频流式输出，带有智能文本分割和合并功能。
- 最短句子长度控制可避免过于碎片化的音频输出，提升合成流畅度。
- 片段完成消息包含精确的时间戳信息，可用于生成字幕或同步显示。
- 服务启动时会自动进行模型预热，加载第一个可用的说话人进行推理测试。
