#!/usr/bin/env python3
"""
通过 WebSocket 接口调用 /ws/tts，实现边合成边播放的 TTS 客户端。

用法示例：
  python ttsclient/play_tts_ws.py --text "你好，世界" --host 127.0.0.1 --port 18000

说明：
  - 依赖 sounddevice（PortAudio/CoreAudio）：
      brew install portaudio  # 如需
      pip install sounddevice
  - 按与服务约定格式播放：1ch / 16kHz / 16-bit PCM。
  - 依赖 websockets 库：
      pip install websockets
"""

import argparse
import asyncio
import json
import queue
import sys
import threading
from typing import Optional
import websockets


def split_text_into_slices(text: str) -> list[str]:
    """按中英文逗号、句号、叹号、问号、分号、冒号，以及换行分片。

    - 保留终止标点（如 ，。！？；：），以帮助 TTS 停顿自然。
    - 换行作为分隔符但不保留到片段中。
    - 去除片段首尾空白；过滤空片段。
    """
    import re

    # 规范化换行：将实际换行与转义的 \n / \r 全部归一为实际换行
    text = re.sub(r'(?:\r\n|\r|\n|\\r\\n|\\r|\\n)+', '\n', text)
    terminators = set(
        [
            ".",
            "。",
            "!",
            "！",
            "?",
            "？",
            ";",
            "；",
            ":",
            "：",
        ]
    )

    buf = []
    slices: list[str] = []
    for ch in text:
        if ch in terminators:
            buf.append(ch)
            seg = "".join(buf).strip()
            if seg:
                slices.append(seg)
            buf = []
        elif ch == "\n" or ch == "\r":
            seg = "".join(buf).strip()
            if seg:
                slices.append(seg)
            buf = []
        else:
            buf.append(ch)

    tail = "".join(buf).strip()
    if tail:
        slices.append(tail)

    return slices


async def producer_tts_ws(
    q: queue.Queue,
    host: str,
    port: int,
    text: str,
    speed_ratio: str = "0",
    format: str = "pcm",
    model_type: str = "big_model",
    zero_shot_spk: bool = False,
    prompt_text: Optional[str] = None,
    reqid: Optional[str] = None
):
    """按切片逐片调用 /ws/tts WebSocket 接口，将原始 PCM 数据分块入队。"""
    uri = f"ws://{host}:{port}/ws/tts"

    # 根据格式确定采样率
    sample_rate = 16000 if format == "pcm" else 24000
    
    # 先发送格式信息给消费者
    fmt = {"channels": 1, "sampwidth": 2, "rate": sample_rate}
    q.put(("format", fmt))

    slices = split_text_into_slices(text)
    if not slices:
        print("输入文本为空或无法分片。", file=sys.stderr)
        q.put(("end", None))
        return

    print(f"按 {len(slices)} 个片段逐片合成并播放…")

    try:
        for i, seg in enumerate(slices, start=1):
            preview = seg.replace("\n", " ")
            if len(preview) > 80:
                preview = preview[:80] + "…"
            print(f"片段 {i}/{len(slices)}：{preview}")

            async with websockets.connect(uri, max_size=None) as ws:
                # 发送配置消息
                config_message = {
                    "event": "config",
                    "data": {
                        "audio": {
                            "voice_type": {
                                "clone": {
                                    "prompt_text": prompt_text
                                } if prompt_text else None,
                                "zero_shot_spk": zero_shot_spk
                            },
                            "speed_ratio": speed_ratio,
                            "explicit_language": "zh",
                            "model_type": model_type,
                            "format": format
                        },
                        "request": {
                            "reqid": reqid or f"segment_{i}",
                            "text": seg
                        }
                    }
                }
                
                await ws.send(json.dumps(config_message))
                
                # 发送推理消息
                inference_message = {
                    "event": "stream" if format == "pcm" else "noStream",
                    "data": config_message["data"]
                }
                
                await ws.send(json.dumps(inference_message))
                
                audio_started = False
                
                try:
                    while True:
                        msg = await ws.recv()
                        
                        if isinstance(msg, bytes):
                            if not audio_started:
                                print("开始接收音频数据...")
                                audio_started = True
                            q.put(("data", msg))
                        else:
                            response = json.loads(msg)
                            event = response.get("event")
                            
                            if event == "outputs_start":
                                print("服务器开始生成音频...")
                            elif event == "outputs_end":
                                print("音频生成完成")
                                break
                            elif event == "pong":
                                # 忽略pong消息
                                pass
                            elif response.get("code") == "500":
                                raise RuntimeError(f"服务器错误: {response.get('message')}")
                            else:
                                print(f"收到消息: {msg}")
                                
                except websockets.exceptions.ConnectionClosedOK:
                    pass
    except websockets.exceptions.WebSocketException as e:
        print(f"WebSocket 错误：{e}", file=sys.stderr)
    except Exception as e:
        print(f"未知错误：{e}", file=sys.stderr)
    finally:
        print("网络音频拉取完成。")
        q.put(("end", None))


def consumer(q: queue.Queue):
    """从队列消费音频数据，使用 sounddevice 原始流持续播放。"""
    stream = None
    fmt: Optional[dict] = None
    chunk_count = 0
    total_bytes = 0

    try:
        while True:
            item = q.get()
            if item is None:
                break
            kind, payload = item
            # print(f"队列取出项：{kind}，当前队列约剩余：{q.qsize()}")

            if kind == "format":
                fmt = payload
                if fmt is None or fmt.get("sampwidth") != 2:
                    print("暂仅支持 16-bit PCM WAV。", file=sys.stderr)
                    sys.exit(1)
                try:
                    import sounddevice as sd
                except ImportError:
                    print(
                        "缺少 sounddevice，请安装：pip install sounddevice",
                        file=sys.stderr,
                    )
                    sys.exit(1)
                print(
                    f"初始化播放流：{fmt['channels']} 通道，{fmt['rate']} Hz，16-bit PCM"
                )
                stream = sd.RawOutputStream(
                    samplerate=fmt["rate"],
                    channels=fmt["channels"],
                    dtype="int16",
                )
                stream.start()
                print("播放流已启动。")
            elif kind == "data":
                if stream is None or fmt is None:
                    print("播放流未初始化，跳过数据块。", file=sys.stderr)
                    continue
                try:
                    stream.write(payload)
                    chunk_count += 1
                    total_bytes += len(payload)
                    if chunk_count % 10 == 0:
                        print(
                            f"写入数据块 #{chunk_count}：累计 {total_bytes} 字节，队列约剩余：{q.qsize()}"
                        )
                except Exception as e:
                    print(f"写入播放设备失败：{e}", file=sys.stderr)
            elif kind == "end":
                print(
                    f"接收结束标记，统计：总块数 {chunk_count}，总字节数 {total_bytes}"
                )
                break
    finally:
        if stream is not None:
            try:
                stream.stop()
                stream.close()
            except Exception:
                pass


async def main_async():
    parser = argparse.ArgumentParser(description="WebSocket 客户端，用于 /ws/tts 流式播放")
    parser.add_argument("--text", required=True, help="要合成并播放的文本")
    parser.add_argument("--host", default="127.0.0.1", help="服务主机")
    parser.add_argument("--port", type=int, default=18000, help="服务端口")
    parser.add_argument("--speed-ratio", default="0", help="速度比例")
    parser.add_argument("--format", default="pcm", help="音频格式 (pcm, mp3)")
    parser.add_argument("--model-type", default="big_model", help="模型类型 (big_model, small_model)")
    parser.add_argument("--zero-shot", action="store_true", help="使用零样本说话人")
    parser.add_argument("--prompt-text", default=None, help="提示文本（用于零样本）")
    parser.add_argument("--reqid", default=None, help="请求ID")
    
    args = parser.parse_args()

    q: queue.Queue = queue.Queue(maxsize=64)

    # 启动消费者线程
    cons_thread = threading.Thread(target=consumer, args=(q,), daemon=True)
    cons_thread.start()

    # 运行生产者协程
    await producer_tts_ws(
        q,
        args.host,
        args.port,
        args.text,
        args.speed_ratio,
        args.format,
        args.model_type,
        args.zero_shot,
        args.prompt_text,
        args.reqid
    )

    # 等待消费者线程结束
    cons_thread.join()


def main():
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        print("\n已中断播放。")
    print("播放完成。")


if __name__ == "__main__":
    main()