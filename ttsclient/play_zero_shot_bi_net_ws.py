#!/usr/bin/env python3
"""
通过 WebSocket 接口调用 /ws/tts/zero_shot_bi，实现边合成边播放的 TTS 客户端。

用法示例：
  python ttsclient/play_zero_shot_bi_net_ws.py --text "你好，世界" --spk-id bella --host 127.0.0.1 --port 8000
  # 支持多个说话人ID，使用逗号分隔
  python ttsclient/play_zero_shot_bi_net_ws.py --text "你好，世界" --spk-id bella,cheng --host 127.0.0.1 --port 8000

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
import random
import sys
import threading
from typing import Optional, Union, List

import websockets

def split_text_into_slices(text: str, chunk_size: int = 20) -> list[str]:
    """将文本分割成较小的片段，便于流式发送"""
    if not text:
        return []
    
    # 规范化换行
    text = text.replace('\\n', '\n')
    
    slices = []
    start = 0
    while start < len(text):
        end = min(start + chunk_size, len(text))
        # 尽量在标点处分割
        if end < len(text):
            # 向后查找最近的标点或空格
            for i in range(end, start, -1):
                if text[i] in '。！？；：，.?!;:\n ':  # 标点符号和空格
                    end = i + 1  # 包含标点
                    break
        
        slices.append(text[start:end])
        start = end
    
    return slices

async def producer_bi_ws(
    q: queue.Queue,
    host: str,
    port: int,
    text: str,
    spk_id: Union[str, List[str]],
    text_frontend: bool = True,
    chunk_size: int = 20,
    delay_between_chunks: float = 0.01,
):
    """通过双向WebSocket接口/ws/tts/zero_shot_bi流式接收音频数据并放入队列"""
    uri = f"ws://{host}:{port}/ws/tts/zero_shot_bi"

    # 先发送格式信息给消费者
    fmt = {"channels": 1, "sampwidth": 2, "rate": 16000}
    q.put(("format", fmt))

    # 处理输入文本
    if isinstance(text, str):
        text_chunks = split_text_into_slices(text, chunk_size)
    else:
        text_chunks = list(text)
    
    if not text_chunks:
        print("输入文本为空或无法分片。", file=sys.stderr)
        q.put(("end", None))
        return

    print(f"按 {len(text_chunks)} 个片段逐片合成并播放...")

    try:
        async with websockets.connect(uri, max_size=None) as ws:
            # 心跳任务
            async def heartbeat():
                try:
                    while True:
                        await asyncio.sleep(2.0)
                        await ws.send(json.dumps({"type": "heartbeat"}))
                except Exception:
                    # 连接关闭或发送失败时退出心跳
                    return
            
            hb = asyncio.create_task(heartbeat())
            
            # 确保spk_id是字符串格式（如果是列表，使用第一个作为当前合成的说话人）
            current_spk_id = spk_id[0] if isinstance(spk_id, list) and spk_id else spk_id
            print(f"初始说话人ID: {current_spk_id}")
            
            # 更新配置
            await ws.send(json.dumps({
                "type": "config",
                "spk_id": current_spk_id,
                "text_frontend": text_frontend
            }))
            
            try:
                # 发送文本片段
                for i, chunk in enumerate(text_chunks):
                    if chunk.strip():  # 跳过空片段
                        preview = chunk.replace("\n", " ")
                        if len(preview) > 80:
                            preview = preview[:80] + "..."
                        print(f"片段 {i+1}/{len(text_chunks)}：{preview}")
                        await ws.send(json.dumps({"type": "text", "text": chunk}))
                        await asyncio.sleep(delay_between_chunks)
                    
                    # 检查是否有响应（音频或文本）
                    while True:
                        try:
                            # 非阻塞接收，设置短超时
                            msg = await asyncio.wait_for(ws.recv(), timeout=0.05)
                            if isinstance(msg, bytes):
                                # 将音频数据放入队列
                                q.put(("data", msg))
                            elif isinstance(msg, str):
                                if msg.startswith("error:"):
                                    raise RuntimeError(msg)
                                elif msg == "pong":
                                    continue
                                elif msg == "synth_complete":
                                    break
                                elif msg.startswith("closing:"):
                                    break
                                else:
                                    # 尝试解析JSON消息
                                    try:
                                        json_data = json.loads(msg)

                                        # 检查是否为segment_complete类型的消息
                                        if json_data.get('type') == 'segment_complete':
                                            print(f"接收到片段完成通知，索引: {json_data.get('segment_index')}, 内容:{json_data.get('content')}")
                                            # 从spk_ids中随机选择一个与当前说话人不同的说话人ID
                                            if isinstance(spk_id, list) and len(spk_id) > 1:
                                                # 创建一个排除当前说话人的可选列表
                                                available_spk_ids = [spk for spk in spk_id if spk != current_spk_id]
                                                # 如果有其他可选的说话人ID
                                                if available_spk_ids:
                                                    new_spk_id = random.choice(available_spk_ids)
                                                    current_spk_id = new_spk_id
                                                    print(f"随机切换到新的说话人ID: {new_spk_id}")
                                                    # 发送config消息更新说话人
                                                    await ws.send(json.dumps({
                                                        "type": "config",
                                                        "spk_id": new_spk_id,
                                                        "text_frontend": text_frontend
                                                    }))
                                                else:
                                                    print(f"没有其他可用的说话人ID可切换")
                                    except json.JSONDecodeError:
                                        print(f"接收到未知文本消息: {msg}")
                        except asyncio.TimeoutError:
                            # 超时，没有更多响应，继续发送下一个文本片段
                            break
                
                # 发送结束标记
                print("发送结束标记...")
                await ws.send(json.dumps({"type": "end"}))
                
                # 等待最终合成完成
                print("等待最终合成完成...")
                synth_complete = False
                while not synth_complete:
                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        if isinstance(msg, bytes):
                            # 继续将音频数据放入队列
                            q.put(("data", msg))
                        elif isinstance(msg, str):
                            if msg.startswith("error:"):
                                raise RuntimeError(msg)
                            elif msg == "pong":
                                continue
                            elif msg == "synth_complete":
                                print("收到最终合成完成通知")
                                synth_complete = True
                                break
                            elif msg.startswith("closing:"):
                                print(f"连接关闭: {msg}")
                                break
                            else:
                                try:
                                    json_data = json.loads(msg)
                                    # 检查是否为segment_complete类型的消息
                                    if json_data.get('type') == 'segment_complete':
                                        print(f"接收到片段完成通知，索引: {json_data.get('segment_index')}, 内容:{json_data.get('content')}")
                                        # 从spk_ids中随机选择一个与当前说话人不同的说话人ID
                                        if isinstance(spk_id, list) and len(spk_id) > 1:
                                            available_spk_ids = [spk for spk in spk_id if spk != current_spk_id]
                                            if available_spk_ids:
                                                new_spk_id = random.choice(available_spk_ids)
                                                current_spk_id = new_spk_id
                                                print(f"随机切换到新的说话人ID: {new_spk_id}")
                                                await ws.send(json.dumps({
                                                    "type": "config",
                                                    "spk_id": new_spk_id,
                                                    "text_frontend": text_frontend
                                                }))
                                except json.JSONDecodeError:
                                    pass
                    except asyncio.TimeoutError:
                        print("等待超时，假设合成已完成")
                        break
                
            except websockets.exceptions.ConnectionClosedOK:
                print("连接正常关闭")
            except Exception as e:
                print(f"处理过程中发生错误: {e}", file=sys.stderr)
                raise
            finally:
                # 取消心跳任务
                hb.cancel()
                try:
                    await hb
                except asyncio.CancelledError:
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
    parser = argparse.ArgumentParser(description="双向WebSocket客户端，用于 /ws/tts/zero_shot_bi 流式播放")
    parser.add_argument("--text", required=True, help="要合成并播放的文本")
    parser.add_argument("--spk-id", default="bella", help="zero-shot 说话人ID (逗号分隔的多个说话人ID)")
    parser.add_argument("--host", default="127.0.0.1", help="服务主机")
    parser.add_argument("--port", type=int, default=8000, help="服务端口")
    parser.add_argument("--no-text-frontend", action="store_true", help="禁用文本前处理")
    parser.add_argument("--chunk-size", type=int, default=20, help="文本块大小")
    parser.add_argument("--delay", type=float, default=0.01, help="发送文本块之间的延迟(秒)")
    args = parser.parse_args()

    # 处理逗号分隔的说话人ID列表
    spk_ids = [spk.strip() for spk in args.spk_id.split(',')] if ',' in args.spk_id else args.spk_id
    
    q: queue.Queue = queue.Queue(maxsize=1024)

    # 启动消费者线程
    cons_thread = threading.Thread(target=consumer, args=(q,), daemon=True)
    cons_thread.start()

    # 运行生产者协程
    await producer_bi_ws(
        q,
        args.host,
        args.port,
        args.text,
        spk_ids,
        not args.no_text_frontend,
        args.chunk_size,
        args.delay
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