import argparse
import asyncio
import json
import random
import wave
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


def create_srt_filename(wav_filename: str) -> str:
    """根据WAV文件名创建对应的SRT文件名"""
    if wav_filename.endswith('.wav'):
        return wav_filename[:-4] + '.srt'
    return wav_filename + '.srt'

def write_segment_to_srt(srt_file, segment_index, timestamp, content):
    """将片段信息写入SRT文件"""
    # 提取开始和结束时间（假设timestamp格式为 "00:00:00,000 --> 00:00:00,000"）
    time_part = timestamp.split(' --> ')
    if len(time_part) == 2:
        start_time = time_part[0]
        end_time = time_part[1]
    else:
        # 如果格式不正确，使用默认时间
        start_time = "00:00:00,000"
        end_time = "00:00:01,000"
    
    # 写入SRT格式条目
    srt_file.write(f"{segment_index}\n")
    srt_file.write(f"{start_time} --> {end_time}\n")
    srt_file.write(f"{content}\n\n")
    srt_file.flush()  # 确保立即写入文件

async def stream_bi_ws_to_wav(
    uri: str,
    text: Union[str, List[str]],
    spk_id: Union[str, List[str]],
    outfile: str,
    text_frontend: bool = True,
    chunk_size: int = 20,
    delay_between_chunks: float = 0.01,
    heartbeat_interval: float = 5.0,
):
    """双向流式WebSocket客户端，支持逐段发送文本和接收音频"""
    # 处理输入文本
    if isinstance(text, str):
        text_chunks = split_text_into_slices(text, chunk_size)
    else:
        text_chunks = list(text)
    
    async with websockets.connect(uri, max_size=None) as ws:
        # 心跳任务
        async def heartbeat():
            try:
                while True:
                    await asyncio.sleep(heartbeat_interval)
                    await ws.send(json.dumps({"type": "heartbeat"}))
            except Exception:
                # 连接关闭或发送失败时退出心跳
                return
        
        hb = asyncio.create_task(heartbeat())
        
        # 确保spk_id是字符串格式（如果是列表，使用第一个作为当前合成的说话人）
        current_spk_id = spk_id[0] if isinstance(spk_id, list) and spk_id else spk_id
        
        # 更新配置
        await ws.send(json.dumps({
            "type": "config",
            "spk_id": current_spk_id,
            "text_frontend": text_frontend
        }))
        
        # 等待配置更新确认
        try:
            config_response = await asyncio.wait_for(ws.recv(), timeout=2.0)
            if isinstance(config_response, str):
                try:
                    config_data = json.loads(config_response)
                    if config_data.get("type") == "config_updated":
                        print(f"配置已更新: {config_data.get('config')}")
                except json.JSONDecodeError:
                    pass
        except asyncio.TimeoutError:
            pass
        
        # 创建SRT文件名
        srt_filename = create_srt_filename(outfile)
        
        # 打开WAV文件和SRT文件
        with wave.open(outfile, "wb") as wf, open(srt_filename, "w", encoding="utf-8") as srt_file:
            wf.setnchannels(1)  # 单声道
            wf.setsampwidth(2)  # 16位PCM
            wf.setframerate(16000)  # 16kHz采样率
            
            try:
                # 发送文本片段
                for i, chunk in enumerate(text_chunks):
                    if chunk.strip():  # 跳过空片段
                        print(f"发送文本片段 {i+1}/{len(text_chunks)}: {chunk!r}")
                        await ws.send(json.dumps({"type": "text", "text": chunk}))
                        await asyncio.sleep(delay_between_chunks)
                    
                    # 检查是否有响应（音频或文本）
                    while True:
                        try:
                            # 非阻塞接收，设置短超时
                            msg = await asyncio.wait_for(ws.recv(), timeout=0.05)
                            if isinstance(msg, bytes):
                                # 写入音频数据
                                wf.writeframes(msg)
                            elif isinstance(msg, str):
                                if msg.startswith("error:"):
                                    raise RuntimeError(msg)
                                elif msg == "pong":
                                    print(f"[{i+1}] 心跳响应")
                                elif msg == "synth_complete":
                                    print(f"[{i+1}] 合成完成通知")
                                elif msg.startswith("closing:"):
                                    print(f"[{i+1}] 连接关闭: {msg}")
                                    break
                                else:
                                    # 尝试解析JSON消息
                                    try:
                                        json_data = json.loads(msg)
                                        print(f"[{i+1}] 接收到JSON消息: {json_data}")

                                        # 检查是否为segment_complete类型的消息
                                        if json_data.get('type') == 'segment_complete':
                                            segment_index = json_data.get('segment_index')
                                            timestamp = json_data.get('timestamp')
                                            content = json_data.get('content')
                                            print(f"接收到片段完成通知，索引: {segment_index}")
                                            # 写入SRT字幕
                                            write_segment_to_srt(srt_file, segment_index, timestamp, content)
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
                                        print(f"[{i+1}] 接收到未知文本消息: {msg}")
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
                            # 继续写入音频数据
                            wf.writeframes(msg)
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
                                    print(f"接收到JSON消息: {json_data}")

                                    # 检查是否为segment_complete类型的消息
                                    if json_data.get('type') == 'segment_complete':
                                        segment_index = json_data.get('segment_index')
                                        timestamp = json_data.get('timestamp')
                                        content = json_data.get('content')
                                        print(f"接收到片段完成通知，索引: {segment_index}")
                                        # 写入SRT字幕
                                        write_segment_to_srt(srt_file, segment_index, timestamp, content)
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
                        print("等待超时，假设合成已完成")
                        break
                
            except websockets.exceptions.ConnectionClosedOK:
                print("连接正常关闭")
            except Exception as e:
                print(f"处理过程中发生错误: {e}")
                raise
            finally:
                # 取消心跳任务
                hb.cancel()
                try:
                    await hb
                except asyncio.CancelledError:
                    pass


def main():
    parser = argparse.ArgumentParser(description="双向流式WebSocket客户端 for /ws/tts/zero_shot_bi endpoint")
    parser.add_argument("--host", default="127.0.0.1", help="Server host")
    parser.add_argument("--port", type=int, default=8000, help="Server port")
    parser.add_argument("--text", required=True, help="Text to synthesize")
    parser.add_argument("--spk-id", default="bella", help="Zero-shot speaker ID (comma-separated list for multiple speakers)")
    parser.add_argument("--outfile", default="tts_bi_ws.wav", help="Output WAV file path")
    parser.add_argument("--no-text-frontend", action="store_true", help="Disable text frontend normalization")
    parser.add_argument("--chunk-size", type=int, default=20, help="Text chunk size for streaming")
    parser.add_argument("--delay", type=float, default=0.01, help="Delay between sending text chunks (seconds)")
    args = parser.parse_args()

    # 构建WebSocket URI
    uri = f"ws://{args.host}:{args.port}/ws/tts/zero_shot_bi"
    text_frontend = not args.no_text_frontend

    print(f"连接到 {uri}")
    # 处理逗号分隔的说话人ID列表
    spk_ids = [spk.strip() for spk in args.spk_id.split(',')] if ',' in args.spk_id else args.spk_id
    print(f"说话人ID: {spk_ids}")
    print(f"文本前端处理: {text_frontend}")
    print(f"文本块大小: {args.chunk_size}")
    print(f"输出文件: {args.outfile}")
    print(f"\n开始合成文本: {args.text[:50]}{'...' if len(args.text) > 50 else ''}")

    try:
        asyncio.run(stream_bi_ws_to_wav(
            uri=uri,
            text=args.text,
            spk_id=spk_ids,
            outfile=args.outfile,
            text_frontend=text_frontend,
            chunk_size=args.chunk_size,
            delay_between_chunks=args.delay
        ))
        print(f"\n合成完成！WAV文件已保存到: {args.outfile}")
    except KeyboardInterrupt:
        print("\n操作被用户中断")
    except Exception as e:
        print(f"\n错误: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()