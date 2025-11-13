import argparse
import asyncio
import json
import wave
from typing import Sequence, Union

import websockets


def split_text_into_slices(text: str) -> list[str]:
    """按终止标点（中英文句号、叹号、问号、分号、冒号）与换行分片，保留终止标点。

    特例：当行首包含若干空格/Tab/#/+ 后接数字，再遇到 "数字. 空格" 的编号模式时，不在该点号处断句。
    """
    import re

    # 规范化换行：将实际换行与转义的 \n / \r 全部归一为实际换行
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
        # 懒惰匹配直到终止标点；若终止符后紧跟引号，则一并纳入片段
        for m in re.finditer(r'.*?[\.。!！?？;；](?:[\"\'”’])?', line):
            seg = m.group(0).replace(placeholder, '.').strip()
            if seg:
                slices.append(seg)
            last = m.end()

        # 行尾剩余（无终止标点）也作为一个片段
        tail = line[last:].replace(placeholder, '.').strip()
        if tail:
            slices.append(tail)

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


async def stream_ws_to_wav(
    uri: str,
    text: Union[str, Sequence[str]],
    spk_id: str,
    outfile: str,
    text_frontend: bool = True,
    heartbeat_interval: float = 5.0,
):
    # Normalize to a list of tasks; support single or multiple texts
    tasks = split_text_into_slices(text) if isinstance(text, str) else list(text)

    async with websockets.connect(uri, max_size=None) as ws:
        def make_payload(t: str):
            return {
                "tts_text": t,
                "zero_shot_spk_id": spk_id,
                "text_frontend": text_frontend,
            }

        # Heartbeat to keep connection alive across gaps between tasks
        async def heartbeat():
            try:
                while True:
                    await asyncio.sleep(heartbeat_interval)
                    await ws.send(json.dumps({"type": "heartbeat"}))
            except Exception:
                # socket closed or sending failed; exit heartbeat
                return

        hb = asyncio.create_task(heartbeat())

        # Kick off first task if any
        if tasks:
            await ws.send(json.dumps(make_payload(tasks.pop(0))))

        # 创建SRT文件名
        srt_filename = create_srt_filename(outfile)
        
        # 打开WAV文件和SRT文件
        with wave.open(outfile, "wb") as wf, open(srt_filename, "w", encoding="utf-8") as srt_file:
            wf.setnchannels(1)
            wf.setsampwidth(2)
            wf.setframerate(16000)

            try:
                while True:
                    msg = await ws.recv()
                    if isinstance(msg, bytes):
                        wf.writeframes(msg)
                    else:
                        if isinstance(msg, str):
                            if msg.startswith("error:"):
                                raise RuntimeError(msg)
                            elif msg == "pong":
                                continue
                            elif msg == "synth_complete":
                                # If there are more tasks, send next; otherwise close
                                if tasks:
                                    await ws.send(json.dumps(make_payload(tasks.pop(0))))
                                else:
                                    await ws.close()
                                    break
                            elif msg.startswith("closing:"):
                                # server initiated graceful close (e.g., idle timeout)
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
                                        print(f"接收到片段完成通知: [{json_data.get('segment_index')}/{json_data.get('first_chunk_index')}/{json_data.get('last_chunk_index')}] {json_data.get('content')} {json_data.get('timestamp')}")
                                        # 写入SRT字幕
                                        write_segment_to_srt(srt_file, segment_index, timestamp, content)
                                    
                                except json.JSONDecodeError:
                                    print(f"接收到未知文本消息: {msg}")
                                    
            except websockets.exceptions.ConnectionClosedOK:
                pass
            finally:
                hb.cancel()


def main():
    parser = argparse.ArgumentParser(description="WebSocket client for /ws/tts/zero_shot streaming endpoint")
    parser.add_argument("--host", default="127.0.0.1", help="Server host")
    parser.add_argument("--port", type=int, default=8000, help="Server port")
    parser.add_argument("--text", required=True, help="Text to synthesize")
    parser.add_argument("--spk-id", default="bella", help="Zero-shot speaker ID")
    parser.add_argument("--outfile", default="tts_ws.wav", help="Output WAV file path")
    parser.add_argument("--no-text-frontend", action="store_true", help="Disable text frontend normalization")
    args = parser.parse_args()

    uri = f"ws://{args.host}:{args.port}/ws/tts/zero_shot"
    text_frontend = not args.no_text_frontend

    try:
        asyncio.run(stream_ws_to_wav(uri, args.text, args.spk_id, args.outfile, text_frontend=text_frontend))
        print(f"Saved WAV to {args.outfile}")
    except Exception as e:
        print(f"Error: {e}")


if __name__ == "__main__":
    main()