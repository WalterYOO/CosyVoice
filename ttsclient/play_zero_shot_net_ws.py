#!/usr/bin/env python3
"""
通过 WebSocket 接口调用 /ws/tts/zero_shot，实现边合成边播放的 TTS 客户端。

用法示例：
  python ttsclient/play_zero_shot_net_ws.py --text "你好，世界" --spk-id bella --host 127.0.0.1 --port 8000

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


def is_pure_symbols(text: str) -> bool:
    """判断文本是否为纯符号（不含任何字母或数字）。

    - 用于过滤掉如 Markdown 分割线（例如 "---", "***", "___" 等）或其他仅由符号组成的片段。
    - 如果文本包含任意字母或数字（包括中文字符，Unicode 类别 L/N），则认为不是纯符号。
    """
    s = text.strip()
    if not s:
        return True

    import unicodedata
    import re

    # 只要包含字母或数字，就不是纯符号
    for ch in s:
        cat = unicodedata.category(ch)
        if cat and (cat[0] == "L" or cat[0] == "N"):
            return False

    # 常见的分隔/装饰符模式（3个及以上的 -, _, *, =, ~, # 等）
    if re.fullmatch(r"[-_*=~#]{3,}", s):
        return True

    # 其余不含字母或数字的，视为纯符号
    return True


async def producer_zero_shot_ws(
    q: queue.Queue,
    host: str,
    port: int,
    text: str,
    spk_id: Union[str, List[str]] = "bella",
    text_frontend: bool = True,
):
    """按切片逐片，复用一次 /ws/tts/zero_shot 连接，将原始 PCM 数据分块入队。"""
    uri = f"ws://{host}:{port}/ws/tts/zero_shot"

    # 先发送格式信息给消费者
    fmt = {"channels": 1, "sampwidth": 2, "rate": 16000}
    q.put(("format", fmt))

    slices = split_text_into_slices(text)
    # 过滤掉纯符号片段（例如 Markdown 的分割线等）
    tasks = [seg for seg in slices if not is_pure_symbols(seg)]
    if not tasks:
        print("输入文本为空或无法分片。", file=sys.stderr)
        q.put(("end", None))
        return

    print(f"按 {len(tasks)} 个片段逐片合成并播放… (spk_id={spk_id})")

    try:
        async with websockets.connect(uri, max_size=None) as ws:
            # 心跳维持连接
            async def heartbeat():
                try:
                    while True:
                        await asyncio.sleep(5.0)
                        try:
                            await ws.send(json.dumps({"type": "heartbeat"}))
                        except Exception:
                            return
                except Exception:
                    return

            hb = asyncio.create_task(heartbeat())

            # 确保spk_id是字符串格式
            current_spk_id = spk_id[0] if isinstance(spk_id, list) and spk_id else spk_id
            print(f"初始说话人ID: {current_spk_id}")

            def make_payload(seg: str, spk_id: str):
                return {
                    "tts_text": seg,
                    "zero_shot_spk_id": spk_id,
                    "text_frontend": text_frontend,
                }

            # 触发首个片段
            preview = tasks[0].replace("\n", " ")
            if len(preview) > 80:
                preview = preview[:80] + "…"
            print(f"片段 1/{len(tasks)}：{preview}")
            await ws.send(json.dumps(make_payload(tasks.pop(0), current_spk_id)))

            try:
                seg_idx = 1
                while True:
                    msg = await ws.recv()
                    if isinstance(msg, bytes):
                        q.put(("data", msg))
                    else:
                        if isinstance(msg, str):
                            if msg.startswith("error:"):
                                raise RuntimeError(msg)
                            elif msg == "pong":
                                continue
                            elif msg == "synth_complete":
                                if tasks:
                                    # 从spk_ids中随机选择一个与当前说话人不同的说话人ID
                                    if isinstance(spk_id, list) and len(spk_id) > 1:
                                        # 创建一个排除当前说话人的可选列表
                                        available_spk_ids = [spk for spk in spk_id if spk != current_spk_id]
                                        # 如果有其他可选的说话人ID
                                        if available_spk_ids:
                                            new_spk_id = random.choice(available_spk_ids)
                                            current_spk_id = new_spk_id
                                            print(f"随机切换到新的说话人ID: {new_spk_id}")
                                        else:
                                            print(f"没有其他可用的说话人ID可切换")
                                    seg_idx += 1
                                    preview = tasks[0].replace("\n", " ")
                                    if len(preview) > 80:
                                        preview = preview[:80] + "…"
                                    print(f"片段 {seg_idx}/{len(tasks)+seg_idx-1}：{preview}")
                                    await ws.send(json.dumps(make_payload(tasks.pop(0), current_spk_id)))
                                else:
                                    await ws.close()
                                    break
                            elif msg.startswith("closing:"):
                                # 服务端发起关闭（如空闲超时）
                                break
            except websockets.exceptions.ConnectionClosedOK:
                pass
            finally:
                try:
                    hb.cancel()
                except Exception:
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
    parser = argparse.ArgumentParser(description="WebSocket 客户端，用于 /ws/tts/zero_shot 流式播放")
    parser.add_argument("--text", required=True, help="要合成并播放的文本")
    parser.add_argument("--spk-id", default="bella", help="zero-shot 说话人ID (支持逗号分隔的多个说话人ID)")
    parser.add_argument("--host", default="127.0.0.1", help="服务主机")
    parser.add_argument("--port", type=int, default=8000, help="服务端口")
    parser.add_argument("--no-text-frontend", action="store_true", help="禁用文本前处理")
    args = parser.parse_args()

    # 处理逗号分隔的说话人ID列表
    spk_ids = [spk.strip() for spk in args.spk_id.split(',')] if ',' in args.spk_id else args.spk_id

    q: queue.Queue = queue.Queue(maxsize=64)

    # 启动消费者线程
    cons_thread = threading.Thread(target=consumer, args=(q,), daemon=True)
    cons_thread.start()

    # 运行生产者协程
    await producer_zero_shot_ws(
        q,
        args.host,
        args.port,
        args.text,
        spk_ids,
        not args.no_text_frontend,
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