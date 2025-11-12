#!/usr/bin/env python3
"""
从 yinmei tts 服务拉取音频流，并通过本地音频设备连续播放（边拉边播）。

用法示例：
  python ttsclient/play_yinmei_tts.py --text "你好，世界" --host 100.105.0.38 --port 50001

说明：
  - 依赖 sounddevice（PortAudio/CoreAudio）：
      brew install portaudio  # 如需
      pip install sounddevice
  - 按与服务约定格式播放：1ch / 24kHz / 16-bit PCM。
"""

import argparse
import queue
import sys
import threading
from typing import Optional

import requests
import re


def split_text_into_slices(text: str) -> list[str]:
    """按中英文逗号、句号、叹号、问号、分号、冒号，以及换行分片。

    - 保留终止标点（如 ，。！？；：），以帮助 TTS 停顿自然。
    - 换行作为分隔符但不保留到片段中。
    - 去除片段首尾空白；过滤空片段。
    """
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


def producer_yinmei_tts(
    q: queue.Queue,
    host: str,
    port: int,
    text: str,
    spk_id: str = "纳西妲",
    speed: float = 1.0,
    chunk_size: int = 4096,
    timeout: int = 30,
):
    """按切片逐片调用 yinmei tts 服务，将原始 PCM 数据分块入队。"""
    url = f"http://{host}:{port}/tts"

    # 先发送格式信息给消费者
    fmt = {"channels": 1, "sampwidth": 2, "rate": 24000}
    q.put(("format", fmt))

    slices = split_text_into_slices(text)
    if not slices:
        print("输入文本为空或无法分片。", file=sys.stderr)
        q.put(("end", None))
        return

    print(f"按 {len(slices)} 个片段逐片合成并播放… (spk_id={spk_id})")

    try:
        for i, seg in enumerate(slices, start=1):
            preview = seg.replace("\n", " ")
            if len(preview) > 80:
                preview = preview[:80] + "…"
            print(f"片段 {i}/{len(slices)}：{preview}")

            data = {
                "text": seg,
                "speed": speed,
                "spkid": spk_id,
                "stream": True,
            }

            with requests.post(url, json=data, stream=True, timeout=timeout) as r:
                r.raise_for_status()
                for chunk in r.iter_content(chunk_size=chunk_size):
                    if not chunk:
                        continue
                    q.put(("data", chunk))
    except requests.HTTPError as e:
        print(f"HTTP 错误：{e}", file=sys.stderr)
    except requests.RequestException as e:
        print(f"请求错误：{e}", file=sys.stderr)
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


def main():
    parser = argparse.ArgumentParser(description="从 yinmei tts 服务拉流并边播播放器")
    parser.add_argument("--text", required=True, help="要合成并播放的文本")
    parser.add_argument("--spk-id", default="纳西妲", help="说话人ID")
    parser.add_argument("--speed", type=float, default=1.0, help="语速 (0.5-2.0)")
    parser.add_argument("--host", default="100.105.0.38", help="服务主机")
    parser.add_argument("--port", type=int, default=50001, help="服务端口")
    parser.add_argument("--chunk-size", type=int, default=4096, help="网络拉流分块大小")
    parser.add_argument("--timeout", type=int, default=30, help="请求超时秒数")
    args = parser.parse_args()

    q: queue.Queue = queue.Queue(maxsize=64)
    cons_thread = threading.Thread(target=consumer, args=(q,), daemon=True)
    cons_thread.start()

    prod_thread = threading.Thread(
        target=producer_yinmei_tts,
        args=(
            q,
            args.host,
            args.port,
            args.text,
            args.spk_id,
            args.speed,
            args.chunk_size,
            args.timeout,
        ),
        daemon=True,
    )
    prod_thread.start()

    try:
        cons_thread.join()
        prod_thread.join()
    except KeyboardInterrupt:
        print("\n已中断播放。")
        try:
            q.put(("end", None))
        except Exception:
            pass
        cons_thread.join()

    print("播放完成。")


if __name__ == "__main__":
    main()