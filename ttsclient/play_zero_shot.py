#!/usr/bin/env python3
"""
顺序播放 /Users/walter/workspace/hairuo-audio/gen/ 中的 pre_add_zero_shot_XX.wav。

使用方法：
  - 直接运行（默认读取固定目录）：
      python ttsclient/play_zero_shot.py
  - 指定音频目录：
      python ttsclient/play_zero_shot.py /Users/walter/workspace/hairuo-audio/gen

说明：
  - 仅播放文件名形如 pre_add_zero_shot_XX.wav（XX 为数字）的文件。
  - 在 macOS 上调用系统播放器 `afplay`，无需额外依赖。
"""

from pathlib import Path
import re
import sys
import threading
import queue
import wave
from typing import Tuple, Optional
import time

DEFAULT_GEN_DIR = Path("/Users/walter/workspace/hairuo-audio/gen")
FILENAME_PATTERN = re.compile(r"^pre_add_zero_shot_(\d+)\.wav$")
CHUNK_FRAMES = 2048  # 每次写入设备的帧数（越大越省 CPU，越小越低延迟）


def list_zero_shot_files(gen_dir: Path):
    """返回按数字后缀升序排序的 pre_add_zero_shot_XX.wav 文件列表。"""
    files = []
    for p in gen_dir.glob("pre_add_zero_shot_*.wav"):
        m = FILENAME_PATTERN.match(p.name)
        if m:
            idx = int(m.group(1))
            files.append((idx, p))
    files.sort(key=lambda x: x[0])
    return [p for _, p in files]


def producer(gen_dir: Path, q: queue.Queue):
    """读取 WAV 数据并分块入队，首个块前发送格式信息，确保消费者可无缝播放。"""
    files = list_zero_shot_files(gen_dir)
    if not files:
        q.put(("end", None))
        return

    # 先读取第一文件的格式，发送给消费者
    try:
        with wave.open(str(files[0]), "rb") as wf0:
            channels = wf0.getnchannels()
            sampwidth = wf0.getsampwidth()
            rate = wf0.getframerate()
    except Exception as e:
        print(f"读取首个文件格式失败：{files[0].name} ({e})", file=sys.stderr)
        q.put(("end", None))
        return

    q.put(("format", {"channels": channels, "sampwidth": sampwidth, "rate": rate}))

    # 逐文件读取并分块入队
    for p in files:
        print(f"开始读取：{p.name}")
        try:
            with wave.open(str(p), "rb") as wf:
                ch = wf.getnchannels()
                sw = wf.getsampwidth()
                fr = wf.getframerate()
                if ch != channels or sw != sampwidth or fr != rate:
                    print(
                        f"格式不一致，跳过：{p.name} -> {ch}ch {fr}Hz {sw * 8}-bit",
                        file=sys.stderr,
                    )
                    continue
                while True:
                    data = wf.readframes(CHUNK_FRAMES)
                    if not data:
                        break
                    q.put(("data", data))
            print(f"已入队：{p.name}")
        except Exception as e:
            print(f"读取失败，跳过：{p.name} ({e})", file=sys.stderr)

    q.put(("end", None))


def consumer(q: queue.Queue):
    """从队列消费音频数据，使用 CoreAudio (sounddevice/PortAudio) 原始流持续播放。"""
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
            print(f"队列取出项：{kind}，当前队列约剩余：{q.qsize()}")

            if kind == "format":
                fmt = payload
                if fmt.get("sampwidth") != 2:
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
                    f"初始化播放流：{fmt['channels']} 通道，{fmt['rate']} Hz，16-bit PCM，块大小 {CHUNK_FRAMES} 帧"
                )
                stream = sd.RawOutputStream(
                    samplerate=fmt["rate"],
                    channels=fmt["channels"],
                    dtype="int16",
                    blocksize=CHUNK_FRAMES,
                )
                stream.start()
                print("播放流已启动。")
            elif kind == "data":
                if stream is None:
                    print("播放流未初始化，跳过数据块。", file=sys.stderr)
                    continue
                try:
                    stream.write(payload)
                    chunk_count += 1
                    total_bytes += len(payload)
                    print(
                        f"写入数据块 #{chunk_count}：{len(payload)} 字节，队列约剩余：{q.qsize()}"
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
    gen_dir = DEFAULT_GEN_DIR
    if len(sys.argv) > 1:
        gen_dir = Path(sys.argv[1]).expanduser().resolve()

    if not gen_dir.exists() or not gen_dir.is_dir():
        print(f"目录不存在或不可用：{gen_dir}", file=sys.stderr)
        sys.exit(1)

    files = list_zero_shot_files(gen_dir)
    if not files:
        print(f"在目录中未找到匹配文件：{gen_dir}")
        return

    print(f"将按序播放 {len(files)} 个文件（异步读取与播放）…")

    q: queue.Queue = queue.Queue(maxsize=32)

    prod_thread = threading.Thread(target=producer, args=(gen_dir, q), daemon=True)
    cons_thread = threading.Thread(target=consumer, args=(q,), daemon=True)

    prod_thread.start()
    cons_thread.start()

    try:
        # 对称等待：先等消费者完成（播放到结束标记），再等生产者结束
        cons_thread.join()
        prod_thread.join()
    except KeyboardInterrupt:
        print("\n已中断播放。")
        # 发出结束标记以尽快让消费者退出（若当前 afplay 正在播放，会在当前片段结束后生效）
        try:
            q.put(None)
        except Exception:
            pass
        cons_thread.join()

    print("播放完成。")


if __name__ == "__main__":
    main()