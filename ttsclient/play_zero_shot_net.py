#!/usr/bin/env python3
"""
从 /tts/zero_shot 接口拉取音频流，并通过本地音频设备连续播放（边拉边播）。

用法示例：
  python ttsclient/play_zero_shot_net.py --text "你好，世界" --spk-id bella --host 127.0.0.1 --port 8000

说明：
  - 依赖 sounddevice（PortAudio/CoreAudio）：
      brew install portaudio  # 如需
      pip install sounddevice
  - 按与服务约定格式播放：1ch / 16kHz / 16-bit PCM。
"""

import argparse
import queue
import sys
import threading
from typing import Optional

import requests
import re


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


def producer_zero_shot(
    q: queue.Queue,
    host: str,
    port: int,
    text: str,
    spk_id: str = "bella",
    text_frontend: bool = True,
    chunk_size: int = 4096,
    timeout: int = 30,
):
    """按切片逐片调用 /tts/zero_shot，将原始 PCM 数据分块入队。"""
    url = f"http://{host}:{port}/tts/zero_shot"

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
        for i, seg in enumerate(tasks, start=1):
            preview = seg.replace("\n", " ")
            if len(preview) > 80:
                preview = preview[:80] + "…"
            print(f"片段 {i}/{len(tasks)}：{preview}")

            data = {
                "tts_text": seg,
                "zero_shot_spk_id": spk_id,
                "text_frontend": str(text_frontend).lower(),
            }

            with requests.post(url, data=data, stream=True, timeout=timeout) as r:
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
                if stream is None:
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
    parser = argparse.ArgumentParser(description="从 /tts/zero_shot 拉流并边播播放器")
    parser.add_argument("--text", required=True, help="要合成并播放的文本")
    parser.add_argument("--spk-id", default="bella", help="zero-shot 说话人ID")
    parser.add_argument("--host", default="127.0.0.1", help="服务主机")
    parser.add_argument("--port", type=int, default=8000, help="服务端口")
    parser.add_argument("--no-text-frontend", action="store_true", help="禁用文本前处理")
    parser.add_argument("--chunk-size", type=int, default=4096, help="网络拉流分块大小")
    parser.add_argument("--timeout", type=int, default=30, help="请求超时秒数")
    args = parser.parse_args()

    q: queue.Queue = queue.Queue(maxsize=64)
    cons_thread = threading.Thread(target=consumer, args=(q,), daemon=True)
    cons_thread.start()

    prod_thread = threading.Thread(
        target=producer_zero_shot,
        args=(
            q,
            args.host,
            args.port,
            args.text,
            args.spk_id,
            not args.no_text_frontend,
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