#!/usr/bin/env python3
"""
通过大模型生成文本，并使用 WebSocket 接口调用 /ws/tts/zero_shot，实现边合成边播放的 TTS 客户端。

用法示例：
  python ttsclient/llm_tts_client.py --prompt "你好，你是谁？" --spk-id bella --host 127.0.0.1 --port 8000

说明：
  - 依赖 sounddevice（PortAudio/CoreAudio）：
      brew install portaudio  # 如需
      pip install sounddevice
  - 按与服务约定格式播放：1ch / 16kHz / 16-bit PCM。
  - 依赖 websockets 和 requests 库：
      pip install websockets requests
"""

import argparse
import json
import queue
import sys
import threading
import time
import asyncio
import random
from typing import Optional, Union, List
import requests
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


def process_tts_segment(uri: str, segment_text: str, spk_id: str, text_frontend: bool, q: queue.Queue):
    """处理单个文本片段的TTS转换"""
    async def _process():
        try:
            async with websockets.connect(uri, max_size=None) as websocket:
                payload = {
                    "tts_text": segment_text,
                    "zero_shot_spk_id": spk_id,
                    "text_frontend": text_frontend,
                }
                await websocket.send(json.dumps(payload))

                try:
                    while True:
                        msg = await websocket.recv()
                        if isinstance(msg, bytes):
                            q.put(("data", msg))
                        else:
                            if msg.startswith("error:"):
                                raise RuntimeError(msg)
                except websockets.exceptions.ConnectionClosedOK:
                    pass
        except Exception as e:
            print(f"TTS处理错误：{e}", file=sys.stderr)
    
    # 运行异步函数
    asyncio.run(_process())

def throttle_on_queue(q: queue.Queue, high_ratio: float = 0.8, resume_ratio: float = 0.7, sleep_secs: float = 0.05):
    """当音频队列占用超过高水位时，暂缓发起新的TTS请求，直到降到低水位以下。"""
    maxsize = getattr(q, "maxsize", 0) or 0
    if maxsize <= 0:
        # 无上限（或未设置）的队列不做节流
        return
    high = max(1, int(maxsize * high_ratio))
    resume = max(0, int(maxsize * resume_ratio))
    if q.qsize() >= high:
        print(f"音频队列接近满载：{q.qsize()}/{maxsize} ≥ {high}/{maxsize}，暂停新的TTS请求…")
        print(f"等待队列降至 {resume}/{maxsize}（< {int(resume_ratio*100)}%）以下再继续。")
        while q.qsize() >= resume:
            time.sleep(sleep_secs)
        print(f"队列已降至 {q.qsize()}/{maxsize}（< {int(resume_ratio*100)}%）以下，继续TTS请求。")


def producer_zero_shot_ws(
    q: queue.Queue,
    host: str,
    port: int,
    text_queue: queue.Queue,
    spk_id: Union[str, List[str]] = "bella",
    text_frontend: bool = True,
):
    """建立一次 /ws/tts/zero_shot WebSocket 连接，复用进行多次TTS请求，将原始 PCM 数据分块入队。"""
    uri = f"ws://{host}:{port}/ws/tts/zero_shot"

    # 先发送格式信息给消费者
    fmt = {"channels": 1, "sampwidth": 2, "rate": 16000}
    q.put(("format", fmt))

    # 确保spk_id是字符串格式
    current_spk_id = spk_id[0] if isinstance(spk_id, list) and spk_id else spk_id
    print(f"等待LLM生成文本并播放… (初始spk_id={current_spk_id})")

    async def _run_persistent():
        nonlocal current_spk_id
        try:
            async with websockets.connect(uri, max_size=None) as websocket:
                # 心跳维持连接，避免片段间隙导致服务端超时断开
                async def heartbeat():
                    try:
                        while True:
                            await asyncio.sleep(5.0)
                            try:
                                await websocket.send(json.dumps({"type": "heartbeat"}))
                            except Exception:
                                return
                    except Exception:
                        return

                hb = asyncio.create_task(heartbeat())
                while True:
                    # 从文本队列获取文本片段（线程队列 → 异步）
                    try:
                        item = await asyncio.to_thread(text_queue.get, True, 0.1)
                    except queue.Empty:
                        await asyncio.sleep(0.05)
                        continue

                    if item is None:
                        break

                    kind, text = item
                    if kind == "end":
                        break

                    slices = split_text_into_slices(text)
                    # 过滤掉纯符号片段（例如 Markdown 的分割线等）
                    slices = [seg for seg in slices if not is_pure_symbols(seg)]
                    if not slices:
                        print("输入文本为空、仅包含符号或无法分片。", file=sys.stderr)
                        continue

                    print(f"按 {len(slices)} 个片段逐片合成并播放…")

                    for i, seg in enumerate(slices, start=1):
                        # 从spk_ids中随机选择一个与当前说话人不同的说话人ID
                        if isinstance(spk_id, list) and len(spk_id) > 1:
                            # 创建一个排除当前说话人的可选列表
                            available_spk_ids = [spk for spk in spk_id if spk != current_spk_id]
                            # 如果有其他可选的说话人ID
                            if available_spk_ids:
                                new_spk_id = random.choice(available_spk_ids)
                                current_spk_id = new_spk_id
                                print(f"随机切换到新的说话人ID: {new_spk_id}")

                        preview = seg.replace("\n", " ")
                        if len(preview) > 80:
                            preview = preview[:80] + "…"
                        print(f"片段 {i}/{len(slices)}：{preview}")

                        # 节流：队列q占用超过上限的60%时，暂停直到降至50%以下
                        await asyncio.to_thread(throttle_on_queue, q, 0.6, 0.5, 0.05)

                        # 发送本片段的TTS请求
                        payload = {
                            "tts_text": seg,
                            "zero_shot_spk_id": current_spk_id,
                            "text_frontend": text_frontend,
                        }
                        await websocket.send(json.dumps(payload))

                        # 接收音频字节，直到片段结束
                        while True:
                            try:
                                msg = await websocket.recv()
                            except websockets.exceptions.ConnectionClosedOK:
                                # 连接被服务器正常关闭
                                raise

                            if isinstance(msg, bytes):
                                # 原始PCM数据块
                                q.put(("data", msg))
                            else:
                                # 文本消息：错误或结束标记
                                if isinstance(msg, str):
                                    if msg.startswith("error:"):
                                        raise RuntimeError(msg)
                                    if msg == "pong":
                                        continue
                                    low = msg.strip().lower()
                                    if low in ("synth_complete", "end", "done", "close"):
                                        break
                                    # 兼容JSON事件格式（如 outputs_end）
                                    try:
                                        obj = json.loads(msg)
                                        if isinstance(obj, dict) and obj.get("event") in ("outputs_end", "end", "done"):
                                            break
                                    except json.JSONDecodeError:
                                        # 其他文本消息忽略
                                        pass
                try:
                    hb.cancel()
                except Exception:
                    pass
        except Exception as e:
            print(f"生产者错误：{e}", file=sys.stderr)
        finally:
            print("网络音频拉取完成。")
            q.put(("end", None))

    # 启动异步持久连接处理
    asyncio.run(_run_persistent())


def consumer(q: queue.Queue):
    """从队列消费音频数据，使用 sounddevice 原始流持续播放。"""
    stream = None
    fmt: Optional[dict] = None
    chunk_count = 0
    total_bytes = 0

    try:
        while True:
            try:
                item = q.get(timeout=1)
            except queue.Empty:
                continue
                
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
                            f"写入数据块 #{chunk_count}：累计 {total_bytes} 字节，队列约剩余：{q.qsize()}/{q.maxsize}"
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


def llm_stream_consumer(prompt: str, text_queue: queue.Queue, llm_host: str, llm_port: int, llm_model: str, llm_output_path: str = None):
    """消费大模型的流式输出，并将完整的句子放入文本队列。

    参数：
      - llm_host/llm_port：大模型服务地址
      - llm_model：使用的模型名称
    """
    url = f"http://{llm_host}:{llm_port}/v1/chat/completions"
    
    headers = {
        "accept": "application/json",
        "Content-Type": "application/json"
    }
    
    data = {
        "model": llm_model,
        "messages": [
            {"role": "user", "content": prompt}
        ],
        "stream": True,
        "chat_template_kwargs": {
            "enable_thinking": False
        }
    }
    
    sentence_buffer = ""
    
    try:
        # 使用requests发送流式请求
        response = requests.post(url, headers=headers, json=data, stream=True)
        
        # 检查响应状态
        if response.status_code != 200:
            print(f"LLM API请求失败，状态码: {response.status_code}", file=sys.stderr)
            text_queue.put(("end", None))
            return
            
        # 处理流式响应
        for line in response.iter_lines():
            if line:
                line = line.decode('utf-8').strip()
                
                # 处理SSE格式的数据
                if line.startswith("data: "):
                    data_str = line[6:]  # 移除 "data: " 前缀
                    
                    # 如果是结束标记，则跳出循环
                    if data_str.strip() == "[DONE]":
                        break
                        
                    try:
                        data_json = json.loads(data_str)
                        
                        # 提取内容
                        if "choices" in data_json and len(data_json["choices"]) > 0:
                            delta = data_json["choices"][0].get("delta", {})
                            content = delta.get("content", "")
                            
                            if content:
                                # 累积内容到缓冲
                                sentence_buffer += content
                                # 记录LLM输出到文件
                                if llm_output_path:
                                    with open(llm_output_path, 'a', encoding='utf-8') as f:
                                        f.write(content)

                                # 使用与 split_text_into_slices 一致的规则进行切分：
                                # - 统一换行符
                                # - 行首编号 "^[ \t#+]*\d+\.\s" 的点号使用占位符避免切分
                                # - 终止标点后可选引号一起作为句子结束
                                import re as _re
                                placeholder = "<<DOT_PLACEHOLDER>>"
                                # 统一换行
                                norm = _re.sub(r'(?:\r\n|\r|\n|\\r\\n|\\r|\\n)+', '\n', sentence_buffer)
                                # 行首编号占位
                                norm = _re.sub(r'(?m)(^[ \t#+]*\d+)\.(\s)', r'\1' + placeholder + r'\2', norm)
                                # 行首编号且位于行尾（当前块末尾）的占位，避免将孤立的 "1." 提前输出
                                norm = _re.sub(r'(?m)(^[ \t#+]*\d+)\.(?=$)', r'\1' + placeholder, norm)
                                # 终止符（含可选尾部引号）
                                _pat = _re.compile(r'.*?[\.。!！\?？;；:：](?:["\'”’])?')

                                # 遍历每一行：除最后一行外，未完成尾部直接作为句子输出；最后一行尾部进入缓冲
                                lines = norm.split('\n')
                                remainder_tail = ""
                                for idx, _line in enumerate(lines):
                                    last_idx = 0
                                    for m in _pat.finditer(_line):
                                        seg = m.group(0).replace(placeholder, '.').strip()
                                        if seg:
                                            print(f"LLM生成句子: {seg}")
                                            text_queue.put(("text", seg))
                                        last_idx = m.end()

                                    tail = _line[last_idx:]
                                    if idx < len(lines) - 1:
                                        # 换行视为段落结束：直接输出该行尾部
                                        tail_out = tail.replace(placeholder, '.').strip()
                                        if tail_out:
                                            print(f"LLM生成句子: {tail_out}")
                                            text_queue.put(("text", tail_out))
                                    else:
                                        # 仅最后一行尾部进入缓冲，保留占位符以避免误切分
                                        remainder_tail = tail

                                # 更新缓冲为最后一行未完成的尾部文本（保留占位符）
                                sentence_buffer = remainder_tail
                    except json.JSONDecodeError:
                        # 忽略无法解析的行
                        continue
                        
        # 处理最后可能剩余的文本（还原行首编号占位符）
        if sentence_buffer.strip():
            sentence = sentence_buffer.strip().replace('<<DOT_PLACEHOLDER>>', '.')
            if sentence:
                print(f"LLM生成句子: {sentence}")
                text_queue.put(("text", sentence))

    except Exception as e:
        print(f"调用LLM API时出错: {e}", file=sys.stderr)
    finally:
        # 发送结束信号
        text_queue.put(("end", None))


def main():
    parser = argparse.ArgumentParser(description="LLM + WebSocket 客户端，用于流式生成文本并通过TTS播放")
    parser.add_argument("--prompt", required=True, help="发送给大模型的提示文本")
    parser.add_argument("--spk-id", default="bella", help="zero-shot 说话人ID (支持逗号分隔的多个说话人ID)")
    parser.add_argument("--host", default="127.0.0.1", help="TTS服务主机")
    parser.add_argument("--port", type=int, default=8000, help="TTS服务端口")
    parser.add_argument("--no-text-frontend", action="store_true", help="禁用文本前处理")
    parser.add_argument("--llm-host", default="100.105.0.38", help="LLM服务主机")
    parser.add_argument("--llm-port", type=int, default=8001, help="LLM服务端口")
    parser.add_argument("--llm-model", default="Qwen3-8B-FP8", help="LLM模型名称")
    parser.add_argument("--llm-output-path", default="", help="LLM输出记录文件路径，默认为空（不记录）")
    args = parser.parse_args()

    # 处理逗号分隔的说话人ID列表
    spk_ids = [spk.strip() for spk in args.spk_id.split(',')] if ',' in args.spk_id else args.spk_id

    # 创建队列
    audio_q: queue.Queue = queue.Queue(maxsize=256)
    text_q: queue.Queue = queue.Queue(maxsize=1024)

    # 启动消费者线程（播放音频）
    cons_thread = threading.Thread(target=consumer, args=(audio_q,), daemon=True)
    cons_thread.start()

    # 启动生产者线程（处理TTS）
    producer_thread = threading.Thread(target=producer_zero_shot_ws, args=(
        audio_q,
        args.host,
        args.port,
        text_q,
        spk_ids,
        not args.no_text_frontend,
    ), daemon=True)
    producer_thread.start()

    # 启动LLM消费者线程（获取LLM输出）
    llm_thread = threading.Thread(
        target=llm_stream_consumer,
        args=(args.prompt, text_q, args.llm_host, args.llm_port, args.llm_model, args.llm_output_path if args.llm_output_path else None),
        daemon=True
    )
    llm_thread.start()

    try:
        # 等待LLM线程结束
        llm_thread.join()
        
        # 等待生产者线程结束
        producer_thread.join()
        
        # 等待消费者线程结束
        cons_thread.join()
    except KeyboardInterrupt:
        print("\n已中断播放。")

    print("播放完成。")


if __name__ == "__main__":
    main()