#!/usr/bin/env python3
"""
通过大模型生成文本，并使用 WebSocket 接口调用 /ws/tts/zero_shot_bi，实现双向流式 TTS 客户端。

用法示例：
  python ttsclient/llm_direct_tts_client.py --prompt "你好，你是谁？" --spk-id bella --host 127.0.0.1 --port 8000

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
import logging
import queue
import random
import sys
import threading
import time
import asyncio
from typing import Optional, Union, List
import requests
import websockets

# 配置日志记录器
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    stream=sys.stdout
)
logger = logging.getLogger('llm_direct_tts_client')


def producer_zero_shot_ws(
    q: queue.Queue,
    host: str,
    port: int,
    text_queue: queue.Queue,
    spk_id: Union[str, List[str]] = "bella",
    text_frontend: bool = True,
):
    """通过双向WebSocket接口/ws/tts/zero_shot_bi接收音频数据并放入队列
    
    直接将收到的文字传递给服务端，不需要做分段、判断纯符号等工作
    保留队列缓冲控制，并在等待期间缓存文字，待可发送时一次性发出
    """
    uri = f"ws://{host}:{port}/ws/tts/zero_shot_bi"

    # 先发送格式信息给消费者
    fmt = {"channels": 1, "sampwidth": 2, "rate": 16000}
    q.put(("format", fmt))

    logger.info(f"等待LLM生成文本并播放… (spk_id={spk_id})")

    async def _run_persistent():
        try:
            async with websockets.connect(uri, max_size=None) as ws:
                # 心跳任务
                async def heartbeat():
                    try:
                        while True:
                            await asyncio.sleep(2.0)
                            await ws.send(json.dumps({"type": "heartbeat"}))
                    except Exception:
                        return
                
                hb = asyncio.create_task(heartbeat())
                
                # 确保spk_id是字符串格式
                current_spk_id = spk_id[0] if isinstance(spk_id, list) and spk_id else spk_id
                
                # 更新配置
                await ws.send(json.dumps({
                    "type": "config",
                    "spk_id": current_spk_id,
                    "text_frontend": text_frontend
                }))
                
                try:
                    while True:
                        # 从文本队列获取文本（线程队列 → 异步）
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
                        
                        # 直接发送收到的文字，不需要分段处理
                        if text:
                            logger.debug(f"发送文本片段: {text}")
                            await ws.send(json.dumps({"type": "text", "text": text}))
                        
                        # 检查是否有响应（音频或文本）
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
                                    pass
                                elif msg.startswith("closing:"):
                                    pass
                                else:
                                    # 尝试解析JSON消息
                                    try:
                                        json_data = json.loads(msg)
                                        # 处理segment_complete消息
                                        if json_data.get('type') == 'segment_complete':
                                            logger.debug(f"接收到片段完成通知: [{json_data.get('segment_index')}/{json_data.get('first_chunk_index')}/{json_data.get('last_chunk_index')}] {json_data.get('content')} {json_data.get('timestamp')}")
                                            # 从spk_ids中随机选择一个与当前说话人不同的说话人ID
                                            if isinstance(spk_id, list) and len(spk_id) > 1:
                                                # 创建一个排除当前说话人的可选列表
                                                available_spk_ids = [spk for spk in spk_id if spk != current_spk_id]
                                                # 如果有其他可选的说话人ID
                                                if available_spk_ids:
                                                    new_spk_id = random.choice(available_spk_ids)
                                                    current_spk_id = new_spk_id
                                                    logger.info(f"随机切换到新的说话人ID: {new_spk_id}")
                                                    # 发送config消息更新说话人
                                                    await ws.send(json.dumps({
                                                        "type": "config",
                                                        "spk_id": new_spk_id,
                                                        "text_frontend": text_frontend
                                                    }))
                                                else:
                                                    logger.info(f"没有其他可用的说话人ID可切换")
                                    except json.JSONDecodeError:
                                        logger.warning(f"接收到未知文本消息: {msg}")
                        except asyncio.TimeoutError:
                            # 超时，继续下一个文本片段
                            pass
                    
                    # 发送结束标记
                    logger.info("发送结束标记...")
                    await ws.send(json.dumps({"type": "end"}))
                    
                    # 等待最终合成完成
                    logger.info("等待最终合成完成...")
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
                                    logger.info("收到最终合成完成通知")
                                    synth_complete = True
                                    break
                                elif msg.startswith("closing:"):
                                    logger.info(f"连接关闭: {msg}")
                                    break
                                else:
                                    # 尝试解析JSON消息
                                    try:
                                        json_data = json.loads(msg)
                                        # 处理segment_complete消息
                                        if json_data.get('type') == 'segment_complete':
                                            logger.debug(f"接收到片段完成通知: [{json_data.get('segment_index')}/{json_data.get('first_chunk_index')}/{json_data.get('last_chunk_index')}] {json_data.get('content')} {json_data.get('timestamp')}")
                                            # 从spk_ids中随机选择一个与当前说话人不同的说话人ID
                                            if isinstance(spk_id, list) and len(spk_id) > 1:
                                                # 创建一个排除当前说话人的可选列表
                                                available_spk_ids = [spk for spk in spk_id if spk != current_spk_id]
                                                # 如果有其他可选的说话人ID
                                                if available_spk_ids:
                                                    new_spk_id = random.choice(available_spk_ids)
                                                    current_spk_id = new_spk_id
                                                    logger.info(f"随机切换到新的说话人ID: {new_spk_id}")
                                                    # 发送config消息更新说话人
                                                    await ws.send(json.dumps({
                                                        "type": "config",
                                                        "spk_id": new_spk_id,
                                                        "text_frontend": text_frontend
                                                    }))
                                                else:
                                                    logger.info(f"没有其他可用的说话人ID可切换")
                                    except json.JSONDecodeError:
                                        logger.warning(f"接收到未知文本消息: {msg}")
                        except asyncio.TimeoutError:
                            logger.warning("等待超时，假设合成已完成")
                            break
                    
                except websockets.exceptions.ConnectionClosedOK:
                    logger.info("连接正常关闭")
                finally:
                    # 取消心跳任务
                    hb.cancel()
                    try:
                        await hb
                    except asyncio.CancelledError:
                        pass
        except Exception as e:
            logger.error(f"生产者错误：{e}")
        finally:
            logger.info("网络音频拉取完成。")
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

            if kind == "format":
                fmt = payload
                if fmt is None or fmt.get("sampwidth") != 2:
                    logger.error("暂仅支持 16-bit PCM WAV。")
                    sys.exit(1)
                try:
                    import sounddevice as sd
                except ImportError:
                    logger.error(
                        "缺少 sounddevice，请安装：pip install sounddevice"
                    )
                    sys.exit(1)
                logger.info(
                    f"初始化播放流：{fmt['channels']} 通道，{fmt['rate']} Hz，16-bit PCM"
                )
                stream = sd.RawOutputStream(
                    samplerate=fmt["rate"],
                    channels=fmt["channels"],
                    dtype="int16",
                )
                stream.start()
                logger.info("播放流已启动。")
            elif kind == "data":
                if stream is None or fmt is None:
                    logger.warning("播放流未初始化，跳过数据块。")
                    continue
                try:
                    stream.write(payload)
                    chunk_count += 1
                    total_bytes += len(payload)
                    if chunk_count % 10 == 0:
                        logger.debug(
                            f"写入数据块 #{chunk_count}：累计 {total_bytes} 字节，队列约剩余：{q.qsize()}/{q.maxsize}"
                        )
                except Exception as e:
                    logger.error(f"写入播放设备失败：{e}")
            elif kind == "end":
                logger.info(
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
    """消费大模型的流式输出，并直接将收到的文字放入文本队列。

    不再需要把文字流组装成句子，直接把收到的文字传递给producer_zero_shot_ws
    
    参数：
      - llm_host/llm_port：大模型服务地址
      - llm_model：使用的模型名称
    """
    logger.info(f"LLM生成器已启动")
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
    
    try:
        # 使用requests发送流式请求
        response = requests.post(url, headers=headers, json=data, stream=True)
        
        # 检查响应状态
        if response.status_code != 200:
            logger.error(f"LLM API请求失败，状态码: {response.status_code}")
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
                                # 直接将收到的文字放入队列，不再组装句子
                                logger.debug(f"LLM生成文本片段: {content}")
                                text_queue.put(("text", content))
                                
                                # 记录LLM输出到文件
                                if llm_output_path:
                                    with open(llm_output_path, 'a', encoding='utf-8') as f:
                                        f.write(content)
                    except json.JSONDecodeError:
                        # 忽略无法解析的行
                        continue
                         
    except Exception as e:
        logger.error(f"调用LLM API时出错: {e}")
    finally:
        # 发送结束信号
        text_queue.put(("end", None))


def main():
    parser = argparse.ArgumentParser(description="LLM + 双向WebSocket客户端，用于流式生成文本并通过TTS播放")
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
    audio_q: queue.Queue = queue.Queue()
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
        logger.info("\n已中断播放。")

    logger.info("播放完成。")


if __name__ == "__main__":
    main()