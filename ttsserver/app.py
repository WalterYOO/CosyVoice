import sys
import os
import asyncio
import time
import threading
import queue
import contextlib
import re
import unicodedata
import logging
from typing import Generator, List, Optional
from contextlib import asynccontextmanager

# 配置日志记录器
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Ensure third-party path is available as in examples
sys.path.append('third_party/Matcha-TTS')

from vllm import ModelRegistry
from cosyvoice.vllm.cosyvoice2 import CosyVoice2ForCausalLM
ModelRegistry.register_model("CosyVoice2ForCausalLM", CosyVoice2ForCausalLM)

from fastapi import FastAPI, Form, Request, WebSocket, WebSocketDisconnect
from fastapi.websockets import WebSocketState
from fastapi.responses import StreamingResponse, JSONResponse

import torchaudio

from cosyvoice.cli.cosyvoice import CosyVoice2

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.cosyvoice = _init_model()
    yield
    # teardown if needed

app = FastAPI(title="CosyVoice TTS Server", version="0.1.0", lifespan=lifespan)


def _init_model() -> CosyVoice2:
    model_dir = os.environ.get("COSYVOICE2_MODEL_DIR", "pretrained_models/CosyVoice2-0.5B")
    # Align example flags; disable jit/trt/vllm and fp16 for broad compatibility
    model = CosyVoice2(model_dir, load_jit=True, load_trt=True, load_vllm=True, fp16=True)
    try:
        warmup_text = "浪潮云是浪潮集团旗下的云计算品牌，提供公有云、私有云、混合云及行业云服务，涵盖计算、存储、大数据、AI等领域，广泛应用于政府、金融、医疗、制造等行业，助力数字化转型与智能升级。"
        spks = model.list_available_spks()
        spk_id = spks[0] if len(spks) > 0 else 'bella'
        for _ in model.inference_zero_shot(warmup_text, '', '', zero_shot_spk_id=spk_id, stream=False, text_frontend=True):
            break
    except Exception:
        pass
    return model


resampler = torchaudio.transforms.Resample(orig_freq=24000, new_freq=16000)


def seconds_to_srt_time(seconds: float) -> str:
    # 将秒数转换为SRT格式时间戳：00:00:05,123
    hours = int(seconds // 3600)
    minutes = int((seconds % 3600) // 60)
    secs = int(seconds % 60)
    millis = int((seconds % 1) * 1000)
    return f"{hours:02d}:{minutes:02d}:{secs:02d},{millis:03d}"

def is_pure_symbols(text: str) -> bool:
    """判断文本是否为纯符号（不含任何字母或数字）。

    - 用于过滤掉如 Markdown 分割线（例如 "---", "***", "___" 等）或其他仅由符号组成的片段。
    - 如果文本包含任意字母或数字（包括中文字符，Unicode 类别 L/N），则认为不是纯符号。
    """
    s = text.strip()
    if not s:
        return True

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


class StreamTextProcessor:
    """流式文本处理器，用于重组和拆句"""
    
    def __init__(self, min_sentence_length: int = 0):
        """
        初始化流式文本处理器
        
        Args:
            min_sentence_length: 最短句子长度，不长于这个长度的句子不会立即输出，等待与后续句子拼接
        """
        self.buffer = ""
        self.full_text = ""
        self.min_sentence_length = min_sentence_length
        self.pending_sentence = ""
    
    def add_text(self, text: str) -> None:
        """添加流式文本"""
        if text:
            self.buffer += text
            self.full_text += text
    
    def get_sentences(self) -> List[str]:
        """获取可处理的完整句子列表，基于参考代码实现的复杂流式文本组装分割功能"""
        sentences = []
        placeholder = "<<DOT_PLACEHOLDER>>"
        
        # 当前缓冲区文本就是buffer本身，无需join操作
        current_text = self.buffer
        
        # 使用与参考代码一致的规则进行切分：
        # - 统一换行符
        # - 行首编号的点号使用占位符避免切分
        # - 终止标点后可选引号一起作为句子结束
        
        # 统一换行
        norm = re.sub(r'(?:\r\n|\r|\n|\\r\\n|\\r|\\n)+', '\n', current_text)
        
        # 行首编号占位（用于 "1. " 这样的格式）
        norm = re.sub(r'(?m)(^[ \t#+]*\d+)\.(\s)', r'\1' + placeholder + r'\2', norm)
        
        # 行首编号且位于行尾（当前块末尾）的占位，避免将孤立的 "1. " 提前输出
        norm = re.sub(r'(?m)(^[ \t#+]*\d+)\.(?=$)', r'\1' + placeholder, norm)
        
        # 终止符正则表达式（含可选尾部引号）
        end_pattern = re.compile(r'.*?[\.。!！\?？;；:：](?:["\'"”’])?')
        
        # 遍历每一行：除最后一行外，未完成尾部直接作为句子输出；最后一行尾部进入缓冲
        lines = norm.split('\n')
        remainder_tail = ""
        
        for idx, line in enumerate(lines):
            last_idx = 0
            
            # 使用正则表达式查找句子结束位置
            for m in end_pattern.finditer(line):
                seg = m.group(0).replace(placeholder, '.').strip()
                if seg and not is_pure_symbols(seg):
                    # 处理最短句子长度控制
                    if self.min_sentence_length > 0:
                        # 如果有待处理的句子，先拼接
                        if self.pending_sentence:
                            seg = self.pending_sentence + " " + seg
                            self.pending_sentence = ""
                        
                        # 检查句子长度
                        if len(seg) > self.min_sentence_length:
                            sentences.append(seg)
                        else:
                            # 句子太短，存入待处理
                            self.pending_sentence = seg
                    else:
                        # 没有长度限制，直接添加
                        sentences.append(seg)
                last_idx = m.end()
            
            # 处理行尾部未完成的文本
            tail = line[last_idx:]
            if idx < len(lines) - 1:
                # 换行视为段落结束：直接输出该行尾部
                tail_out = tail.replace(placeholder, '.').strip()
                if tail_out and not is_pure_symbols(tail_out):
                    # 处理最短句子长度控制
                    if self.min_sentence_length > 0:
                        # 如果有待处理的句子，先拼接
                        if self.pending_sentence:
                            tail_out = self.pending_sentence + " " + tail_out
                            self.pending_sentence = ""
                        
                        # 检查句子长度
                        if len(tail_out) > self.min_sentence_length:
                            sentences.append(tail_out)
                        else:
                            # 句子太短，存入待处理
                            self.pending_sentence = tail_out
                    else:
                        # 没有长度限制，直接添加
                        sentences.append(tail_out)
            else:
                # 仅最后一行尾部进入缓冲，保留占位符以避免误切分
                remainder_tail = tail
        
        # 更新缓冲区，只保留最后一行未完成的尾部文本（保留占位符）
        self.buffer = remainder_tail
        
        return sentences
    
    def get_final_sentences(self) -> List[str]:
        """处理流式文字输入结束时，获取所有句子，包括缓冲区中的最后一部分"""
        # 1. 先调用get_sentences获取正常的sentences
        sentences = self.get_sentences()
        
        # 2. 处理待处理的句子
        if self.pending_sentence and not is_pure_symbols(self.pending_sentence):
            sentences.append(self.pending_sentence)
            self.pending_sentence = ""
        
        # 3. 处理buffer中剩余的内容，参考llm_tts_client.py中的逻辑
        if self.buffer.strip():
            # 还原行首编号占位符
            sentence = self.buffer.strip().replace('<<DOT_PLACEHOLDER>>', '.')
            if sentence and not is_pure_symbols(sentence):
                sentences.append(sentence)
        
        # 4. 返回最后获取的所有sentences
        return sentences
    
    def get_full_text(self) -> str:
        """获取所有已接收的文本"""
        return self.full_text
    
    def set_min_sentence_length(self, length: int) -> None:
        """
        设置最短句子长度
        
        Args:
            length: 最短句子长度，不长于这个长度的句子不会立即输出
        """
        if length < 0:
            raise ValueError("最短句子长度不能为负数")
        self.min_sentence_length = length
    
    def reset(self) -> None:
        """重置处理器"""
        self.buffer = ""
        self.full_text = ""
        self.pending_sentence = ""


def _pcm_stream_zero_shot(model: CosyVoice2, tts_text: str, zero_shot_spk_id: str, text_frontend: bool) -> Generator[bytes, None, None]:
    # Use stream=True to get incremental chunks
    for i in model.inference_zero_shot(tts_text, '', '', zero_shot_spk_id=zero_shot_spk_id, stream=True, text_frontend=text_frontend):
        # Resample to 16k as shown in bistream_example.py
        # Model output is a torch.Tensor with shape [1, samples]
        audio_24k = i['tts_speech']
        audio_16k = resampler(audio_24k)
        # Convert to 16-bit PCM bytes
        pcm = (audio_16k.numpy() * (2 ** 15)).astype('int16').tobytes()
        yield pcm


@app.post("/tts/zero_shot")
@app.get("/tts/zero_shot")
def tts_zero_shot(
    request: Request,
    tts_text: str = Form(...),
    zero_shot_spk_id: str = Form("bella"),
    text_frontend: bool = Form(True),
):
    try:
        model: CosyVoice2 = request.app.state.cosyvoice
        if model is None:
            raise RuntimeError("Model not initialized")
        stream = _pcm_stream_zero_shot(model, tts_text, zero_shot_spk_id, text_frontend)
        # Stream raw PCM; clients should know it's 16k mono, s16le
        return StreamingResponse(stream, media_type="application/octet-stream")
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.get("/health")
def health(request: Request):
    ok = getattr(request.app.state, "cosyvoice", None) is not None
    return {"ok": ok}


@app.get("/spks")
def list_spks(request: Request):
    try:
        model: CosyVoice2 = request.app.state.cosyvoice
        if model is None:
            raise RuntimeError("Model not initialized")
        spks = model.list_available_spks()
        return {"spks": spks}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


# WebSocket endpoint for zero-shot streaming PCM (16k s16le)
@app.websocket("/ws/spks")
async def ws_spks(websocket: WebSocket):
    await websocket.accept()
    
    model: CosyVoice2 = websocket.app.state.cosyvoice
    if model is None:
        await websocket.send_text("error: model not initialized")
        await websocket.close(code=1011)
        return
    
    try:
        # 连接建立后立即返回说话人列表
        spks = model.list_available_spks()
        await websocket.send_json({"type": "spks_list", "spks": spks})
        # 返回消息后立即关闭连接
        await websocket.close(code=1000)
    except Exception as e:
        with contextlib.suppress(Exception):
            await websocket.send_text(f"error: {str(e)}")
            await websocket.close(code=1011)


@app.websocket("/ws/tts/zero_shot")
async def ws_tts_zero_shot(websocket: WebSocket):
    await websocket.accept()

    model: CosyVoice2 = websocket.app.state.cosyvoice
    if model is None:
        await websocket.send_text("error: model not initialized")
        await websocket.close(code=1011)
        return

    # Thread-safe job queue for TTS requests from receiver -> synthesizer
    job_queue: queue.Queue = queue.Queue()
    # Async out queue for PCM chunks from synthesizer -> sender
    out_queue: asyncio.Queue = asyncio.Queue()

    stop_event = threading.Event()
    synth_active = threading.Event()
    loop = asyncio.get_running_loop()
    last_activity = time.monotonic()
    
    # 片段序号计数器
    segment_counter = 0
    # 累计音频长度（秒），用于计算时间戳
    total_audio_length = 0.0
    # 全局chunk计数器，用于跟踪所有音频块的序号
    global_chunk_counter = 0

    async def _safe_send_text(message: str):
        with contextlib.suppress(Exception):
            await websocket.send_text(message)
            
    async def _safe_send_json(data):
        with contextlib.suppress(Exception):
            await websocket.send_json(data)

    def synth_worker():
        nonlocal last_activity, segment_counter, total_audio_length, global_chunk_counter
        while not stop_event.is_set():
            try:
                job = job_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            if job is None:
                break

            synth_active.set()
            try:
                # 更新活动时间，开始处理该合成任务
                last_activity = time.monotonic()
                tts_text = job.get("tts_text", "")
                spk_id = job.get("zero_shot_spk_id", "bella")
                text_frontend = bool(job.get("text_frontend", True))
                
                # 记录当前segment的第一个chunk序号
                segment_first_chunk = global_chunk_counter
                # 初始化当前segment的音频长度（秒）
                segment_duration = 0.0

                # Generate stream and push PCM chunks to async out_queue
                for i in model.inference_zero_shot(tts_text, '', '', zero_shot_spk_id=spk_id, stream=True, text_frontend=text_frontend):
                    if stop_event.is_set():
                        break
                    audio_24k = i['tts_speech']

                    # 计算当前音频片段的长度（秒）
                    if len(audio_24k.shape) == 2:
                        segment_duration += audio_24k.shape[1] / 24000.0  # 使用原始采样率24000Hz
                    elif len(audio_24k.shape) == 1:
                        segment_duration += audio_24k.shape[0] / 24000.0  # 使用原始采样率24000Hz
                    
                    audio_16k = resampler(audio_24k)
                    pcm = (audio_16k.numpy() * (2 ** 15)).astype('int16').tobytes()

                    chunk_size = 4096
                    for off in range(0, len(pcm), chunk_size):
                        if stop_event.is_set():
                            break
                        loop.call_soon_threadsafe(out_queue.put_nowait, pcm[off: off + chunk_size])
                        # 每发送一个音频分片，刷新活动时间和更新全局chunk计数器
                        last_activity = time.monotonic()
                        global_chunk_counter += 1
                
                # 计算当前segment的最后一个chunk序号
                segment_last_chunk = global_chunk_counter - 1
                
                # 增加片段计数器
                segment_counter += 1
                
                # 计算当前片段的起止时间
                start_time = total_audio_length
                end_time = total_audio_length + segment_duration
                
                # 更新累计音频长度
                total_audio_length = end_time
                
                # 转换为SRT格式
                srt_start_time = seconds_to_srt_time(start_time)
                srt_end_time = seconds_to_srt_time(end_time)
                srt_timestamp = f"{srt_start_time} --> {srt_end_time}"
                
                # 构造包含片段标识、内容、序号和时间戳的消息
                segment_msg = {
                    "type": "segment_complete",
                    "spk_id": spk_id,
                    "segment_index": segment_counter,
                    "content": tts_text,
                    "timestamp": srt_timestamp,
                    "start_time": srt_start_time,
                    "end_time": srt_end_time,
                    "first_chunk_index": segment_first_chunk,
                    "last_chunk_index": segment_last_chunk
                }
                loop.call_soon_threadsafe(asyncio.create_task, _safe_send_json(segment_msg))
                
                # Notify client that current synthesis job has completed
                loop.call_soon_threadsafe(asyncio.create_task, _safe_send_text("synth_complete"))
                # 合成任务完成后也刷新活动时间
                last_activity = time.monotonic()
            except Exception as e:
                # Report synthesis error to client
                loop.call_soon_threadsafe(asyncio.create_task, _safe_send_text(f"error: {str(e)}"))
            finally:
                synth_active.clear()

    worker = threading.Thread(target=synth_worker, daemon=True)
    worker.start()

    async def sender_task():
        try:
            while True:
                chunk = await out_queue.get()
                if chunk is None:
                    break
                await websocket.send_bytes(chunk)
        except WebSocketDisconnect:
            # client closed; propagate stop
            stop_event.set()
            with contextlib.suppress(Exception):
                job_queue.put(None)
            with contextlib.suppress(Exception):
                await out_queue.put(None)
        except asyncio.CancelledError:
            # task cancelled during shutdown; exit gracefully
            return

    async def receiver_task():
        nonlocal last_activity
        while True:
            try:
                payload = await websocket.receive_json()
            except WebSocketDisconnect as e:
                logger.error(f"检测到WebSocket连接断开: {e}")
                stop_event.set()
                # 确保资源被正确清理
                try:
                    job_queue.put(None)
                except Exception as queue_err:
                    logger.error(f"清理任务队列时出错: {queue_err}")
                
                try:
                    await out_queue.put(None)
                except Exception as queue_err:
                    logger.error(f"清理输出队列时出错: {queue_err}")
                break
            except asyncio.CancelledError:
                # task cancelled during shutdown
                return

            last_activity = time.monotonic()
            msg_type = payload.get("type")
            if msg_type in ("heartbeat", "ping"):
                # Optional ACK to keepalive
                with contextlib.suppress(Exception):
                    await websocket.send_text("pong")
                continue
            
            if msg_type == "list_spks":
                # Handle request to list available speakers
                try:
                    spks = model.list_available_spks()
                    with contextlib.suppress(Exception):
                        await websocket.send_json({"type": "spks_list", "spks": spks})
                except Exception as e:
                    with contextlib.suppress(Exception):
                        await websocket.send_text(f"error: {str(e)}")
                continue

            # Backward-compatible: treat messages without type as TTS request
            tts_text = payload.get("tts_text", "")
            if not tts_text:
                # ignore empty tts
                continue

            job = {
                "tts_text": tts_text,
                "zero_shot_spk_id": payload.get("zero_shot_spk_id", "bella"),
                "text_frontend": bool(payload.get("text_frontend", True)),
            }
            try:
                job_queue.put_nowait(job)
            except queue.Full:
                with contextlib.suppress(Exception):
                    await websocket.send_text("error: job queue full")

        # Signal shutdown on disconnect
        stop_event.set()
        with contextlib.suppress(Exception):
            job_queue.put(None)
        with contextlib.suppress(Exception):
            await out_queue.put(None)

    async def watchdog_task():
        nonlocal last_activity
        try:
            while True:
                await asyncio.sleep(1)
                idle_for = time.monotonic() - last_activity
                # Close if no heartbeat or TTS messages for >10s and no active synthesis/outgoing
                if idle_for > 10 and job_queue.empty() and not synth_active.is_set() and out_queue.empty():
                    with contextlib.suppress(Exception):
                        await websocket.send_text("closing: idle timeout")
                    with contextlib.suppress(Exception):
                        await websocket.close(code=1000)
                    stop_event.set()
                    with contextlib.suppress(Exception):
                        job_queue.put(None)
                    with contextlib.suppress(Exception):
                        await out_queue.put(None)
                    break
        except asyncio.CancelledError:
            # watchdog cancelled during shutdown; exit quietly
            return

    receiver = asyncio.create_task(receiver_task())
    sender = asyncio.create_task(sender_task())
    watchdog = asyncio.create_task(watchdog_task())

    try:
        # Wait for any task to finish (disconnect or idle close), then clean up
        await asyncio.wait([receiver, sender, watchdog], return_when=asyncio.FIRST_COMPLETED)
    finally:
        stop_event.set()
        with contextlib.suppress(Exception):
            job_queue.put(None)
        with contextlib.suppress(Exception):
            await out_queue.put(None)
        with contextlib.suppress(Exception):
            await websocket.close()
        worker.join(timeout=1.0)
        for t in (receiver, sender, watchdog):
            if not t.done():
                t.cancel()
                with contextlib.suppress(Exception):
                    await t


@app.websocket("/ws/tts/zero_shot_bi")
async def ws_tts_zero_shot_bi(websocket: WebSocket):
    try:
        await websocket.accept()
        logger.info("WebSocket connection accepted")
    except Exception as e:
        logger.error(f"Failed to accept WebSocket connection: {e}")
        return

    model: CosyVoice2 = websocket.app.state.cosyvoice
    if model is None:
        await websocket.send_text("error: model not initialized")
        await websocket.close(code=1011)
        return

    # 线程安全的任务队列
    job_queue: queue.Queue = queue.Queue()
    # 异步输出队列
    out_queue: asyncio.Queue = asyncio.Queue()

    stop_event = threading.Event()
    synth_active = threading.Event()
    loop = asyncio.get_running_loop()
    last_activity = time.monotonic()
    
    # 默认配置
    config = {
        "spk_id": "cheng",  # 默认使用 cheng 作为说话人
        "text_frontend": True,
        "min_sentence_length": 8  # 默认最小句子长度为 8
    }
    
    # 流式文本处理器
    text_processor = StreamTextProcessor(min_sentence_length=config["min_sentence_length"])
    
    # 合成任务状态
    synthesis_completed = False
    # 片段序号计数器
    segment_counter = 0
    # 累计音频长度（秒），用于计算时间戳
    total_audio_length = 0.0
    # 全局chunk计数器，用于跟踪所有音频块的序号
    global_chunk_counter = 0

    async def _safe_send_text(message: str):
        with contextlib.suppress(Exception):
            await websocket.send_text(message)

    async def _safe_send_json(data):
        with contextlib.suppress(Exception):
            await websocket.send_json(data)

    def synth_worker():
        nonlocal last_activity, synthesis_completed
        nonlocal segment_counter, total_audio_length, global_chunk_counter
        while not stop_event.is_set():
            try:
                job = job_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            if job is None:
                break

            synth_active.set()
            try:
                # 更新活动时间
                last_activity = time.monotonic()
                tts_text = job.get("tts_text", "")
                spk_id = config["spk_id"]
                text_frontend = config["text_frontend"]
                is_final = job.get("is_final", False)

                # 生成音频流并推送到输出队列
                if tts_text:
                    # 记录当前segment的第一个chunk序号
                    segment_first_chunk = global_chunk_counter
                    # 初始化当前segment的音频长度（秒）
                    segment_duration = 0.0
                    logger.debug(f"待合成文本 tts_text: {tts_text}")
                    for i in model.inference_zero_shot(tts_text, '', '', zero_shot_spk_id=spk_id, stream=True, text_frontend=text_frontend):
                        if stop_event.is_set():
                            break
                        audio_24k = i['tts_speech']
                        # 计算当前音频片段的长度（秒）
                        if len(audio_24k.shape) == 2:
                            segment_duration += audio_24k.shape[1] / 24000.0  # 使用原始采样率24000Hz
                        elif len(audio_24k.shape) == 1:
                            segment_duration += audio_24k.shape[0] / 24000.0  # 使用原始采样率24000Hz
                        audio_16k = resampler(audio_24k)
                        pcm = (audio_16k.numpy() * (2 ** 15)).astype('int16').tobytes()
                        
                        chunk_size = 4096
                        for off in range(0, len(pcm), chunk_size):
                            if stop_event.is_set():
                                break
                            loop.call_soon_threadsafe(out_queue.put_nowait, pcm[off: off + chunk_size])
                            global_chunk_counter += 1
                            last_activity = time.monotonic()
                        
                    # 计算当前segment的最后一个chunk序号
                    segment_last_chunk = global_chunk_counter - 1

                    # 发送片段完成消息
                    # 增加片段计数器
                    segment_counter += 1
                    
                    # 计算当前片段的起止时间
                    start_time = total_audio_length
                    end_time = total_audio_length + segment_duration
                    
                    # 更新累计音频长度
                    total_audio_length = end_time
                    
                    # 转换为SRT格式
                    srt_start_time = seconds_to_srt_time(start_time)
                    srt_end_time = seconds_to_srt_time(end_time)
                    srt_timestamp = f"{srt_start_time} --> {srt_end_time}"
                    
                    # 构造包含片段标识、内容、序号和时间戳的消息
                    segment_msg = {
                        "type": "segment_complete",
                        "spk_id": spk_id,
                        "segment_index": segment_counter,
                        "content": tts_text,
                        "timestamp": srt_timestamp,
                        "start_time": srt_start_time,
                        "end_time": srt_end_time,
                        "first_chunk_index": segment_first_chunk,
                        "last_chunk_index": segment_last_chunk
                    }
                    loop.call_soon_threadsafe(asyncio.create_task, _safe_send_json(segment_msg))

                # 如果是最终合成，通知客户端
                if is_final:
                    synthesis_completed = True
                    loop.call_soon_threadsafe(asyncio.create_task, _safe_send_text("synth_complete"))
                last_activity = time.monotonic()
            except Exception as e:
                logger.error(f"合成线程发生错误: {str(e)}")
                loop.call_soon_threadsafe(asyncio.create_task, _safe_send_text(f"error: {str(e)}"))
            finally:
                synth_active.clear()

    worker = threading.Thread(target=synth_worker, daemon=True)
    worker.start()

    async def sender_task():
        try:
            while True:
                chunk = await out_queue.get()
                if chunk is None:
                    break
                await websocket.send_bytes(chunk)
        except WebSocketDisconnect:
            stop_event.set()
            with contextlib.suppress(Exception):
                job_queue.put(None)
            with contextlib.suppress(Exception):
                await out_queue.put(None)
        except asyncio.CancelledError:
            logger.info("任务被取消")
            return
        except Exception as e:
            logger.error(f"发送消息时发生未知错误: {type(e).__name__}: {e}")
            # 发生未知错误时也应该尝试清理资源
            stop_event.set()
            try:
                job_queue.put(None)
            except:
                pass
            try:
                await out_queue.put(None)
            except:
                pass

    async def receiver_task():
        nonlocal last_activity, synthesis_completed
        while True:
            try:
                # 全面检查WebSocket连接状态，使用更安全的方式检查连接
                if websocket.client_state not in (WebSocketState.CONNECTED, WebSocketState.CONNECTING):
                    logger.warning(f"WebSocket连接已关闭或状态异常: {websocket.client_state}，关闭任务")
                    break
                
                try:
                    payload = await websocket.receive_json()
                except RuntimeError as e:
                    # 捕获WebSocket未连接的RuntimeError
                    if 'not connected' in str(e).lower() or 'need to call "accept" first' in str(e):
                        logger.error(f"检测到WebSocket连接错误: {e}，关闭任务")
                        break
                    raise  # 重新抛出其他RuntimeError
            except WebSocketDisconnect as e:
                logger.error(f"检测到WebSocket连接断开: {e}")
                stop_event.set()
                # 确保资源被正确清理
                try:
                    job_queue.put(None)
                except Exception as queue_err:
                    logger.error(f"清理任务队列时出错: {queue_err}")
                
                try:
                    await out_queue.put(None)
                except Exception as queue_err:
                    logger.error(f"清理输出队列时出错: {queue_err}")
                break
            except asyncio.CancelledError:
                logger.info("任务被取消")
                return
            except Exception as e:
                logger.error(f"接收消息时发生未知错误: {type(e).__name__}: {e}")
                # 发生未知错误时也应该尝试清理资源
                stop_event.set()
                try:
                    job_queue.put(None)
                except:
                    pass
                try:
                    await out_queue.put(None)
                except:
                    pass
                break

            last_activity = time.monotonic()
            msg_type = payload.get("type")
            
            # 心跳处理
            if msg_type in ("heartbeat", "ping"):
                with contextlib.suppress(Exception):
                    await websocket.send_text("pong")
                continue
            
            # 说话人列表请求
            if msg_type == "list_spks":
                try:
                    spks = model.list_available_spks()
                    with contextlib.suppress(Exception):
                        await websocket.send_json({"type": "spks_list", "spks": spks})
                except Exception as e:
                    with contextlib.suppress(Exception):
                        await websocket.send_text(f"error: {str(e)}")
                continue
            
            # 配置更新
            if msg_type == "config":
                new_spk_id = payload.get("spk_id")
                new_text_frontend = payload.get("text_frontend")
                new_min_sentence_length = payload.get("min_sentence_length")
                
                if new_spk_id is not None:
                    config["spk_id"] = new_spk_id
                if new_text_frontend is not None:
                    config["text_frontend"] = bool(new_text_frontend)
                if new_min_sentence_length is not None:
                    try:
                        min_length = int(new_min_sentence_length)
                        if min_length >= 0:
                            config["min_sentence_length"] = min_length
                            text_processor.set_min_sentence_length(min_length)
                    except (ValueError, TypeError):
                        pass  # 忽略无效的min_sentence_length值
                
                with contextlib.suppress(Exception):
                    await websocket.send_json({"type": "config_updated", "config": config})
                continue
            
            # 流式文本输入
            if msg_type == "text":
                text = payload.get("text", "")
                if text:
                    text_processor.add_text(text)
                    # 尝试获取完整句子并处理
                    sentences = text_processor.get_sentences()
                    for sentence in sentences:
                        logger.debug(f"sentence: {sentence}")
                        job = {
                            "tts_text": sentence,
                            "is_final": False
                        }
                        try:
                            job_queue.put_nowait(job)
                        except queue.Full:
                            with contextlib.suppress(Exception):
                                await websocket.send_text("error: job queue full")
                continue
            
            # 结束标记
            if msg_type == "end":
                # 检查是否有未处理的文本
                remaining_text = text_processor.get_final_sentences()
                logger.debug(f"remaining_text: {remaining_text}")
                # 无论是否有剩余文本，都提交一个结束的job
                job = {
                    "tts_text": remaining_text,
                    "is_final": True
                }
                try:
                    job_queue.put_nowait(job)
                except queue.Full:
                    with contextlib.suppress(Exception):
                        await websocket.send_text("error: job queue full")
                continue

        # 断开连接时的清理
        stop_event.set()
        with contextlib.suppress(Exception):
            job_queue.put(None)
        with contextlib.suppress(Exception):
            await out_queue.put(None)

    async def watchdog_task():
        nonlocal last_activity
        try:
            while True:
                await asyncio.sleep(1)
                idle_for = time.monotonic() - last_activity
                # 如果空闲时间超过10秒且没有活动的合成任务，关闭连接
                if idle_for > 10 and job_queue.empty() and not synth_active.is_set() and out_queue.empty():
                    with contextlib.suppress(Exception):
                        await websocket.send_text("closing: idle timeout")
                    with contextlib.suppress(Exception):
                        await websocket.close(code=1000)
                    stop_event.set()
                    with contextlib.suppress(Exception):
                        job_queue.put(None)
                    with contextlib.suppress(Exception):
                        await out_queue.put(None)
                    break
        except asyncio.CancelledError:
            return

    # 创建并启动任务
    try:
        receiver = asyncio.create_task(receiver_task())
        sender = asyncio.create_task(sender_task())
        watchdog = asyncio.create_task(watchdog_task())
    except Exception as e:
        logger.error(f"Error creating tasks: {e}")
        stop_event.set()
        await websocket.close(code=1011)
        return

    try:
        # 等待任一任务完成
        await asyncio.wait([receiver, sender, watchdog], return_when=asyncio.FIRST_COMPLETED)
    finally:
        # 清理资源
        stop_event.set()
        with contextlib.suppress(Exception):
            job_queue.put(None)
        with contextlib.suppress(Exception):
            await out_queue.put(None)
        with contextlib.suppress(Exception):
            await websocket.close()
        worker.join(timeout=1.0)
        for t in (receiver, sender, watchdog):
            if not t.done():
                t.cancel()
                with contextlib.suppress(Exception):
                    await t

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))