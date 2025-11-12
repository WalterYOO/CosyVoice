import sys
import os
import asyncio
import time
import threading
import queue
import contextlib
from typing import Generator
from contextlib import asynccontextmanager

# Ensure third-party path is available as in examples
sys.path.append('third_party/Matcha-TTS')

from vllm import ModelRegistry
from cosyvoice.vllm.cosyvoice2 import CosyVoice2ForCausalLM
ModelRegistry.register_model("CosyVoice2ForCausalLM", CosyVoice2ForCausalLM)

from fastapi import FastAPI, Form, Request, WebSocket, WebSocketDisconnect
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

    async def _safe_send_text(message: str):
        with contextlib.suppress(Exception):
            await websocket.send_text(message)

    def synth_worker():
        nonlocal last_activity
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

                # Generate stream and push PCM chunks to async out_queue
                for i in model.inference_zero_shot(tts_text, '', '', zero_shot_spk_id=spk_id, stream=True, text_frontend=text_frontend):
                    if stop_event.is_set():
                        break
                    audio_24k = i['tts_speech']
                    audio_16k = resampler(audio_24k)
                    pcm = (audio_16k.numpy() * (2 ** 15)).astype('int16').tobytes()

                    chunk_size = 4096
                    for off in range(0, len(pcm), chunk_size):
                        if stop_event.is_set():
                            break
                        loop.call_soon_threadsafe(out_queue.put_nowait, pcm[off: off + chunk_size])
                        # 每发送一个音频分片，刷新活动时间
                        last_activity = time.monotonic()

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
            except WebSocketDisconnect:
                stop_event.set()
                with contextlib.suppress(Exception):
                    job_queue.put(None)
                with contextlib.suppress(Exception):
                    await out_queue.put(None)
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


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))