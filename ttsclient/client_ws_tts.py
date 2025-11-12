import argparse
import asyncio
import json
import wave
import websockets
from typing import Optional


async def tts_ws_client(
    uri: str, 
    text: str, 
    outfile: str, 
    reqid: Optional[str] = None,
    speed_ratio: str = "0",
    format: str = "pcm",
    model_type: str = "big_model",
    zero_shot_spk: bool = False,
    prompt_text: Optional[str] = None
):
    """
    使用/ws/tts接口合成语音并保存到文件
    
    Args:
        uri: WebSocket服务器地址
        text: 要合成的文本
        outfile: 输出文件路径
        reqid: 请求ID
        speed_ratio: 速度比例
        format: 音频格式 (pcm, mp3等)
        model_type: 模型类型 (big_model, small_model)
        zero_shot_spk: 是否使用零样本说话人
        prompt_text: 提示文本（用于零样本）
    """
    async with websockets.connect(uri, max_size=None) as ws:
        # 发送配置消息
        config_message = {
            "event": "config",
            "data": {
                "audio": {
                    "voice_type": {
                        "clone": {
                            "prompt_text": prompt_text
                        } if prompt_text else None,
                        "zero_shot_spk": zero_shot_spk
                    },
                    "speed_ratio": speed_ratio,
                    "explicit_language": "zh",
                    "model_type": model_type,
                    "format": format
                },
                "request": {
                    "reqid": reqid or "default_reqid",
                    "text": text
                }
            }
        }
        
        await ws.send(json.dumps(config_message))
        
        # 发送推理消息
        inference_message = {
            "event": "stream" if format == "pcm" else "noStream",
            "data": config_message["data"]
        }
        
        await ws.send(json.dumps(inference_message))
        
        # 根据格式确定采样率
        sample_rate = 16000 if format == "pcm" else 24000
        
        # 保存音频数据
        with wave.open(outfile, "wb") as wf:
            wf.setnchannels(1)  # 单声道
            wf.setsampwidth(2)  # 16位
            wf.setframerate(sample_rate)
            
            audio_started = False
            
            try:
                while True:
                    msg = await ws.recv()
                    
                    if isinstance(msg, bytes):
                        if not audio_started:
                            print("开始接收音频数据...")
                            audio_started = True
                        wf.writeframes(msg)
                    else:
                        response = json.loads(msg)
                        event = response.get("event")
                        
                        if event == "outputs_start":
                            print("服务器开始生成音频...")
                        elif event == "outputs_end":
                            print("音频生成完成")
                            break
                        elif event == "pong":
                            # 忽略pong消息
                            pass
                        elif response.get("code") == "500":
                            raise RuntimeError(f"服务器错误: {response.get('message')}")
                        else:
                            print(f"收到消息: {msg}")
                            
            except websockets.exceptions.ConnectionClosedOK:
                print("连接正常关闭")
            except Exception as e:
                print(f"接收数据时出错: {e}")


def main():
    parser = argparse.ArgumentParser(description="WebSocket client for /ws/tts endpoint")
    parser.add_argument("--host", default="127.0.0.1", help="Server host")
    parser.add_argument("--port", type=int, default=18000, help="Server port")
    parser.add_argument("--text", required=True, help="Text to synthesize")
    parser.add_argument("--outfile", default="tts_output.wav", help="Output WAV file path")
    parser.add_argument("--reqid", default=None, help="Request ID")
    parser.add_argument("--speed-ratio", default="0", help="Speed ratio")
    parser.add_argument("--format", default="pcm", help="Audio format (pcm, mp3)")
    parser.add_argument("--model-type", default="big_model", help="Model type (big_model, small_model)")
    parser.add_argument("--zero-shot", action="store_true", help="Use zero-shot speaker")
    parser.add_argument("--prompt-text", default=None, help="Prompt text for zero-shot")
    
    args = parser.parse_args()
    
    uri = f"ws://{args.host}:{args.port}/ws/tts"
    
    try:
        asyncio.run(tts_ws_client(
            uri=uri,
            text=args.text,
            outfile=args.outfile,
            reqid=args.reqid,
            speed_ratio=args.speed_ratio,
            format=args.format,
            model_type=args.model_type,
            zero_shot_spk=args.zero_shot,
            prompt_text=args.prompt_text
        ))
        print(f"Saved WAV to {args.outfile}")
    except Exception as e:
        print(f"Error: {e}")


if __name__ == "__main__":
    main()