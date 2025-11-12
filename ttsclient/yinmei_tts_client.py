import argparse
import requests
import wave


def stream_tts_to_wav(url: str, text: str, outfile: str, chunk_size: int = 4096):
    """
    从 yinmei tts 服务获取音频流并保存为 WAV 文件
    
    Args:
        url: TTS 服务的 URL
        text: 要合成的文本
        outfile: 输出的 WAV 文件路径
        chunk_size: 流式传输的块大小
    """
    data = {
        "text": text,
        "speed": 1,
        "spkid": "纳西妲",
        "stream": True,
    }

    with requests.post(url, json=data, stream=True) as r:
        r.raise_for_status()
        with wave.open(outfile, "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)  # s16le
            wf.setframerate(24000)
            for chunk in r.iter_content(chunk_size=chunk_size):
                if chunk:
                    wf.writeframes(chunk)


def main():
    parser = argparse.ArgumentParser(description="Yinmei TTS 客户端")
    parser.add_argument("--host", default="100.105.0.38", help="服务器主机")
    parser.add_argument("--port", type=int, default=50001, help="服务器端口")
    parser.add_argument("--text", required=True, help="要合成的文本")
    parser.add_argument("--outfile", default="yinmei_tts.wav", help="输出 WAV 文件路径")
    args = parser.parse_args()

    url = f"http://{args.host}:{args.port}/tts"
    
    try:
        stream_tts_to_wav(url, args.text, args.outfile)
        print(f"音频已保存到 {args.outfile}")
    except requests.HTTPError as e:
        print(f"HTTP 错误: {e}")
    except requests.RequestException as e:
        print(f"请求错误: {e}")
    except Exception as e:
        print(f"意外错误: {e}")


if __name__ == "__main__":
    main()