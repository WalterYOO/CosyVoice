import argparse
import requests
import wave


def stream_tts_to_wav(url: str, text: str, spk_id: str, outfile: str, text_frontend: bool = True, chunk_size: int = 4096):
    data = {
        "tts_text": text,
        "zero_shot_spk_id": spk_id,
        "text_frontend": str(text_frontend).lower(),
    }

    with requests.post(url, data=data, stream=True) as r:
        r.raise_for_status()
        with wave.open(outfile, "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)  # s16le
            wf.setframerate(16000)
            for chunk in r.iter_content(chunk_size=chunk_size):
                if chunk:
                    wf.writeframes(chunk)


def main():
    parser = argparse.ArgumentParser(description="Client for /tts/zero_shot streaming endpoint")
    parser.add_argument("--host", default="127.0.0.1", help="Server host")
    parser.add_argument("--port", type=int, default=8000, help="Server port")
    parser.add_argument("--text", required=True, help="Text to synthesize")
    parser.add_argument("--spk-id", default="bella", help="Zero-shot speaker ID")
    parser.add_argument("--outfile", default="tts.wav", help="Output WAV file path")
    parser.add_argument("--no-text-frontend", action="store_true", help="Disable text frontend normalization")
    args = parser.parse_args()

    url = f"http://{args.host}:{args.port}/tts/zero_shot"
    text_frontend = not args.no_text_frontend

    try:
        stream_tts_to_wav(url, args.text, args.spk_id, args.outfile, text_frontend=text_frontend)
        print(f"Saved WAV to {args.outfile}")
    except requests.HTTPError as e:
        print(f"HTTP error: {e}")
    except requests.RequestException as e:
        print(f"Request error: {e}")
    except Exception as e:
        print(f"Unexpected error: {e}")


if __name__ == "__main__":
    main()