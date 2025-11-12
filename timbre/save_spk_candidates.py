import os
import sys
import json

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
sys.path.append('third_party/Matcha-TTS')
from cosyvoice.cli.cosyvoice import CosyVoice2
from cosyvoice.utils.file_utils import load_wav


def main():
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
    json_path = os.path.join(repo_root, 'timbre', 'candidate_timbre.json')
    wav_dir = os.path.join(repo_root, 'timbre', 'converted_wav')

    with open(json_path, 'r', encoding='utf-8') as f:
        items = json.load(f)

    cosyvoice = CosyVoice2(
        'pretrained_models/CosyVoice2-0.5B',
        load_jit=False,
        load_trt=False,
        load_vllm=False,
        fp16=False,
    )

    total = 0
    success = 0
    failed = []

    for item in items:
        spk_id = item.get('spk_id')
        wav_name = item.get('wav')
        text = item.get('text')

        total += 1

        if not spk_id or not wav_name or not text:
            failed.append((spk_id or '<unknown>', 'missing_fields'))
            continue

        wav_path = wav_name if os.path.isabs(wav_name) else os.path.join(wav_dir, wav_name)
        if not os.path.exists(wav_path):
            failed.append((spk_id, f'wav_not_found: {wav_path}'))
            continue

        try:
            wav_16k = load_wav(wav_path, 16000)
            ok = cosyvoice.add_zero_shot_spk(text, wav_16k, spk_id)
            if ok:
                success += 1
                print(f'[OK] {spk_id}')
            else:
                failed.append((spk_id, 'add_zero_shot_spk_returned_false'))
        except Exception as e:
            failed.append((spk_id, f'exception: {e}'))

    print(f'Processed: {total}, Success: {success}, Failed: {len(failed)}')
    if failed:
        for spk_id, reason in failed:
            print(f'[FAIL] {spk_id}: {reason}')

    cosyvoice.save_spkinfo()
    print('Saved speaker info to model via cosyvoice.save_spkinfo()')


if __name__ == '__main__':
    main()