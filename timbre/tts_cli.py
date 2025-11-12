import sys
import argparse
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'third_party/Matcha-TTS'))

import re
from cosyvoice.cli.cosyvoice import CosyVoice2
import torchaudio

def main():
    # 解析命令行参数
    parser = argparse.ArgumentParser(description='TTS 命令行工具')
    parser.add_argument('--spk-id', required=True, help='说话人 ID')
    parser.add_argument('--text', required=True, help='要合成的文本')
    parser.add_argument('--output', required=True, help='输出音频文件路径')
    parser.add_argument('--model-path', default='pretrained_models/CosyVoice2-0.5B', help='模型路径')
    parser.add_argument('--sample-rate', type=int, default=16000, help='输出音频采样率')
    
    args = parser.parse_args()
    
    # 初始化模型
    print(f"正在加载模型: {args.model_path}")
    cosyvoice = CosyVoice2(args.model_path, load_jit=False, load_trt=False, load_vllm=False, fp16=True)
    
    # 创建重采样器
    resampler = torchaudio.transforms.Resample(
        orig_freq=24000,
        new_freq=args.sample_rate
    )
    
    # 确保输出目录存在
    output_dir = os.path.dirname(args.output)
    if output_dir and not os.path.exists(output_dir):
        os.makedirs(output_dir)
    
    # 执行 TTS 推理
    print(f"正在进行 TTS 推理，说话人: {args.spk_id}")
    print(f"文本: {args.text}")
    
    # 使用 zero-shot 推理，设置 stream=False
    import torch
    collected_audio = []
    
    print("正在收集所有语音结果...")
    for i, result in enumerate(cosyvoice.inference_zero_shot(args.text, '', '', zero_shot_spk_id=args.spk_id, stream=False)):
        # 收集每个生成的音频数据
        audio_segment = result['tts_speech']
        collected_audio.append(audio_segment)
        print(f"已收集第 {i+1} 段语音")
    
    if collected_audio:
        # 合并所有音频段
        merged_audio = torch.cat(collected_audio, dim=1)  # 假设音频是 [1, T] 格式
        
        # 重采样并保存
        resampled_audio = resampler(merged_audio)
        torchaudio.save(args.output, resampled_audio, args.sample_rate)
        print(f"所有语音已合并并保存到: {args.output}")
    else:
        print("TTS 推理失败，没有生成音频数据")
        sys.exit(1)

if __name__ == "__main__":
    main()