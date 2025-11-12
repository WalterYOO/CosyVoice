#!/bin/bash

# 输出汇总文件名
REPORT="LUFS_分析汇总.txt"
> "$REPORT"  # 清空旧报告

FILEDIR=converted_wav

# 待分析的音频文件列表（和之前转换脚本一致）
FILES=(
    "蔡徐坤_16k.wav"
    "姜文_16k.wav"
    "流萤_16k.wav"
    "派蒙_16k.wav"
    "纳西妲_16k.wav"
    "钟离_16k.wav"
    "胡桃_16k.wav"
    "影视飓风-Tim_16k.wav"
    "新闻播报男_16k.wav"
    "新闻播报女_16k.wav"
    "舌尖上的中国_16k.wav"
    "Donald J. Trump_16k.wav"
)

# 批量分析
for file in "${FILES[@]}"; do
    if [ ! -f "$FILEDIR/$file" ]; then
        echo "警告：文件 '$FILEDIR/$file' 不存在，跳过..." >> "$REPORT"
        continue
    fi

    echo "========================================" >> "$REPORT"
    echo "文件：$file" >> "$REPORT"
    echo "----------------------------------------" >> "$REPORT"

    # 计算 LUFS 并提取核心数据
    ffmpeg -i "$FILEDIR/$file" -af "ebur128" -f null /dev/null 2>&1 | \
        grep -A 10 "Summary" >> "$REPORT"

    echo "" >> "$REPORT"  # 空行分隔
done

echo "LUFS 分析完成！汇总报告保存在：$REPORT"