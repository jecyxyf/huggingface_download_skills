# Hugging Face 模型下载技能

使用迅雷 SDK 分块下载公开模型。macOS 默认走 `en0` 有线直连，支持断点续传、每 30 秒进度汇报和 SHA-256 校验。[使用说明](.agents/skills/huggingface-download/SKILL.md)

默认最多并行 20 个文件，每个文件最多 20 条连接，整批共享 100 MB/s 上限。需要看每个分片的进度时加 `--per-file`。

## English

Download public Hugging Face models with the Xunlei SDK. The skill supports parallel byte ranges, resumable downloads, 30-second progress reports, and SHA-256 verification. On macOS the default interface is `en0`. [Setup and usage](.agents/skills/huggingface-download/SKILL.md#启动)
