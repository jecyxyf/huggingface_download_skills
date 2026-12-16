---
name: huggingface-download
description: 使用迅雷 SDK 分块下载公开的 Hugging Face 模型仓库、子目录或文件。支持有线直连、断点续传、SHA-256 校验和每 30 秒进度汇报。
---

# Hugging Face 模型下载

1. 根据用户给的网址和保存目录确定范围。仓库网址选择整个仓库，`tree` 网址选择子目录，`blob` 或 `resolve` 网址选择单文件。网址带 `show_file_info` 且指向 `00001-of-NNNNN` 这类分片时，下载完整模型用量化目录的 `tree` 网址。
2. 按实际文件清单确认数量和容量，使用固定提交版本。确认目标盘有空间存放分块缓存和校验时合并出的文件。
3. 在技能目录运行脚本。macOS 默认把 Hugging Face 的清单、分发地址和分块请求都绑定到 `en0`。用户指定其他有线网口时传 `--direct-interface`。对外请求禁用代理，直连失败时报告错误和缓存位置。
4. 用迅雷 SDK 分块下载。默认最多同时下载 20 个原文件，每个原文件最多 20 条源站连接。小文件自动减少连接，整批共享 100 MB/s 上限。SDK 通过本机回环地址接收分块，分块服务直连源站。用同一网址和保存目录续传，缓存放在 `.cache/downloads/`。

## 启动

需要 Python 3.9+、curl 7.71+ 和迅雷开放平台 API Key。macOS 和 Linux 使用以下命令。Windows 用 `python -m venv .venv` 创建环境，并用 `.\.venv\Scripts\python.exe` 调用脚本。Linux 和 Windows 由系统路由决定网口。

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python scripts/download.py "HUGGING_FACE_URL" "SAVE_DIRECTORY"
```

把 API Key 放入 `XUNLEI_API_KEY` 环境变量，或按 `.env.example` 格式写入未跟踪的 `.env.local`。同批增加任务时追加 `--task "OTHER_URL" "OTHER_DIRECTORY"`。需要逐文件显示进度时加 `--per-file`。

## 进度汇报

每 30 秒用一张表汇报全部下载任务，在表上写时间和时区。逐文件模式下一片一行。速度取该文件最近一轮的平均速度，按该速度估算剩余时间。连接数填当前实际下载连接数，等候或校验时 ETA 填 `—`。

| 下载任务 | 文件大小 | 进度 | 速度 | 线程数 | 预计剩余 | 状态 |
|---|---:|---:|---:|---:|---:|---|
| 模型、目录或文件名 | GB | % | MB/s | 连接数 | 小时、分钟 | 等待、下载中、校验中、已完成 |

## 下载验收

1. 下载前记录固定版本的文件名、大小和校验值，供下载后核对。
2. 分块完成后检查每块大小并按顺序合并。GGUF 等大文件用固定版本给出的 SHA-256 做整文件校验，通过后写入保存目录。
3. 核对保存目录的文件名、数量、大小和逐文件校验记录。脚本显示「校验完成」后，汇报最终状态和保存位置。校验失败时给出文件名和原因。
