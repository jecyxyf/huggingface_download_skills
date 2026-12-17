# Hugging Face 模型下载技能 0.0.2

用迅雷 SDK 下载公开的 Hugging Face 模型。支持仓库、量化目录、单个文件和多任务下载。安装、参数和异常处理见[技能说明](.agents/skills/huggingface-download/SKILL.md)。

- 默认每块 128 MiB，同时下载最多 20 个文件，每文件最多 20 路，整批共享 100 MB/s。完成一块就补一块。
- 清单与下载地址查询可走代理。模型数据直连官方节点，macOS 默认逐连接检查有线网卡 `en0`。Linux 和 Windows 使用系统路由，无法强制绑定有线网卡。
- 下载持续低速时试用同一官方域名的其他节点。可向 Google 公共 DNS 查询该域名。不会修改系统网络设置或 FlClash。
- 每 30 秒刷新终端和本地 HTML 进度表。重新运行同一命令会复核分块并续传。0.0.1 的未完成分块需重下。
- 比对网络接收和 SDK 写入的每个分块，再按官方校验值核验整文件，保存后重读复核。整批通过才清理缓存，请为文件和缓存预留空间。

在技能目录中安装 `requirements.txt`，设置 `XUNLEI_API_KEY` 后运行下列命令。

```bash
cd .agents/skills/huggingface-download
.venv/bin/python scripts/download.py "HUGGING_FACE_URL" "SAVE_DIRECTORY"
```

## English

Download public Hugging Face model repositories, directories, or individual files with the Xunlei SDK. See the [skill guide](.agents/skills/huggingface-download/SKILL.md) for setup and options. Install the requirements in a virtual environment and supply `XUNLEI_API_KEY` through the environment or a local, untracked `.env.local`.

- The scheduler fills up to 20 slots per file across up to 20 files, using 128 MiB blocks and a shared SDK limit of 100 MB/s.
- Metadata may use a proxy. Model bytes use direct connections to official hosts. On macOS each data socket is checked against the selected Ethernet interface, which defaults to `en0`. Linux and Windows use OS routing without Ethernet binding.
- Sustained low speeds trigger a trial of other addresses for the same official hostname. The downloader may query Google Public DNS for that hostname. It leaves system networking and FlClash unchanged.
- Terminal and local HTML reports refresh every 30 seconds. Repeat the same command to resume verified blocks. Partial blocks from 0.0.1 must be downloaded again.
- Each SDK block is compared with the bytes received over TLS. The downloader checks the assembled file against its official digest, reads it back after saving, and clears the batch cache only after verification. Allow space for both blocks and final files.

Run the offline tests from the skill directory with `python3 -m unittest discover -s tests`.
