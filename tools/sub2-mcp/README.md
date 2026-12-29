# Sub2 MCP 2.3 · Windows x64

把原来的 Local Media 和 Sub2 工具放在同一个 `sub2` 入口。解压整个目录，保留 `_internal`，不要单独移动 exe。无需安装 Python、FFmpeg、语音识别模型或登录上游账号。

## 接入

在解压目录打开 PowerShell，以下命令只打印配置，不改现有文件。`--root` 换成允许读取的真实目录，可以重复；省略时允许本地磁盘上的受支持媒体。

```powershell
.\sub2-mcp.exe --print-config codex --root "D:\Videos"
.\sub2-mcp.exe --print-config claude --root "D:\Videos"
```

Codex：用输出的 `[mcp_servers.sub2]` 替换旧 `sub2` 配置，停用重复的 `local_media`，再重启客户端。Claude Code：将 `mcpServers.sub2` 合入 MCP 设置。两端都能使用网关授权的 Sound、Space、Pages、Sites，不需要同时注册远程 URL 和本地程序。

1. **只用本地媒体**：生成配置时加 `--local-only`。不读提供商配置、不连接工具网关。模型仍会收到你选择返回到会话的画面和声音。
2. **自动跟随**：Codex 启动 MCP 时读取 `CODEX_HOME/config.toml`（或用户目录 `.codex/config.toml`）中当前 `model_provider` 及配置文件指定的 profile。只接受 `https://sub.klno.top` 或 `https://cn.sub.klno.top`，可带 `/v1`。使用该 provider 的 `env_key` 或 `experimental_bearer_token`；若 `env_key` 不是 `SUB2API_API_KEY`，在 `env_vars` 中加入其变量名。不会读取 `auth.json` 或执行取凭证命令。Claude Code 仅在 `ANTHROPIC_BASE_URL` 匹配上述地址时使用对应的 `ANTHROPIC_AUTH_TOKEN` 或 `ANTHROPIC_API_KEY`，冲突时不选。不会跨客户端借用凭证。
3. **手动连接**：在 MCP 进程环境中设置 `SUB2API_BASE_URL` 和 `SUB2API_API_KEY`，或用 `--gateway` 指定地址，`--key-env` 指定保存 Key 的环境变量名。手动优先，配置不完整不自动换 Key。只接受 HTTPS；隔离测试可用带端口的 `http://127.0.0.1`。不要把密钥写进参数、URL 或共享配置。

例如 Claude Code 的模型仍走原端点，只有工具使用 Sub2：先向 MCP 进程提供 `MY_SUB2_KEY` 环境变量，再用以下命令生成配置（只打印变量名）：

```powershell
.\sub2-mcp.exe --print-config claude --gateway https://sub.klno.top/v1 --key-env MY_SUB2_KEY
```

切换 Key、端点、profile 或修改环境变量后重启 MCP/客户端；MCP 握手不包含临时 CLI 或项目级 provider 覆盖，检测到文件绑定变化时旧进程停止远端调用。如果网关没有启用工具或目录不可用，仍然可以本地读取。

### 远端工具走哪个账号？

- **默认跟随对话**：用同一把网关 Key 发起 Codex 对话和 MCP 调用。MCP 2.1 从当前调用读取线程和轮次标识，网关据此匹配这轮 Responses 实际调度的账号。启动时尚未发起对话，目录先列出分组中已启用的功能；调用时还要核验当前账号的权限与官方目录。没有匹配记录会拒绝，不取最近使用的账号，也不尝试其他账号。
- **固定上游**：管理员在「分组管理 → 工具上游」选本组的一个账号，不影响模型调度。适合需要持续编辑同一份文档、站点或使用同一音色的分组，也适合不提供 Codex 轮次标识的客户端（如 Claude Code）。绑定失效时不自动换号。
- **配置功能**：管理员在「账号管理 → Codex 工具」单选或多选保存。旧账号须保存后才开放；新建合格直连 OAuth 账号默认启用本版全部已支持功能。修改后重连 MCP 刷新目录。资源按网关用户和上游账号成员隔离，换上游后不能接着读原账号的资源。

## 保存文件与模型收听

- `sound_generate_audio`、`sound_extend_audio`、`sound_get_audio_result` 每次收到声音都会保存到 `%USERPROFILE%\Music\Sub2`。可用 `--audio-dir "D:\已有目录"` 指定其他本地输出目录。随机文件名，不覆盖原件，不把目录发给网关。网关返回的原始 WAV 不重新编码；长音频每次保存一段（最长 60 秒），用同一 `task_id` 和 `part: next_part` 取下一段，不重新生成。`audio_files` 是实际保存路径，`save_error` 表示未完全保存。
- `--mode auto`（默认）：优先看客户端声明。没有声明时 Codex 默认原生，其他客户端默认文件模式。支持原生音频的客户端可用 `--mode native` 强制回传，任何客户端都可以用 `--mode file` 只回传文件信息。旧 `--mode claude` 等同 `file`。模式不决定远端工具授权或使用哪把 Key。
- 原生模式保存 Sound 的同时回传音频块；文件模式只回传路径和元数据。`audio_returned` 只表示向客户端发送了音频块，不保证选中的模型能听到。自定义客户端可在初始化 `capabilities.experimental` 或 `capabilities.extensions` 声明 `"top.klno.sub2/audio": {"native": true}`（或 `false`），这是 Sub2 扩展，不是 MCP 标准字段。
- 普通查看本地文件不复制原件。明确导出片段时，`audio_read` 或带音轨的 `video_view` 使用 `save_audio: true`。文件模式不直接听取本地音频；导出不是转录。查看官方视频的上传确认独立于导出选项。

## 直接在对话里试

- 「先只看 `D:\Videos\demo.mp4` 的画面，给我找场景切换点。」→ `get_metadata` 本地读取一次，再用 `video_view`。默认先看画面，不带音轨。`modalities: []` 只读元数据。复用同一 `source_ref`；文件替换后重新取元数据。
- 「听一下视频第 2–6 秒有没有噪音。」→ 原生模式用 `audio_read` 取视频音轨或独立音频。也可在 `video_view` 选择 `["frames","audio"]`。仅把实际媒体块放进当前对话，没有额外模型推理或转录；模型不支持时不会补听。
- 「明确使用官方视频工具看这个 MP4 的前 3 秒。」→ 有授权时 `video_view` 多出 `engine: "official"`。上传前请求客户端确认，**即使只选几秒也会上传完整 MP4/WebM**（最多 32 MiB）到网关及所绑定的上游账号，上游可能保留文件。非交互客户端默认拒绝，不自动切换。仅在事先同意上传某一专用目录时，才使用 `--root 目录 --allow-video-upload`。本地路径和文件名不作为上传参数发送。沿用同一 `source_ref` 时复用临时文件，网关默认 15 分钟过期。官方模式不支持本地裁剪、去重、精确宽高或音质转换。
- 「列出我通过网关创建的资源。」→ `list_my_resources`。根据上游账号配置和官方目录，另可提供 Space、文本 Pages、Sites 项目元数据及声音工具，不列出上游账号的历史资源。新建或编辑会产生真实的远端操作；结果不明时不要自动重试。隔离仅适用于经网关访问，不能阻止上游账号本人查看。声音工具与官方视频工具使用上游服务，不代表免费或不计额度。

### 概览和精看

本地默认纯画面概览按选定区间稀疏采样，最多检查 24 个候选画面（超过 36 秒最多 12 个），合并相似画面，优先保留变化较大的位置，最多返回 12 张。`change_windows_seconds` 只是建议复查的区间，不保证抓到所有转场。不会后台分析整部视频。指定 `fps`、分辨率、裁剪、音画联合读取或 `deduplicate: "off"` 时使用固定采样，不自动删帧。精看文字或细微动作时指定短时间窗和 `crop`（按原片显示坐标，先裁后缩），需要时提高 `fps`。每页最多 12 张常规图或 48 张小图，音频最多 30 秒。续页复制 `next_cursor` 为 `cursor`，其他参数不变；游标一次有效。

本地 `audio_format` 默认 `auto`。`audio_profile` 可选 `preview`（语音预听，16 kHz 单声道，1 秒起使用 AAC）、`standard`（默认 24 kHz 单声道，3 秒起使用 AAC）、`stereo`（48 kHz 双声道，默认 WAV）。短片段或自动编码不可用时返回 WAV；实际格式见 `audio_format`。可指定 `m4a` 压缩传输，精听或客户端不接受 M4A 时指定 `wav`。压缩是有损的，重采样不能恢复原片缺失的细节；模型端可能合并声道。官方模式和远端 Sound 结果不经过本地转码。

官方视频分页保留能识别的帧时间与音轨区间；仅当同一分页链中的音频区间、格式和内容都相同时才省略重复音频，记作 `omitted_duplicate_audio`。没有可靠时间标记时不猜测，也不会擅自跳到下一页。

`media_bytes` 是本次返回的图片、音频块序列化字节总数（含 Base64），分项为 `image_bytes` / `audio_bytes`。有可靠时间区间时，`decoded_audio_bytes_estimate` 按 24 kHz 单声道 PCM16 估算本次解码量。压缩减少传输量，不会降低同等时长的模型解码预算。MCP 看不到完整上下文，也不修改历史。默认累计回传达到 64 MiB 时只在 stderr 记录一次，不向模型反复发送提示；按当前进程内的 Codex 线程分别累计，缺少线程标识时按 MCP 会话累计。可用 `--warn-mib 32` 调整日志阈值。这不是网络实测、模型硬限制或计费额度。

## 从源码验证

Windows x64 Python 3.13 干净虚拟环境，进入源码目录（压缩包中为 `src`）。安装 `requirements.txt` 后执行 `python -B -m unittest discover -s tests`、`python -B build.py`。构建输出在虚拟环境的同级新目录下。`tests/codex_loopback.py --codex <codex.exe> --exe <sub2-mcp.exe>` 使用隔离的临时配置、合成媒体和本机 Responses 替身，不需要真实上游。依赖及许可见 `licenses`。
