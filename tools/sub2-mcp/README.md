# Sub2 MCP 2.1 · Windows x64

把原来的 Local Media 和 Sub2 工具放在同一个 `sub2` 入口。解压整个目录，保留 `_internal`，不要单独移动 exe。无需安装 Python、FFmpeg、语音识别模型或登录上游账号。

## 接入

在解压目录打开 PowerShell，以下命令只打印配置，不改现有文件。`--root` 换成允许读取的真实目录，可以重复；省略时允许本地磁盘上的受支持媒体。

```powershell
.\sub2-mcp.exe --print-config codex --root "D:\Videos"
.\sub2-mcp.exe --print-config claude --root "D:\Videos"
```

Codex：用输出的 `[mcp_servers.sub2]` 替换旧 `sub2` 配置，停用重复的 `local_media`，再重启客户端。Claude Code：将 `mcpServers.sub2` 合入项目 `.mcp.json`，只提供画面、元数据及已授权的非声音工具。不需要同时注册远程 URL 和本地程序。

1. **只用本地媒体**：生成配置时加 `--local-only`。不读提供商配置、不连接工具网关。模型仍会收到你选择返回到会话的画面和声音。
2. **自动跟随**：Codex 启动 MCP 时读取 `CODEX_HOME/config.toml`（或用户目录 `.codex/config.toml`）中当前 `model_provider` 及配置文件指定的 profile。只接受 `https://sub.klno.top` 或 `https://cn.sub.klno.top`，可带 `/v1`。使用该 provider 的 `env_key` 或 `experimental_bearer_token`；若 `env_key` 不是 `SUB2API_API_KEY`，在 `env_vars` 中加入其变量名。不会读取 `auth.json` 或执行取凭证命令。Claude 模式仅在 `ANTHROPIC_BASE_URL` 匹配上述地址时使用对应的 `ANTHROPIC_AUTH_TOKEN` 或 `ANTHROPIC_API_KEY`，冲突时不选。
3. **指定网关**：生成配置时加 `--gateway https://your-host.example/v1`，或向 MCP 进程提供 `SUB2API_BASE_URL`。此时仅用同一进程的 `SUB2API_API_KEY`，优先于自动跟随。只接受 HTTPS；隔离测试可用带端口的 `http://127.0.0.1`。不要把密钥写进参数或 URL。

切换 Key、端点、profile 或修改环境变量后重启 MCP/客户端；MCP 握手不包含临时 CLI 或项目级 provider 覆盖，检测到文件绑定变化时旧进程停止远端调用。如果网关没有启用工具或目录不可用，仍然可以本地读取。

### 远端工具走哪个账号？

- **默认跟随对话**：用同一把网关 Key 发起 Codex 对话和 MCP 调用。MCP 2.1 从当前调用读取线程和轮次标识，网关据此匹配这轮 Responses 实际调度的账号。启动时尚未发起对话，目录先列出分组中已启用的功能；调用时还要核验当前账号的权限与官方目录。没有匹配记录会拒绝，不取最近使用的账号，也不尝试其他账号。
- **固定上游**：管理员在「分组管理 → 工具上游」选本组的一个账号，不影响模型调度。适合需要持续编辑同一份文档、站点或使用同一音色的分组，也适合不提供 Codex 轮次标识的客户端（如 Claude Code）。绑定失效时不自动换号。
- **配置功能**：管理员在「账号管理 → Codex 工具」单选或多选保存。旧账号须保存后才开放；新建合格直连 OAuth 账号默认启用本版全部已支持功能。修改后重连 MCP 刷新目录。资源按网关用户和上游账号成员隔离，换上游后不能接着读原账号的资源。

## 直接在对话里试

- 「先只看 `D:\Videos\demo.mp4` 的画面，给我找场景切换点。」→ `get_metadata` 本地读取一次，再用 `video_view`。默认不带音轨。`modalities: []` 只读元数据；细节用 `crop`，静态画面用 `deduplicate: "similar"`，找细微差异时关掉去重。
- 「听一下视频第 2–6 秒有没有噪音。」→ `audio_read` 取视频音轨或独立音频。也可在 `video_view` 选择 `["frames","audio"]`。仅把实际媒体块放进当前对话，没有额外模型推理或转录；模型不支持时不会补听。
- 「明确使用官方视频工具看这个 MP4 的前 3 秒。」→ 有授权时 `video_view` 多出 `engine: "official"`。上传前请求客户端确认，**即使只选几秒也会上传完整 MP4/WebM**（最多 32 MiB）到网关及所绑定的上游账号，上游可能保留文件。非交互客户端默认拒绝，不自动切换。仅在事先同意上传某一专用目录时，才使用 `--root 目录 --allow-video-upload`。本地路径和文件名不作为上传参数发送。沿用同一 `source_ref` 时复用临时文件，网关默认 15 分钟过期。官方模式不支持本地裁剪、去重、精确宽高或音质转换。
- 「列出我通过网关创建的资源。」→ `list_my_resources`。根据上游账号配置和官方目录，另可提供 Space、文本 Pages、Sites 项目元数据及声音工具，不列出上游账号的历史资源。新建或编辑会产生真实的远端操作；结果不明时不要自动重试。隔离仅适用于经网关访问，不能阻止上游账号本人查看。声音工具与官方视频工具使用上游服务，不代表免费或不计额度。

本地每页最多 12 张常规图或 48 张小图，音频最多 30 秒。续页复制 `next_cursor` 为 `cursor`，其他参数不变；游标一次有效。音频为 16-bit WAV，`audio_profile` 可选 `preview`（16 kHz 单声道）、`standard`（默认 24 kHz 单声道）、`stereo`（48 kHz 双声道，建议只听短段）。重采样不能恢复原始文件中没有的细节。

官方视频分页保留能识别的帧时间与音轨区间；仅当同一分页链中的音频区间、格式和内容都相同时才省略重复音频，记作 `omitted_duplicate_audio`。没有可靠时间标记时不猜测，也不会擅自跳到下一页。

`media_bytes` / `process_media_bytes` 是本次与本进程累计返回的图像、音频块序列化字节（含 Base64），不是模型 token、整段上下文、实际流量或剩余额度。默认 64 MiB 起提醒，可通过 `--warn-mib 32` 提前。不会自动清历史，也不能保证重连不超限。

## 从源码验证

Windows x64 Python 3.13 干净虚拟环境，进入源码目录（压缩包中为 `src`）。安装 `requirements.txt` 后执行 `python -B -m unittest discover -s tests`、`python -B build.py`。构建输出在虚拟环境的同级新目录下。`tests/codex_loopback.py --codex <codex.exe> --exe <sub2-mcp.exe>` 使用隔离的临时配置、合成媒体和本机 Responses 替身，不需要真实上游。依赖及许可见 `licenses`。
