# Spotify CPPlayer KMP SDK Provider

> 契约 `kmp-sdk-v1` · 原生包 `type: "native"` · 同时导出 JNI 与 C ABI v1

`cpmodule` 把 librespot 封装为 CPPlayer KMP 的标准原生音源。宿主不再调用
`nativeCallApi` 或本地 `/api/{method}`；所有业务都通过 `NativeSession` 的
Wire DTO 操作进入本库。

## 1. 导出符号

| 运行时 | 符号 |
|---|---|
| JVM 桌面 / Android | `Java_cp_player_sdk_jni_NativeSession_createNative` / `invokeNative` / `cancelNative` / `closeNative` |
| GraalVM Native Image | `cpp_abi_version` / `cpp_create` / `cpp_invoke` / `cpp_cancel` / `cpp_close` |

`cpp_abi_version()` 返回 `1`。句柄是进程内注册表 ID，不是裸指针；`cancel`
立即唤醒在途调用，`close` 等调用排空后释放会话。

## 2. 操作与能力

已实现：

| tag | 方法 | 能力 |
|---|---|---|
| 1 | capabilities | 无 |
| 2 / 3 / 4 / 5 | search / get / getMany / resolve | `tracks.*` |
| 10 | getLyrics | `lyrics.get` |
| 11..14 | 歌单搜索 / 详情 / 曲目 / 当前用户歌单 | `playlists.*` |
| 15 / 16 | 专辑搜索 / 详情 | `albums.*` |
| 17..20 | 艺人搜索 / 详情 / 热门曲目 / 专辑 | `artists.*` |
| 21 / 52 / 53 | 推荐曲目 / 私人 FM / 相似歌曲 | `recommendations.songs` / `personalFm` / `similarSongs` |
| 32 / 34 / 37 / 38 / 166 | 用户资料 / 关注艺人 / 喜欢列表（含分页）/ 收藏专辑 | `accounts.profile` / `follows` / `likes` / `likes.page` / `albums` |
| 116 | 相似艺人 | `artists.similar` |
| 59 | getCurrentAccount | `accounts.session` |
| 60 | authenticate | `auth.actions` |

未实现的 tag 返回 Wire 失败封套 `Unsupported`，不会伪造空数据。

## 3. 登录

Spotify Web API 不支持用设备码客户端做邮箱/密码登录，因此 Provider 实现宿主
标准二维码通道：

| 动作 | 行为 |
|---|---|
| `qr.key` | 生成随机流程 key |
| `qr.create` | 调用 Spotify Device Authorization，返回 `verification_uri_complete`，宿主渲染二维码 |
| `qr.check` | 轮询 token 端点；确认账号 ID 后返回 `cookie`（JSON 凭据）与 `status = 803`；无法确认身份时返回 `status = 422` 和失败原因 |
| `logout` | 清除当前会话凭据 |

`cookie` 是 `StoredCredential` 的 JSON：access token、refresh token、过期时间与
已确认的账号 ID、可选用户资料。宿主保存后在重建会话时通过 `credential` 传回，
`accounts.session` 可直接用账号 ID 完成校验。若 Web API 无法确认身份，插件会
尝试从用同一 token 建立的 Spotify 会话获取 canonical username。

QR 中途态（device code 及等待身份确认的临时凭据）放在进程级表里，因为宿主会为
同一 `ProviderContext` 按需开多个池化会话；`qr.create` 与 `qr.check` 可能落在
不同会话。

`NativeWireCodec` 为兼容 v1，把 `countryCode` 合并进 `auth` 的 `extraJson`，
不发送独立的第 13 个字段。Provider 从 `extraJson.countryCode` 读取。

## 4. 播放

Spotify CDN 音频必须由 librespot 解密，不能直接给出 CDN URL。`resolve` 返回：

```text
http://127.0.0.1:{port}/stream/{trackId}?quality={ogg96|ogg160|ogg320}
```

- 每个 `(trackId, quality)` 一个 `PlaybackSlot`，内含 librespot `Player` 与
  `StreamSink`；最多保留 4 个槽位。
- seek 落在已生成区或 1 MiB 背压窗口内时复用当前槽位；更远的 seek 会退役
  旧槽位并新建 `Player`。librespot 的 `Sink` 只在创建 `Player` 时绑定一次，
  复用同一 `Player` 会把旧位置仍在途的解码包写进新切片。
- `StreamSink` 把解码后的 S16 PCM 写成预分配 WAV 切片；`TrackStream` 按绝对
  字节偏移服务 HTTP Range，支持宿主 seek。
- 有 HTTP 读端时按 1 MiB 窗口背压；无读端时允许桌面本地化器先整轨下载。
- 尾部未写入的区间由预分配稀疏文件补零，`Content-Length` 始终等于
  `44 + durationMs * 176.4`（按 4 字节立体声帧向下取整）。
- 本地流服务器只绑定 `127.0.0.1`，关闭会话时停止并清理临时目录。

`resolve` 的 `format` 为 `WAV`，`bitrate` 为 PCM 44.1 kHz/16-bit/双声道
（1,411,200 bps），`actualQuality` 为请求的 Spotify Ogg 档位 key。

## 5. 设置与音质

`manifest.json` 声明：

| 设置 | 默认 | 说明 |
|---|---|---|
| `proxy` | 空 | Spotify Web API 与 librespot 会话使用的 HTTP(S) 代理 |
| `web_client_id` | 空 | 可选：自建 Spotify Developer App Client ID（配合 `web_client_secret` 用于公开搜索，避开公共 Client ID 429 限流） |
| `web_client_secret` | 空 | 可选：自建 Spotify Developer App Client Secret |
| `stream_port` | `0` | 0 为临时端口；固定端口仅适合单会话 |

| 业务 key | 宿主档位 | Spotify |
|---|---|---|
| `ogg96` | `standard` | 96 kbps Ogg |
| `ogg160` | `higher` | 160 kbps Ogg |
| `ogg320` | `exhigh` | 320 kbps Ogg |

更高档位由宿主按音质阶梯降级到 `ogg320`；Spotify/librespot 不提供无损流。

## 6. 构建与打包

```powershell
# Windows x64
cd cpmodule
.\scripts\build_desktop.ps1                  # 自动解析 Python；也可传 -Python <path>

# Android：每个 ABI 单独出包（entryPoint 必须指向包内精确路径）
bash scripts/build_android.sh "" Aurora-Nasa-1/Spotify-Premium-CPPlayer
```

`-Repo` 缺省为 `Aurora-Nasa-1/Spotify-Premium-CPPlayer`，仅影响清单里的
`updateUrl`。Unix 脚本可用 `PYTHON=/path/to/python3` 覆盖解释器。

产物在 `cpmodule/target/cp_out/`：

```text
cp-spotify-module-windows-0.1.1.zip
cp-spotify-module-android-arm64-v8a-0.1.1.zip
cp-spotify-module-android-armeabi-v7a-0.1.1.zip
cp-spotify-module-android-x86_64-0.1.1.zip
version-windows.json
version-android-<abi>.json
```

Windows 包内：

```text
manifest.json
cp_spotify.dll
```

Android 包内：

```text
manifest.json
lib/<abi>/libcp_spotify.so
```

清单关键字段：

```json
{
  "id": "cp.provider.spotify",
  "type": "native",
  "contract": "kmp-sdk-v1",
  "entryPoint": "cp_spotify.dll",
  "supportedAbis": ["x86_64"],
  "capabilities": ["tracks.search", "tracks.resolve", "auth.actions"],
  "settingsSchema": [],
  "qualityOptions": []
}
```

实际生成的清单包含完整能力、设置与音质表，见 `pack_module.py`。

## 7. 验证

```powershell
# 单元 + C ABI 冒烟（需要 MSVC 环境）
cmd /c "call <VS>\VC\Auxiliary\Build\vcvars64.bat && cargo test -p cp-spotify-module --lib --tests"

# 导出表
dumpbin /exports target/release/cp_spotify.dll
```

导出表应包含 4 个 `Java_cp_player_sdk_jni_NativeSession_*` 与 5 个 `cpp_*`。

## 8. 限制

- 需要 Spotify Premium；免费账号无法播放。
- 同一账号与官方 App/其他 Connect 设备会互踢，属 Spotify Connect 机制。
- 歌词来自 Spotify Mercury；无歌词时返回 `NotFound`，不伪造空行。
- 邮箱/手机号登录动作返回 `Unsupported`；使用二维码设备码流程。
- 使用 Spotify 私有播放协议存在 ToS 风险，仅建议个人使用。
- 代理仅支持 `http://` / `https://`；SOCKS 地址会被忽略，避免 Web API 与
  librespot 出现一半走代理、一半直连的分裂状态。
