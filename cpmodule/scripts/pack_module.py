#!/usr/bin/env python3
"""CPPlayer KMP SDK v1 音源模块打包：staging 目录 + manifest.json → 可导入 zip。

用法示例：
    python pack_module.py --platform android --abi arm64-v8a --version 0.1.0 \
        --stage target/cp_stage --repo owner/repo --out target/cp_out
    python pack_module.py --platform windows --version 0.1.0 \
        --stage target/cp_stage --repo owner/repo --out target/cp_out

桌面端 staging 根下放 cp_spotify.dll / libcp_spotify.dylib / libcp_spotify.so。
Android 每个 ABI 单独出包：SDK v1 的 entryPoint 指向包内精确路径，
多 ABI 共用一个 entryPoint 会让非首个 ABI 的设备找不到库。
"""

from __future__ import annotations

import argparse
import json
import zipfile
from pathlib import Path

ENTRY = {
    "android": "libcp_spotify.so",
    "windows": "cp_spotify.dll",
    "macos": "libcp_spotify.dylib",
    "linux": "libcp_spotify.so",
}

ANDROID_ABIS = {"arm64-v8a", "armeabi-v7a", "x86_64"}

DEFAULT_ABI = {
    "windows": ["x86_64"],
    "macos": ["aarch64"],
    "linux": ["x86_64"],
}

DEFAULT_REPO = "Aurora-Nasa-1/Spotify-Premium-CPPlayer"

CAPABILITIES = [
    "tracks.search",
    "tracks.get",
    "tracks.getMany",
    "tracks.resolve",
    "lyrics.get",
    "playlists.search",
    "playlists.get",
    "playlists.tracks",
    "playlists.user",
    "albums.search",
    "albums.get",
    "artists.search",
    "artists.get",
    "artists.tracks",
    "artists.albums",
    "artists.similar",
    "recommendations.songs",
    "recommendations.personalFm",
    "recommendations.similarSongs",
    "accounts.profile",
    "accounts.follows",
    "accounts.likes",
    "accounts.likes.page",
    "accounts.albums",
    "accounts.session",
    "auth.actions",
]

SETTINGS_SCHEMA = [
    {
        "key": "proxy",
        "label": "HTTP proxy",
        "type": "string",
        "placeholder": "http://127.0.0.1:7890",
        "default": "",
        "description": "Optional HTTP(S) proxy used for Spotify Web API and librespot session traffic.",
    },
    {
        "key": "web_client_id",
        "label": "Custom Web API Client ID",
        "type": "string",
        "placeholder": "",
        "default": "",
        "description": "Optional Spotify Developer App Client ID (paired with Client Secret) used for search to avoid shared public client 429 rate limits.",
    },
    {
        "key": "web_client_secret",
        "label": "Custom Web API Client Secret",
        "type": "password",
        "placeholder": "",
        "default": "",
        "description": "Optional Spotify Developer App Client Secret for dedicated search quota (requires Premium on the Developer account).",
    },
    {
        "key": "stream_port",
        "label": "Loopback stream port",
        "type": "string",
        "placeholder": "0",
        "default": "0",
        "description": "0 selects an ephemeral port. A fixed port is only useful when a single provider session is active.",
    },
]

QUALITY_OPTIONS = [
    {"key": "ogg96", "label": "Spotify 96 kbps", "targetQuality": "standard"},
    {"key": "ogg160", "label": "Spotify 160 kbps", "targetQuality": "higher"},
    {"key": "ogg320", "label": "Spotify 320 kbps", "targetQuality": "exhigh"},
]


def build_manifest(platform: str, abi: str | None, version: str, repo: str) -> dict:
    if platform == "android":
        if not abi:
            raise SystemExit("Android packaging requires --abi (one ABI per zip)")
        entry = f"lib/{abi}/{ENTRY['android']}"
        abis = [abi]
        update_name = f"version-android-{abi}.json"
    else:
        entry = ENTRY[platform]
        abis = DEFAULT_ABI[platform]
        update_name = f"version-{platform}.json"
    return {
        "id": "cp.provider.spotify",
        "name": "Spotify (librespot)",
        "version": version,
        "type": "native",
        "contract": "kmp-sdk-v1",
        "entryPoint": entry,
        "supportedAbis": abis,
        "capabilities": CAPABILITIES,
        "settingsSchema": SETTINGS_SCHEMA,
        "qualityOptions": QUALITY_OPTIONS,
        "minHostApiVersion": 1,
        "updateUrl": f"https://github.com/{repo}/releases/latest/download/{update_name}",
    }


def zip_staging(stage: Path, manifest: dict, out: Path) -> Path:
    out.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zf:
        for p in sorted(stage.rglob("*")):
            if p.is_file():
                zf.write(p, p.relative_to(stage).as_posix())
        zf.writestr("manifest.json", json.dumps(manifest, indent=2, ensure_ascii=False))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--platform", required=True, choices=list(ENTRY))
    ap.add_argument("--abi", default=None, help="Android ABI; one ABI per package")
    ap.add_argument("--version", required=True)
    ap.add_argument("--stage", required=True, type=Path)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--repo", default=DEFAULT_REPO, help="owner/repo 用于 updateUrl")
    args = ap.parse_args()

    stage: Path = args.stage
    if not stage.is_dir():
        raise SystemExit(f"staging dir not found: {stage}")
    if args.platform == "android":
        if args.abi not in ANDROID_ABIS:
            raise SystemExit(
                f"Android packaging requires --abi one of {sorted(ANDROID_ABIS)}"
            )
    elif args.abi:
        raise SystemExit("--abi is only valid with --platform android")

    manifest = build_manifest(args.platform, args.abi, args.version, args.repo)

    # 校验产物确实存在
    if args.platform == "android":
        entry = stage / manifest["entryPoint"]
        if not entry.is_file():
            raise SystemExit(f"missing native lib: {entry}")
    else:
        entry = stage / manifest["entryPoint"]
        if not entry.is_file():
            raise SystemExit(f"missing native lib: {entry}")

    suffix = f"-{args.abi}" if args.abi else ""
    out_zip = zip_staging(
        stage,
        manifest,
        args.out / f"cp-spotify-module-{args.platform}{suffix}-{args.version}.zip",
    )

    version_json = {
        "version": args.version,
        "downloadUrl": f"{manifest['updateUrl'].rsplit('/', 1)[0]}/{out_zip.name}",
        "changelog": f"cp-spotify-module {args.version}",
    }
    vj = args.out / manifest["updateUrl"].rsplit("/", 1)[-1]
    vj.write_text(json.dumps(version_json, indent=2), encoding="utf-8")

    print(f"packed {out_zip}")
    print(f"version file {vj}")


if __name__ == "__main__":
    main()
