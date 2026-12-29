"""Build a fresh, relocatable Windows folder and ZIP using the active project venv."""

import hashlib
import importlib.metadata as md
from pathlib import Path
import shutil
import subprocess
import sys
import sysconfig
import tempfile
import zipfile

import av

from sub2_mcp import VERSION


HERE = Path(__file__).resolve().parent
RESOURCES = HERE if (HERE / "README.md").is_file() else HERE.parent
APP = "sub2-mcp"
NAME = f"{APP}-{VERSION}-windows-x64"
SOURCES = ("sub2_mcp.py", "gateway.py", "audio_delivery.py", "local_media_mcp.py", "media.py", "build.py", "requirements.txt",
           "tests/test_media.py", "tests/test_gateway.py", "tests/fixtures.py", "tests/codex_loopback.py")


def copy_notices(folder):
    folder.mkdir()
    shutil.copyfile(Path(sys.base_prefix) / "LICENSE.txt", folder / "Python-LICENSE.txt")
    versions = []
    for package in md.distributions():
        name = package.name
        versions.append(f"{name}=={package.version}")
        for entry in package.files or []:
            if ".dist-info/" not in str(entry) or not entry.name.lower().startswith(
                    ("license", "copying", "notice", "authors")):
                continue
            dest = folder / name / Path(*entry.parts[1:])
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(package.locate_file(entry), dest)
    (folder / "build-environment.txt").write_text(
        sys.version + "\n" + "\n".join(sorted(versions)) + "\n", encoding="utf-8")
    for license in ("LGPL-3", "GPL-3"):
        shutil.copyfile(RESOURCES / "licenses" / license, folder / license)
    (folder / "FFmpeg.txt").write_text(
        f"PyAV {av.__version__} binary wheel: https://pypi.org/project/av/{av.__version__}/\n"
        f"FFmpeg {av.ffmpeg_version_info}: https://ffmpeg.org/releases/ffmpeg-{av.ffmpeg_version_info}.tar.xz\n"
        f"Dynamic libraries supplied by the unmodified PyAV wheel in _internal/av.libs/.\n"
        f"License reported by libavcodec: {av._core.library_meta['libavcodec']['license']}.\n"
        "FFmpeg build sources and dependency configuration: https://github.com/PyAV-Org/pyav-ffmpeg\n"
        "x264 and x265 have separate licenses: https://www.videolan.org/developers/x264.html "
        "and https://www.videolan.org/developers/x265.html\n"
        f"{av._core.library_meta['libavcodec']['configuration']}\n", encoding="utf-8")


def main():
    if (sysconfig.get_platform() != "win-amd64" or sys.prefix == sys.base_prefix
            or sys.version_info[:2] != (3, 13)):
        raise SystemExit("Use a clean Windows Python 3.13 x64 virtual environment.")
    build = Path(tempfile.mkdtemp(prefix="pack-", dir=Path(sys.prefix).parent))
    subprocess.run([
        sys.executable, "-m", "PyInstaller", "--console", "--onedir", "--noupx",
        "--log-level", "WARN", "--name", APP, "--distpath", str(build),
        "--workpath", str(build / "build"), "--specpath", str(build),
        "--hidden-import=PIL.JpegImagePlugin", "--hidden-import=av._bundle",
        # Pillow only encodes PNG/JPEG. PyAV handles all source video decoding.
        "--exclude-module=PIL.AvifImagePlugin", "--exclude-module=PIL._avif",
        "--exclude-module=PIL.WebPImagePlugin", "--exclude-module=PIL._webp",
        "--copy-metadata=mcp", "--collect-data=jsonschema_specifications",
        str(HERE / "sub2_mcp.py"),
    ], check=True, cwd=HERE)
    dist = build / APP
    copy_notices(dist / "licenses")
    shutil.copyfile(RESOURCES / "README.md", dist / "README.md")
    for entry in SOURCES:
        dest = dist / "src" / entry
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(HERE / entry, dest)
    archive = build / f"{NAME}.zip"
    with zipfile.ZipFile(archive, "x", zipfile.ZIP_DEFLATED, compresslevel=6) as package:
        for file in sorted(dist.rglob("*")):
            if file.is_file():
                package.write(file, Path(APP) / file.relative_to(dist))
    with archive.open("rb") as file:
        print(archive, hashlib.file_digest(file, "sha256").hexdigest())


if __name__ == "__main__":
    main()
