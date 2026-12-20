"""Cross-compile the Actions release matrix in the local Linux builder."""
from pathlib import Path
import hashlib
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile

sys.path.insert(0, str(Path(".github/release-tools").resolve()))
import release_matrix


def build(target, output, version, commit, date):
    os_name, arch = target["goos"], target["goarch"]
    name = "sub2api.exe" if os_name == "windows" else "sub2api"
    archive = output / release_matrix.archive_name(version, target)
    print("Packaging", archive.name, flush=True)
    with tempfile.TemporaryDirectory() as temp:
        binary = Path(temp) / name
        subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-tags=embed",
                        f"-ldflags=-s -w -X main.Commit={commit} -X main.Date={date} -X main.BuildType=release",
                        "-o", binary, "./cmd/server"], cwd="backend", check=True,
                       env=dict(os.environ, CGO_ENABLED="0", GOOS=os_name, GOARCH=arch))
        info = subprocess.check_output(["go", "version", "-m", binary], text=True)
        if not all(f"\tbuild\t{setting}\n" in info for setting in
                   (f"GOOS={os_name}", f"GOARCH={arch}", "CGO_ENABLED=0")):
            raise RuntimeError("wrong build target: " + archive.name)
        if (os_name, arch) == ("linux", "amd64"):
            actual = subprocess.check_output([binary, "--version"], stderr=subprocess.STDOUT, text=True)
            if f"Sub2API {version} (commit: {commit}," not in actual:
                raise RuntimeError("unexpected version: " + actual)
            shutil.copyfile(binary, output / name)
        root = Path(".")
        files = [f for pattern in ("LICENSE*", "README*", "deploy/**/*") for f in sorted(root.glob(pattern))
                 if f.is_file()]
        if os_name == "windows":
            with zipfile.ZipFile(archive, "x", compression=zipfile.ZIP_DEFLATED) as z:
                for f in files:
                    z.write(f, f.as_posix())
                z.write(binary, name)
            with zipfile.ZipFile(archive) as z, z.open(name) as member:
                packaged = hashlib.file_digest(member, "sha256").hexdigest()
        else:
            with tarfile.open(archive, "x:gz", compresslevel=6) as tar:
                for f in files:
                    tar.add(f, arcname=f.as_posix())
                tar.add(binary, arcname=name)
            with tarfile.open(archive) as tar, tar.extractfile(name) as member:
                packaged = hashlib.file_digest(member, "sha256").hexdigest()
        if packaged != release_matrix.sha256(binary):
            raise RuntimeError("archive binary mismatch: " + archive.name)


if __name__ == "__main__":
    for entry in release_matrix.targets():
        build(entry, Path("/out"), os.environ["VERSION"], os.environ["COMMIT"], os.environ["BUILD_DATE"])
