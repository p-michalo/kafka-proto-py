"""Builds an offline (air-gap) bundle of kafkaproto on a machine with internet access.

    python tools/build_offline_bundle.py                          # Windows x64 target, with the Python installer
    python tools/build_offline_bundle.py --platform linux         # Linux x86_64 target (glibc 2.28+)
    python tools/build_offline_bundle.py --no-dev --no-python     # library only

The bundle (a folder and a .zip in ``dist/``) holds:

* ``wheelhouse/`` - kafkaproto and every dependency as wheels for the target, so ``pip install --no-index`` never
  needs the network;
* ``vendor/``     - the same packages already unpacked, for targets where pip must not be used (``PYTHONPATH``);
* ``python/``     - the Python 3.14 installer (Windows only, optional);
* ``tests/``, ``examples/`` - to check the installation on the target (``pytest tests -m "not kafka"``);
* ``install.ps1`` / ``install.sh``, ``README-offline.md``, ``SHA256SUMS.txt``.
"""

import argparse
import hashlib
import shutil
import subprocess
import sys
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TEMPLATES = Path(__file__).resolve().parent / "offline"
PLATFORMS = {
    "windows": ["win_amd64"],
    "linux": ["manylinux_2_28_x86_64", "manylinux_2_27_x86_64", "manylinux2014_x86_64"],
}
DEV = ["pytest"]


def run(*args: str) -> None:
    print("+", " ".join(args))
    subprocess.run(args, check=True)


def version() -> str:
    import tomllib

    return tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--platform", choices=sorted(PLATFORMS), default="windows")
    ap.add_argument("--python-version", default="3.14", help="target Python minor version (default 3.14)")
    ap.add_argument("--python-installer", default="3.14.10", help="full version of the Windows installer to add")
    ap.add_argument("--no-python", action="store_true", help="do not add the Python installer")
    ap.add_argument("--no-dev", action="store_true", help="do not add pytest (needed only to run the checks)")
    ap.add_argument("--out", type=Path, default=ROOT / "dist")
    a = ap.parse_args()

    ver = version()
    name = f"kafkaproto-offline-{ver}-{a.platform}-py{a.python_version}"
    out = a.out / name
    shutil.rmtree(out, ignore_errors=True)
    wheelhouse = out / "wheelhouse"
    wheelhouse.mkdir(parents=True)

    # 1. the library itself
    run(sys.executable, "-m", "pip", "wheel", "--no-deps", "-q", "-w", str(wheelhouse), str(ROOT))
    lib = next(wheelhouse.glob("kafkaproto-*.whl"))

    # 2. every dependency, binary wheels for the target only
    plat_args = [x for p in PLATFORMS[a.platform] for x in ("--platform", p)]
    target = ["--only-binary=:all:", *plat_args, "--python-version", a.python_version, "--implementation", "cp"]
    reqs = [str(lib)] + ([] if a.no_dev else DEV)
    run(sys.executable, "-m", "pip", "download", "-q", *target, "-d", str(wheelhouse), *reqs)

    # 3. the same, unpacked, for PYTHONPATH use without pip on the target
    run(
        sys.executable,
        "-m",
        "pip",
        "install",
        "-q",
        "--no-index",
        "--find-links",
        str(wheelhouse),
        "--target",
        str(out / "vendor"),
        *target,
        "--no-compile",
        *(["kafkaproto"] + ([] if a.no_dev else DEV)),
    )

    # 4. Python installer (Windows)
    if a.platform == "windows" and not a.no_python:
        exe = f"python-{a.python_installer}-amd64.exe"
        (out / "python").mkdir()
        url = f"https://www.python.org/ftp/python/{a.python_installer}/{exe}"
        print("+ download", url)
        urllib.request.urlretrieve(url, out / "python" / exe)

    # 5. checks, scripts, docs
    shutil.copytree(ROOT / "tests", out / "tests", ignore=shutil.ignore_patterns("certs", "__pycache__"))
    shutil.copytree(ROOT / "examples", out / "examples", ignore=shutil.ignore_patterns("__pycache__"))
    ini = "[pytest]\nmarkers =\n    kafka: needs a real broker (set KAFKAPROTO_BOOTSTRAP)\n"
    (out / "pytest.ini").write_text(ini + "addopts = -ra -p no:cacheprovider\n", encoding="utf-8")
    for f in ("install.ps1", "install.sh", "README-offline.md"):
        shutil.copy(TEMPLATES / f, out / f)

    # 6. checksums for the transfer, then the zip
    sums = []
    for f in sorted(p for p in out.rglob("*") if p.is_file()):
        sums.append(f"{hashlib.sha256(f.read_bytes()).hexdigest()}  {f.relative_to(out).as_posix()}")
    (out / "SHA256SUMS.txt").write_text("\n".join(sums) + "\n", encoding="utf-8")
    archive = a.out / f"{name}.zip"
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as z:
        for f in sorted(out.rglob("*")):
            z.write(f, f"{name}/{f.relative_to(out).as_posix()}")
    print(f"\nbundle: {out}\nzip:    {archive} ({archive.stat().st_size // 1024 // 1024} MB)")
    print("wheels:", ", ".join(sorted(p.name for p in wheelhouse.glob("*.whl"))))


if __name__ == "__main__":
    main()
