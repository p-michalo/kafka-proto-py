# kafkaproto - offline (air-gap) bundle

Everything needed to install kafkaproto without internet access or a package index. The bundle includes:
- the library and all its dependencies as wheels for one platform;
- the same packages already unpacked;
- on Windows, the Python 3.14 installer;
- the offline tests.

## 1. Check the transfer

```powershell
# Windows: compare with SHA256SUMS.txt
Get-ChildItem -Recurse -File | Where-Object Name -ne SHA256SUMS.txt | Get-FileHash -Algorithm SHA256
```
```sh
sha256sum -c SHA256SUMS.txt      # Linux
```

## 2a. Install with pip, using only the local files (recommended)

pip comes with Python and works offline. `--no-index` stops it from contacting any index; it installs only the
wheels in `wheelhouse/`.

```powershell
powershell -ExecutionPolicy Bypass -File .\install.ps1 -InstallPython    # Windows; -InstallPython if 3.14 is missing
```
```sh
./install.sh /usr/bin/python3.14                                          # Linux
```

The script:
1. creates `.venv` (you can choose another folder with `-Venv` or as the second argument);
2. installs kafkaproto from `wheelhouse/`;
3. checks the import;
4. runs the offline tests (`pytest tests -m "not kafka"`).

Use `-SkipCheck` (or `SKIP_CHECK=1` on Linux) to skip the tests.

To install manually:
```
python -m venv .venv
.venv\Scripts\python -m pip install --no-index --find-links wheelhouse kafkaproto
```

## 2b. Without pip at all

The `vendor/` folder holds the same packages, already unpacked. Put it on `PYTHONPATH`; nothing gets installed:

```powershell
$env:PYTHONPATH = "C:\tools\kafkaproto-offline\vendor"
C:\Python314\python.exe -c "import kafkaproto; print(kafkaproto.__version__)"
```

To make it permanent for one Python, add a `kafkaproto.pth` file to that Python's `site-packages` folder. The file
holds a single line: the full path of `vendor`.

## 3. Check against the real broker (optional)

Set `KAFKAPROTO_BOOTSTRAP`, `KAFKAPROTO_USER`, `KAFKAPROTO_PASSWORD`, `KAFKAPROTO_TRUSTSTORE` and
`KAFKAPROTO_TRUSTSTORE_PASSWORD` (see `examples/conftest.py`), then run:

```
.venv\Scripts\python -m pytest tests -m kafka
```

The topics are created and deleted by the test, so the user needs the rights to do that. A test framework uses
`examples/` instead.

## Notes

- **Windows:** the bundle works on Windows 10 / Server 2016 and newer, x64. `confluent-kafka` contains librdkafka
  and its OpenSSL, so there is nothing else to install. The Python installer needs no admin rights when it installs
  for the current user.
- **Linux:** the bundle needs glibc 2.28 or newer (RHEL/Rocky 8+, Debian 10+, Ubuntu 20.04+) on x86_64. Python 3.14
  is not in the bundle; bring an OS package or a portable build.
- **Updates:** build a new bundle on a machine with internet access. In the kafkaproto repository run
  `python tools/build_offline_bundle.py [--platform linux]`, then copy the `.zip` file.
