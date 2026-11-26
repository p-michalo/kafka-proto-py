#!/bin/sh
# Installs kafkaproto from this offline bundle - no internet, no package index.
#   ./install.sh [python3.14] [venv-dir]
# Python 3.14 must already be on the machine (OS package or a portable build brought along).
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
PY=${1:-python3.14}
VENV=${2:-$HERE/.venv}

"$PY" -c 'import sys; assert sys.version_info[:2] == (3, 14), sys.version' || {
  echo "Python 3.14 not found as '$PY' - pass its path as the first argument" >&2; exit 1; }
[ -x "$VENV/bin/python" ] || "$PY" -m venv "$VENV"

PKGS=kafkaproto
ls "$HERE"/wheelhouse/pytest-*.whl >/dev/null 2>&1 && PKGS="$PKGS pytest"
# --no-index: never contact a package index; everything comes from wheelhouse/
"$VENV/bin/python" -m pip install --no-index --find-links "$HERE/wheelhouse" --disable-pip-version-check $PKGS
"$VENV/bin/python" -c "import kafkaproto, confluent_kafka; print('kafkaproto', kafkaproto.__version__, '- librdkafka', confluent_kafka.libversion()[0])"

if [ "${SKIP_CHECK:-0}" != 1 ] && echo "$PKGS" | grep -q pytest; then
  (cd "$HERE" && "$VENV/bin/python" -m pytest tests -q -m "not kafka")
fi
echo "Done. Use: $VENV/bin/python   (or: . $VENV/bin/activate)"
