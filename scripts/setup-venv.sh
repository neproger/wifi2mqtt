#!/bin/sh
# Create/update the project-local .venv with all protocol adapters.
set -eu
cd "$(dirname "$0")/.."
PYTHON=${PYTHON:-python3}
# python-miio depends on netifaces, which compiles a C extension and needs Python.h.
if ! "$PYTHON" -c 'import os, sysconfig; raise SystemExit(0 if os.path.exists(os.path.join(sysconfig.get_paths()["include"], "Python.h")) else 1)'; then
  echo "setup-venv: Python.h not found; on Debian/Ubuntu run: sudo apt-get install -y python3-dev" >&2
  exit 1
fi
"$PYTHON" -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -e '.[all]'
.venv/bin/python -m wifi2mqtt --config config.example.yaml --check-config
