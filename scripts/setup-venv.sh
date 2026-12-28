#!/bin/sh
# Create/update the project-local .venv with all protocol adapters.
set -eu
cd "$(dirname "$0")/.."
PYTHON=${PYTHON:-python3}
"$PYTHON" -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -e '.[all]'
.venv/bin/python -m wifi2mqtt --config config.example.yaml --check-config
