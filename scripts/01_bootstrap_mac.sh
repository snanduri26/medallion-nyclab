#!/usr/bin/env bash
set -euo pipefail

echo "=== Bootstrapping medallion-nyclab on macOS ==="
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
echo "Done! Activate anytime with: source .venv/bin/activate"
