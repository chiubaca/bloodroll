#!/bin/sh
set -eu
cd "$(dirname "$0")"
python3 tools/embed_html.py
export PATH="$HOME/.blood/bin:$PATH"
blood check
blood lint
blood build bloodroll.main -o ./bloodroll
echo "Built ./bloodroll"
