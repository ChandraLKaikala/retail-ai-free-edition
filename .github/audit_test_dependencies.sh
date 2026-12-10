#!/usr/bin/env bash
set -euo pipefail
umask 077

audit_dir=$(mktemp -d "$RUNNER_TEMP/dependency-audit.XXXXXX")
trap 'rm -rf -- "$audit_dir"' EXIT
python -m pip freeze > "$audit_dir/resolved.txt"
python -m venv "$audit_dir/tool"
"$audit_dir/tool/bin/python" -m pip install --disable-pip-version-check --quiet pip-audit==2.10.1
"$audit_dir/tool/bin/pip-audit" --progress-spinner off --timeout 25 \
  --cache-dir "$audit_dir/cache" --no-deps --disable-pip --requirement "$audit_dir/resolved.txt"

for manifest in "$@"; do
  "$audit_dir/tool/bin/pip-audit" --progress-spinner off --timeout 25 \
    --cache-dir "$audit_dir/cache" --disable-pip --require-hashes --requirement "$manifest"
done
