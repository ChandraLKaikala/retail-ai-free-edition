#!/usr/bin/env bash
set -euo pipefail
umask 077

cli_dir=$(mktemp -d "$RUNNER_TEMP/databricks-cli.XXXXXX")
trap 'rm -rf -- "$cli_dir"' EXIT
archive="$cli_dir/databricks.zip"
curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 --proto-redir '=https' \
  --connect-timeout 10 --max-time 30 --retry 2 --retry-delay 1 --retry-max-time 75 \
  https://github.com/databricks/cli/releases/download/v1.30.0/databricks_cli_1.30.0_linux_amd64.zip \
  --output "$archive"
printf '%s  %s\n' ce4f36656f5089b264516db962f43c8eac2430a0fa921e0deb10dbd9a46181ce "$archive" |
  sha256sum --check --status
unzip -p "$archive" databricks > "$cli_dir/databricks"
chmod 700 "$cli_dir/databricks"
rm -- "$archive"
"$cli_dir/databricks" version
printf '%s\n' "$cli_dir" >> "$GITHUB_PATH"
trap - EXIT
