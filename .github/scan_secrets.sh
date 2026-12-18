#!/usr/bin/env bash
set -euo pipefail
umask 077

scan_dir=$(mktemp -d "$RUNNER_TEMP/credential-scan.XXXXXX")
trap 'rm -rf -- "$scan_dir"' EXIT
archive="$scan_dir/gitleaks.tar.gz"
curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 --proto-redir '=https' \
  --connect-timeout 10 --max-time 25 --retry 2 --retry-connrefused --retry-delay 1 --retry-max-time 60 \
  https://github.com/gitleaks/gitleaks/releases/download/v8.30.1/gitleaks_8.30.1_linux_x64.tar.gz \
  --output "$archive"
printf '%s  %s\n' 551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb "$archive" |
  sha256sum --check --status
tar -xzf "$archive" -C "$scan_dir" gitleaks

scan() {
  local scope="$1"
  shift
  local result=0
  "$scan_dir/gitleaks" "$@" --no-banner --redact=100 --exit-code=42 . >/dev/null 2>&1 || result=$?
  case "$result" in
    0) echo "$scope credential scan passed." ;;
    42) echo "$scope credential scan found a potential secret. Review with a redacted local scan."; exit 1 ;;
    *) echo "$scope credential scanner failed to complete (exit $result)."; exit 1 ;;
  esac
}
scan "Reachable Git history" git --log-opts=HEAD
scan "Current checkout" dir
