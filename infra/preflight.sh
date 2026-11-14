#!/usr/bin/env bash
# Checks that this workstation can host the WikiStream cluster.
# Errors abort `make cluster-up`; warnings are printed and ignored.
set -euo pipefail

STATE_DIR="${WIKISTREAM_STATE_DIR:?WIKISTREAM_STATE_DIR must be set (run through make)}"
MIN_MEMORY_GIB=18
MIN_DISK_GIB=25
HOST_PORTS=(5601 9200 4040 6550)

errors=0
ok()   { printf '  \033[32mok\033[0m    %s\n' "$*"; }
warn() { printf '  \033[33mwarn\033[0m  %s\n' "$*"; }
fail() { printf '  \033[31mfail\033[0m  %s\n' "$*"; errors=$((errors + 1)); }

echo "Preflight checks"

for tool in docker k3d kubectl; do
  if command -v "$tool" >/dev/null 2>&1; then ok "$tool is installed"; else fail "$tool is not installed"; fi
done

if docker info >/dev/null 2>&1; then
  ok "Docker daemon is reachable"
else
  fail "Docker daemon is not reachable (is it running, are you in the 'docker' group?)"
fi

# Elasticsearch memory-maps its index files and refuses to start below this.
max_map_count="$(sysctl -n vm.max_map_count 2>/dev/null || echo 0)"
if (( max_map_count >= 262144 )); then
  ok "vm.max_map_count = ${max_map_count}"
else
  fail "vm.max_map_count = ${max_map_count}; run: sudo sysctl -w vm.max_map_count=262144"
fi

# Four kubelets share the host's inotify budget; too low a limit surfaces as
# 'too many open files' in pods.
inotify_instances="$(sysctl -n fs.inotify.max_user_instances 2>/dev/null || echo 0)"
if (( inotify_instances >= 512 )); then
  ok "fs.inotify.max_user_instances = ${inotify_instances}"
else
  warn "fs.inotify.max_user_instances = ${inotify_instances}; if pods report 'too many open files' run: sudo sysctl -w fs.inotify.max_user_instances=1024"
fi

available_gib="$(awk '/MemAvailable/ {printf "%d", $2 / 1048576}' /proc/meminfo)"
if (( available_gib >= MIN_MEMORY_GIB )); then
  ok "${available_gib} GiB of memory available"
else
  warn "${available_gib} GiB of memory available; the full stack needs about ${MIN_MEMORY_GIB} GiB"
fi

mkdir -p "$STATE_DIR"
read -r disk_free_gib disk_used_pct < <(df --output=avail,pcent -BG "$STATE_DIR" | tail -1 | tr -d 'G%')
if (( disk_free_gib >= MIN_DISK_GIB )); then
  ok "${disk_free_gib} GiB free under ${STATE_DIR}"
else
  warn "${disk_free_gib} GiB free under ${STATE_DIR}; images and volumes need about ${MIN_DISK_GIB} GiB"
fi
# Elasticsearch stops allocating shards above its 90 % high disk watermark.
if (( disk_used_pct >= 85 )); then
  warn "${STATE_DIR} sits on a disk that is ${disk_used_pct}% full; point WIKISTREAM_STATE_DIR at an emptier disk"
fi

for port in "${HOST_PORTS[@]}"; do
  if ss -ltn 2>/dev/null | awk '{print $4}' | grep -qE "[:.]${port}\$"; then
    # A running WikiStream cluster legitimately owns these ports.
    if docker ps --format '{{.Names}}' 2>/dev/null | grep -q '^k3d-wikistream-server-0$'; then
      ok "port ${port} is held by the running cluster"
    else
      fail "port ${port} is already in use on this host"
    fi
  else
    ok "port ${port} is free"
  fi
done

if (( errors > 0 )); then
  echo "Preflight failed with ${errors} error(s)." >&2
  exit 1
fi
echo "Preflight passed."
