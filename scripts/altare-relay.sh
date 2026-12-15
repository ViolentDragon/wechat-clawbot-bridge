#!/usr/bin/env bash
# Relay to the staged WeChat bridge on Altare via tailnet SSH.
# Altare bridge is NOT the getupdates consumer until cutover; the local
# Muse bridge remains the only consumer. This helper never starts serve.
set -euo pipefail
HOST="${ALTARE_TAILNET_HOST:-<your-remote-host>}"
PORT="${ALTARE_SSH_PORT:-25973}"
KNOWN_HOSTS="${ALTARE_KNOWN_HOSTS:-/tmp/altare_known_hosts}"
SSH_ARGS=(
  -i "$HOME/.ssh/id_ed25519"
  -o IdentitiesOnly=yes -o BatchMode=yes
  -o StrictHostKeyChecking=accept-new
  -o "UserKnownHostsFile=$KNOWN_HOSTS"
  -o ConnectTimeout=20
  -o "ProxyCommand=python3 $HOME/workspace/remote-pc/connect_proxy.py %h %p"
)
remote() { ssh "${SSH_ARGS[@]}" -p "$PORT" "root@$HOST" "$@"; }
remote_bridge() {
  # Args are passed as separate words; stdin is forwarded (reply text).
  local quoted=""
  local a
  for a in "$@"; do quoted+=" $(printf '%q' "$a")"; done
  remote "BRIDGE_HOME=/root HOME=/root WECHAT_BRIDGE_ACK=0 WECHAT_BRIDGE_QUICK=0 /usr/bin/python3 /root/workspace/wechat-bridge/bridge.py$quoted"
}
cmd="${1:-status}"; shift || true
case "$cmd" in
  ssh) remote "$@" ;;
  status|health) remote_bridge "$cmd" ;;
  pull-queue)
    out="${1:-/tmp/altare-queue.jsonl}"
    scp "${SSH_ARGS[@]}" -P "$PORT" "root@$HOST:/root/workspace/wechat-bridge/queue.jsonl" "$out"
    chmod 600 "$out"; echo "pulled queue to $out" ;;
  send) remote_bridge send "$@" ;;        # --id <id> ; reply text on stdin
  push) remote_bridge push "$@" ;;        # proactive text on stdin
  send-media) remote_bridge send-media "$@" ;;
  *)
    echo "usage: $0 {ssh|status|health|pull-queue [out]|send --id ID|push|send-media ...}" >&2
    exit 2 ;;
esac
