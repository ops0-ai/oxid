#!/usr/bin/env bash
# Prepares the tmux session demo.tape records: a fresh workspace and three panes
# (agent-a | agent-b over an audit pane). Run by demo.tape; needs oxid 0.9.0-rc.2+, tmux, and the
# hashicorp/time provider cached in examples/agents/.cache (one run of ../demo.sh caches it).
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd) || exit 1
WORK=$(mktemp -d "${TMPDIR:-/tmp}/oxid-gif.XXXXXX")
cp "$HERE/main.tf" "$WORK/"
mkdir -p "$WORK/.oxid"
cp -R "$HERE/../.cache/providers" "$WORK/.oxid/"
cd "$WORK"
env -u CLAUDECODE -u AI_AGENT oxid init >/dev/null 2>&1
env -u CLAUDECODE -u AI_AGENT OXID_AGENT_ID=setup oxid apply -auto-approve -target=time_sleep.key --reason "first key" >/dev/null 2>&1

pane() { echo "env -u CLAUDECODE -u AI_AGENT -u OXID_DATABASE_URL PANE=$1 ZDOTDIR=$HERE/zdot USER=demo NO_COLOR=1 TF_INPUT=false TF_CLI_ARGS_apply=-auto-approve zsh -d"; }
mkdir -p "$HERE/zdot" && cp "$HERE/zshrc" "$HERE/zdot/.zshrc"
tmux -f /dev/null kill-session -t oxid-gif 2>/dev/null || true
tmux -f /dev/null new-session -d -s oxid-gif -x 140 -y 30 -c "$WORK" "$(pane agent-a)"
tmux set -t oxid-gif status off
tmux set -t oxid-gif pane-border-status top
tmux set -t oxid-gif pane-border-format ' #{pane_title} '
tmux set -t oxid-gif pane-active-border-style 'fg=colour245'
tmux set -t oxid-gif pane-border-style 'fg=colour240'
tmux split-window -t oxid-gif -v -l 11 -c "$WORK" "$(pane audit)"
tmux select-pane -t oxid-gif:0.1 -T 'who did what (oxid query)'
tmux select-pane -t oxid-gif:0.0
tmux split-window -t oxid-gif -h -c "$WORK" "$(pane agent-b)"
tmux select-pane -t oxid-gif:0.0 -T 'agent-a'
tmux select-pane -t oxid-gif:0.1 -T 'agent-b'
tmux select-pane -t oxid-gif:0.0
