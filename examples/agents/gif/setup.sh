#!/usr/bin/env bash
# Prepares the tmux session demo.tape records: a fresh workspace, first applied by a CI job, and
# three panes (an agent | a person over an audit pane). Run by demo.tape; needs oxid 0.9.0+, tmux, and the
# hashicorp/time provider cached in examples/agents/.cache (one run of ../demo.sh caches it).
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd) || exit 1
WORK=$(mktemp -d "${TMPDIR:-/tmp}/oxid-gif.XXXXXX")
cp "$HERE/main.tf" "$WORK/"
mkdir -p "$WORK/.oxid"
cp -R "$HERE/../.cache/providers" "$WORK/.oxid/"
cd "$WORK"
env -u CLAUDECODE -u AI_AGENT oxid init >/dev/null 2>&1
# The first apply, as GitHub Actions would run it.
env -u CLAUDECODE -u AI_AGENT -u CLAUDE_CODE_SESSION_ID GITHUB_ACTIONS=true GITHUB_ACTOR=release-bot \
  GITHUB_TRIGGERING_ACTOR=release-bot GITHUB_SERVER_URL=https://github.com GITHUB_REPOSITORY=acme/infra \
  GITHUB_RUN_ID=1 GITHUB_RUN_ATTEMPT=1 \
  oxid apply -auto-approve -target=time_sleep.key --reason "first key" >/dev/null 2>&1

pane() { echo "env -u CLAUDECODE -u AI_AGENT -u CLAUDE_CODE_SESSION_ID -u OXID_DATABASE_URL PANE=$1 ZDOTDIR=$HERE/zdot USER=sam NO_COLOR=1 TF_INPUT=false TF_CLI_ARGS_apply=-auto-approve zsh -d"; }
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
tmux split-window -t oxid-gif -h -c "$WORK" "$(pane human)"
tmux select-pane -t oxid-gif:0.0 -T 'agent-a (an AI agent)'
tmux select-pane -t oxid-gif:0.1 -T 'sam (a person)'
tmux select-pane -t oxid-gif:0.0
