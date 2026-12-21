# Records examples/agents/demo.gif from real oxid runs: an AI agent and a person share one
# workspace a CI job applied first, and oxid query shows who did what.
# Needs vhs, tmux, oxid 0.9.0+ on PATH, and the providers cached by one run of
# ./examples/agents/demo.sh. From the repository root: vhs examples/agents/gif/demo.tape
# Each pane sets OXID_AGENT_ID and TF_CLI_ARGS_apply=-auto-approve (see setup.sh and zshrc), and
# hides plan detail and the lock holder's pid and host id; every line shown is oxid's own output.
Output examples/agents/demo.gif

Set Shell "bash"
Set FontSize 16
Set Width 1640
Set Height 680
Set Padding 14
Set Framerate 24
Set TypingSpeed 22ms
Set Theme "Catppuccin Mocha"

Hide
Type "examples/agents/gif/setup.sh && exec tmux -f /dev/null attach -t oxid-gif || exit 1" Enter
Sleep 9s
Show

Sleep 800ms
Type `oxid apply -target=time_sleep.key -var key=2 --reason "rotate key"` Enter
Ctrl+B
Right
Type `oxid apply -target=time_sleep.cache --reason "add a cache"` Enter
Sleep 5500ms

Ctrl+B
Left
Type `oxid apply -target=time_sleep.key -var key=3 --reason "rotate again"` Enter
Ctrl+B
Right
Type `oxid apply -target=time_sleep.key -var key=3 --reason "hotfix"` Enter
Sleep 5s

Ctrl+B
Down
Type `oxid query "SELECT initiator_kind, actor, agent, status, error_code, reason FROM runs"` Enter
Sleep 7s

Hide
Type "exit" Enter
