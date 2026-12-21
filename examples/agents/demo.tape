# Records examples/agents/demo.gif: real oxid runs, two agents sharing one SQLite state.
# Needs vhs, oxid 0.9.0-rc.2 or later on PATH, and the providers cached by one run of
# ./examples/agents/demo.sh. Run from the repository root: vhs examples/agents/demo.tape
# Output lines are filtered to the ones that matter, and the lock holder's pid and host id are
# masked; everything shown is what oxid printed.
Output examples/agents/demo.gif

Set Shell "bash"
Set FontSize 15
Set Width 1400
Set Height 560
Set Padding 18
Set Framerate 20
Set TypingSpeed 18ms
Set Theme "Catppuccin Mocha"
Set WindowBar Colorful

Hide
Type `exec env -u CLAUDECODE -u AI_AGENT -u OXID_AGENT_ID -u OXID_DATABASE_URL NO_COLOR=1 TF_INPUT=false USER=demo zsh -f` Enter
Type `unsetopt monitor; setopt interactivecomments; PROMPT='%B%F{green}$%f%b '; E=$'\e'` Enter
Type `W=$(mktemp -d) && cp examples/agents/main.tf examples/agents/.terraform.lock.hcl "$W"/ && mkdir -p "$W/.oxid" && cp -R examples/agents/.cache/providers "$W/.oxid/" && cd "$W"` Enter
Type `oxid init >/dev/null 2>&1 && OXID_AGENT_ID=setup oxid apply -auto-approve -target=random_password.api_token --reason "first token" >/dev/null 2>&1` Enter
Sleep 9s
Type `agent() { local id=$1; shift; OXID_AGENT_ID=$id oxid "$@" 2>&1 | grep -E 'Creating\.\.\.|Destroying\.\.\.|Apply complete|Error|Saved plan' | sed -E "s/ pid=[0-9]+//; s/ host=[0-9a-f]+//; s/ since [^ ]+\. .*/./; s/ \(another run\?\)\. .*/./; s/\. To view: .*/./; s/^(Error.*)/${E}[1;31m\1${E}[0m/; s/^/${E}[1;$( [ $id = agent-a ] && echo 36 || echo 35 )m[$id]${E}[0m /"; }` Enter
Type "clear" Enter
Show

Type "# Two AI agents share one oxid workspace. Each change locks only the resources it touches." Enter
Sleep 1500ms
Type "# 1. Different resources: both agents apply at the same time." Enter
Type `agent agent-a apply -auto-approve -target=random_password.api_token -var token_version=2 --reason "rotate the api token" &` Enter
Type `agent agent-b apply -auto-approve -target=terraform_data.cache --reason "add a cache"; wait` Enter
Sleep 7s

Type "# 2. Same resource at once: the second agent is refused and told who holds it." Enter
Type `agent agent-a apply -auto-approve -target=random_password.api_token -var token_version=3 --reason "rotate again" &` Enter
Type `agent agent-b apply -auto-approve -target=random_password.api_token -var token_version=3 --reason "rotate after an alert"; wait` Enter
Sleep 6s
Type "clear" Enter

Type "# 3. agent-a saves a plan, agent-b changes what that plan reads: the old plan is refused." Enter
Type `agent agent-a plan -target=terraform_data.app_config -var token_version=3 -out=app.plan --reason "publish the config"` Enter
Sleep 2500ms
Type `agent agent-b apply -auto-approve -target=terraform_data.cache -var cache_size=large --reason "grow the cache"` Enter
Sleep 2s
Type `agent agent-a apply -var token_version=3 app.plan --reason "publish the config"` Enter
Sleep 3500ms

Type "# 4. Every run is recorded. Who did what, and why:" Enter
Type `oxid query "SELECT agent_id, status, error_code, reason FROM runs ORDER BY started_at" 2>/dev/null` Enter
Sleep 10s
