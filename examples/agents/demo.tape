# vhs recording of demo.sh (not recorded yet: vhs was not installed).
# Run from the repository root, with oxid 0.9.0-rc.1+ on PATH and the providers cached
# (run ./examples/agents/demo.sh once first): vhs examples/agents/demo.tape
Output examples/agents/demo.gif

Set Shell "bash"
Set FontSize 13
Set Width 1200
Set Height 720
Set Padding 12
Set TypingSpeed 40ms
Set Theme "Dracula"

Hide
Type "clear" Enter
Show

Type "./examples/agents/demo.sh" Sleep 500ms Enter
# demo.sh takes about 16s once providers are cached; hold the final screen on the query results.
Sleep 19s
