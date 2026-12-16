#!/usr/bin/env python3
"""Prints the rows of RETURN_TYPES in src/executor/funcspec.rs: each built-in function's
return type as `tofu metadata functions -json` gives it (cty's JSON type form; a "dynamic"
part is worked out from the arguments by OpenTofu). Paste the output between the table's
brackets after an OpenTofu upgrade."""
import json
import subprocess

sigs = json.loads(subprocess.check_output(["tofu", "metadata", "functions", "-json"]))
for name in sorted(n for n in sigs["function_signatures"] if "::" not in n):
    if name in ("try", "can"):  # evaluated from their unevaluated arguments
        continue
    ty = sigs["function_signatures"][name]["return_type"]
    print('    ("%s", r#"%s"#),' % (name, json.dumps(ty, separators=(",", ":"))))
