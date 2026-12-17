#!/usr/bin/env python3
"""Prints the rows of SPECS in src/executor/funcspec.rs: each built-in function's parameters
(name, type, and go-cty's Allow* flags), its variadic parameter, and its return type, as
`tofu metadata functions -json` gives them (cty's JSON type form; a "dynamic" return type is
worked out from the arguments by OpenTofu). Paste the output between the table's brackets after
an OpenTofu upgrade, checking FLAGS against the Go source first."""
import json
import subprocess

# go-cty's `Allow*` flags of each parameter that sets any (N AllowNull, U AllowUnknown,
# D AllowDynamicType, M AllowMarked), transcribed from the Go source the metadata does not
# give them from: go-cty v1.17.0 cty/function/stdlib, OpenTofu 1.11.5 internal/lang/funcs
# (which function implements each name: internal/lang/functions.go), go-cty-yaml v1.1.0.
FLAGS = {
    "abs.num": "DM",
    "base64decode.str": "M",
    "base64gunzip.str": "M",
    "chunklist.list": "M",
    "chunklist.size": "M",
    "coalesce.vals": "NUD",
    "coalescelist.vals": "NUD",
    "concat.seqs": "M",
    "element.list": "M",
    "ephemeralasnull.value": "NUDM",
    "file.path": "M",
    "filebase64.path": "M",
    "fileexists.path": "M",
    "fileset.path": "M",
    "fileset.pattern": "M",
    "flatten.list": "M",
    "format.args": "NUD",
    "formatlist.args": "NUD",
    "issensitive.value": "NUDM",
    "jsonencode.val": "NUD",
    "keys.inputMap": "UM",
    "length.value": "UDM",
    "lookup.inputMap": "M",
    "lookup.key": "M",
    "lookup.default": "NUDM",
    "lower.str": "D",
    "max.numbers": "D",
    "merge.maps": "NDM",
    "min.numbers": "D",
    "nonsensitive.value": "NUDM",
    "reverse.list": "M",
    "sensitive.value": "NUDM",
    "setintersection.first_set": "D",
    "setintersection.other_sets": "D",
    "setproduct.sets": "UM",
    "setsubtract.a": "D",
    "setsubtract.b": "D",
    "setunion.first_set": "D",
    "setunion.other_sets": "D",
    "slice.list": "M",
    "sort.list": "U",
    "startswith.str": "U",
    "strrev.str": "D",
    "substr.str": "D",
    "substr.offset": "D",
    "substr.length": "D",
    "templatefile.path": "M",
    "templatestring.data": "M",
    "templatestring.vars": "M",
    "tobool.v": "NDM",
    "tolist.v": "NDM",
    "tomap.v": "NDM",
    "tonumber.v": "NDM",
    "toset.v": "NDM",
    "tostring.v": "NDM",
    "upper.str": "D",
    "values.mapping": "M",
    "yamlencode.value": "ND",
    "zipmap.keys": "M",
    "zipmap.values": "M",
}


def ty(t):
    return 'r#"%s"#' % json.dumps(t, separators=(",", ":"))


def param(fn, p):
    flags = FLAGS.pop(f"{fn}.{p['name']}", "")
    # The metadata's `is_nullable` is AllowNull.
    assert ("N" in flags) == bool(p.get("is_nullable")), (fn, p)
    bits = " | ".join(flags) or "0"
    return '("%s", %s, %s)' % (p["name"], ty(p["type"]), bits)


sigs = json.loads(subprocess.check_output(["tofu", "metadata", "functions", "-json"]))
for name in sorted(n for n in sigs["function_signatures"] if "::" not in n):
    if name in ("try", "can"):  # evaluated from their unevaluated arguments
        continue
    sig = sigs["function_signatures"][name]
    params = ", ".join(param(name, p) for p in sig.get("parameters", []))
    var = sig.get("variadic_parameter")
    var = "Some(%s)" % param(name, var) if var else "None"
    print('    ("%s", &[%s], %s, %s),' % (name, params, var, ty(sig["return_type"])))
assert not FLAGS, f"flags for parameters the metadata lacks: {FLAGS}"
