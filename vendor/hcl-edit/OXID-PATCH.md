# hcl-edit 0.10.1, patched for oxid

This is hcl-edit 0.10.1 from crates.io (MIT OR Apache-2.0, see `LICENSE-MIT` and
`LICENSE-APACHE`), unchanged except for the one fix below. oxid's `Cargo.toml` and
`fuzz/Cargo.toml` point `[patch.crates-io]` here. Drop this directory and both patch entries
once an hcl-edit release has the fix.

## Why

`binary_ops` parses a chain of binary operators. When the operand after an operator failed with
a backtrack (an unclosed bracket, for example), it rewound to before that operator and ended the
chain; the expression loop then saw the same operator again and called `binary_ops` from the
same position, which parsed the failed operand a second time. Each operand nested inside
another failing one doubled the work, so a few hundred bytes such as `a = c % c % {c % c % {...`
took minutes (found by fuzzing).

The fix makes the operand of an operator already taken required (`cut_err`): its failure is the
parse error. The operator is only taken when the next bytes are one (`binary_operator`), so no
valid text depends on backtracking out of a missing operand.

Checked: parsing 6,019 files (oxid's fixtures, examples and a corpus of public modules,
templates included) with 0.10.1 and with this copy gives identical results (Debug of the
parsed body or template) for all 6,011 that parse; the other 8 fail with both. With each file
also cut at a quarter, half and three quarters (24,076 inputs), the results again match: 7,483
identical parses, 16,593 failures with both, none that parse with one only. Only the text of
some errors differs (18 inputs).

## The diff

```diff
--- a/src/parser/expr.rs
+++ b/src/parser/expr.rs
@@ -368,7 +368,10 @@
     decor.set_prefix(RawString::from_span(prefix));
     decor.set_suffix(RawString::from_span(suffix));
 
-    let expr = expr_term_with_state(state).parse_next(input)?;
+    // oxid patch: the operand of an operator already taken is required. A backtrack here made
+    // `binary_ops` parse the same operand again from the same position, doubling the time with
+    // each nested level (a few hundred bytes took minutes); drop when upstream fixes it.
+    let expr = cut_err(expr_term_with_state(state)).parse_next(input)?;
     nesting::check_operator_depth(input, operators, &operator_start)?;
     Ok((operator, expr))
 }
```
