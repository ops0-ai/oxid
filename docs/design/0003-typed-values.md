# Design: typed values (T4a)

Status: proposed. Track T4a of the modules release (design 0002, roadmap "Modules" table); it
runs after T3 and before T4. References are to `main` at 72c1be9. Oxid follows OpenTofu 1.11.5,
which uses go-cty v1.17.0 (the version in the corpus's error text,
`tests/fixtures/functions/corpus.json`). Statements about go-cty below were checked against its
v1.17.0 source (`cty/function/function.go`, `cty/value_init.go`, `cty/value_ops.go`,
`cty/msgpack/*.go`, `cty/json/*.go`, `cty/convert/conversion_primitive.go`); statements about
hclsyntax and OpenTofu's `internal/` packages are from knowledge of those code bases and are
marked "(confirm)" where a step must read the source before relying on them.

## 1. Goal and definition of done

Replace evaluation on untyped `serde_json::Value` with a value model that follows cty:

1. Values carry their type (bool, number, string, list, set, map, object, tuple, dynamic). Null
   and unknown are typed. Sets are sets, in cty's order. Conversion and unification follow cty
   for typed variables (with `optional()` defaults), conditionals and function parameters.
2. An unknown is a variant of the value, with a type. Functions keep known parts where OpenTofu
   does, by one rule (cty's `Function.Call` with per-parameter `AllowUnknown`/`AllowMarked`),
   not per-function exceptions.
3. Sensitivity is a mark carried on values at run time, path-precise, propagated as cty does.
   Every runtime decision (plan masking, output refusal, error text, stored `sensitive_attrs`,
   `state export`, `for_each` refusal) reads the marks on values. The static analysis in
   `src/executor/marks.rs` is deleted.
4. Numbers carry their binary precision (53, 64 or 512 bits and what arithmetic makes of them),
   as go-cty's `big.Float`s do, so the "inexact quotient" refusal is lifted. Number literals are
   read from their source text.
5. Values are converted to the provider schema's type before every RPC and decoded from
   msgpack into typed values, dynamic attributes included.
6. State keeps its format; output types are stored.

Done means: every gate of AGENTS.md is green after each step (section 9); the function corpus
passes with types, unknown and sensitive cases added (section 10); the T4a items of the
roadmap's "Release blockers carried into T4-T6" are closed (section 13); `marks.rs` has no
analysis left; and `bench/run.sh 1000` and `5000` are within the gate of section 12.

## 2. What is there today

### 2.1 Values have no type

- Evaluation returns `serde_json::Value` (`eval_expression`, `src/executor/eval.rs:385`). A type
  is guessed from the JSON when needed: `ty_of` (`:1758`) calls every array a tuple and every
  object an object; `Ty` (`:1747`) has no set, no number precision and no dynamic.
- A set is a JSON array in set order (`set_order`, `src/executor/functions.rs:1095`). So `for i,
  v in toset(...)` binds positions (`eval.rs:656-661`), `toset(x) == x` can be true
  (`values_equal`, `:1338`), list functions accept sets, and `setproduct` refuses when it cannot
  tell (`functions.rs:1174-1230`).
- A conditional returns the chosen arm unconverted (`eval.rs:556-569`): `true ? 1 : "a"` is `1`,
  where OpenTofu unifies to string and gives `"1"`.
- A typed variable is converted and checked (`convert_to_type`, `eval.rs:2490-2629`), then the
  type is dropped: `lookup` on a `map(number)` with a string default gives the default
  unconverted, `list(number) == [1, 2]` is true (OpenTofu: list and tuple differ, false), and a
  null passes as an untyped null (`:2492-2494`).
- `output -json` and `state export` guess output types from JSON (`cty_type`,
  `src/state/models.rs:530`; the shortcut is noted at `:526-529` and `src/main.rs:2582`): a
  `keys()` result is a tuple, a `map(...)` an object.

### 2.2 Unknowns are a string

- An unknown is the string `"\u{0}oxid:unknown\u{0}"` (`src/executor/unknown.rs:11`), with no
  type. Text that happens to equal it is refused (`not_marker`, `eval.rs:786`; `functions.rs`
  through `call_function`, `eval.rs:1477-1485`).
- A function with any unknown inside any argument is wholly unknown (`eval.rs:1463-1471`); the
  one exception is `length` of a map (`:1462`). `length([u, 1])` is unknown because a list
  cannot be told from a set (`:1460-1461`). The corpus test skips such cases
  (`tests/functions_test.rs:117-120`); step 0 lists them in `gaps.txt`.
- `for_each` with known keys and unknown values is refused (`contains_unknown`,
  `src/dag/resource_graph.rs:588`).
- The provider codec maps any msgpack extension to the sentinel (`src/provider/protocol.rs:1460`),
  dropping refinements.

### 2.3 Sensitivity is predicted from the configuration

`Marks` (`src/executor/marks.rs:163-178`) walks expressions to predict which parts of which
values are sensitive (`M`, `:23-37`), without values. Its answers drive:

| Decision | Where |
| --- | --- |
| `for_each` refused when sensitive | `src/dag/resource_graph.rs:116-117`, `src/executor/engine.rs:311-312`, `src/main.rs:4660-4666` |
| Output refused without `sensitive = true` | `engine.rs:498` (with `marks.expr`) |
| Marks saved with a resource (`new_sensitive`) and shown masked | `engine.rs:628-631`, `:677` (`config_of`) |
| Marks written by `state export` | `src/main.rs:2536`, `:2551` |
| Which errors hide their text | `EvalScope::marked` (`eval.rs:75`), `configured_marks` (`:296-331`), `involves_sensitive` (`:465-535`) |
| Values kept by `ignore_changes` | `kept_marks`, `KEPT_MARK` (`engine.rs:3197-3225`, `marks.rs:161`) |
| The corpus's sensitivity check | `tests/functions_test.rs:57-58` |

Errors are also masked by text: the run's secret strings are collected (`RUN_SECRETS`,
`eval.rs:335-358`; `row_secrets`, `stored_secrets`, `masked_strings`, `engine.rs:3144-3235`) and
replaced in messages (`mask_text`, `eval.rs:405-437`). T3 needed 16 review rounds and closed
30+ leaks in this machinery (CHANGELOG "Security", first eleven entries). Known over-marking
remains: marks kept by `ignore_changes` are joined across all instances, and
`nonsensitive(toset(var.l))` is refused as a `for_each` (0002 section 4.2, "As built in T3").
A mark into a set is widened to the whole set from the schema after the fact (`set_safe_marks`,
`models.rs:694`; CHANGELOG Fixed, "A secret placed in a set").

### 2.4 Numbers lose precision

`src/executor/number.rs` computes as cty does (512-bit floats, `Bf`, `:440-640`) but stores
results as JSON numbers, so it refuses what JSON cannot hold: arithmetic on or text of an
"ambiguous" f64 (`ambiguous`, `:319`; `check_exact`, `:338`), any quotient of two integers not
exact in 64 bits, because oxid does not know whether an integer came from a function (64-bit in
cty) or a literal (512-bit) (`arith`, `:699-711`), integer results past 64 bits (`:725-734`),
`-0` (`:366-368`), and JSON text with digits past f64 (`check_json_numbers`, `:374`).
`ceil(length(x) / 3)` is refused (roadmap, release blockers).

Number literals reach oxid as `hcl::Number` (`number_to_value`, `src/hcl/parser.rs:1150`): an f64
or a 64-bit integer. hcl-rs parses with hcl-edit 0.10.1, whose number parser
(`hcl-edit-0.10.1/src/parser/number.rs:10-19`) reads floats with `f64::from_str` (so
`1.0000000000000001` is `1`, `1e-400` is `0`) and integers as `u64`, falling back to an f64
past it (so `99999999999999999999` is 1e20; `exact_literals`, `src/hcl/parser.rs`, refuses a
whole literal the f64 does not hold exactly); `-0` is negated as an integer. hcl-edit does keep the literal's source text:
`number` and `neg_number` call `set_repr` with the text they consumed
(`hcl-edit-0.10.1/src/parser/expr.rs:223-252`), readable through `Formatted::as_repr`
(`hcl-edit-0.10.1/src/repr.rs:405`). The conversion to `hcl::Body` (`hcl_body`, `src/hcl/parser.rs:15-28`) drops
it.

### 2.5 The provider boundary is untyped

- Values are encoded from JSON without the schema (`json_to_msgpack`, `protocol.rs:1467-1502`).
  Before that, `coerce_value_to_cty_type` (`engine.rs:3737-3850`) converts leniently: a bool
  becomes `1`/`0` for a number (cty refuses), anything it does not recognise passes through, and
  `"dynamic"` is not encoded in cty's dynamic form. A wrong type reaches the provider, whose
  error may quote a value derived from a secret; `triggers = {x = ["a", "b"]}` fails in msgpack
  (`invalid code=92`).
- An encoding error is swallowed into empty msgpack (`json_to_dynamic_v5`,
  `protocol.rs:1542-1547`, `unwrap_or_default`; the same for v6 at `:1611`).
- Decoded floats become f64 JSON (`:1436-1441`) and lose cty's 53-bit precision on the next
  arithmetic.

### 2.6 State

`resources.sensitive_attrs` holds saved-mark paths (`attr`, `attr["k"]`, `attr[0]`,
`src/state/models.rs:19`, read by `stored_marks`/`read_marks`, `:119-152`); Terraform's cty paths
are read too. `resource_outputs` has no type column (`src/state/schema.rs:70-79`).

## 3. Crates

- No maintained Rust implementation of cty's semantics (conversion, unification, set order,
  marks, refinements, typed msgpack) is known. `cty` on crates.io is C type aliases. hcl-rs's
  `hcl::Value` is JSON-shaped. Provider SDK crates model values for writing providers, not
  cty's conversion rules (not checked in detail; none is in the local registry cache).
- So the model is written in-tree. **No new dependency.** It uses `num-bigint-dig`,
  `num-traits`, `num-integer` (already used by `number.rs`), `rmpv` (already used by the codec)
  and `serde_json` (only at the boundaries, section 7).
- hcl-edit's `Formatted::as_repr` and `visit_mut::visit_expr_mut` (`hcl-edit-0.9.9/src/visit_mut.rs:122`, `:237`)
  give literal source text without a fork.

## 4. The model (`src/cty/`)

A new top-level module, because the evaluator, the provider codec and the state layer all use
it and none should depend on another for it (constitution VII). Files:

| File | Holds | From |
| --- | --- | --- |
| `src/cty/mod.rs` | re-exports | new |
| `src/cty/types.rs` | `Type`, friendly names (`list of string`), cty's JSON type form (`["list","string"]`) both ways, a schema block's implied type | new; `nested_cty_type` (`protocol.rs:1754`) is replaced by the implied type in step 2 (as built in step 1, it stays in `protocol.rs` until then) |
| `src/cty/value.rs` | `Value`, constructors that check element types, access, `equals`, `raw_equals`, marks operations | new |
| `src/cty/number.rs` | `Number`: big floats with a precision | `src/executor/number.rs` (moved with `git mv`); as built in step 1 it also holds `float_text` and its helpers (`big.Float.Text`), `number_string` and `parse_number` (`eval.rs`) |
| `src/cty/set.rs` | set hashing and order | `set_hash`, `set_order`, `functions.rs:1022-1135`, with what they use so that `cty` never depends on `executor`: `go_quote` (`:989`), `float_text` and its helpers (`:821-930`, placed in `number.rs`), `values_equal` (`eval.rs:1338`), `check_unicode15` (`:975`) and the Unicode table `src/executor/unicode15.rs` (moved to `src/cty/unicode15.rs`; `functions.rs` and `eval.rs` then import from `cty`) |
| `src/cty/convert.rs` | `convert`, `unify`, OpenTofu's conversion messages | `Ty`, `unify_types`, `convert_value`, `eval.rs:1747-1912` |
| `src/cty/typeexpr.rs` | type constraints with `optional(T, default)` | `parse_type`, `convert_to_type`, `eval.rs:2475-2629` |
| `src/cty/json.rs` | typed JSON with its own small tokenizer, so numbers keep every digit (`serde_json` is built without `arbitrary_precision`, `Cargo.toml:21`, and turning it on would change `serde_json::Number` for the whole crate and its dependencies); cty's form: errors on unknown and marks; the implied type of JSON text; and the oxid-JSON boundary (section 7) | new; `write_json`, `functions.rs:455-530`, moves here |
| `src/cty/msgpack.rs` | typed msgpack, dynamic values, unknowns and refinements | new; `rmpv_to_json`/`json_to_rmpv` (`protocol.rs:1423-1513`) stay in `protocol.rs` until step 2 replaces them |
| `src/cty/path.rs` | `Path` and the saved-mark text form | `path_steps`, `marked_value`, `mask`, `mask_leaves`, `marks.rs:1057-1150` |

As built in step 1, the moved code keeps its old names where its callers are (`executor::number`,
`eval::{Unsupported, Ty, unify, values_equal, number_string}`, `functions::set_order`,
`marks::{path_steps, mask, ...}`, `unknown::UNKNOWN_SENTINEL`, which now lives in `cty::json`);
the JSON `unify` is `cty::convert::unify_json` beside the typed `unify`.

### 4.1 Types

```rust
pub enum Type {
    Bool, Number, String,
    List(Arc<Type>), Set(Arc<Type>), Map(Arc<Type>),
    Object(Arc<ObjectType>),   // BTreeMap<String, Type>, plus optional attribute names
    Tuple(Arc<[Type]>),
    Dynamic,                   // cty.DynamicPseudoType
}
```

Optional attributes exist only in type constraints, as in cty (`ObjectWithOptionalAttrs`);
conversion removes them. `Arc` makes a clone of a large object type one reference count.

### 4.2 Values

```rust
pub enum Value {
    Null(Type),
    Unknown(Type, Refinement),           // Refinement::None until step 8
    Bool(bool),
    Number(Number),
    String(Arc<str>),                    // NFC, as today (`nfc`, eval.rs:796)
    List(Type, Arc<[Value]>),            // element type
    Set(Type, Arc<[Value]>),             // element type; cty order, no duplicates
    Map(Type, Arc<BTreeMap<String, Value>>),
    Tuple(Arc<[Value]>),
    Object(Arc<BTreeMap<String, Value>>),
    Marked(Box<Value>, Marks),           // never nested directly in another Marked
}
```

- The type of a known value is computed from it; null, unknown and empty collections carry it.
  Constructors check that elements conform (cty's `ListVal` etc.; a null or unknown of dynamic
  type takes the element type, as in cty); code builds collections only through them (the
  variants are public for matching, as built in step 1).
- `Marked` wraps a value as cty's `marker` does, so an unmarked value costs nothing. `Marks` is
  a bit set; only `SENSITIVE` exists. `EPHEMERAL` is added with ephemeral values (still refused
  at load, 0002 section 5).
- Collections share their elements (`Arc`), so a reference that returns a whole resource
  object clones one pointer, where `traverse` clones the JSON tree today (`eval.rs:1114`).
- `equals` is cty's: false for different types (`list(number)` against a tuple); numbers by
  `rawNumberEqual`, integers by value and others by their `Text('f', -1)` at each one's
  precision, so `pow(10, -1) == 0.1` is true and `-0` equals `0`; a null counts as a known
  type (`[null] == [null]` is true, `HasWhollyKnownType`); lists and tuples compare element by
  element and the first unknown or unequal pair decides (`[u, "b"] == ["a", "c"]` is unknown, `["b", u] == ["c", "a"]` false, both
  confirmed in step 1); a set holding an unknown element compares unknown, and sets match elements only of one hash
  text (`toset([0]) == toset([-0])` is false); Go walks objects and
  maps in random order (so OpenTofu's answer for one with both an unknown and an unequal
  attribute varies between runs), oxid in key order.

### 4.3 Unknowns

An unknown has a type: `Unknown(Type::String, ..)` for a planned `id`, `Unknown(Type::Dynamic,
..)` when not even the type is known. A known collection may hold unknown elements; its length
is known for lists, tuples, maps and objects, and unknown for a set of more than one element
holding unknowns (they may turn out equal; `length(toset([u]))` is 1, confirmed with `tofu
console`). `is_known` is shallow and `is_wholly_known` deep, as in cty.

Refinements (cty 1.13+: not null, string prefix, number bounds, collection length bounds) are
represented from the start (`Refinement`, default none) but only filled in step 8, and only for
what the corpus shows OpenTofu deciding from them (section 9). Before step 8 a refinement from a
provider is dropped on decode, as today: the only effect is a value OpenTofu knows being unknown
in oxid, never the reverse.

### 4.4 Marks

Rules, all from go-cty v1.17.0:

- `SetVal` removes the marks of each element (`UnmarkDeep`) and puts them on the set
  (`value_init.go`). So a mark inside a set covers the set, which is what
  `set_safe_marks` (`models.rs:694`) works out today from the schema.
- `ListVal`, `MapVal`, `TupleVal` and `ObjectVal` keep marks on the elements: path-precise.
- Arithmetic and comparison unmark their operands shallowly (`Unmark`) and mark the result with
  both (`value_ops.go`); `equals` unmarks deeply (confirmed in step 1: `issensitive([var.s] ==
  ["a"])` and `issensitive([var.s] == [1])` are true).
- A function call unmarks each argument whose parameter does not allow marks, deeply
  (`UnmarkDeep`), and marks the whole result with everything it removed (`function.go`,
  `Call`).
- Index and attribute access on a marked collection mark the result with the collection's own
  marks (and a marked key's); an element's marks stay with it (confirmed in step 1 with `tofu
  console`: `local.l[0]` of `["pub", var.s]` is not sensitive, `{a = var.s}["a"]` and
  `sensitive(["a"])[0]` are).
- Conversion keeps marks by path (`UnmarkDeepWithPaths`, convert, `MarkWithPaths`), so a list
  converted to a set moves element marks to the set.
- msgpack and JSON encoding refuse marked values (`marshal.go`: "value has marks"); the
  boundaries unmark explicitly and say what they do with the paths (sections 6, 7).

`Value::marked_paths()` gives `(Path, Marks)` for every marked part; `mark_paths` applies them.
These replace `Marks::of`, `expr_paths` and `config_of`.

### 4.5 Numbers

go-cty holds numbers as `big.Float` and the precision matters to results:

| Origin | Precision | go-cty |
| --- | --- | --- |
| literal, string conversion, JSON (state, `jsondecode`) | 512 | `ParseNumberVal`: `big.ParseFloat(s, 10, 512, ToNearestEven)` |
| integers from functions (`length`, `count.index`), msgpack ints | 64 | `NumberIntVal`/`NumberUIntVal`: `SetInt64`/`SetUint64` on precision 0 |
| floats from functions (`pow`, `log`), msgpack floats | 53 | `NumberFloatVal`: `SetFloat64` |
| `a + b`, `a - b`, `a / b` | the larger operand precision | `new(big.Float).Add`/`Quo` with precision 0 |
| `a * b` | the larger operand precision, raised to the exact product's `MinPrec` (at most 512) | `Multiply`: `SetPrec(512)`, `Mul`, then `SetPrec(max(resPrec, MinPrec))` |
| `a % b` | `a`'s precision | `Modulo`, through `Divide` and `Int` |

`Number { prec: u32, kind: Small(i64) | NegZero | Inf { neg } | Big(Bf) }` (as built in step 1;
`Small(0)` is `+0`). `Bf` is
today's 512-bit float (`number.rs:442-590`) with the precision as a field instead of the
constant `PREC` (`:440`), rounding half to even at that precision as `big.Float` does. `Small`
holds an integer whose magnitude is below 2^53, exact at every precision cty uses; an
operation on two `Small`s whose exact result is also below 2^53 stays `Small` and never touches
`BigInt`, which keeps `count.index + 1` and friends cheap. Text is `Text('f', -1)`: the shortest
decimal that rounds back to the same value at the value's precision (`Bf::shortest` today, made
precision-aware). `-0` and infinities are values, as in `big.Float`.

With this, `ceil(length(x) / 3)` is the 512-bit quotient of a 64-bit and a 512-bit number,
ceiled: no refusal. `ambiguous`, `check_exact`, `refuse_ambiguous`, `float_json` and the
quotient refusals (`number.rs:299-345`, `:690-735`) are deleted. Inside evaluation nothing is refused; cty's JSON encoding refuses infinity ("cannot serialize
infinity as JSON"), and oxid's JSON boundary has its own rule (7.2).

### 4.6 Sets

`Value::set(elem_ty, values)` removes duplicates that `equals` finds equal (known true, cty's
`setRules.Equivalent`, so unknowns never merge: `toset([u, null, "a", u])` keeps both unknowns),
comparing only elements of one hash text as cty compares within a hash bucket (so `0` and `-0`
both stay, `-0` first, as the buckets' order has them), and orders by `set.rs` (today's
`set_order`/`set_hash` rules: numbers hash as `big.Float.String`, `Text('g', 10)`,
`functions.rs:1031-1038`; `toset([[1e100], [10]])` puts `[10]` first and elements of one hash
text keep their given order). Known values come first, then unknowns, then nulls
(`toset(["b", u, null, "a"])` is `["a", "b", u, null]`; `setRules.Less`). Functions that take
lists refuse sets where cty does (`element`, `index`, `slice`: "cannot read elements from
set"), and `for` over a set binds `k` and `v` to the element, as OpenTofu does.

### 4.7 Conversion and unification

`convert(v, &Type) -> Result<Value, ConvertError>` and `unify(&[Type]) -> Option<Type>` follow
`cty/convert`: primitive conversions (number to string by `Text('f', -1)`, string to number by
`ParseNumberVal`, `"true"`/`"false"` to bool, and `"1"`/`"0"`, which oxid accepts today in
`to_bool`, `eval.rs:1258`, and which the corpus's cases confirm against tofu), tuple to list/set, object to map, list to set, `Dynamic` placeholders inside
collections unified across elements, null and unknown converted with their type. Errors use
cty's wording, as OpenTofu prints them: a type that does not convert names where
(`element 0: attribute "port": number required, but have tuple`, `attribute "a" is required`,
missing attributes reported first), while a value that does not convert (`"x"` for a number)
prints its message alone (`a number is required`), its path kept apart in `ConvertError`.
Which messages say what was given (`, but have tuple`) is go-cty's
`typesAreLikelyToCauseConfusion`. As in go-cty, a tuple's converted elements are unified again
(`list(list(any))` of `[[1], ["a"]]` is a list of lists of strings), and an object's for a map
of collections or objects; a set whose length is not known (more than one element, some
unknown) converts to an unknown list of the set's own element type; a map converts to an
object whose optional attribute its elements do not convert to, failing only when that key is
present ("map element type is incompatible with attribute ..."). `eval.rs`'s `Ty`, `unify_types`, `unify`, `unify_elements` and `convert_value`
(`:1747-1912`) become calls to these; `functions.rs` keeps its callers through them.

`typeexpr.rs` parses type constraints (`parse_type`, `eval.rs:2475`) into a `Type` plus the
`optional` defaults, and applies defaults as hcl's `typeexpr.Defaults` does: defaults first,
then conversion (confirmed in step 1: a default given for a nested object is itself completed
by the defaults below it, and `optional(number, "5")` is the number 5). Defaults are converted
to the attribute's type when parsed; OpenTofu evaluates them with no references or functions
("Function calls not allowed"), which the caller's evaluator enforces in step 3.

`unify` returns `Dynamic` where a collection, object or tuple meets a dynamic type; go-cty's
conversions then make each value unknown (`unifyAllAsDynamic`), which step 3 must do where it
converts values to the unified type (`Defaults::apply`, which unifies a list's elements as
hcl does, converts instead: the difference shows only there). Objects beside maps (tuples
beside lists) unify to a map (list) first and then again with the rest, falling back to the
most general given type (`coalesce(tomap({a=1}), {b="2"}, null)` is `map(number)`). HCL's conditional does not unify a literal `null` or a
dynamic-typed arm: it takes the other arm's type (`true ? tolist([1]) : null` is
`list(number)`, confirmed in step 1).

### 4.8 Checked in step 1, and what differs

The rules of section 4 were checked against go-cty v1.17.0's source (`convert`, `msgpack`,
`json`, `value_ops.go`, `set_internals.go`, `primitive_type.go`), OpenTofu 1.11.5's
(`configschema` implied types, `decodeVariableType`, `prepareFinalInputVariableValue`) and its
hcl fork's (`typeexpr`), and against `tofu console`; a list or map nested block holding a
dynamically typed attribute implies `Dynamic` (hcldec's tuple and object block specs), nested
attributes have no such rule, and a block of unknown nesting is left out. Where oxid differs on
purpose: objects and maps compare in key order (Go's is random); msgpack holding an empty map
or array for an object or tuple type with members is refused, where go-cty returns an empty
object or tuple of another type; `x % y` with an infinite operand is an error (go-cty panics or
errors depending on how the infinity was made); text with a decimal exponent of 100000 or more
is refused (`Dec::parse`'s cap; binary exponents past 2^332193 likewise), where Go accepts
it; JSON and msgpack values nested more than 100 levels (`cty::MAX_DEPTH`; a type's JSON form
may use two levels per type level) are refused, where Go has no limit, because about 250
levels through decoding, equality and the codecs overflow a 2 MiB thread in a debug build.
Type constraints refuse quoted types and bare collection keywords below the top, as OpenTofu
does, where today's `convert_to_type` accepts them. As in go-cty, a typed JSON decode reads the
first value and ignores what follows (`"1 2"` is 1), while `implied_type` (`jsondecode`)
allows only a closing bracket or brace after it (`jsondecode("[1] ]")` is `[1]`); msgpack
extensions other than 0 and 12 with bodies longer than one byte, and malformed refinements,
are errors; a refinement that the value is null makes it null; other refinements are dropped
until step 8.

## 5. Evaluation

### 5.1 Expressions

`eval_expr` returns `Result<Value>`. Each expression follows hclsyntax's `expression.go`
(confirm each rule there while porting):

| Expression | Type | Unknown | Marks |
| --- | --- | --- | --- |
| literal | number literals 512-bit; `[..]` a tuple, `{..}` an object | — | — |
| template | string | unknown string if any part is unknown (a known prefix is a refinement, step 8) | union of the parts' marks |
| conditional | the arms unified; both converted to it | unknown condition: unknown of the unified type | the condition's marks on the result |
| index, attribute | — | unknown collection or key: unknown of the element type when known, else dynamic | the collection's own marks on the result |
| arithmetic, comparison | number, bool | unknown operand: unknown result | both operands' marks (shallow) |
| `==`, `!=` | bool | not wholly known: unknown | deep marks of both |
| `&&`, `\|\|` | bool | short-circuit kept as today (`eval.rs:588-603`) | both |
| `for` | tuple or object (`[...]`, `{...}`) | unknown collection: unknown of dynamic type; unknown condition or key: unknown result | the collection's marks on the result; a marked key's marks move to the whole object (confirm) |
| splat | tuple; over a non-list, the value as only element; over null, an empty tuple, but a typed null list errors "Splat of null value" as OpenTofu | unknown collection: unknown | the collection's marks |
| object constructor | object | unknown key: unknown object | a marked key's marks move to the object (confirm) |

`for` over a set iterates elements in set order with `k == v`; over a map or object, keys in
order; over a list or tuple, positions. A resource with `for_each` is an object of instances, so
`null_resource.fe[*].triggers` is "Unsupported attribute" as in OpenTofu (0002 gap).

References resolve as today (`resolve_reference`, `eval.rs:819-931`; `resolve_resource`,
`:977-1100`) but over typed values. `EvalContext.resource_states` becomes
`Arc<DashMap<String, Value>>`: each value is the object of the resource's schema type, marked
(section 6.3). An instance not yet planned, or a data source deferred to apply (removed from the map at
`engine.rs:2694-2709`), is an object of the schema type whose attributes are each unknown, as
OpenTofu's planned data objects are, rather than an untyped unknown: so `aws_x.y.tags["a"]` is
an unknown string, not dynamic, and the schema's sensitive paths can be marked on it. The engine gives
`EvalScope` each resource's and data source's implied type once schemas are loaded (it loads
them already for `schema_marks`, `engine.rs:3155`); where none is known yet (the DAG builder)
it is `Unknown(Dynamic)`.

### 5.2 Variables

`build_variable_defaults` (`eval.rs:2357-2447`) returns `HashMap<String, Value>`: the value
converted to the constraint (`any` keeps the value's own type), `optional` defaults applied,
`nullable = false` and validations as today, and the value marked sensitive when the variable is
declared so. Root inputs from `.tfvars`/`TF_VAR_*`/`-var` keep today's parsing. `var_defaults`
(renamed `var_values`) has about 60 uses in `src/` outside `eval.rs` and one in `tests/`; they take `Value` (most only pass it on) and `config_digest`
(`src/main.rs:1284`) hashes the typed JSON form.

### 5.3 Functions

Every call goes through one wrapper that applies the function's specification exactly as
go-cty's `Function.Call` does (v1.17.0, checked):

1. Type check, per parameter in order: a marked argument is unmarked deeply for the check only;
   a null argument to a parameter without `AllowNull` is "argument must not be null"; an
   argument of dynamic type to a parameter without `AllowDynamicType` makes the return type
   `Dynamic` and skips the remaining checks (as built in step 4: the implementation does not run, as
   in go-cty); otherwise the argument must conform (hcl converts it to the
   parameter type first: "Invalid value for \"x\" parameter: ...").
2. The return type is computed from the argument types.
3. Per parameter: without `AllowMarked`, the argument is unmarked deeply and its marks kept for
   the result; without `AllowUnknown`, an argument that is itself unknown (shallow `IsKnown`, so
   a known list holding unknowns is passed on) makes the result unknown. Marks are collected
   from every argument before that decision.
4. Unknown result: `Unknown(return type)` marked with what step 3 removed. Otherwise the
   implementation runs on the unmarked arguments and its result is marked with what step 3
   removed.

The specification of each of the 121 functions (parameter names and types, `AllowNull`,
`AllowUnknown`, `AllowDynamicType`, `AllowMarked`, variadic parameter, return type rule) is a
table in a new `src/executor/funcspec.rs`, one row per function with a link to its go-cty or
OpenTofu source. Names, types and variadics come from `tofu metadata functions -json` (a script
regenerates them, like `scripts/gen-function-corpus.py`); the four flags are transcribed from
the Go source, since the metadata does not give them. The unknown and sensitive cases added to
the corpus (section 10) check the flags.

Implementations get partly-unknown arguments only where the table allows it, so each one
handles unknown elements as its Go counterpart does. This is where OpenTofu keeps known parts:
`length([u, 1])` (a list of known length), `keys({a = u})`, `coalesce("a", u)`,
`anytrue([u, true])`, `concat([u], [1])`, `startswith(u, "")` (0002 gaps). No special case
remains in `call_function` (`eval.rs:1462-1471`).

Porting is in two steps, so that every function keeps working throughout:

- **Adapter (step 3).** The wrapper converts the typed arguments to today's JSON (sets as arrays
  in set order, unknown as the sentinel), calls today's implementation (`builtin`,
  `eval.rs:1948`; `functions::call`, `functions.rs:3235`), and converts the result back with
  the return type of the table (for a `dynamic` return, the JSON's implied type) and the
  precision go-cty gives the function's numbers (a column of the table: 64 for `length` and
  other `NumberIntVal` results, max(64, bit length) for `parseint` (`SetInt`), 53 for `pow` and
  `log`, otherwise the argument's), so `length(x) / 3`
  is already computed as OpenTofu does. Where an
  argument is not wholly known, the adapter returns `Unknown(return type)`, as today: more
  unknown than OpenTofu, never less. Errors from an implementation whose arguments carried
  marks become the generic sensitive error (section 5.4).
- **Native (step 4).** Functions whose results depend on types, sets, unknown elements or
  precision are rewritten on `Value`: type conversion (`to*`), the collection functions
  (`length`, `concat`, `element`, `index`, `slice`, `keys`, `values`, `lookup`, `merge`,
  `flatten`, `distinct`, `contains`, `coalesce`, `coalescelist`, `compact`, `one`, `reverse`,
  `sort`, `transpose`, `chunklist`, `matchkeys`, `range`, `zipmap`, `sum`, `min`, `max`),
  the set functions and `setproduct`, the encoders and decoders (`jsonencode`, `jsondecode`,
  `yamlencode`, `yamldecode`, `csvdecode`), `alltrue`/`anytrue`, `startswith`/`endswith`/
  `strcontains`, the numeric functions (result precision), `sensitive`, `nonsensitive` and
  `issensitive`. String, hash, encoding, network, time and file functions take primitives, so
  the adapter is already exact for them; they move to `Value` signatures mechanically and keep
  their bodies.

`try` and `can` keep their special handling (`eval.rs:1424-1454`). `nonsensitive` removes the
mark on its argument only (shallow), `sensitive` adds one, `issensitive` reads it, all from the
value (today `sensitive`/`nonsensitive` pass the value through, `eval.rs:1981-1989`).

### 5.4 Errors

The rule replaces `involves_sensitive` node for node, with values instead of a prediction:
when an expression node fails and any value it evaluated (an operand, the collection or key of
an index, a function argument, a `for` collection, key or condition, a template part) contains a
mark anywhere, the error's text is replaced by today's `SENSITIVE_ERROR` (`eval.rs:440`),
keeping the `Unsupported`/`InvalidReference` type that `try`/`can` check (`is_uncatchable`,
`:36`). This covers functions whose parameters allow marks, and values derived through locals
(they carry the mark). Inner errors are replaced before their context is added, so an outer
`with_context` never quotes the inner value. Besides, `Value`'s `Display` prints a marked part
as `(sensitive value)`, and the error sites that format values today (`eval.rs:700`,
`:1179-1191`, `:1252`, `:2005`, and `functions.rs`'s `bail!`s) use it. Step 3 adds a test per
site with a marked value. `involves_sensitive`, `configured_marks`,
`EvalScope::{marked, schema_marks}` are deleted. `mask_error` with secret strings stays as a
second net on `eval_expression`'s result (it costs a string scan per error, and only errors),
and so does its list: `EvalContext::secrets` (`eval.rs:254-270`) keeps sensitive variables'
values and stored sensitive values (`row_secrets`, `stored_secrets`), and adds the marked string
leaves of the states in `resource_states`, which replaces the walk by `schema_marks`.
`masked_strings` and `Secrets` (`engine.rs:3144`, `:3295`) and `state_secrets`
(`src/main.rs:745-758`, which masks `history` rows) stay as they are.

`RUN_SECRETS` (`eval.rs:335`) stays for provider diagnostics and forwarded log lines
(`check_diagnostics_v5`, `protocol.rs:1581-1606`), which oxid cannot mark. It keeps today's sources (sensitive
variables at `build_variable_defaults`, `eval.rs:2380`; `sensitive(...)`; stored sensitive
values, `eval.rs:126`) and gains two: every marked string leaf the encoder unmarks before
sending (so derived secrets such as `upper(var.pw)` are included), and every value decoded at a
schema-sensitive path. The text matching in `mask_text` (`:405-437`) is unchanged.

### 5.5 As built in step 3

- `eval::eval(&Expression, &EvalContext) -> Result<Value>` evaluates; `eval_expression` is
  `eval` then `to_json` (`to_oxid_json` at the value's own type), and `attributes_to_value`
  beside `attributes_to_json`. `EvalContext::{var_values, resource_states, each_value}` and
  `bindings` hold `Value`; `ResourceIndex::ForEach(String, Arc<Value>)`, compared and hashed by
  key. `build_variable_defaults` returns typed values: `typeexpr::parse` (an `optional` default
  must be a constant: `check_constant`, "Function calls not allowed"), `TypeConstraint::convert`,
  marked when declared sensitive. Variable errors are cty's messages with the path in front
  (`["a"]: a number is required`).
- `EvalScope::types` holds, by base address, a `StateType` (the schema's implied type and the
  saved marks its schema gives every state), filled from the schemas the engine loads anyway
  (`schema_marks` now returns both). Every insert into `resource_states` goes through
  `EvalScope::state_value(address, &json, saved_marks)`: `from_oxid_json` with the type (the
  JSON's own type without one, or when the state does not conform), then the schema's marks and
  the given ones (`mark_saved`: a path that does not resolve marks its top-level attribute).
  The saved marks are a row's `sensitive_attrs` for stored and refreshed states, the paths the
  typed configuration value marks for planned states and data sources read at plan, and the
  marks apply saves with the row (schema's plus the plan's `new_sensitive`) at apply.
  `store_outputs` has no schemas: the JSON's own types and the rows' marks. A declared instance
  with no state is `EvalScope::unplanned`: an object of the schema type with each attribute
  unknown and the schema marks, else `Unknown(Dynamic)`. Decisions still use `Marks`
  (`involves_sensitive`, output refusal, `for_each` refusal, `new_sensitive`); only
  `EvalContext::secrets` reads values: the string leaves of every marked part of the states
  (`id` at the top left out, as `masked_strings` does), which replaces its `schema_marks` walk.
- Conditionals evaluate both results, as hclsyntax does: an ordinary error in the result not
  chosen is dropped (its type counts as dynamic, as hcl's `DynamicVal` for a failed result),
  and so is an `Unsupported` one, as before this step (where OpenTofu has a value there of
  another type, the chosen result can convert differently); an `InvalidReference` fails.
  Neither result is dynamic where `unify` runs, so go-cty's `unifyAllAsDynamic` cannot apply
  there; it is applied by `cty::convert::unify_values`, which `Defaults::apply` uses.
- `for` checks its condition once with unknown variables first, as hclsyntax does. A splat on
  any expression (`[x][*]`, `f(x).*.a`) parses to `Expression::Splat`, whose `each` reads the
  element bound to `eval::SPLAT_ITEM` (a name HCL cannot spell). A resource with `count` is a
  tuple of its instances, one with `for_each` an object. `try` is `Unknown(Dynamic)` when its
  first successful argument is not wholly known (hcl's `tryfunc`).
- `src/executor/funcspec.rs` holds the return types (generated by `scripts/gen-funcspec.py`
  from `tofu metadata functions -json`) and the wrapper; the four `Allow*` flags are not
  transcribed yet: the adapter does not need them, and step 4 adds them with the native
  functions. Native already: `tostring`, `tonumber`, `tobool`, `tolist`, `toset`, `tomap`
  (OpenTofu's `MakeToFunc`, with its messages), `sensitive`, `nonsensitive` (shallow `Unmark`),
  `ceil` and `floor` (at the argument's precision, which `ceil(length(x) / 3)` needs). The
  adapter's precision column covers `length`, `index`, `signum`, `timecmp` (64), `pow`, `log`
  (53) and `parseint`; any other number a function returns reads back at 512 bits, so a
  64- or 53-bit number passed through a function (`element([length(x)], 0)`) loses its
  precision until step 4. An argument holding a number JSON cannot hold is refused as
  `Unsupported`; an implementation's error whose arguments carried a mark becomes
  `SENSITIVE_ERROR`. `coalesce`'s result takes its arguments' unified type (a list and a set
  give a list, as `tofu console` shows). The length of a known map or object with unknown
  values stays known (the one special case left for step 4 to remove).
- `is_set_expr` is deleted: `for_each` is judged by the value's type, as OpenTofu's
  `performTypeAndValueChecks` does (a set of dynamic element type, `toset([])`, is accepted;
  a set of another element type names it). Known keys with unknown values are still refused.
- In oxid's JSON (7.2) a value at a `Dynamic` position is plain JSON unless its type holds a
  list, set or map, or it holds a number JSON cannot hold; then it is written with its type as
  `{"\u0000oxid:typed": [type, value]}` (`cty::json::TYPED_KEY`, a key with NUL bytes, as the
  unknown sentinel has, so no configuration or provider value is taken for one, and one in a
  value is refused at the boundary; PostgreSQL's JSONB refuses NUL, so that backend stores the
  key as `JSONB_TYPED_KEY`, `"\u0001oxid:typed"`, and turns it back on read).
  The form is decided by the type, so a value is written
  alike whether or not it is known yet and an approved plan's value matches the plan at apply
  (`known_values_match`). `from_oxid_json` reads it back wherever it is, so a reader without a
  schema finds it at any depth; `from_plain_json` (the configuration in `decode_config`, a
  function's result) is the same reader. So a list, set or map a provider returns for a
  dynamic attribute, a typed null or unknown of one, and such a number keep their type through
  plans, journals and rows; `current_stored_state` writes an old `[type, value]` pair or cty's
  `{"value", "type"}` (rows imported from Terraform) in that form when needed. This replaces
  6.2a's refusal of such numbers. The plan display, plan JSON (`before`, `after`,
  `planned_values`), `state show` and the secrets collected from stored marks
  (`masked_strings`) see the plain value (`strip_wrappers`); `state export` writes cty's form
  (`wrappers_as_cty`), as Terraform state holds dynamic values; `history` and `oxid query`
  show what is stored. `from_oxid_json` refuses JSON nested more than `MAX_DEPTH`, as the
  decoders do (`jsondecode` of 101 levels), and the evaluator at that depth runs on a 2 MiB
  thread (`tests/typed_eval_test.rs`). A row written by an earlier version holds such a value
  plain: `determine_action`, `replace_paths` and apply's unchanged check compare states with
  `same_values`, which takes a value written with its type as equal to it written plain, so
  such a row plans no change (with `-refresh=false` too) and apply makes no provider call for
  it (`tests/cli_regressions_test.rs`, `rows_of_the_previous_version_plan_no_changes`, with
  `OXID_PREV_BIN`; `tests/eval_test.rs`, `determine_action_cases`, for the dynamic form).
- `store_outputs` reads the states with the schemas' types and marks
  (`ResourceEngine::state_types`), as plan did, so outputs after apply evaluate as at plan.
- References to undeclared variables, locals, resources and data sources are
  `InvalidReference` (OpenTofu rejects them before evaluating), so they fail in a conditional's
  result not taken too.
- `||` and `&&` follow hclsyntax's short-circuit: both operands are evaluated, and one that
  decides gives the result, with the marks of the operands that evaluated, even beside an
  unknown or a failed one
  (`u || true` is true, `[1][5] || true` true); a known non-bool operand, an unsupported
  feature or an invalid reference fails. Null operands keep oxid's earlier rule.
- An unknown tuple indexed by a known number checks the index against its type's length and
  gives that element's type; a splat on an unknown non-sequence evaluates what follows `[*]`
  on an unknown of its type, for its errors. `coalesce` of arguments whose types unify only to
  dynamic returns the first non-null argument as it is (go-cty converts each to dynamic;
  `""` is passed over only for a string result). Indexing an object by a marked key does not
  mark the result (hcl's `Index` unmarks the key there); a template converts an unknown part's
  type too, so an unknown list there is an error, as in hcl. A schema whose implied type cannot be had still gives its sensitive attributes
  (the type is then dynamic). An `EvalContext` caches each local's value (shared by its
  clones; a context lives for one node, whose dependencies are complete, and a local does not
  depend on `count`, `each` or `for` variables), so evaluating both results of a conditional
  does not evaluate a local twice; `with_scope` starts a new cache.
- `config_digest` hashes each variable's cty JSON with its type, so a plan saved by an earlier
  version is refused as made from another configuration.
- Still JSON at the provider boundary: the configuration is evaluated typed, written with
  `to_json` and decoded by `decode_config` (6.2a). A number JSON cannot hold in a
  configuration value reaches a dynamic attribute as the string of its digits (a number or
  string attribute reads it correctly).
- The corpus test evaluates typed and compares cty's JSON text of the value (numbers by value,
  past f64 by every digit). 36 cases marked `@unsupported` (number precision, `-0`, sentinel
  text) now give OpenTofu's recorded value and are no longer marked so.

### 5.6 As built in step 4

- `src/executor/funcspec.rs` holds one row per function (`SPECS`): its parameters with their
  types and go-cty `Allow*` flags, its variadic parameter and its return type.
  `scripts/gen-funcspec.py` prints the rows from `tofu metadata functions -json`, with the
  flags transcribed into the script from the Go source (go-cty v1.17.0 `stdlib`, OpenTofu
  1.11.5 `lang/funcs` as `lang/functions.go` maps each name, go-cty-yaml v1.1.0); it checks
  them against the metadata's `is_nullable`. `funcspec::call` does what hclsyntax's
  `FunctionCallExpr` and go-cty's `Function.Call` do: arity, conversion of each argument to its
  parameter's type, then 5.3's rules in go-cty's order (the null and dynamic-type checks stop
  at the first argument of dynamic type its parameter does not allow), the return type, and
  the implementation. Errors of the conversion, the null check and the rewritten collection
  functions name the parameter as hclsyntax does (`Invalid value for "start_index" parameter:
  ...`); the primitive functions' bodies keep their own texts. An error of a call whose
  arguments carry a mark anywhere is `SENSITIVE_ERROR`, as in step 3, also where the
  parameter allows marks.
- The adapter is gone, and so is `eval.rs`'s `builtin`: every function is in `functions.rs` on
  `Value`, with go-cty's type function (`return_type`, for the functions whose return type
  depends on the arguments) and implementation (`implementation`). The functions of 5.3's
  list are ported from their Go sources, including where OpenTofu's differs from go-cty's
  (`length`, `index`, `lookup`, `coalesce`, `matchkeys`, `one`, `sum`, `transpose`,
  `alltrue`/`anytrue`, `startswith`) and its quirks (`element` of an unknown list is unknown
  without the list's marks; `matchkeys` with an unknown comparison is an empty list). Two
  refinements that make a value known are followed, since the corpus shows them: `sort` of a
  known list holding unknowns is a list of that many unknown strings, and `setproduct` whose
  arguments' length bounds multiply to 0 is a known empty collection (to 1, a known collection
  of one unknown element). The primitive functions
  keep their bodies behind typed argument helpers; a parameter that allows marks (`file`'s
  path, `base64decode`) gives its marks to the result, as each Go implementation does.
  `format`, `formatlist`'s rows and `yamlencode` still format from oxid's JSON of their
  (wholly known) arguments, and refuse a number JSON cannot hold, and `-0` (which they would
  print as `0`), as `Unsupported`;
  `yamldecode` reads its result with the JSON's implied type (go-cty-yaml's). What those
  bodies build as JSON is read as cty reads JSON text (`json_value`), so a result equal to the
  unknown sentinel is a string, not an unknown. `jsondecode` is `cty::json::implied_type` then
  `decode`, refusing an object key not in NFC as before; JSON nested past `MAX_DEPTH` is now
  `Unsupported` (Go has no limit), so `try` and `can` do not take it for an ordinary error.
  `issensitive` is implemented (the value's own mark; unknown for an unknown).
- Numbers keep the precision go-cty gives them: a function passing a value through keeps it,
  `length`, `index`, `signum` and `timecmp` give 64 bits, `pow` and `log` 53, `parseint` the
  integer's bits, and `abs`, `ceil`, `floor`, `sum`, `min`, `max` and `range` compute at their
  arguments'. So `pow` no longer refuses results that are not short decimals.
- The one special case of step 3 (the length of a map or object with unknown values) is gone:
  `length` allows unknowns and reads the type.
- The corpus test compares, besides the value, the type (`type(expr)`) and the marked paths
  read from the value as the generator walks them (`sensitive_paths`, `None` for a wholly
  unknown result), and compares values by their cty text with every digit (before, numbers
  compared as f64s). That exposed three bare literals (`-0`, `1.0000000000000001`, `1e-400`)
  that were never read exactly; they are step 6's and are listed in `gaps.txt` under it. Every
  step 4 entry of `gaps.txt` closed, and 30 cases marked `@unsupported` (number precision,
  `-0`, sets of numbers in `setproduct`, the unknown sentinel's text, `issensitive`) give
  OpenTofu's recorded value and are no longer marked. The generator read an object type's key
  that starts with a space without it (`csvdecode(" a,b\n1,2\n")`); it reads the indentation
  now, and that case's recorded type is corrected.

### 5.7 As built in step 5

- The shadow commit (42963c2) made every decision both ways in debug builds and listed each
  difference with its OpenTofu 1.11.5 evidence (`SHADOW_KNOWN`). The suite found these kinds,
  none a mark `Marks` had that values lack where OpenTofu has it:
  - over-marks of `Marks` removed: run secrets joined across the instances of a `for_each`
    resource (`null_resource.fe["b"]` noted the plain `each.value` of `fe["a"]`'s sibling); a
    `for` whose condition leaves every entry out (`[for k, v in try({a = var.pw}, var.extra) :
    var.pw if k == "z"]`, `issensitive` false in `tofu console`) refused as an output; an error
    of a splat over a `for_each` resource with a sensitive attribute was shown, and is now hidden
    (values hide more: the splat read a marked object);
  - marks values keep that `Marks` folded into a whole one: `sensitive(["p", var.pw])` and a
    sensitive variable in a schema-sensitive map are saved with their inner path too
    (`input`, `input[1]`), as OpenTofu's `sensitive_attributes` holds both (`tofu apply` of
    `terraform_data`);
  - a conversion function of a marked unknown (`tonumber(random_password.p.result)` at
    plan) is unknown and unmarked, as in OpenTofu (`MakeToFunc` allows marks, not unknowns, so
    go-cty's `Call` drops them; `tofu plan` of `output "o" { value =
    tonumber(sensitive(terraform_data.u.output)) }` is not refused). So apply now saves the
    marks of the configuration it applies, known then (with the plan's, never fewer), and
    `store_outputs` refuses an undeclared output whose value carries a mark again at apply;
  - `nonsensitive` of a value `ignore_changes` keeps from a row saved before this step, whose
    inner marks were folded into the whole attribute's: its parts are marked (`kept_parts`),
    as `Marks` kept them, by every reader of the kept value (plan, apply and `store_outputs`,
    whose omission the first cold review found as an output leak). They are not saved: a row
    cannot tell its version, and saving them made rows this version writes plan a marks-only
    update (second cold review).
- The switch: `for_each` is refused from its value's own mark (`refuse_sensitive_for_each` in
  `resource_graph.rs`, first, before any other check; not for destroy; drift uses it too), so
  `nonsensitive(toset(var.l))` is taken. A `for_each` over a resource attribute is refused as
  not known until apply, as before, where `Marks` (with the schemas) named it sensitive first.
  Outputs are refused from `has_marks()` of their value at plan and again at apply, where
  every output is evaluated before any is shown or stored, and a data source read at apply
  takes the marks of its configuration evaluated again. Until it is read it is an unknown
  object holding the known values its configuration gives, with their marks (OpenTofu's
  `PlannedDataResourceObject`), so an output of a plain one is not refused. Errors:
  `eval_expr` counts, per thread, the values holding a mark that evaluation reads (each
  result, and each value a reference walks through), and hides an error whose node read one
  below it, or that fails inside `sensitive(...)`; a counter, not a walk of the expression,
  so it costs one `has_marks` per node. `new_sensitive` is the schema's marks and the planned
  value's own: the configuration value's marked paths, but under an attribute
  `ignore_changes` keeps (not on a replacement) the stored row's marks of this instance.
  Marks-only updates compare stored and new marks as they mark the object (`marked_parts`),
  so a mark written by `Marks` in another form plans none; where the new marks only make the
  stored ones precise (`marks_only_precise`: every stored mark covers or lies inside a new
  one, and every new one a stored one), the change stays a no-op with `resave_marks`, which apply saves with the
  upgraded states (`save_upgraded_states`, no provider call) and plan reports in one note line;
  a value that becomes marked, or an attribute no longer marked at all, is still an update,
  which apply saves fenced on its lock as before. Run secrets are the marked strings
  of each configuration before it is sent and of each state that is typed (`note_marked`).
  Provider blocks' values are noted too. `drift` expands `for_each` as plan does
  (`evaluate_for_each`), so a list made from a secret is refused, not shown as a key.
  `state export` evaluates each instance's configuration against the stored rows
  (`configured_marks_of`, leaving out what an attribute `ignore_changes` keeps takes from the
  row) and refuses when one fails. `marks.rs` is deleted; the path helpers
  are `cty::path`.
- Not done: the schema's marks are still whole top-level attributes, so an output reading a
  block's plain part (`attached_disk[0].source`) must still be declared sensitive (section 13);
  that needs the schema's nested sensitive paths in `StateType`.

## 6. Provider boundary

### 6.1 Encoding

`ProviderSchema` (`protocol.rs:132`) gains the implied type of each resource and data source
block, computed once per type and cached beside the JSON (`memo`, `:244`). Every
`json_to_dynamic_*` call becomes `encode(&Value, &Type)`:

- the configuration is decoded against the block as OpenTofu decodes blocks: attributes
  converted with `convert`, nested blocks built from oxid's block maps (a block written once
  becomes a list of one for a list or set block, as `populate_block_attributes` does at
  `engine.rs:3675-3680`), missing attributes null. OpenTofu's "blocktoattr" fix-up is kept: a
  block written for an attribute of type list or set of objects (`ingress {}` on
  `aws_security_group`) is accepted as an element, which `coerce_value_to_cty_type` does today
  at `engine.rs:3751-3756` (called from `:3647-3649`); whether a key was written as a block
  comes from `ResourceConfig.block_paths` (`src/config/types.rs:171-173`), so in `.tf` a plain map
  value for a `list(object)` attribute is still "a list is required". `.tf.json` and YAML give
  no `block_paths` (`json_parser.rs:25-27`; the HCL parser fills them, `parser.rs:351`), and
  OpenTofu's JSON syntax accepts an object there, so for them a single object keeps being
  wrapped, as today (`tests/e2e/02-pure-tf-json`, `05-aws-tf-json` cover it). (Superseded, 6.2a:
  OpenTofu's JSON syntax reads an attribute as an attribute; those e2e cases hold only block
  types.) Errors are OpenTofu's: `Inappropriate value
  for attribute "x": a number is required.`, `element "x": string required` (for `triggers =
  {x = ["a", "b"]}`). `coerce_value_to_cty_type`, `populate_block_attributes` and
  `populate_object_from_cty` (`engine.rs:3633-3880`) are replaced.
- numbers as go-cty's `msgpack/marshal.go`: an int64 when exact, a float64 when exact and not
  an integer, otherwise the decimal text; infinities as float64.
- `Dynamic` attributes in cty's dynamic form, a two-element array of the JSON type and the
  value (0002 section 4.8; T9 then only confirms azapi's dynamic attributes and adds its
  regression test).
- unknowns as extension 0; refinements as extension 12 from step 8.
- marks: the value is unmarked deeply first (the provider never sees marks, as in OpenTofu) and
  each marked string leaf goes to `RUN_SECRETS`.
- an encoding error is an error, never empty msgpack (`protocol.rs:1544`, `:1613`).
- the provider configuration (`configure`, `protocol.rs:613`, `:630`) is encoded with the
  provider block's implied type and `provider_meta` (`build_provider_meta`, called at `:669`,
  `:814`, `:949`, `:1090`) with the provider_meta block's, both kept in `ProviderSchema` beside
  the resource types (as built, no provider_meta type: 6.2a).
- `build_full_resource_config` (`engine.rs:3615`) has two jobs today. Padding stored or upgraded
  states with null attributes (its engine calls at `:549`, `:1154`, `:1628`, `:1970`, `:2716`,
  `:3109`, `:4069`, `:4081`, and `src/main.rs:3274`, `:4569`) keeps its JSON signature and its
  lenient behaviour: those values come from providers and are decoded typed at the boundary.
  Decoding configuration (the `pad` of `plan_node`, `:2445`, and apply's) moves to the new
  `decode_config(&Value, &Block, &block_paths) -> Result<Value>`. Each call is classified in
  step 2; `tests/nested_attributes_test.rs` and `tests/provider_compat_test.rs` test both (as built, `nested_attributes_test.rs` tests decoding and `provider_compat_test.rs` both); `encode_json_msgpack` and
  `decode_msgpack_json` (then `protocol.rs:1504-1513`, used by `tests/eval_test.rs:699-712` and
  `tests/nested_attributes_test.rs:144`) take a type.

### 6.2 Decoding

`decode(bytes, &Type) -> Value`, as `msgpack/unmarshal.go`: ints to 64-bit numbers, floats to
53-bit, strings in a number position parsed at 512; any extension is an unknown of the expected
type (refinements read in step 8); a `Dynamic` position reads the two-element form. A value
that does not conform to the schema type is an error naming the attribute. Strings are
normalized to NFC as cty's `StringVal` does, which `rmpv_to_json` does not do today; the same
holds for strings read from state JSON.

### 6.2a As built in step 2

- `ProviderSchema::{resource_type, data_source_type, provider_type}` give the implied types,
  computed once and cached beside the JSON memos. No provider_meta type is kept: oxid always
  sends provider_meta null (`build_provider_meta` returned `Null`), and a null is msgpack nil
  whatever its type, so it is written as nil directly. `ProviderSchema`'s unused `provider_meta` JSON field was removed.
- The codec is `to_msgpack` = `from_oxid_json(&json, &ty)` then `cty::msgpack::encode`, and
  `from_msgpack` = `cty::msgpack::decode` (or `cty::json::decode` for a JSON-only
  `DynamicValue`) then `to_oxid_json`. Every RPC needs the schema type; a type the schema does
  not have is an error. Errors from both are masked with `RUN_SECRETS`, as provider errors are.
  `encode_json_msgpack`/`decode_msgpack_json` take the type. `rmp-serde` is no longer used and
  was removed.
- `decode_config(&Json, &schema, Option<&HashSet<String>>) -> Result<Json>` (in `engine.rs`)
  returns oxid's JSON, since the engine still holds JSON. `Some(block_paths)` is native syntax:
  a block written for an attribute is "Unsupported block type" and a block type set with `=`
  "Unsupported argument" (hcl's messages), except blocktoattr's blocks for a list or set of
  objects, which apply unless OpenTofu's `skipFixup` holds for the schema (a nested attribute,
  or a tuple, object, map of objects or nested non-primitive collection anywhere). `None` is
  JSON syntax, chosen by `written_blocks` for `.tf.json` (provider blocks keep their
  `block_paths` in `ProviderConfig` too, `None` in `.tf.json`, and decode the same way): there an attribute is always decoded as an
  attribute (OpenTofu's blocktoattr prefers the attribute reading in JSON, `effectiveSchema`;
  section 6.1's statement that JSON syntax accepts an object for a list of objects was wrong),
  and a block type takes an object or a list of them (a single block, a list of one).
  YAML configurations make no resources (`yaml_to_workspace`), so they need no case. A
  nested attribute converts to its spec type (`configschema.Object.specType`: optional and
  computed attributes optional), so its required attributes are required. A blocktoattr
  block's argument the element type lacks is "Unsupported argument". An unset group block is
  decoded as an empty block (hcldec's `DefaultSpec` with `EmptyValue`); a single block
  written twice is "Duplicate X block" (hcldec's message without its range), and `.tf.json`
  may give one as a list of none or one, and a map block's label a list of one body (a list of
  label objects, which hcl's JSON syntax also takes, is not read). A non-block value in JSON
  syntax gets hcl's "Incorrect JSON value type" message; a null in a list of bodies is a block
  with no content (hcl's `unpackBlock`), and `{}`, `[]` or null for a map block is "Missing block label". An attribute in a nested block is named by its dotted
  path (`rule.port`) where OpenTofu names it alone and shows the source range, which oxid does
  not have. hcldec's "Missing required argument" and block `min_items`/`max_items` are not
  checked here: the provider reports them, as before. Keys the schema lacks are left out
  (plan refuses them first, `check_config_against_schema`). Map-nested blocks cannot be
  written in `.tf` yet: the HCL parser dropped block labels (`parse_nested_block_as_value`), an
  older gap; it now refuses a labelled nested block. In native syntax a map block written
  without a label is hclsyntax's "Missing key for rule"; in JSON syntax a null body is no
  block. A destroy still sends the decoded
  configuration, where OpenTofu sends null; an invalid configuration refuses a destroy in both
  (OpenTofu validates first). The v6 plan and read-data-source calls leave provider_meta
  absent, as OpenTofu does for a provider without a meta schema.
- `build_full_resource_config` keeps only padding (no conversions): stored and upgraded states
  come from providers, and `from_oxid_json` does the scalar conversions a stored state may need.
- A value of a `Dynamic` attribute, and a list or map block holding one (whose implied type
  is `Dynamic`), crosses the JSON boundary as plain JSON, so it is re-read with its JSON's
  implied type: a list, set or map a provider returned there, or one of the block's typed
  attributes, is sent back on the next RPC as a tuple or object, and a typed null as a
  dynamic null. Step 3 removes this when `resource_states` is typed. Rows saved by earlier
  versions for a dynamic attribute hold `[base64 of the type's JSON, value]`. Only stored
  state reads that pair, in `upgrade_stored`: at the current version `current_stored_state`
  replaces it, at each dynamic position of the schema type, with its value converted to the
  stored type (so does cty's `{"value", "type"}` form, exactly those keys and a type cty reads,
  which rows imported from Terraform state hold); the type itself is then lost at the JSON
  boundary as for any dynamic value (list as tuple, map as object) until step 3; after a version
  change it is sent with its type (below). A pair whose decoded text is not exactly one type's
  JSON stays a list; configuration and plans never read the pair.
- A value in a `Dynamic` position holding a number a JSON number cannot hold (more digits than
  an f64 keeps) cannot be written as oxid's JSON (7.2), so decoding a provider response with
  one fails. After ApplyResourceChange that is `undecodable_state`: no `ApplyFailed`, so the
  intent journal keeps the operation and the next run reports it for recovery, as for any
  undecodable response. Step 3, with typed `resource_states` and plans, removes the limit.
- `upgrade_stored` calls UpgradeResourceState only after a schema version change, as before.
  OpenTofu calls it for every stored object (`upgradeResourceStateTransform`), first removing
  the attributes the schema no longer has (`removeRemovedAttrs`). oxid does that removal
  locally at the current version (`current_stored_state`: `strip_removed_attributes` at
  any depth, dynamic values left alone; a map block's or map attribute's elements included) and skips the call, to keep section 12's gate: the call costs one RPC per stored
  object, measured at N=1000 (two runs each) as no-op plan with refresh off 0.28 s to
  0.31-0.32 s, with refresh on 0.38-0.39 s to 0.42 s, and destroy 0.39-0.40 s to 0.47-0.49 s.
  The provider's own same-version fix-ups are therefore skipped, as they were before this
  step. After a version change the stored state goes as UpgradeResourceState's
  `RawState.JSON`, which providers read as cty JSON of the old schema: oxid keeps no old
  schemas, so it sends the state as stored except that each value at a dynamic position of the
  current schema is written in cty's dynamic JSON form (`{"value", "type"}`, the type of an old
  pair, else the JSON's implied type; `old_version_state_json`). A dynamic attribute the old
  schema had where the current one does not is sent as stored.
- `decode_config`'s parsed schema (`ConfigSpec`: attribute types, spec types, `skipFixup`) is
  built once per resource and data source type and cached in `ProviderSchema`
  (`config_spec`), as the implied types are.

### 6.3 Marks on provider values

Planned, applied, refreshed and read values come back unmarked. As OpenTofu does, the engine
marks them with the configuration value's marked paths plus the schema's sensitive paths before
storing them in `resource_states` (one helper replaces the 14 direct inserts,
`engine.rs:369-2737`, `main.rs:2011-2015`). A stored row is read with its `sensitive_attrs`
applied (section 7.1). So every later reference sees the marks, whether the value is known or
not.

## 7. State, plans and outputs

### 7.1 Resource rows

`attributes_json` keeps its format. A row is read into a `Value` with the schema's implied type
(`cty::json::decode` on the `attributes_json` text, not through `serde_json`, so numbers keep
their digits, at 512 bits as cty's JSON unmarshal) and marked at its stored paths;
a path that does not resolve marks its top-level attribute, as `marked_value` does today
(`marks.rs:1076-1093`). Without a schema (provider not installed) the JSON's implied type is
used, as today.

The marks saved with a row are `marked_paths()` of the value apply stores (configuration marks,
schema marks, marks of values `ignore_changes` kept from the prior object, per instance),
written in today's saved-mark text form. Set elements never appear in them (section 4.4). Rows cannot be told apart by version, so
`set_safe_marks` (`models.rs:694-726`, its no-schema branch included) is still applied to every
stored mark when a row is read; it changes nothing for marks written by T4a. Existing rows need
no migration.

### 7.2 The JSON boundary

`PlannedChange` (`engine.rs:67-121`), saved plans (`src/main.rs:1221-1240`), the intent journal
and the plan JSON keep `serde_json::Value`. Converting the whole engine is T6's and T7's work
and buys nothing for this track. The conversion is one pair of functions in `cty/json.rs`:

- `to_oxid_json(&Value, &Type) -> Result<(Json, Vec<Path>)>` (the type says where a number
  may be written as a string, below): unknown as today's sentinel, marks returned as paths,
  numbers as JSON numbers when `serde_json` writes the same decimal as cty's text (`-0` as
  `-0.0`, the one JSON number that keeps the sign). Any other number (a 512-bit `1 / 3`, or a 53-bit provider float `0.1` times a literal
  `2`, whose 512-bit product has about 55 digits) is written as a JSON string of its cty text,
  as go-cty's msgpack writes such numbers. `from_oxid_json` reads a string in a number position
  of the type as a number, so the value survives. In a `Dynamic` position a string cannot be
  told from a number; there such a number is refused as `Unsupported`. The plan display and
  plan JSON show such a number quoted (T7 may print it bare). Read back, a number has 512 bits, as after
  OpenTofu's own JSON state round trip (cty's JSON unmarshal); a 53-bit provider float kept in
  a saved plan therefore computes at 512 bits at apply, where OpenTofu's msgpack plan keeps 53.
  Only digits past the 17th of arithmetic on such a float can differ (`0.1` from a provider
  times `3` is `0.3` after the round trip, `0.30000000000000001665...` in OpenTofu). A known string equal to the sentinel is refused, as
  `not_marker` does today.
- `from_oxid_json(&Json, &Type) -> Result<Value>`: the reverse, with the schema type.

State is different: `attributes_json`, stored outputs, `output -json` and `state export` are
written by `cty::json` from the typed value, with every number bare and exact (cty's
`Text('f', -1)`), as Terraform writes state; never quoted. Readers that parse those columns with
`serde_json` (`state show`, `history`, the formatter) see such a number rounded to f64 for
display only; `state export` and evaluation read them with `cty::json`. `oxid query` returns the
stored text.

The sentinel survives only as this serialization of an unknown in oxid's own JSON files and
structs; evaluation, functions and the provider codec never see it. `unknown.rs` keeps the
JSON-side helpers its callers outside evaluation use (`known_values_match`,
`known_attr_matches`, `strip_unknowns`, `unknown_paths`, `unknown.rs:35-203`; the formatter at
`formatter.rs:1`, `:457`, `:592`, `:716`, `:775`).

### 7.3 Outputs

A migration (8, both backends) adds `resource_outputs.value_type TEXT NULL`, cty's JSON type
form. `StateBackend::set_output` (`src/state/backend.rs:235-243`) and `OutputValue`
(`models.rs:223-233`) gain the type, so every caller of `set_output` changes (about 25, most in
tests); `import tfstate` stores the `type` the Terraform state already holds for each output.
Like Terraform state, the type is plain text even for an output PostgreSQL stores encrypted, so
it shows attribute names and tuple lengths of a sensitive output. Apply stores the output
value's type; `output -json` and `state export` read it, and
fall back to `cty_type` (`models.rs:530`) for rows written before. This closes the CHANGELOG
"Known limits" item on output types and the roadmap's Track G follow-up. Outputs stay sensitive
as declared; an undeclared output whose value carries a mark is refused (step 5) at plan and
again in `store_outputs` at apply (`src/main.rs:2050-2066`, whose comment relies on the plan
today), since a value unknown at plan, such as a data source read at apply, gets its schema
marks only then. A regression test covers that case.

### 7.4 Import and export

`import tfstate` reads `sensitive_attributes` as today. `state export` keeps its behaviour
(CHANGELOG "Added", `oxid state export`): stored marks, schema marks, and the marks the
configuration gives. The last are no longer predicted by `config_of` (`src/main.rs:2536-2551`):
export evaluates each instance's configuration as plan does, without providers (resource
references read from state, anything else unknown; marks travel on unknowns too), and writes
the value's `marked_paths()`. Rows imported or synced and never applied keep getting the
configuration's marks. If an instance's configuration fails to evaluate, export refuses and
writes nothing, as it already does for rows it cannot write faithfully.

## 8. Changes by file

| File | Change | Step |
| --- | --- | --- |
| `src/cty/*`; `mod cty` in both `src/lib.rs:3-11` and `src/main.rs:30-38` (the binary compiles the modules again) | new (section 4) | 1 |
| `src/executor/number.rs` | moved to `src/cty/number.rs`, gains precision; refusals deleted | 1, 3 |
| `src/executor/eval.rs` | typed evaluation; `Ty`/unify/convert/type parsing moved out; `involves_sensitive`, `configured_marks`, marks fields of `EvalScope` deleted; `eval_expression` keeps a JSON-returning wrapper for the tests and callers not yet moved | 3, 5 |
| `src/executor/funcspec.rs` | new: the table and the call wrapper | 3 |
| `src/executor/functions.rs` | set code moved to `cty/set.rs`; native ports; `Value` signatures | 1, 4 |
| `src/executor/marks.rs` | analysis deleted; path helpers moved to `cty/path.rs` (their callers: `protocol.rs:1809`, `models.rs:664`, `:707`, `engine.rs:4910`, `formatter.rs:188`, `:323`, `:982`, `:1108`, `tests/state_test.rs:194`); file removed | 1 (move), 5 |
| `src/executor/unknown.rs` | only JSON-side helpers remain (7.2) | 3 |
| `src/executor/engine.rs` | typed `resource_states` and variables; configuration decoded against the schema; marks from values for `new_sensitive`, `sensitive_attrs`, output refusal, `ignore_changes`; `coerce_value_to_cty_type`, `populate_*`, `kept_marks` and `schema_marks` removed (the secrets helpers stay, 5.4) | 2, 3, 5 |
| `src/provider/protocol.rs` | typed codec with the schema type (6) | 2 |
| `src/dag/resource_graph.rs` | typed `count`/`for_each`; known keys with unknown values reported to T5 as such (still refused until T5); sensitive `for_each` refused from the value; `is_set_expr` (`:653-683`) deleted | 3, 5 |
| `src/config/types.rs` | `ResourceIndex::ForEach(String, Arc<Value>)` (today the value as JSON text, `:672-676`), compared and hashed by key; `Value::Number(String)` for literals whose text an f64 or i128 does not hold | 3, 6 |
| `src/hcl/parser.rs`, `src/hcl/mod.rs`, `src/hcl/json_parser.rs` | literal source text (step 6) | 6 |
| `src/output/formatter.rs` | none beyond imports (marks are paths, unknowns the sentinel, as before) | 5 |
| `src/state/models.rs`, `backend.rs`, `schema.rs`, `postgres_schema.rs`, `migration.rs`, `sqlite.rs`, `postgres.rs` | output type column (`set_output` signature, tfstate import of output types); typed reading of rows | 7 |
| `src/main.rs` | `store_outputs`, `state export`, drift's `for_each` refusal (`:4660-4666`) | 5, 7 |
| `tests/functions_test.rs`, `tests/fixtures/functions/*`, `scripts/gen-function-corpus.py` | types, unknown and sensitive cases; sensitivity from values (`Marks` at `:16`, `:57-58`, `:494-495`); `:137`, which asserts `length([terraform_data.u.output, 1])` is unknown, asserts `2` from step 4 | 0, 3, 4, 5 |

## 9. Steps

Each step is one branch and one worktree, merged only with every gate green: `cargo fmt --all
-- --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test
--all-features`, the same with `OXID_TEST_PG_URL`, and for the steps marked "bench" the gate of
section 12. Each step's review is the 4-pass review of AGENTS.md. Estimates are engineer-days
including tests and review fixes.

| Step | Scope | Gates beyond the standard ones | Estimate |
| --- | --- | --- | --- |
| 0. Corpus | Generator records `type(expr)` for every case; new cases: each function with an unknown argument and with a sensitive one, partly unknown and partly sensitive collections, typed variables (`list(number)`, `set(string)`, `map(number)`, objects with `optional` defaults), conditional unification, `for` over sets, number precision (`ceil(length(local.l) / 3)`, `1 / 3`, `-0`, `1.0000000000000001`, `1e-400`). Cases oxid gets wrong today are listed in `tests/fixtures/functions/gaps.txt` with the step expected to fix each; the test fails on a listed case that passes and on an unlisted one that fails, so the list only shrinks. Types and value-borne sensitivity are not compared yet: they join the test in step 4, with their own entries in `gaps.txt` for what step 4 leaves (none for functions). | corpus green | 1.5 d |
| 1. Model | `src/cty/` with no new callers except the moves (`number.rs`, set order, `Ty`/unify/convert, type constraints, path helpers) behind the old names; typed JSON and msgpack codecs; unit tests per file (`tests/cty_test.rs`), including go-cty's own examples for conversion, unification, set order and number text | none | 5 d |
| 2. Provider boundary | Schema implied types; typed encode/decode in `protocol.rs`; configuration decoded against the schema; dynamic attributes; encoding errors surfaced. The engine still holds JSON: it converts with `from_oxid_json` at the boundary | provider tests (`tests/provider_compat_test.rs`, `provider_security_test.rs`, `nested_attributes_test.rs`, the msgpack cases of `eval_test.rs`, `coerce_test.rs` rewritten to the new messages), `tests/e2e/provider_matrix.sh`, bench | 3 d |
| 3. Typed evaluation | `eval.rs` on `Value`; typed variables and `resource_states`; conditionals, `for`, splats, sets; function wrapper with the adapter; typed `count`/`for_each` and `ResourceIndex`; values carry marks, including those of 6.3 on `resource_states` and stored rows read typed and marked (7.1), but decisions still use `marks.rs`, and the corpus still reads sensitivity from `Marks` (the adapter marks results whole, so the corpus cases with partly sensitive results, such as `concat([var.s], ["c"])`, wait for step 4); test callers of the changed signatures move (`tests/eval_test.rs`, `functions_test.rs`, `resource_graph_test.rs`, `fixture_eval_test.rs`, about 25 calls of `build_variable_defaults`, `EvalContext` built from JSON states, `ResourceIndex::ForEach` from JSON text), with a test helper that builds typed, marked states from JSON and a schema | corpus, bench | 5.5 d |
| 4. Native functions | The functions listed in 5.3 rewritten on `Value`; the known-over-unknown cases (the corpus skip at `functions_test.rs:117-120`, replaced by `gaps.txt` entries in step 0) fixed; the corpus test compares types and reads sensitivity from values (`marked_paths()`); `gaps.txt` holds no step 3 or 4 case | corpus with types and value marks | 4 d |
| 5. Runtime marks | First, for one commit, both: in debug builds every decision is computed from the value and from `Marks`, and any difference fails the test suite unless it is listed with `tofu console` evidence, as either a known over-mark of `Marks` (0002 section 4.2) or a mark `Marks` missed that OpenTofu has (a leak closed). Then the switch: output refusal, `new_sensitive`, `sensitive_attrs`, `ignore_changes` marks per instance, `for_each` refusal, error text and `RUN_SECRETS` from values; then `marks.rs` deleted (the secrets helpers stay, 5.4) | every test under `tests/` that names a leak (`safety_test.rs`, `provider_security_test.rs`, `functions_test.rs:150-167`, the CHANGELOG Security cases), bench | 5 d |
| 6. Number literals | One parse helper used by every HCL entry point (`parser.rs:15`, `:962`, `:976`, `hcl/mod.rs:311`, `eval.rs:2477`): parse with hcl-edit, then a `VisitMut` pass replaces each number literal whose source text (`as_repr`) is not exactly what the parsed `Number` holds (`-0`, 17+ digits, underflow) with a call in a reserved namespace (`__oxid::number("text")`, built with `Ident::new_unchecked`, `hcl-primitives-0.1.13/src/ident.rs:139`) that the oxid parser turns into `Value::Number(text)`; a source call in that namespace is refused first. hcl-rs turns templates and heredocs back into text (`hcl-rs-0.19.10/src/expr/edit.rs:203-220`), which oxid parses again (`parser.rs:976-979`), so the pass skips template expressions and runs again on each template's own parse; the refusal runs on the text before the pass in every parse, and oxid's printer writes a `Value::Number` as its literal text, never as the call, so text parsed again never holds a call the pass made. YAML configurations (`src/config/yaml_converter.rs`) keep serde_yaml's numbers (root YAML literals past f64 remain a limit). `.tf.json` (`json_parser.rs:462-470`), `.tfvars.json` (`hcl/mod.rs:305-308`) and `jsondecode` read numbers with the typed JSON reader. Integers at or past 2^64 parse as f64s with their text kept (hcl-edit 0.10); overflows (`1e400`) still fail in hcl-edit's parser | corpus | 1.5 d |
| 7. State and outputs | State written by `cty::json` with exact numbers (7.2); output type column, migration 8 on both backends; `output -json` and `state export` use it | `tests/state_*`, `tests/state_export_test.rs` (Terraform 1.5.7 and OpenTofu 1.11.5 no-changes), PG, bench | 2 d |
| 8. Refinements | Not null, string prefix, number and collection length bounds: decoded from and encoded to providers (extension 12), produced by templates and by functions whose go-cty spec has `RefineResult`, used by comparisons and `length`. Done only for the corpus cases where OpenTofu decides from a refinement (for example `startswith("ab${u}", "a")`); if step 4 leaves none, this step is dropped | corpus | 1.5 d |

About 29 engineer-days, one step at a time (one heavy build at a time). Steps 0 to 5 and 7 run
in that order, each building on the last; step 6 can run any time after 3, and step 8 after 4.

Why this order: the provider boundary (2) is independent of evaluation and closes a T6 release
blocker early; evaluation (3) must be typed before functions can be (4), and marks can only be
read from values once values carry them through every expression and function (3, 4) and the
provider boundary marks what comes back (2).

## 10. Corpus and tests

- `tests/functions_test.rs` compares values (`same`, `:21-38`), and from step 4 types and
  sensitivity from values (`marked_paths()` instead of `Marks::expr_paths`, `:57-58`). Unknown
  cases compare the type of the unknown.
  As built in step 4 (5.6): values are compared by their cty text with every digit (`same` is
  gone), and marks by `sensitive_paths`, which walks the value as the generator does; the
  corpus has 1914 cases.
- The 1510 cases keep their values at every step: the adapter (step 3) runs today's
  implementations on the same JSON they get today, so only cases where types change the result
  move, and they move to OpenTofu's recorded value. A case that moves away from it blocks the
  step. Types and value marks are compared only from step 4, when the functions that decide
  them are native, so no comparison ever has to grow `gaps.txt`.
- `tests/eval_test.rs` and the other callers keep `eval_expression -> Json` (the wrapper);
  tests whose expected value was oxid's untyped result (for example `true ? 1 : "a"`) change to
  OpenTofu's, each checked with `tofu console`.
- New `tests/cty_test.rs` for the model, `tests/typed_eval_test.rs` for the engine-level
  behaviour (sets in `for_each`, typed variables reaching providers, marks through provider
  values and `ignore_changes`, output types after export).

## 11. Interfaces for T4, T5, T6

- **Values:** `cty::{Type, Value, Marks, Path}`, `cty::convert`, `cty::unify`,
  `cty::typeexpr::{TypeConstraint, parse, apply_defaults}`.
- **Evaluation:** `eval::eval(&Expression, &EvalContext) -> Result<Value>`;
  `EvalContext { var_values: HashMap<String, Value>, resource_states: Arc<DashMap<String,
  Value>>, .. }`; `build_variable_defaults -> HashMap<String, Value>`.
- **T4 (module evaluation):** a child's `var.x` is `convert(eval(argument in caller), constraint)`
  with defaults, `nullable` and validation as for root variables; an output is a `Value` whose
  marks travel to the caller, and `sensitive = true` marks it whole; `issensitive` reads the
  mark; an `error_message` template whose value is marked is hidden. 0002 section 4.2's
  "Marks" bullet (following arguments with `Marks`) is replaced by this.
- **T5 (expansion):** `for_each` values are typed: a set of strings or a map/object; known keys
  with unknown values are distinguishable (`Value` known, elements not), so T5 can plan them;
  `each.value` is `Arc<Value>` in `ResourceIndex`; a `for_each` whose value is marked is
  refused at evaluation, for every command.
- **T6 (engine):** `protocol` encodes and decodes typed values with the schema type; plans keep
  JSON at the boundary of section 7.2; `FnEnv` (phase, timestamp) is threaded through `EvalContext` by T4 and
  supplied by T6, as planned in 0002 section 4.2; it reaches functions through the wrapper.
- **T9:** reduced to confirming azapi's dynamic attributes and its regression test (6.1).

## 12. Performance

- The bench is `bench/run.sh 1000` and `5000` (oxid only, release build), comparing the no-op
  plan with refresh off and on, the first apply and destroy before and after the step, three
  runs each, median (`run.sh` runs each step once, `bench/README.md`, so a small loop around it
  is added in step 0). Gate: no step worse by more than 5% or 30 ms, whichever is larger. For
  reference, v0.5 at N=1000: no-op plan 0.25 s refresh off, 0.36 s on, first apply 1.00 s
  (`bench/README.md`, "v0.5" table). `bench/gen.py --dense 1000` is run too, since it stresses
  references between instances.
- Costs added: a typed conversion when a state enters `resource_states` (one walk per resource
  per phase), at the provider boundary (the walk `coerce_value_to_cty_type` does today) and into
  `PlannedChange`'s JSON (`to_oxid_json`, one walk per change);
  type checks in constructors. Costs removed: deep JSON clones on every reference
  (`traverse`, `eval.rs:1114`), the two `Marks` analyses per plan (`engine.rs:311`, `:469`), and the
  static error check (`involves_sensitive`) per failing expression. `EvalContext::secrets`
  stays and runs only on errors (`eval.rs:386`), as today.
- Numbers below 2^53 never allocate (4.5). Types of large objects are shared (`Arc`). Unmarked
  values carry no mark storage (4.2).
- If a step regresses, the first suspect is set construction (hashing complex elements): cache
  the hash text alongside the element.

## 13. Limits and gaps each step closes

From the roadmap's release blockers, 0002 section 4.2 ("As built in T3"), and CHANGELOG
"Known limits":

| Limit or gap | Closed by |
| --- | --- |
| Sets not a distinct type: `for` over `toset` binds indexes, `toset(..) == [..]`, list functions accept sets, `index`/`element`/`slice` of a set accepted, `setproduct` refusal | 3, 4 |
| Typed variables lose their type (`lookup` default on `map(number)`, `list(number) == [1, 2]`); typed null splat gives `[]` | 3 |
| Conditional arms not unified (`true ? 1 : "a"`, CHANGELOG Known limits) | 3 |
| `length()` of a list holding unknowns is unknown; functions wholly unknown over unknown parts (`keys`, `coalesce`, `anytrue`, `startswith`, `chunklist`, `concat`) | 4 |
| `output -json` types (`keys()` as tuple, map as object); output types not stored (Known limits, Track G follow-up) | 7 (values are typed from 3; users see it once stored) |
| Sensitivity carried on values; static marks analysis replaced | 5 |
| Over-marking with `ignore_changes` (joined across instances; config marks added to kept ones; CBD stored marked) | 5 |
| Over-marking of nested blocks: an output reading a block's plain part (`attached_disk[0].source`) must be declared sensitive (CHANGELOG Fixed, line 55) | 5 (path-precise marks) |
| Marks into sets widened from the schema after the fact (`set_safe_marks`; CHANGELOG Fixed, "A secret placed in a set") instead of by the value | 5 (marks hoist to sets; `set_safe_marks` kept for old rows) |
| `for_each = nonsensitive(toset(var.l))` refused | 5 |
| Inexact whole-number quotients refused (`ceil(length(x) / 3)`) and integer results past 64 bits | 3 (precision on values) |
| Provider floats read as their shortest decimal instead of 53 bits | 3 (step 2 decodes them typed, but the engine still re-reads them from JSON until `resource_states` is typed) |
| Literals: 17+ significant digits, `-0`, underflow (`1e-400`) | 6 |
| Values not converted to the schema type before RPCs; derived secrets in provider errors from wrong types; `triggers = {x = ["a", "b"]}` msgpack error; a map element of the wrong type reaching the provider | 2 |
| `null_resource.fe[*].triggers` on a `for_each` resource gives a list | 3 |
| `for_each` with known keys and unknown values (T5) | enabled by 3; lifted in T5 |
| Other 0002 gaps, not T4a: NFD attribute names, `error_message` interpolation (T4), a template directive in `TF_VAR_` input, "Apply complete!" ordering (T7), locals evaluated again per instance (T5), plan display escaping (T7) | other tracks |
| `timestamp`/`uuid`/`bcrypt`/`plantimestamp` need the phase (T6) | not T4a: T4 threads `FnEnv`, T6 supplies the phase |

## 14. Complexity tracking

| Complexity | Why it is needed | Simpler alternative rejected because |
| --- | --- | --- |
| A cty implementation in-tree (about 3,500 lines with tests) | Types, sets, unknown parts and marks are the semantics of the language | Patching JSON evaluation took 16 review rounds for marks alone and still cannot tell a list from a set |
| Number precision on every value | OpenTofu's results depend on it (`length(x) / 3` against `1 / 3`) | Refusing (today) blocks common module code; approximating gives different values |
| A function specification table of 121 rows | go-cty decides unknown and mark handling per parameter | Per-function special cases are what `call_function` has today, and they miss most functions |
| The adapter in step 3 | Keeps every function working while evaluation changes underneath | Porting 121 functions in the same step makes it unreviewable |
| A shadow commit in step 5 | Marks are security; a difference between prediction and values is either a leak or an over-mark, and must be looked at | Switching blind risks the leaks the 16 rounds closed |
| A reserved function namespace for number literals | hcl-rs drops the source text; hcl-edit keeps it | Forking hcl-rs, or converting the parser from `hcl::Body` to hcl-edit (1405 lines of `parser.rs`) |

## 15. Out of scope

- Converting `PlannedChange`, saved plans and the journal to typed values (section 7.2); T6 and
  T7 may do it.
- Go's `math.Log` and `math.Pow` (`log`, `pow` stay partial), Unicode 15 limits, hcl's `\f`/`\a`
  escapes and repeated object keys (parser issues), and overflowing exponents until hcl-edit is
  patched upstream.
- Ephemeral and deprecation marks (refused or unparsed configuration features).
- Refinements beyond what step 8 finds needed.
- Template directives, `templatefile`, `templatestring`, module scopes (T4).

## 16. Risks

- **Marks regress.** The worst outcome is a leak the static analysis caught. Mitigations: the
  shadow commit (step 5); every existing leak test kept with the same expressions and assertions; tests that build unmarked JSON states and rely on `Marks` predicting from the configuration (`test_errors_hide_values_derived_from_marked_resources_and_each`, `functions_test.rs:347-382`) build them through the 6.3 helper with the schema and stored marks instead, so the values carry the marks the engine would give them; corpus sensitive cases per function;
  a deliberate check of each CHANGELOG Security entry's example against the new code in step
  5's review.
- **Behaviour changes users see.** Typed results differ from today's (always toward OpenTofu):
  conditionals, sets in `for`, numbers in text. Each is a CHANGELOG "Changed" entry.
- **The adapter hides type errors and marks results whole** until step 4 for functions whose
  arguments it converts to JSON; decisions still use `Marks` until step 5, and step 4's corpus
  comparison of types and marks shows anything left.
- **Number precision subtleties** (rounding at 53 and 64 bits, `Text('f', -1)` at a precision):
  tested against corpus cases and go-cty's own number tests, ported into `tests/cty_test.rs`.
- **Plan files hold numbers that JSON numbers cannot**: written as strings in number positions
  (7.2), which plan JSON consumers see quoted; refused only in `Dynamic` positions. Read back,
  numbers have 512 bits, so arithmetic on a provider float from a saved plan can differ from
  OpenTofu past the 17th digit.
- **hcl-edit internals.** The literal pass uses hcl-edit's public `Formatted::as_repr` and
  `VisitMut`; `Cargo.lock` pins 0.10.1, and a test parses the edge literals so an upgrade that
  changes them fails loudly.
- **Size.** 29 days in nine steps. If step 3 or 5 grows past a week, split it (3: expressions,
  then variables and `for_each`; 5: decisions one at a time).
