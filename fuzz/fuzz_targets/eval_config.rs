//! A `.tf` file's locals and outputs evaluated as plan evaluates them, without providers:
//! locals graphs, references between them, and every expression form.
#![no_main]
use libfuzzer_sys::fuzz_target;
use oxid::executor::eval::{eval, EvalContext};

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let Ok(ws) = oxid::hcl::parser::parse_hcl(text, std::path::Path::new("fuzz.tf")) else {
        return;
    };
    let ctx = EvalContext::for_workspace(&ws, Default::default(), Default::default());
    for expr in ws.locals.values() {
        let _ = eval(expr, &ctx);
    }
    for output in &ws.outputs {
        let _ = eval(&output.value, &ctx);
    }
});
