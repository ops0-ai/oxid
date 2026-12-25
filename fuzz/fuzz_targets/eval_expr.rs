//! One expression (as `oxid console` reads it) and one template, evaluated.
#![no_main]
use libfuzzer_sys::fuzz_target;
use oxid::executor::eval::{eval, EvalContext};
use oxid::hcl::parser::{parse_expression_str, parse_template};

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let ctx = EvalContext::plan_only(Default::default());
    if let Ok(expr) = parse_expression_str(text) {
        let _ = eval(&expr, &ctx);
    }
    if let Ok(expr) = parse_template(text) {
        let _ = eval(&expr, &ctx);
    }
});
