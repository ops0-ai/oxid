//! A provider value: the first line is a cty type in JSON (as schemas give it), the rest the
//! value in msgpack and in JSON for that type; the rest is also read as a type constraint.
#![no_main]
use libfuzzer_sys::fuzz_target;
use oxid::cty::{json, msgpack, typeexpr, Type};

fuzz_target!(|data: &[u8]| {
    let (head, rest) = match data.iter().position(|b| *b == b'\n') {
        Some(i) => (&data[..i], &data[i + 1..]),
        None => (data, &[][..]),
    };
    let ty = serde_json::from_slice(head)
        .ok()
        .and_then(|j| Type::from_json(&j).ok())
        .unwrap_or(Type::Dynamic);
    let _ = msgpack::decode(rest, &ty);
    if let Ok(text) = std::str::from_utf8(rest) {
        let _ = json::decode(text, &ty);
        let _ = json::implied_type(text);
        let _ = typeexpr::parse(text, &|_| anyhow::bail!("no defaults"));
    }
});
