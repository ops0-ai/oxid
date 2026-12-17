//! The built-in `terraform` provider, `terraform.io/builtin/terraform` (design 0002, 4.4): its
//! `terraform_data` resource runs in process, as OpenTofu's (`internal/builtin/providers/tf`).
//! `terraform_remote_state` stays refused.

use std::sync::{Arc, OnceLock};

use anyhow::{bail, Result};
use serde_json::{json, Value};

use crate::provider::protocol::{ApplyResult, ImportedResource, PlanResult, ProviderSchema};

use super::unknown::{is_unknown, unknown};

/// The provider's address, as OpenTofu writes it in state and plans.
pub const SOURCE: &str = "terraform.io/builtin/terraform";

const DATA: &str = "terraform_data";

/// Whether the provider instance key `key` is the built-in provider's.
pub fn is_builtin(key: &str) -> bool {
    key.eq_ignore_ascii_case(SOURCE)
}

/// Its schema: `terraform_data` with `id` (computed), `input` and `triggers_replace` (optional,
/// any type) and `output` (computed, any type), version 0.
pub fn schema() -> Arc<ProviderSchema> {
    static SCHEMA: OnceLock<Arc<ProviderSchema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            use crate::provider::tfplugin5::{get_provider_schema::Response, schema, Schema};
            let attr = |name: &str, ty: &str, optional: bool, computed: bool| schema::Attribute {
                name: name.into(),
                r#type: format!("{ty:?}").into_bytes(),
                optional,
                computed,
                ..Default::default()
            };
            let block = schema::Block {
                attributes: vec![
                    attr("id", "string", false, true),
                    attr("input", "dynamic", true, false),
                    attr("output", "dynamic", false, true),
                    attr("triggers_replace", "dynamic", true, false),
                ],
                ..Default::default()
            };
            let response = Response {
                provider: Some(Schema {
                    version: 0,
                    block: Some(schema::Block::default()),
                }),
                resource_schemas: [(
                    DATA.to_string(),
                    Schema {
                        version: 0,
                        block: Some(block),
                    },
                )]
                .into(),
                ..Default::default()
            };
            // A literal schema: it always converts.
            Arc::new(ProviderSchema::from_v5(response).expect("the built-in schema"))
        })
        .clone()
}

fn check_type(type_name: &str) -> Result<()> {
    if type_name != DATA {
        bail!(
            "the built-in provider terraform.io/builtin/terraform has no resource type {type_name}"
        );
    }
    Ok(())
}

fn attr<'v>(v: Option<&'v Value>, name: &str) -> &'v Value {
    v.and_then(|v| v.get(name)).unwrap_or(&Value::Null)
}

/// PlanResourceChange, as `planDataStoreResourceChange`: a create makes `id` unknown and
/// `output` unknown unless `input` is null; a change of `triggers_replace` replaces it (the
/// same); a change of `input` only makes `output` unknown.
pub fn plan(
    type_name: &str,
    prior: Option<&Value>,
    proposed: Option<&Value>,
) -> Result<PlanResult> {
    check_type(type_name)?;
    let Some(proposed) = proposed.filter(|p| !p.is_null()) else {
        return Ok(PlanResult {
            planned_state: None,
            requires_replace: vec![],
            planned_private: vec![],
        });
    };
    let mut planned = proposed.clone();
    let input = attr(Some(proposed), "input").clone();
    let output_of_input = || match input.is_null() {
        true => Value::Null,
        false => unknown(),
    };
    let mut requires_replace = vec![];
    match prior.filter(|p| !p.is_null()) {
        None => {
            planned["id"] = unknown();
            planned["output"] = output_of_input();
        }
        Some(prior)
            if attr(Some(prior), "triggers_replace")
                != attr(Some(proposed), "triggers_replace") =>
        {
            requires_replace.push("triggers_replace".to_string());
            planned["id"] = unknown();
            planned["output"] = output_of_input();
        }
        Some(prior) if attr(Some(prior), "input") != &input => {
            planned["output"] = unknown();
        }
        Some(_) => {}
    }
    Ok(PlanResult {
        planned_state: Some(planned),
        requires_replace,
        planned_private: vec![],
    })
}

/// ApplyResourceChange, as `applyDataStoreResourceChange`: an unknown `output` takes `input`,
/// an unknown `id` a new UUID.
pub fn apply(type_name: &str, planned: Option<&Value>) -> Result<ApplyResult> {
    check_type(type_name)?;
    let Some(planned) = planned.filter(|p| !p.is_null()) else {
        return Ok(ApplyResult {
            new_state: None,
            private_data: vec![],
        });
    };
    let mut state = planned.clone();
    if is_unknown(attr(Some(planned), "output")) {
        state["output"] = attr(Some(planned), "input").clone();
    }
    if is_unknown(attr(Some(planned), "id")) {
        state["id"] = Value::String(uuid::Uuid::new_v4().to_string());
    }
    Ok(ApplyResult {
        new_state: Some(state),
        private_data: vec![],
    })
}

/// ImportResourceState: the object with that `id`, everything else null.
pub fn import(type_name: &str, id: &str) -> Result<Vec<ImportedResource>> {
    check_type(type_name)?;
    Ok(vec![ImportedResource {
        type_name: DATA.to_string(),
        state: json!({"id": id, "input": null, "output": null, "triggers_replace": null}),
        private_data: vec![],
    }])
}

/// UpgradeResourceState: version 0 is the only one; the stored JSON as it is.
pub fn upgrade(type_name: &str, version: i64, raw_json: &[u8]) -> Result<Value> {
    check_type(type_name)?;
    if version != 0 {
        bail!("{DATA}: unsupported schema version {version}");
    }
    Ok(serde_json::from_slice(raw_json)?)
}

/// MoveResourceState, as `moveDataStoreResourceState`: only from hashicorp/null's
/// `null_resource`, whose `triggers` become `triggers_replace` (OpenTofu 1.11.5: an object
/// of the same strings) and whose `id` is kept.
pub fn move_state(
    source_provider: &str,
    source_type: &str,
    source_state: &Value,
    target_type: &str,
) -> Result<Value> {
    check_type(target_type)?;
    let null = source_provider
        .rsplit_once('/')
        .is_some_and(|(ns, ty)| ty == "null" && ns.ends_with("hashicorp"));
    if source_type != "null_resource" || !null {
        bail!(
            "Unsupported source resource type: The source resource type {source_type} of \
             provider {source_provider} cannot be moved to {DATA}; only hashicorp/null's \
             null_resource can."
        );
    }
    Ok(json!({
        "id": attr(Some(source_state), "id"),
        "input": null,
        "output": null,
        "triggers_replace": attr(Some(source_state), "triggers"),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_and_apply_follow_opentofu() {
        let create = plan(
            DATA,
            None,
            Some(&json!({"id": null, "input": 1, "output": null, "triggers_replace": null})),
        )
        .unwrap();
        let planned = create.planned_state.unwrap();
        assert!(is_unknown(&planned["id"]) && is_unknown(&planned["output"]));
        let applied = apply(DATA, Some(&planned)).unwrap().new_state.unwrap();
        assert_eq!(applied["output"], json!(1));
        assert_eq!(applied["id"].as_str().unwrap().len(), 36);
        // Only `input` changed: `output` unknown, no replacement.
        let p = plan(
            DATA,
            Some(&applied),
            Some(&json!({"id": applied["id"], "input": 2, "output": 1, "triggers_replace": null})),
        )
        .unwrap();
        assert!(p.requires_replace.is_empty());
        assert!(is_unknown(&p.planned_state.unwrap()["output"]));
        // `triggers_replace` changed: replaced.
        let p = plan(
            DATA,
            Some(&applied),
            Some(&json!({"id": applied["id"], "input": 1, "output": 1, "triggers_replace": [1]})),
        )
        .unwrap();
        assert_eq!(p.requires_replace, ["triggers_replace"]);
        // Unchanged: the same object.
        let same = plan(DATA, Some(&applied), Some(&applied))
            .unwrap()
            .planned_state
            .unwrap();
        assert_eq!(same, applied);
    }
}
