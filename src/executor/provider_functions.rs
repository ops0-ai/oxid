//! Provider-defined functions: `provider::<name>::<function>(...)` and
//! `provider::<name>::<alias>::<function>(...)`, as OpenTofu 1.11 calls them
//! (`evalContextProviderFunction`, `GRPCProvider.CallFunction`).
//!
//! `<name>` is a local name in the calling module's `required_providers`. The call goes to
//! the provider configuration OpenTofu's `ProviderFunctionTransformer` picks, when the run
//! started it: the module's own (aliased) configuration, else the root's default one; with
//! neither running, to an instance started for functions only, never configured. The
//! signature comes from the provider's schema, else GetFunctions; the arguments go through
//! the built-in functions' wrapper (conversion, nulls, unknowns, marks) with each parameter's
//! flags, as go-cty's `Function.Call` does. Signatures and results are cached for the run.
//!
//! Evaluation is synchronous: a call blocks its thread on the RPC (`block_in_place`, so the
//! runtime's other tasks move on).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, bail, Result};

use super::eval::{EvalContext, InvalidReference};
use super::funcspec::{self, Param, Spec, N, U};
use crate::config::types::WorkspaceConfig;
use crate::cty::{Type, Unsupported, Value};
use crate::provider::manager::{instance_source, ProviderManager};
use crate::provider::protocol::FunctionResult;

/// The host of evaluations whose context has none (graphs built outside a plan, apply or
/// destroy run, which still evaluate `count` and `for_each`): the last one an engine made,
/// else one made on first use from the provider cache [`set_cache_dir`] names.
static FALLBACK: Mutex<Option<Arc<ProviderFunctions>>> = Mutex::new(None);
static CACHE_DIR: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);

/// Where the fallback host finds installed providers (the CLI's provider cache).
pub fn set_cache_dir(dir: std::path::PathBuf) {
    *lock(&CACHE_DIR) = Some(dir);
}

/// Make `host` the fallback host (see [`FALLBACK`]).
pub fn install(host: Arc<ProviderFunctions>) {
    *lock(&FALLBACK) = Some(host);
}

fn fallback() -> Option<Arc<ProviderFunctions>> {
    let mut fallback = lock(&FALLBACK);
    if fallback.is_none() {
        let dir = lock(&CACHE_DIR).clone()?;
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        // Only what `oxid init` installed and locked: the locked versions, no download.
        let pm = Arc::new(ProviderManager::new(dir).cache_only());
        *fallback = Some(Arc::new(ProviderFunctions::with_versions(
            pm,
            HashMap::new(),
            runtime,
        )));
    }
    fallback.clone()
}

/// The alias of an instance started for functions only: no configuration can have it (an
/// alias is an identifier).
const FUNCTIONS_ONLY: &str = "#functions";

/// What the run's evaluations call provider-defined functions with.
pub struct ProviderFunctions {
    pm: Arc<ProviderManager>,
    /// The version constraint of each provider of the configuration, by registry address.
    versions: HashMap<String, String>,
    /// For evaluations on a thread outside the runtime.
    runtime: tokio::runtime::Handle,
    /// By module path, local name, alias and function: the instance and the signature
    /// (`None`: the provider has no such function).
    functions: Mutex<HashMap<String, Option<Arc<Resolved>>>>,
    /// Results by instance, function and encoded arguments: provider functions are pure.
    results: Mutex<HashMap<CallKey, Value>>,
}

/// A call: instance, function and msgpack arguments.
type CallKey = (String, String, Vec<Vec<u8>>);

struct Resolved {
    instance: String,
    spec: Spec,
}

impl std::fmt::Debug for ProviderFunctions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProviderFunctions")
    }
}

impl ProviderFunctions {
    /// The functions of the providers `workspace` requires, run with `pm`. Must be made on
    /// the runtime.
    pub fn new(pm: Arc<ProviderManager>, workspace: &WorkspaceConfig) -> Self {
        let runtime = tokio::runtime::Handle::current();
        let versions = super::engine::config_tree(workspace)
            .into_iter()
            .flat_map(|(_, ws)| ws.terraform_settings.iter())
            .flat_map(|tf| tf.required_providers.values())
            .map(|r| {
                let fqn = super::engine::provider_fqn(&r.source);
                (fqn, super::engine::version_constraint(workspace, &r.source))
            })
            .collect();
        Self::with_versions(pm, versions, runtime)
    }

    fn with_versions(
        pm: Arc<ProviderManager>,
        versions: HashMap<String, String>,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self {
            pm,
            versions,
            runtime,
            functions: Mutex::default(),
            results: Mutex::default(),
        }
    }

    /// Run `fut` to completion from synchronous evaluation.
    fn block_on<T>(&self, fut: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        use tokio::runtime::{Handle, RuntimeFlavor};
        match Handle::try_current() {
            Ok(h) if h.runtime_flavor() == RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| h.block_on(fut))
            }
            Ok(_) => Err(Unsupported(
                "provider-defined functions need the multi-threaded runtime".into(),
            )
            .into()),
            Err(_) => self.runtime.block_on(fut),
        }
    }

    /// The instance and signature of `function` of the provider `source`, called as
    /// `local[.alias]` in the module `module` (a path without instance keys).
    fn resolve(
        &self,
        module: &str,
        local: &str,
        alias: Option<&str>,
        source: &str,
        function: &str,
    ) -> Result<Option<Arc<Resolved>>> {
        let key = format!("{module}\n{local}\n{}\n{function}", alias.unwrap_or(""));
        if let Some(r) = lock(&self.functions).get(&key) {
            return Ok(r.clone());
        }
        let resolved = self.block_on(async {
            let instance = self.instance(module, source, alias).await?;
            let sig = self.pm.function(&instance, function).await?;
            anyhow::Ok(sig.map(|sig| {
                let param = |p: crate::provider::protocol::FunctionParameter| Param {
                    name: p.name,
                    ty: p.ty,
                    // Never `AllowDynamicType` nor `AllowMarked`, as in OpenTofu.
                    flags: (p.allow_null as u8 * N) | (p.allow_unknown as u8 * U),
                };
                Arc::new(Resolved {
                    instance,
                    spec: Spec {
                        params: sig.params.into_iter().map(param).collect(),
                        var: sig.variadic.map(param),
                        ret: sig.ret,
                    },
                })
            }))
        })?;
        lock(&self.functions).insert(key, resolved.clone());
        Ok(resolved)
    }

    /// The running instance a call goes to (see the module documentation), started for
    /// functions only when none is.
    // shortcut: a configuration a child module is passed (`providers = {...}`) is not looked
    // up, so its functions run on the root's default or an unconfigured instance; only a
    // provider whose functions read its configuration could tell. Use `ModuleProviders` if
    // one needs it.
    async fn instance(&self, module: &str, source: &str, alias: Option<&str>) -> Result<String> {
        let fqn = super::engine::provider_fqn(source);
        let own = match module {
            "" => instance_source(source, alias),
            m => instance_source(&format!("{m}.provider[\"{fqn}\"]"), alias),
        };
        for candidate in [own, source.to_string()] {
            if self.pm.is_running(&candidate).await? {
                return Ok(candidate);
            }
        }
        let instance = instance_source(source, Some(FUNCTIONS_ONLY));
        let version = self.versions.get(&fqn).map_or(">= 0.0.0", String::as_str);
        self.pm
            .start_unconfigured(&instance, version)
            .await
            .map_err(|e| anyhow!("Failed to start provider {source} for its functions: {e:#}"))?;
        Ok(instance)
    }

    /// The function's implementation: the CallFunction RPC on converted, unmarked arguments
    /// (`args`), whose result has type `ret`.
    fn invoke(
        &self,
        name: &str,
        r: &Resolved,
        function: &str,
        args: &[Value],
        ret: &Type,
    ) -> Result<Value> {
        // Unlike go-cty's root-only check, a parameter without `allow_unknown_values` gets
        // only wholly known values: the call is skipped (OpenTofu's `CallFunction`).
        for (i, a) in args.iter().enumerate() {
            if !r.spec.param(i).allows(U) && !a.is_wholly_known() {
                return Ok(Value::unknown(ret.clone()));
            }
        }
        let encoded = (args.iter().enumerate())
            .map(|(i, a)| crate::cty::msgpack::encode(a, &r.spec.param(i).ty))
            .collect::<Result<Vec<_>>>()
            .map_err(|e| anyhow!("Call to function {name:?} failed: {e:#}."))?;
        let key = (r.instance.clone(), function.to_string(), encoded);
        if let Some(v) = lock(&self.results).get(&key) {
            return Ok(v.clone());
        }
        let result = self
            .block_on(self.pm.call_function(&r.instance, function, key.2.clone()))
            .map_err(|e| anyhow!("Call to function {name:?} failed: {e:#}."))?;
        let value = match result {
            FunctionResult::Value { msgpack, json } => {
                let decoded = match (msgpack.is_empty(), json.is_empty()) {
                    (false, _) => crate::cty::msgpack::decode(&msgpack, ret),
                    (true, false) => std::str::from_utf8(&json)
                        .map_err(anyhow::Error::from)
                        .and_then(|t| crate::cty::json::decode(t, ret)),
                    (true, true) => Ok(Value::null(ret.clone())),
                };
                decoded.map_err(|e| anyhow!("Call to function {name:?} failed: {e:#}."))?
            }
            // OpenTofu reports every error against an argument, the first without an index;
            // hclsyntax names its parameter, or the variadic one past the end.
            FunctionResult::Error { text, argument } => {
                let i = usize::try_from(argument.unwrap_or(0)).unwrap_or(usize::MAX);
                match r.spec.params.get(i).or(r.spec.var.as_ref()) {
                    Some(p) => bail!("Invalid value for {:?} parameter: {text}.", p.name),
                    None => bail!("Call to function {name:?} failed: {text}."),
                }
            }
        };
        lock(&self.results).insert(key, value.clone());
        Ok(value)
    }
}

/// The local name, alias and function of a `provider::` function name; `None` for another.
pub(crate) fn parse_name(name: &str) -> Option<Result<(&str, Option<&str>, &str)>> {
    let rest = name.strip_prefix("provider::")?;
    let parts: Vec<&str> = rest.split("::").collect();
    Some(match parts[..] {
        [local, function] => Ok((local, None, function)),
        [local, alias, function] => Ok((local, Some(alias), function)),
        _ => Err(InvalidReference(format!(
            "Unable to parse provider function: invalid provider function {name:?}: expected \
             provider::<name>::<function> or provider::<name>::<alias>::<function>"
        ))
        .into()),
    })
}

/// The source of the provider `local` names in the module of `ctx`, or OpenTofu's error.
pub(crate) fn source_of<'a>(local: &str, ctx: &'a EvalContext) -> Result<&'a str> {
    match ctx.scope.config.required_providers.get(local) {
        Some(source) => Ok(source),
        None => Err(InvalidReference(format!(
            "Unknown function provider: Provider {local:?} does not exist within the \
             required_providers of this module"
        ))
        .into()),
    }
}

/// Call the provider-defined function `name` (`provider::…`) on evaluated `args` in `ctx`.
pub(crate) fn call(name: &str, args: &[Value], ctx: &EvalContext) -> Result<Value> {
    // The caller dispatches only `provider::` names here.
    let (local, alias, function) = parse_name(name).expect("a provider:: name")?;
    let source = source_of(local, ctx)?;
    if super::builtin_provider::is_builtin(source) {
        use super::builtin_provider::{call_function, function_spec};
        let Some(spec) = function_spec(function) else {
            return Err(InvalidReference(format!(
                "Function not found in provider: Function {name:?} was not registered by provider"
            ))
            .into());
        };
        return funcspec::call_with(
            name,
            &spec,
            args,
            |_| Ok(spec.ret.clone()),
            |a, _| call_function(name, function, a),
        );
    }
    let Some(host) = ctx.fn_env.functions.clone().or_else(fallback) else {
        return Err(Unsupported(format!(
            "{name}() needs its provider, which this evaluation does not have"
        ))
        .into());
    };
    let host = &*host;
    let module = ctx.scope.config.path.as_str();
    // Finding the function (and starting its provider) comes before evaluation in OpenTofu:
    // its errors are the configuration's, which `try` and `can` do not catch.
    let resolved = host.resolve(module, local, alias, source, function);
    let Some(r) = resolved.map_err(|e| InvalidReference(format!("{e:#}")))? else {
        return Err(InvalidReference(format!(
            "Function not found in provider: Function {name:?} was not registered by provider"
        ))
        .into());
    };
    funcspec::call_with(
        name,
        &r.spec,
        args,
        |_| Ok(r.spec.ret.clone()),
        |a, ret| host.invoke(name, &r, function, a, ret),
    )
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}
