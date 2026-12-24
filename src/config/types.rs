use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::time::Duration;

// ─── Top-Level Config ───────────────────────────────────────────────────────

/// Root configuration — the unified IR that both HCL and YAML parsers produce.
#[derive(Debug, Clone)]
pub struct OxidConfig {
    pub project: ProjectConfig,
    pub workspace: WorkspaceConfig,
}

/// Project-level metadata and settings.
#[derive(Debug, Clone)]
pub struct ProjectConfig {
    pub name: String,
    pub version: String,
    pub settings: Settings,
}

/// Global settings controlling execution behavior.
#[derive(Debug, Clone)]
pub struct Settings {
    pub parallelism: usize,
    pub state_backend: StateBackendConfig,
    pub working_dir: String,
    pub lock_timeout: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            parallelism: 10,
            state_backend: StateBackendConfig::Sqlite {
                path: ".oxid/state.db".to_string(),
            },
            working_dir: ".oxid".to_string(),
            lock_timeout: Duration::from_secs(300),
        }
    }
}

/// State backend selection.
#[derive(Debug, Clone)]
pub enum StateBackendConfig {
    Sqlite {
        path: String,
    },
    Postgres {
        connection_string: String,
        schema: String,
    },
}

impl Default for StateBackendConfig {
    fn default() -> Self {
        StateBackendConfig::Sqlite {
            path: "oxid.db".to_string(),
        }
    }
}

// ─── Workspace (the collection of all infrastructure in scope) ──────────────

/// A workspace holds all providers, resources, modules, variables, and outputs.
/// Both HCL (.tf) and YAML configs converge into this representation.
#[derive(Debug, Clone, Default)]
pub struct WorkspaceConfig {
    pub providers: Vec<ProviderConfig>,
    pub resources: Vec<ResourceConfig>,
    pub data_sources: Vec<ResourceConfig>,
    pub modules: Vec<ModuleRef>,
    pub variables: Vec<VariableConfig>,
    pub outputs: Vec<OutputConfig>,
    pub locals: HashMap<String, Expression>,
    pub moved: Vec<MovedBlock>,
    pub removed: Vec<RemovedBlock>,
    pub terraform_settings: Option<TerraformSettings>,
    /// `check` blocks.
    pub checks: Vec<CheckBlock>,
    /// `import` blocks (root module only).
    pub imports: Vec<ImportBlock>,
    /// `ephemeral "type" "name"` blocks: refused when a plan expands one to an instance.
    pub ephemerals: Vec<ResourceConfig>,
    /// The configuration directory (`-c`), the value of `path.root` and, in the root module,
    /// of `path.module` (a child's is its `ModuleRef::dir`); the same in every module.
    /// Empty when not loaded from a directory (`.` is used).
    pub root_dir: String,
    /// The selected workspace's name, the value of `terraform.workspace` (empty: `default`).
    pub workspace_name: String,
}

impl WorkspaceConfig {
    /// Point every `provider` block at its `required_providers` entry (source and
    /// version), the way Terraform does. Without an entry the source stays `hashicorp/<name>`.
    pub fn resolve_provider_sources(&mut self) {
        let Some(tf) = &self.terraform_settings else {
            return;
        };
        for p in &mut self.providers {
            if let Some(req) = tf.required_providers.get(&p.name) {
                p.source = req.source.clone();
                if p.version_constraint.is_none() {
                    p.version_constraint = req.version.clone();
                }
            }
        }
    }
}

/// terraform {} block settings (required_providers, backend, etc.)
#[derive(Debug, Clone, Default)]
pub struct TerraformSettings {
    pub required_providers: HashMap<String, RequiredProvider>,
    pub required_version: Option<String>,
    pub backend: Option<BackendConfig>,
    /// A `provider_meta` block was given; it is not sent to providers (a warning says so).
    pub provider_meta: bool,
    /// OpenTofu's `encryption` block: how OpenTofu's state and plan files are encrypted.
    pub encryption: Option<EncryptionConfig>,
    /// `cloud { ... }`: HCP Terraform state, read for import only (design 0008, 3.2).
    pub cloud: Option<CloudConfig>,
    /// The `backend` (or `cloud`) block's literal arguments and nested blocks as JSON, as the
    /// state readers take them (design 0008, 5.1); expressions are left out (they are in the
    /// backend's `non_literal`).
    pub backend_settings: Option<serde_json::Map<String, serde_json::Value>>,
    /// `language { ... }` (OpenTofu 1.12): its arguments as written.
    pub language: Option<LanguageConfig>,
}

/// `terraform { cloud { ... } }` (or `TF_CLOUD_*`): the HCP Terraform workspace to import from.
#[derive(Debug, Clone, Default)]
pub struct CloudConfig {
    pub organization: Option<String>,
    pub hostname: Option<String>,
    pub token: Option<String>,
    pub workspaces: Option<CloudWorkspaces>,
}

/// `cloud { workspaces { name | tags | project } }`.
#[derive(Debug, Clone, Default)]
pub struct CloudWorkspaces {
    pub name: Option<String>,
    pub tags: Vec<String>,
    pub project: Option<String>,
}

/// `terraform { language { ... } }` (OpenTofu 1.12): its arguments and nested blocks as written.
#[derive(Debug, Clone, Default)]
pub struct LanguageConfig {
    pub config: HashMap<String, Expression>,
}

/// `terraform { encryption { ... } }`, as OpenTofu reads it. It describes OpenTofu's files;
/// oxid uses it to decrypt imported state and to honour `enforced`.
#[derive(Debug, Clone, Default)]
pub struct EncryptionConfig {
    /// `key_provider "<type>" "<name>" { ... }`.
    pub key_providers: Vec<EncryptionBlock>,
    /// `method "<type>" "<name>" { ... }`.
    pub methods: Vec<EncryptionBlock>,
    pub state: Option<EncryptionTarget>,
    pub plan: Option<EncryptionTarget>,
    /// `remote_state_data_sources { default { ... } }`.
    pub remote_state_default: Option<EncryptionTarget>,
    /// `remote_state_data_sources { remote_state_data_source "<address>" { ... } }`.
    pub remote_state_data_sources: Vec<(String, EncryptionTarget)>,
}

/// A labelled `key_provider` or `method` block.
#[derive(Clone)]
pub struct EncryptionBlock {
    pub kind: String,
    pub name: String,
    pub config: HashMap<String, Expression>,
}

/// The argument names only: a `passphrase` or a key may be written literally.
impl std::fmt::Debug for EncryptionBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut keys: Vec<&String> = self.config.keys().collect();
        keys.sort();
        f.debug_struct("EncryptionBlock")
            .field("kind", &self.kind)
            .field("name", &self.name)
            .field("config", &keys)
            .finish_non_exhaustive()
    }
}

/// `state`, `plan` or a remote state data source's block: `method`, `enforced`, `fallback`.
#[derive(Debug, Clone)]
pub struct EncryptionTarget {
    pub method: Option<Expression>,
    pub enforced: bool,
    pub fallback: Option<Box<EncryptionTarget>>,
}

/// Terraform backend configuration parsed from `terraform { backend "..." { ... } }`.
#[derive(Debug, Clone)]
pub enum BackendConfig {
    S3 {
        bucket: String,
        key: String,
        region: Option<String>,
        dynamodb_table: Option<String>,
        role_arn: Option<String>,
        endpoint: Option<String>,
        profile: Option<String>,
        /// `assume_role = { ... }`; `role_arn` above also holds its role.
        assume_role: Option<Box<AssumeRole>>,
        /// `assume_role_with_web_identity = { ... }`.
        assume_role_with_web_identity: Option<Box<AssumeRoleWithWebIdentity>>,
        /// Non-default workspaces' key prefix (OpenTofu's default `env:`).
        workspace_key_prefix: Option<String>,
        use_path_style: bool,
        /// `endpoints.sts` (or the older `sts_endpoint`).
        sts_endpoint: Option<String>,
        /// The arguments given as expressions, not literals: oxid does not evaluate them.
        non_literal: Vec<String>,
    },
    /// `backend "local"`: the state file, relative to the configuration directory.
    Local {
        path: Option<String>,
        /// As `S3::non_literal`.
        non_literal: Vec<String>,
    },
    /// Any other backend type, its arguments and nested blocks as written.
    Other {
        backend_type: String,
        settings: BTreeMap<String, Expression>,
        /// As `S3::non_literal`.
        non_literal: Vec<String>,
    },
}

/// The s3 backend's `assume_role = { ... }`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct AssumeRole {
    pub role_arn: String,
    pub external_id: Option<String>,
    pub session_name: Option<String>,
    /// As written (`1h`).
    pub duration: Option<String>,
    pub policy: Option<String>,
    pub tags: BTreeMap<String, String>,
    pub source_identity: Option<String>,
}

/// The s3 backend's `assume_role_with_web_identity = { ... }`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct AssumeRoleWithWebIdentity {
    pub role_arn: String,
    pub web_identity_token: Option<String>,
    pub web_identity_token_file: Option<String>,
    pub session_name: Option<String>,
    pub duration: Option<String>,
    pub policy: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RequiredProvider {
    pub source: String,
    pub version: Option<String>,
    /// `configuration_aliases = [aws.west]`, as written (`aws.west`).
    pub configuration_aliases: Vec<String>,
}

// ─── Provider ───────────────────────────────────────────────────────────────

/// A provider configuration (e.g. provider "aws" { region = "us-east-1" }).
#[derive(Debug, Clone)]
pub struct ProviderConfig {
    pub name: String,
    pub source: String,
    pub version_constraint: Option<String>,
    pub alias: Option<String>,
    /// `for_each` (OpenTofu 1.9): one provider instance per element, keyed `name.alias["k"]`.
    pub for_each: Option<Expression>,
    pub config: HashMap<String, Expression>,
    /// As `ResourceConfig::block_paths`, for a block in native syntax; `None` in `.tf.json`,
    /// whose syntax does not tell a block from an attribute.
    pub block_paths: Option<HashSet<String>>,
}

// ─── Resource ───────────────────────────────────────────────────────────────

/// A resource definition parsed from either HCL or YAML.
#[derive(Debug, Clone)]
pub struct ResourceConfig {
    pub resource_type: String,
    pub name: String,
    pub provider_ref: Option<String>,
    pub count: Option<Expression>,
    pub for_each: Option<Expression>,
    pub depends_on: Vec<String>,
    pub lifecycle: LifecycleConfig,
    pub attributes: HashMap<String, Expression>,
    /// Dotted paths of the `attributes` keys written as nested blocks (`a { b {} }` gives
    /// `a` and `a.b`), not as `a = { ... }`; an unknown key's error names which it is.
    pub block_paths: HashSet<String>,
    pub provisioners: Vec<ProvisionerConfig>,
    /// The resource's `connection` block, which its provisioners inherit.
    pub connection: Option<ConnectionConfig>,
    pub source_location: Option<SourceLocation>,
}

#[derive(Debug, Clone, Default)]
pub struct LifecycleConfig {
    pub create_before_destroy: bool,
    pub prevent_destroy: bool,
    /// `destroy = false` (OpenTofu 1.12): the instance is forgotten, not destroyed, when it
    /// leaves the configuration, is destroyed or is replaced.
    pub skip_destroy: bool,
    /// `all`, or attribute paths as written (`tags`, `scaling_config[0].desired_size`, `a["k"]`).
    pub ignore_changes: Vec<String>,
    pub replace_triggered_by: Vec<Expression>,
    pub preconditions: Vec<ValidationRule>,
    pub postconditions: Vec<ValidationRule>,
    /// `enabled` (OpenTofu 1.11): one instance without a key when true, none when false.
    pub enabled: Option<Expression>,
}

/// A `provisioner` block, in source order.
#[derive(Debug, Clone, PartialEq)]
pub struct ProvisionerConfig {
    pub provisioner_type: String,
    pub config: HashMap<String, Expression>,
    pub when: ProvisionerWhen,
    pub on_failure: OnFailure,
    /// The provisioner's own `connection` block (the resource's is not merged in).
    pub connection: Option<ConnectionConfig>,
    pub location: Option<SourceLocation>,
}

/// A `connection` block, evaluated late (with `self`).
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectionConfig {
    /// `type`: `ssh` when absent.
    pub kind: Option<Expression>,
    /// Every other argument.
    pub settings: HashMap<String, Expression>,
}

impl ConnectionConfig {
    /// Every expression of the block, `type` included.
    pub fn expressions(&self) -> impl Iterator<Item = &Expression> {
        self.kind.iter().chain(self.settings.values())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ProvisionerWhen {
    #[default]
    Create,
    Destroy,
}

/// A provisioner's `on_failure`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OnFailure {
    #[default]
    Fail,
    Continue,
}

// ─── Module Reference ───────────────────────────────────────────────────────

/// A module block from HCL or a module definition from YAML.
#[derive(Debug, Clone)]
pub struct ModuleRef {
    pub name: String,
    pub source: String,
    pub version: Option<String>,
    /// `source` and `version` when not literal strings, evaluated early (OpenTofu 1.8).
    pub source_expr: Option<Expression>,
    pub version_expr: Option<Expression>,
    pub count: Option<Expression>,
    pub for_each: Option<Expression>,
    pub depends_on: Vec<String>,
    /// The call's inputs: every argument that is not a meta-argument.
    pub variables: HashMap<String, Expression>,
    /// `providers = { aws = aws.west }`: child name (`aws`, `aws.alias`) to the caller's.
    pub providers: HashMap<String, String>,
    pub outputs: Vec<String>,
    /// The child's directory (the value of `path.module`), set when the tree is loaded:
    /// relative to the working directory, normalized, without a leading `./`.
    pub dir: std::path::PathBuf,
    /// The child configuration, set when the tree is loaded.
    pub child: Option<Box<WorkspaceConfig>>,
    /// `lifecycle { enabled }` of the call.
    pub enabled: Option<Expression>,
}

/// `moved { from = ..., to = ... }`: addresses as written, relative to the declaring module.
#[derive(Debug, Clone, PartialEq)]
pub struct MovedBlock {
    pub from: String,
    pub to: String,
}

/// `removed { from = ... lifecycle { destroy = ... } }`; `destroy` is `None` without a
/// `lifecycle` block.
#[derive(Debug, Clone, PartialEq)]
pub struct RemovedBlock {
    pub from: String,
    pub destroy: Option<bool>,
    /// Its `provisioner` blocks (`when = destroy` only).
    pub provisioners: Vec<ProvisionerConfig>,
}

/// `check "name" { data ... assert { ... } }`.
#[derive(Debug, Clone)]
pub struct CheckBlock {
    pub name: String,
    /// The scoped data source (at most one).
    pub data: Option<ResourceConfig>,
    pub asserts: Vec<ValidationRule>,
    pub location: Option<SourceLocation>,
}

/// `import { to, id, for_each, provider }`.
#[derive(Debug, Clone)]
pub struct ImportBlock {
    pub to: Expression,
    pub id: Expression,
    pub for_each: Option<Expression>,
    /// `provider = aws.west`, as written.
    pub provider: Option<String>,
    /// `identity = { ... }` (OpenTofu 1.12), the alternative to `id`.
    pub identity: Option<Expression>,
    pub location: Option<SourceLocation>,
}

// ─── Variable & Output ──────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct VariableConfig {
    pub name: String,
    pub var_type: Option<String>,
    pub default: Option<Expression>,
    pub description: Option<String>,
    pub sensitive: bool,
    pub validation: Vec<ValidationRule>,
    /// `nullable = false` refuses a null value.
    pub nullable: bool,
    /// `default` holds a value set from .tfvars, `TF_VAR_*` or `-var`, not the configuration.
    pub from_input: bool,
    /// The `default` the configuration declares, kept when input overrides `default`.
    pub config_default: Option<Expression>,
    /// `ephemeral = true`: its value is never stored.
    pub ephemeral: bool,
    /// `deprecated = "message"`.
    pub deprecated: Option<String>,
    /// `const = true` (OpenTofu 1.12).
    pub const_value: bool,
}

#[derive(Debug, Clone)]
pub struct ValidationRule {
    pub condition: Expression,
    /// Evaluated (a template, or any expression) when the condition fails.
    pub error_message: Expression,
}

#[derive(Debug, Clone)]
pub struct OutputConfig {
    pub name: String,
    pub value: Expression,
    pub description: Option<String>,
    pub sensitive: bool,
    pub depends_on: Vec<String>,
    /// `precondition` blocks: checked when the output is planned (or at apply if unknown).
    pub preconditions: Vec<ValidationRule>,
    /// `ephemeral = true` (child modules only).
    pub ephemeral: bool,
    /// `deprecated = "message"`.
    pub deprecated: Option<String>,
}

// ─── Expression (the core value type) ───────────────────────────────────────

/// Expression represents any value or computation in HCL or YAML configs.
/// This is the core type that bridges both config formats.
#[derive(Debug, Clone, PartialEq)]
pub enum Expression {
    /// A literal value (string, number, bool, null, list, map).
    Literal(Value),

    /// A reference path like var.region, module.vpc.vpc_id, aws_vpc.main.id.
    Reference(Vec<String>),

    /// A function call like join(",", var.list); `expand_last` for `f(a, list...)`.
    FunctionCall {
        name: String,
        args: Vec<Expression>,
        expand_last: bool,
    },

    /// Ternary: condition ? true_val : false_val.
    Conditional {
        condition: Box<Expression>,
        true_val: Box<Expression>,
        false_val: Box<Expression>,
    },

    /// for expression: [for x in list : transform].
    ForExpr {
        collection: Box<Expression>,
        key_var: Option<String>,
        val_var: String,
        key_expr: Option<Box<Expression>>,
        value_expr: Box<Expression>,
        condition: Option<Box<Expression>>,
        grouping: bool,
    },

    /// String template with interpolations: "Hello ${var.name}".
    Template(Vec<TemplatePart>),

    /// Index access: expr[key].
    Index {
        collection: Box<Expression>,
        key: Box<Expression>,
    },

    /// Attribute access: expr.name.
    GetAttr {
        object: Box<Expression>,
        name: String,
    },

    /// Binary operation: a + b, a == b, a && b, etc.
    BinaryOp {
        op: BinOp,
        left: Box<Expression>,
        right: Box<Expression>,
    },

    /// Unary operation: !a, -a.
    UnaryOp {
        op: UnaryOp,
        operand: Box<Expression>,
    },

    /// Splat expression: aws_instance.web[*].id.
    Splat {
        source: Box<Expression>,
        each: Box<Expression>,
    },

    /// `dynamic "x" { for_each, iterator, content {} }`: a list of `content` bodies (a map
    /// literal), one per element of `for_each`, each evaluated with `iterator` (default `x`)
    /// bound to `{key, value}`. It is the value of the block name `x`; inside a list of `x`
    /// blocks (`Value::List`, static and dynamic in source order) it contributes its blocks
    /// in place.
    DynamicBlocks {
        for_each: Box<Expression>,
        iterator: String,
        content: Box<Expression>,
    },
}

impl Expression {
    /// Call `f` on this expression and on every expression nested in it: in list and map
    /// literals, template parts and `dynamic` contents.
    pub fn walk(&self, f: &mut dyn FnMut(&Expression)) {
        f(self);
        let boxed: Vec<&Expression> = match self {
            Expression::Literal(v) => return v.walk(f),
            Expression::Reference(_) => vec![],
            Expression::FunctionCall { args, .. } => args.iter().collect(),
            Expression::Conditional {
                condition,
                true_val,
                false_val,
            } => vec![condition, true_val, false_val],
            Expression::ForExpr {
                collection,
                key_expr,
                value_expr,
                condition,
                ..
            } => [
                Some(collection),
                key_expr.as_ref(),
                Some(value_expr),
                condition.as_ref(),
            ]
            .into_iter()
            .flatten()
            .map(|e| &**e)
            .collect(),
            Expression::Template(parts) => parts.iter().flat_map(|p| p.expressions()).collect(),
            Expression::Index { collection, key } => vec![collection, key],
            Expression::GetAttr { object, .. } => vec![object],
            Expression::BinaryOp { left, right, .. } => vec![left, right],
            Expression::UnaryOp { operand, .. } => vec![operand],
            Expression::Splat { source, each } => vec![source, each],
            Expression::DynamicBlocks {
                for_each, content, ..
            } => vec![for_each, content],
        };
        boxed.into_iter().for_each(|e| e.walk(f));
    }
}

/// The index expressions of a reference's parts (`[local.k]` gives `local.k`), kept as text and
/// parsed when evaluated; splats and number literals are left out.
pub fn reference_indexes(parts: &[String]) -> impl Iterator<Item = &str> {
    parts
        .iter()
        .filter_map(|p| p.strip_prefix('[')?.strip_suffix(']'))
        .filter(|i| *i != "*" && i.parse::<u64>().is_err())
}

/// The concrete value types.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    /// i64 and u64 values (`12345678901234567890` stays exact).
    Int(i128),
    Float(f64),
    String(String),
    List(Vec<Value>),
    Map(Vec<(String, Value)>),
    /// A non-literal expression nested inside a list/map literal or block.
    Expr(Box<Expression>),
}

impl Value {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(i) => i64::try_from(*i).ok(),
            _ => None,
        }
    }

    /// [`Expression::walk`] over the expressions nested in this value.
    pub fn walk(&self, f: &mut dyn FnMut(&Expression)) {
        match self {
            Value::Expr(e) => e.walk(f),
            Value::List(items) => items.iter().for_each(|v| v.walk(f)),
            Value::Map(entries) => entries.iter().for_each(|(_, v)| v.walk(f)),
            _ => {}
        }
    }

    pub fn to_json(&self) -> serde_json::Value {
        match self {
            Value::Null => serde_json::Value::Null,
            Value::Bool(b) => serde_json::Value::Bool(*b),
            Value::Int(i) => serde_json::Number::from_i128(*i)
                .map_or(serde_json::Value::Null, serde_json::Value::Number),
            Value::Float(f) => serde_json::json!(*f),
            Value::String(s) => serde_json::Value::String(s.clone()),
            Value::List(items) => {
                serde_json::Value::Array(items.iter().map(|v| v.to_json()).collect())
            }
            Value::Map(entries) => {
                let map: serde_json::Map<String, serde_json::Value> = entries
                    .iter()
                    .map(|(k, v)| (k.clone(), v.to_json()))
                    .collect();
                serde_json::Value::Object(map)
            }
            // Not a constant: only the evaluator can produce its value
            Value::Expr(_) => serde_json::Value::Null,
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => write!(f, "null"),
            Value::Bool(b) => write!(f, "{}", b),
            Value::Int(i) => write!(f, "{}", i),
            Value::Float(v) => write!(f, "{}", v),
            Value::String(s) => write!(f, "{}", s),
            Value::List(_) => write!(f, "{}", serde_json::to_string(&self.to_json()).unwrap()),
            Value::Map(_) => write!(f, "{}", serde_json::to_string(&self.to_json()).unwrap()),
            Value::Expr(e) => write!(f, "{:?}", e),
        }
    }
}

/// A part of a string template. `~` strip markers are applied to the literals when the
/// template is parsed, so none are left to evaluate.
#[derive(Debug, Clone, PartialEq)]
pub enum TemplatePart {
    Literal(String),
    Interpolation(Box<Expression>),
    /// `%{ if c }...%{ else }...%{ endif }`
    If {
        condition: Box<Expression>,
        then_parts: Vec<TemplatePart>,
        else_parts: Vec<TemplatePart>,
    },
    /// `%{ for k, v in coll }...%{ endfor }`
    For {
        key_var: Option<String>,
        value_var: String,
        collection: Box<Expression>,
        body: Vec<TemplatePart>,
    },
}

impl TemplatePart {
    /// The expressions in this part, those of nested directives included.
    pub fn expressions(&self) -> Vec<&Expression> {
        match self {
            TemplatePart::Literal(_) => vec![],
            TemplatePart::Interpolation(e) => vec![e],
            TemplatePart::If {
                condition,
                then_parts,
                else_parts,
            } => std::iter::once(&**condition)
                .chain(
                    then_parts
                        .iter()
                        .chain(else_parts)
                        .flat_map(|p| p.expressions()),
                )
                .collect(),
            TemplatePart::For {
                collection, body, ..
            } => std::iter::once(&**collection)
                .chain(body.iter().flat_map(|p| p.expressions()))
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    NotEq,
    Lt,
    Lte,
    Gt,
    Gte,
    And,
    Or,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Neg,
    Not,
}

// ─── Source Location ────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub struct SourceLocation {
    pub file: String,
    pub line: usize,
    pub column: usize,
    pub config_type: ConfigType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigType {
    Hcl,
    Yaml,
}

// ─── Legacy YAML types (kept for backward compatibility during migration) ───

/// Root configuration structure parsed from oxid YAML files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YamlConfig {
    pub project: YamlProject,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YamlProject {
    pub name: String,
    pub version: String,
    #[serde(default)]
    pub settings: YamlSettings,
    #[serde(default)]
    pub variables: HashMap<String, serde_yaml::Value>,
    #[serde(default)]
    pub modules: HashMap<String, YamlModuleConfig>,
    #[serde(default)]
    pub hooks: Option<Hooks>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YamlSettings {
    #[serde(default = "default_terraform_binary")]
    pub terraform_binary: String,
    #[serde(default = "default_parallelism")]
    pub parallelism: usize,
    #[serde(default = "default_state_backend")]
    pub state_backend: String,
    #[serde(default = "default_working_dir")]
    pub working_dir: String,
}

impl Default for YamlSettings {
    fn default() -> Self {
        Self {
            terraform_binary: default_terraform_binary(),
            parallelism: default_parallelism(),
            state_backend: default_state_backend(),
            working_dir: default_working_dir(),
        }
    }
}

fn default_terraform_binary() -> String {
    "terraform".to_string()
}

fn default_parallelism() -> usize {
    10
}

fn default_state_backend() -> String {
    "local".to_string()
}

fn default_working_dir() -> String {
    ".oxid".to_string()
}

/// A single module definition in YAML config.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YamlModuleConfig {
    pub source: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub variables: HashMap<String, serde_yaml::Value>,
    #[serde(default)]
    pub outputs: Vec<String>,
}

/// Execution hooks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hooks {
    #[serde(default)]
    pub pre_plan: Vec<String>,
    #[serde(default)]
    pub post_apply: Vec<String>,
    #[serde(default)]
    pub on_failure: Vec<String>,
}

// ─── Resource address helpers ───────────────────────────────────────────────

#[derive(Debug, Clone)]
pub enum ResourceIndex {
    Count(usize),
    /// ForEach(key, value): the map key or set element, and `each.value` (marks included).
    /// Compared and hashed by key.
    ForEach(String, std::sync::Arc<crate::cty::Value>),
}

impl PartialEq for ResourceIndex {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (ResourceIndex::Count(a), ResourceIndex::Count(b)) => a == b,
            (ResourceIndex::ForEach(a, _), ResourceIndex::ForEach(b, _)) => a == b,
            _ => false,
        }
    }
}

impl Eq for ResourceIndex {}

impl std::hash::Hash for ResourceIndex {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            ResourceIndex::Count(i) => (0u8, i).hash(state),
            ResourceIndex::ForEach(k, _) => (1u8, k).hash(state),
        }
    }
}
