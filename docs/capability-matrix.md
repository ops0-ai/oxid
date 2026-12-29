# Capability matrix

Generated from `tests/capabilities.csv` by `tests/capability_matrix_test.rs` (`OXID_BLESS=1 cargo test --test capability_matrix_test` writes it); do not edit by hand. Status: `tested` (the named tests check it, against the reference OpenTofu version where one is given), `partial`, `rejected` (refused by name, as the named tests check) or `untested`.

| Feature | Area | Status | Reference | Tests |
|---|---|---|---|---|
| `block:terraform` | language | tested | 1.11.5 | `cli_regressions_test::required_version_is_reported`, `override_files_test::terraform_settings` |
| `block:provider` | language | tested | 1.11.5 | `provider_compat_test::provider_block_takes_source_and_version_from_required_providers`, `cli_regressions_test::aliased_null_provider_resolves` |
| `block:resource` | language | tested | 1.11.5 | `cli_regressions_test::apply_cancel_detailed_exitcode_and_single_dash_flags`, `override_files_test::plan_matches_tofu` |
| `block:data` | language | tested | 1.11.5 | `cli_regressions_test::terraform_remote_state_reads_local_state_outputs`, `plan_json_parity_test::test_refresh_off_reads_data_sources_as_tofu` |
| `block:ephemeral` | language | tested | 1.11.5 | `language_parse_test::ephemeral_enabled_and_deprecated_are_parsed`, `ephemeral_resource_test::json_ephemeral_messages_match_tofu`, `ephemeral_resource_test::renewed_at_renew_at` |
| `block:variable` | language | tested | 1.11.5 | `eval_test::variable_validation_rules_are_enforced` |
| `block:output` | language | tested | 1.11.5 | `cli_regressions_test::output_changes_show_as_in_opentofu` |
| `block:locals` | language | tested | 1.11.5 | `eval_test::locals_are_evaluated_in_dependency_order` |
| `block:module` | language | tested | 1.11.5 | `modules_config_test::test_load_workspace_loads_modules`, `import_block_test::for_each_and_module` |
| `block:moved` | language | tested | 1.11.5 | `modules_config_test::test_moved_and_removed_blocks_parse`, `import_sequence_test::moved_block_after_import` |
| `block:import` | language | tested | 1.11.5 | `language_parse_test::import_blocks_are_parsed`, `import_block_test::for_each_and_module` |
| `block:removed` | language | tested | 1.11.5 | `modules_config_test::test_moved_and_removed_blocks_parse`, `cli_regressions_test::removed_blocks_match_every_module_instance` |
| `block:check` | language | tested | 1.11.5 | `language_parse_test::check_blocks_are_parsed`, `check_block_test::asserts_only_plan_no_changes` |
| `meta:count` | language | tested | 1.11.5 | `cli_regressions_test::count_errors_match_opentofu` |
| `meta:for_each` | language | tested | 1.11.5 | `cli_regressions_test::for_each_over_a_list_is_refused` |
| `meta:provider` | language | tested | 1.11.5 | `cli_regressions_test::aliased_null_provider_resolves` |
| `meta:depends_on` | language | tested | 1.11.5 | `eval_test::depends_on_must_name_declared_resources` |
| `meta:lifecycle` | language | tested | 1.11.5 | `modules_config_test::test_lifecycle_additions_parse` |
| `meta:provisioner` | language | tested | 1.11.5 | `language_parse_test::provisioners_are_parsed_in_order`, `plan_output_test::test_provisioner_lines_match_tofu` |
| `meta:connection` | language | tested | 1.11.5 | `provisioner_remote_test::test_connection_errors_without_a_server_sqlite` |
| `meta:dynamic` | language | tested | 1.11.5 | `modules_config_test::test_dynamic_blocks_parse_in_source_order`, `override_files_test::nested_and_dynamic_blocks` |
| `module:source` | language | tested | 1.11.5 | `modules_config_test::test_resolve_source_local_paths`, `modules_config_test::test_module_call_refusals_are_named` |
| `module:version` | language | tested | 1.11.5 | `module_install_test::test_registry_module_installs_from_204_and_annotated_tag` |
| `module:count` | language | tested | 1.11.5 | `modules_config_test::test_module_call_arguments_parse` |
| `module:for_each` | language | tested | 1.11.5 | `modules_graph_test::test_module_for_each_with_known_keys_and_unknown_values_expands` |
| `module:providers` | language | tested | 1.11.5 | `modules_config_test::test_module_call_arguments_parse` |
| `module:depends_on` | language | tested | 1.11.5 | `modules_graph_test::test_depends_on_a_module_and_on_a_module_call` |
| `module:lifecycle` | language | tested | 1.11.5 | `modules_graph_test::enabled_expands_to_one_instance_or_none` |
| `lifecycle:create_before_destroy` | language | tested | 1.11.5 | `lifecycle_test::cbd_replacements_are_planned_as_create_then_delete` |
| `lifecycle:prevent_destroy` | language | tested | 1.11.5 | `eval_test::prevent_destroy_blocks_delete_and_replace` |
| `lifecycle:destroy` | language | tested | 1.12.x | `cli_regressions_test::lifecycle_destroy_false_forgets_instead_of_destroying` |
| `lifecycle:ignore_changes` | language | tested | 1.11.5 | `eval_test::ignore_changes_replaces_with_prior_values` |
| `lifecycle:replace_triggered_by` | language | tested | 1.11.5 | `modules_engine_test::test_conditions_and_replace_triggered_by_match_tofu` |
| `lifecycle:precondition` | language | tested | 1.11.5 | `modules_engine_test::test_conditions_and_replace_triggered_by_match_tofu` |
| `lifecycle:postcondition` | language | tested | 1.11.5 | `modules_engine_test::test_postcondition_at_apply_and_ignore_changes_paths` |
| `lifecycle:enabled` | language | tested | 1.11.5 | `ephemeral_eval_test::enabled_plan_matches_tofu` |
| `terraform:required_version` | language | tested | 1.11.5 | `cli_regressions_test::required_version_is_reported` |
| `terraform:required_providers` | language | tested | 1.11.5 | `provider_compat_test::provider_block_takes_source_and_version_from_required_providers` |
| `terraform:backend` | language | tested | 1.11.5 | `tofu_cli_compat_test::backend_config_is_merged_into_the_backend_block` |
| `terraform:cloud` | language | tested | 1.11.5 | `backend_import/remote::cloud_block_reads_hcp_read_only` |
| `terraform:experiments` | language | rejected | 1.11.5 | `tf_json_test::test_unsupported_settings_are_errors` |
| `terraform:provider_meta` | language | tested | 1.11.5 | `modules_config_test::test_provider_meta_and_configuration_aliases_are_accepted` |
| `terraform:encryption` | language | tested | 1.11.5 | `language_parse_test::encryption_is_parsed` |
| `override:encryption` | override files | tested | 1.11.5 | `override_files_test::encryption_override_merges`, `override_files_test::encryption_override_reads_tofu_state` |
| `override:variable_type_optional_defaults` | override files | rejected | 1.11.5 | `override_files_test::refusals` |
| `plan:refresh_false_reads_data` | plan | tested | 1.11.5 | `plan_json_parity_test::test_refresh_off_reads_data_sources_as_tofu` |
| `json_ui:ephemeral_messages` | json ui | tested | 1.11.5 | `ephemeral_resource_test::json_ephemeral_messages_match_tofu`, `ephemeral_resource_test::json_renew_is_reported` |
| `provider:failure_classification` | providers | tested |  | `provider_failure_test::classified_at_each_provider_call`, `provider_failure_test::classified_at_start_and_install`, `provider_failure_test::retryable_from_the_status_never_the_text` |
| `plan:drift_of_deleted_objects` | plan | tested | 1.11.5 | `plan_json_parity_test::test_drift_of_a_deleted_object_and_trigger_reason_match_tofu` |
