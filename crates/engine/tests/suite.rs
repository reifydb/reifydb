// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[path = "aggregate.rs"]
mod aggregate;
#[path = "aggregate_arguments.rs"]
mod aggregate_arguments;
#[path = "aggregate_invalid_argument_fragment.rs"]
mod aggregate_invalid_argument_fragment;
#[path = "aggregate_per_value.rs"]
mod aggregate_per_value;
#[path = "append_batch_query.rs"]
mod append_batch_query;
#[path = "apply_unknown_operator.rs"]
mod apply_unknown_operator;
#[path = "arithmetic_with_none_in_conditional.rs"]
mod arithmetic_with_none_in_conditional;
#[path = "builtin_arity_before_arguments.rs"]
mod builtin_arity_before_arguments;
mod bulk_insert;
#[path = "bulk_insert_mixed_value_types.rs"]
mod bulk_insert_mixed_value_types;
#[path = "call_argument_named_like_a_type.rs"]
mod call_argument_named_like_a_type;
#[path = "call_argument_undefined_variable.rs"]
mod call_argument_undefined_variable;
#[path = "callable_call_policy.rs"]
mod callable_call_policy;
#[path = "cast_arbitrary_precision_text_round_trip.rs"]
mod cast_arbitrary_precision_text_round_trip;
#[path = "cast_arbitrary_precision_to_text.rs"]
mod cast_arbitrary_precision_to_text;
#[path = "cast_list_to_text.rs"]
mod cast_list_to_text;
#[path = "cast_target_diagnostics.rs"]
mod cast_target_diagnostics;

#[path = "closure.rs"]
mod closure;
#[path = "closure_parameter_type_arguments.rs"]
mod closure_parameter_type_arguments;
#[path = "closure_value_as_rows.rs"]
mod closure_value_as_rows;
#[path = "column_type_parameters.rs"]
mod column_type_parameters;
#[path = "decimal_mul_scale.rs"]
mod decimal_mul_scale;
#[path = "decimal_scale_mix.rs"]
mod decimal_scale_mix;
#[path = "dictionary_insert_value_type.rs"]
mod dictionary_insert_value_type;
#[path = "digest_aggregate.rs"]
mod digest_aggregate;
#[path = "digest_column_ddl.rs"]
mod digest_column_ddl;
#[path = "digest_column_write.rs"]
mod digest_column_write;
#[path = "digest_query.rs"]
mod digest_query;
#[path = "digest_row_storage.rs"]
mod digest_row_storage;
#[path = "distinct_key_columns.rs"]
mod distinct_key_columns;
#[path = "distinct_row_identity.rs"]
mod distinct_row_identity;
#[path = "distinct_typed_key.rs"]
mod distinct_typed_key;
#[path = "division_by_a_none_divisor.rs"]
mod division_by_a_none_divisor;
#[path = "duration_add_overflow.rs"]
mod duration_add_overflow;
#[path = "duration_mixed_unit_identity.rs"]
mod duration_mixed_unit_identity;
#[path = "empty_batch_system_columns.rs"]
mod empty_batch_system_columns;
#[path = "empty_result_column_types.rs"]
mod empty_result_column_types;
#[path = "empty_result_rownum.rs"]
mod empty_result_rownum;
#[path = "enum_column_optional.rs"]
mod enum_column_optional;
#[path = "enum_name_in_query.rs"]
mod enum_name_in_query;
#[path = "enum_name_update_errors.rs"]
mod enum_name_update_errors;
#[path = "enum_ringbuffer.rs"]
mod enum_ringbuffer;
#[path = "events.rs"]
mod events;
#[path = "expression_row_order.rs"]
mod expression_row_order;
#[path = "extend_duplicate_column_fragment.rs"]
mod extend_duplicate_column_fragment;
#[path = "generators_in_expressions.rs"]
mod generators_in_expressions;
#[path = "grouped_sum_overflow.rs"]
mod grouped_sum_overflow;
#[path = "handler_body_pipe.rs"]
mod handler_body_pipe;
#[path = "identity_dml_context.rs"]
mod identity_dml_context;
#[path = "identity_inject_escalation.rs"]
mod identity_inject_escalation;
#[path = "identity_kind.rs"]
mod identity_kind;
#[path = "in_list_partition_prune.rs"]
mod in_list_partition_prune;
#[path = "in_list_variable.rs"]
mod in_list_variable;
#[path = "in_list_with_a_none_item.rs"]
mod in_list_with_a_none_item;
#[path = "inline_data_insert_target.rs"]
mod inline_data_insert_target;
#[path = "inline_data_value_types.rs"]
mod inline_data_value_types;
#[path = "inline_duplicate_fields.rs"]
mod inline_duplicate_fields;
#[path = "insert_piped_source_diagnostic.rs"]
mod insert_piped_source_diagnostic;
#[path = "insert_undefined_value.rs"]
mod insert_undefined_value;
#[path = "interceptor.rs"]
mod interceptor;
#[path = "join_composite_key.rs"]
mod join_composite_key;
#[path = "join_digest_key.rs"]
mod join_digest_key;
#[path = "join_forget_ddl.rs"]
mod join_forget_ddl;
#[path = "join_key_normalized.rs"]
mod join_key_normalized;
#[path = "join_key_type_mismatch.rs"]
mod join_key_type_mismatch;
#[path = "join_natural.rs"]
mod join_natural;
#[path = "join_output_columns.rs"]
mod join_output_columns;
#[path = "join_using_condition_fragment.rs"]
mod join_using_condition_fragment;
#[path = "join_using_unknown_key_column.rs"]
mod join_using_unknown_key_column;
#[path = "list_param_insert.rs"]
mod list_param_insert;
#[path = "literal_logic_answers_as_variables.rs"]
mod literal_logic_answers_as_variables;
#[path = "lookup_ddl.rs"]
mod lookup_ddl;
#[path = "lower_aggregate.rs"]
mod lower_aggregate;
#[path = "lower_extend.rs"]
mod lower_extend;
#[path = "lower_filter.rs"]
mod lower_filter;
#[path = "lower_join.rs"]
mod lower_join;
#[path = "lower_map.rs"]
mod lower_map;
#[path = "lower_patch.rs"]
mod lower_patch;
#[path = "lower_small_kinds.rs"]
mod lower_small_kinds;
#[path = "map_ends_in_a_comment.rs"]
mod map_ends_in_a_comment;
#[path = "memory_limit.rs"]
mod memory_limit;
#[path = "missing_column_lookup.rs"]
mod missing_column_lookup;
#[path = "name_taken_across_kinds.rs"]
mod name_taken_across_kinds;
#[path = "nested_option_types.rs"]
mod nested_option_types;
#[path = "nested_read_policy_bypass.rs"]
mod nested_read_policy_bypass;
#[path = "none_operand_expression_types.rs"]
mod none_operand_expression_types;
#[path = "ordinal_insert.rs"]
mod ordinal_insert;
#[path = "output_rule.rs"]
mod output_rule;
#[path = "partition_dictionary_scan.rs"]
mod partition_dictionary_scan;
#[path = "partition_parameter_scan.rs"]
mod partition_parameter_scan;
#[path = "percentile_aggregate.rs"]
mod percentile_aggregate;
#[path = "percentile_aggregate_errors.rs"]
mod percentile_aggregate_errors;
#[path = "plan_cache.rs"]
mod plan_cache;
#[path = "present_rows_keep_the_plain_type.rs"]
mod present_rows_keep_the_plain_type;
#[path = "procedure_body_pipe.rs"]
mod procedure_body_pipe;
#[path = "procedure_list_param.rs"]
mod procedure_list_param;
#[path = "procedure_named_like_a_builtin.rs"]
mod procedure_named_like_a_builtin;
#[path = "procedure_param_coercion.rs"]
mod procedure_param_coercion;
#[path = "procedure_read_policy_bypass.rs"]
mod procedure_read_policy_bypass;
#[path = "procedure_shadowing_type_arguments.rs"]
mod procedure_shadowing_type_arguments;
#[path = "promote_int_with_float.rs"]
mod promote_int_with_float;
#[path = "queue/main.rs"]
mod queue;
#[path = "queue_view_catalog.rs"]
mod queue_view_catalog;
#[path = "read_only.rs"]
mod read_only;
#[path = "returning.rs"]
mod returning;
#[path = "ringbuffer.rs"]
mod ringbuffer;
#[path = "row_parameter_lookup.rs"]
mod row_parameter_lookup;
#[path = "run_tests_error_quotes_body.rs"]
mod run_tests_error_quotes_body;
#[path = "series_delete_metadata.rs"]
mod series_delete_metadata;
#[path = "series_key_write.rs"]
mod series_key_write;
#[path = "series_parameter_scan.rs"]
mod series_parameter_scan;
#[path = "series_scan_column_types.rs"]
mod series_scan_column_types;
#[path = "series_update_tag.rs"]
mod series_update_tag;
#[path = "series_write_coercion.rs"]
mod series_write_coercion;
#[path = "shutdown.rs"]
mod shutdown;
#[path = "sort_key_order.rs"]
mod sort_key_order;
#[path = "sort_unorderable.rs"]
mod sort_unorderable;
#[path = "system_catalog_names.rs"]
mod system_catalog_names;
#[path = "system_column_reserved.rs"]
mod system_column_reserved;
#[path = "system_columns_named_or_needed.rs"]
mod system_columns_named_or_needed;
#[path = "system_reserved_ids.rs"]
mod system_reserved_ids;
#[path = "take.rs"]
mod take;
#[path = "testing_dictionary_changed.rs"]
mod testing_dictionary_changed;
#[path = "time_column_undeclared.rs"]
mod time_column_undeclared;
#[path = "time_domain_chained_view.rs"]
mod time_domain_chained_view;
#[path = "time_domain_recheck.rs"]
mod time_domain_recheck;
#[path = "time_update.rs"]
mod time_update;
#[path = "top_k_system_columns.rs"]
mod top_k_system_columns;
#[path = "transaction.rs"]
mod transaction;
#[path = "transactional_view_backfill.rs"]
mod transactional_view_backfill;
#[path = "transactional_view_chain.rs"]
mod transactional_view_chain;
#[path = "transactional_view_create.rs"]
mod transactional_view_create;
#[path = "transactional_view_maintain.rs"]
mod transactional_view_maintain;
#[path = "udf.rs"]
mod udf;
#[path = "udf_arity.rs"]
mod udf_arity;
#[path = "udf_arity_paths.rs"]
mod udf_arity_paths;
#[path = "udf_body_builtin_call_over_rows.rs"]
mod udf_body_builtin_call_over_rows;
#[path = "udf_body_function_call_over_rows_with_none.rs"]
mod udf_body_function_call_over_rows_with_none;
#[path = "udf_body_procedure_call_over_rows.rs"]
mod udf_body_procedure_call_over_rows;
#[path = "udf_body_unknown_call_over_rows.rs"]
mod udf_body_unknown_call_over_rows;
#[path = "udf_call_without_alias.rs"]
mod udf_call_without_alias;
#[path = "udf_declared_return_type.rs"]
mod udf_declared_return_type;
#[path = "udf_declared_return_type_paths.rs"]
mod udf_declared_return_type_paths;
#[path = "udf_inlined_matches_vm.rs"]
mod udf_inlined_matches_vm;
#[path = "udf_mixed_return_types.rs"]
mod udf_mixed_return_types;
#[path = "udf_mixed_return_types_paths.rs"]
mod udf_mixed_return_types_paths;
#[path = "udf_parameter_type.rs"]
mod udf_parameter_type;
#[path = "udf_parameter_type_paths.rs"]
mod udf_parameter_type_paths;
#[path = "udf_return_type_required.rs"]
mod udf_return_type_required;
#[path = "user_vtable_name_taken.rs"]
mod user_vtable_name_taken;
#[path = "view_dml_refused.rs"]
mod view_dml_refused;
#[path = "virtual_table_diagnostics.rs"]
mod virtual_table_diagnostics;
#[path = "vm_compare_answers_as_query.rs"]
mod vm_compare_answers_as_query;
#[path = "vm_logic_answers_as_query.rs"]
mod vm_logic_answers_as_query;
#[path = "vm_membership_answers_as_query.rs"]
mod vm_membership_answers_as_query;
#[path = "window_batch_query.rs"]
mod window_batch_query;
#[path = "window_batch_query_fragment.rs"]
mod window_batch_query_fragment;
#[path = "window_batch_query_paths.rs"]
mod window_batch_query_paths;
#[path = "windowed_view_group_namespace.rs"]
mod windowed_view_group_namespace;
#[path = "write_policy_old_row.rs"]
mod write_policy_old_row;
