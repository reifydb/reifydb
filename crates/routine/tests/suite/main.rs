// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod accgen_value;
mod accumulator_output;
mod count_column_name;
mod date_field_result_shape;
mod date_new_any_cast;
mod datetime_new_before_epoch;
mod declared_input_types;
mod digest_merge_mismatch;
mod finite_results;
mod identity_attribute_procedures;
mod is_none_some_nullability;
mod math_decimal_family;
mod math_int128;
mod math_value_forms;
mod no_analyzer;
mod procedure_declared_output;
mod procedure_none_arguments;
mod queue;
mod queue_claim_row_numbers;
mod registry;
mod series_unreadable_bounds;
mod stats_approx_percentile;
mod stats_digest;
mod storage_advance;
mod temporal_value_forms;
mod text_family_value_forms;
mod text_length_result_type;
mod text_predicate_byte_semantics;
mod text_repeat_count_types;
mod untyped_none_results;
