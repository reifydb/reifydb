// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod any_none_is_a_null_row;
mod append_rows_system_column_mismatch;
mod arith_overflow_policy;
mod canonical_floats;
mod cast_any_container;
mod column_get_as;
mod column_sharing;
mod commit_queue_release;
mod decimal_builder_widening;
mod decimal_family_columns;
mod digest_column;
mod digest_row_append;
mod expression_tree_node;
mod int128_and_dictionary_columns;
mod interface;
mod metrics_concurrency;
mod nested_option_flattens_at_entries;
mod none_column;
mod nullable_columns_through_ops;
mod present_rows_keep_the_plain_type;
mod row;
mod sliced_varlen_into_builder;
mod typed_none_column_stays_typed;
mod untyped_none_producers;
