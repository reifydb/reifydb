// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod a_leading_untyped_none_takes_the_declared_type;
mod a_missing_dictionary_entry_is_an_error;
mod arith_overflow_policy;
mod cast_any_container;
mod cast_supported;
mod decimal_builder_widening;
mod decimal_family_columns;
mod digest_column;
mod expression_tree_node;
mod group_by_keys;
mod interface;
mod none_column;
mod os_threads;
mod present_rows_keep_the_plain_type;
mod row;
mod value_keys;
