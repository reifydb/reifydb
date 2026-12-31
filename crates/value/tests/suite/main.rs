// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod a_value_fits_its_declared_type;
mod digest_json;
mod duration_field_order;
mod ordered_float_canonical;
mod ordered_float_deserialize;
mod ordered_float_nan;
mod render_graphql_text;
mod render_underline_column;
