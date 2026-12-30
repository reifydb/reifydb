// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod cross_codec;
mod digest;
mod digest_row;
mod family_round_trip;
mod golden;
mod int128_and_dictionary_roundtrip;
mod json;
mod json_decode_errors;
mod json_decode_malformed;
mod key;
mod primitive;
mod rbcf_decode_fallbacks;
mod rbcf_option_column_bytes;
mod rbcf_round_trip_property;
mod render_rownum_on_empty_result_set;
mod result_set;
mod row;
mod tag;
mod value;
mod value_direction_key;
