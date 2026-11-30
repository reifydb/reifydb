// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::blob::Blob;

use super::decode_series_encoding;
use crate::store::series::shape::series;

#[test]
fn a_series_row_with_a_name_but_no_config_is_corrupt() {
	let mut row = series::allocate();
	series::set_encoding_name(&mut row, "delta");
	series::set_encoding_config(&mut row, &Blob::from(Vec::new()));
	let diagnostic = decode_series_encoding(&row.freeze()).unwrap_err().diagnostic();
	assert_eq!(diagnostic.code, "CA_105");
	assert!(diagnostic.message.contains("delta"), "{}", diagnostic.message);
}

#[test]
fn a_series_row_with_config_but_no_name_is_corrupt() {
	let mut row = series::allocate();
	series::set_encoding_config(&mut row, &Blob::from(vec![0u8]));
	let diagnostic = decode_series_encoding(&row.freeze()).unwrap_err().diagnostic();
	assert_eq!(diagnostic.code, "CA_105");
}

#[test]
fn a_series_without_encoding_reads_none_and_empty_blob() {
	let mut row = series::allocate();
	series::set_encoding_config(&mut row, &Blob::from(Vec::new()));
	let row = row.freeze();
	assert!(series::get_encoding_config(&row).is_empty());
	assert_eq!(decode_series_encoding(&row).unwrap(), None);
}
