// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::LargeBinaryArray;
use reifydb_value::{
	fragment::Fragment,
	value::{
		blob::Blob,
		column_view::{ColumnView, ViewData},
		container::varlen_array::get,
	},
};

use crate::value::column::cast::text::from_blob;

#[test]
fn test_from_blob() {
	let blobs = [Blob::from_utf8(Fragment::internal("Hello")), Blob::from_utf8(Fragment::internal("World"))];
	let container = LargeBinaryArray::from_iter_values(blobs.iter().map(|blob| blob.as_bytes()));

	let result = from_blob(&container, "x", Fragment::testing_empty).unwrap();

	match ColumnView::try_from(&result).unwrap().data {
		ViewData::Utf8 {
			container,
			..
		} => {
			assert_eq!(get(container, 0), Some("Hello"));
			assert_eq!(get(container, 1), Some("World"));
		}
		_ => panic!("Expected UTF8 column data"),
	}
}

#[test]
fn test_from_blob_invalid() {
	let blobs = [Blob::new(vec![0xFF, 0xFE])];
	let container = LargeBinaryArray::from_iter_values(blobs.iter().map(|blob| blob.as_bytes()));

	let result = from_blob(&container, "x", Fragment::testing_empty);
	assert!(result.is_err());
}
