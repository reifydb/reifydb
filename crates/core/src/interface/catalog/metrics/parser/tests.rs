// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{dictionary::DictionaryId, row_number::RowNumber};

use super::*;
use crate::{
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{catalog::dictionary::DictionaryEntryKey, row::RowKey},
};

#[test]
fn test_parse_object_id_row() {
	let object = ObjectId::table(42);
	let encoded = RowKey::encoded(StorageId::table(42), RowNumber(100));

	let id = parse_id(encoded.as_slice());
	assert_eq!(id, MetricsId::Object(object));
}

#[test]
fn test_parse_object_id_system() {
	let fake_key = vec![0xFE, 0x01, 0, 0, 0, 0];
	let id = parse_id(&fake_key);
	assert_eq!(id, MetricsId::System);
}

#[test]
fn test_parse_object_id_dictionary() {
	let dictionary_id = DictionaryId(789);
	let hash = [0u8; 16];
	let key = DictionaryEntryKey::new(dictionary_id, hash);
	let encoded = key.encode();

	let id = parse_id(encoded.as_slice());
	assert_eq!(id, MetricsId::Object(ObjectId::Dictionary(dictionary_id)));
}
