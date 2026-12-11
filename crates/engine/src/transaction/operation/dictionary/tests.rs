// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice, sync::Arc};

use postcard::to_stdvec;
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::catalog::{dictionary::Dictionary, id::object::NamespaceId},
	key::catalog::dictionary::DictionaryEntryKey,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::{Transaction, query::QueryTransaction};
use reifydb_value::{
	util::hash::xxh3_128,
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::ValueType,
	},
};

use super::DictionaryOperations;

fn test_dictionary() -> Dictionary {
	Dictionary {
		id: DictionaryId(1),
		namespace: NamespaceId::SYSTEM,
		name: "test_dict".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint64,
	}
}

#[test]
fn the_first_interned_value_gets_id_one() {
	let mut txn = create_test_admin_transaction();
	let dict = test_dictionary();
	let value = Value::Utf8("hello".to_string());

	let id = txn.intern_values(&dict, vec![value.clone()]).unwrap()[0];
	assert_eq!(id, DictionaryEntryId::U64(1));
}

#[test]
fn test_insert_duplicate_value() {
	let mut txn = create_test_admin_transaction();
	let dict = test_dictionary();
	let value = Value::Utf8("hello".to_string());

	let id1 = txn.intern_values(&dict, vec![value.clone()]).unwrap()[0];
	let id2 = txn.intern_values(&dict, vec![value.clone()]).unwrap()[0];

	assert_eq!(id1, id2);
	assert_eq!(id1, DictionaryEntryId::U64(1));
}

#[test]
fn test_insert_multiple_values() {
	let mut txn = create_test_admin_transaction();
	let dict = test_dictionary();

	let id1 = txn.intern_values(&dict, vec![Value::Utf8("hello".to_string())]).unwrap()[0];
	let id2 = txn.intern_values(&dict, vec![Value::Utf8("world".to_string())]).unwrap()[0];
	let id3 = txn.intern_values(&dict, vec![Value::Utf8("foo".to_string())]).unwrap()[0];

	assert_eq!(id1, DictionaryEntryId::U64(1));
	assert_eq!(id2, DictionaryEntryId::U64(2));
	assert_eq!(id3, DictionaryEntryId::U64(3));
}

#[test]
fn test_get_from_dictionary() {
	let mut txn = create_test_admin_transaction();
	let dict = test_dictionary();
	let value = Value::Utf8("hello".to_string());

	let id = txn.intern_values(&dict, vec![value.clone()]).unwrap()[0];
	let retrieved = Transaction::Admin(&mut txn).get_from_dictionary(&dict, &[id]).unwrap();

	assert_eq!(retrieved, vec![Some(value)]);
}

#[test]
fn test_get_nonexistent_id() {
	let mut txn = create_test_admin_transaction();
	let dict = test_dictionary();

	let retrieved =
		Transaction::Admin(&mut txn).get_from_dictionary(&dict, &[DictionaryEntryId::U64(999)]).unwrap();
	assert_eq!(retrieved, vec![None]);
}

#[test]
fn test_find_in_dictionary() {
	let mut txn = create_test_admin_transaction();
	let dict = test_dictionary();
	let value = Value::Utf8("hello".to_string());

	let id = txn.intern_values(&dict, vec![value.clone()]).unwrap()[0];

	let found = txn.find_in_dictionary(&dict, slice::from_ref(&value)).unwrap().remove(0);
	assert_eq!(found, Some(id));
}

#[test]
fn test_find_nonexistent_value() {
	let mut txn = create_test_admin_transaction();
	let dict = test_dictionary();
	let value = Value::Utf8("not_inserted".to_string());

	let found = txn.find_in_dictionary(&dict, slice::from_ref(&value)).unwrap().remove(0);
	assert_eq!(found, None);
}

#[test]
fn test_dictionary_with_uint8_id() {
	let mut txn = create_test_admin_transaction();
	let dict = Dictionary {
		id: DictionaryId(2),
		namespace: NamespaceId::SYSTEM,
		name: "dict_u8".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint8,
	};

	let id = txn.intern_values(&dict, vec![Value::Utf8("test".to_string())]).unwrap()[0];
	assert_eq!(id, DictionaryEntryId::U8(1));
	assert_eq!(id.id_type(), ValueType::Uint8);
}

#[test]
fn test_dictionary_with_uint16_id() {
	let mut txn = create_test_admin_transaction();
	let dict = Dictionary {
		id: DictionaryId(3),
		namespace: NamespaceId::SYSTEM,
		name: "dict_u16".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint16,
	};

	let id = txn.intern_values(&dict, vec![Value::Utf8("test".to_string())]).unwrap()[0];
	assert_eq!(id, DictionaryEntryId::U16(1));
	assert_eq!(id.id_type(), ValueType::Uint16);
}

#[test]
fn test_dictionary_with_uint32_id() {
	let mut txn = create_test_admin_transaction();
	let dict = Dictionary {
		id: DictionaryId(4),
		namespace: NamespaceId::SYSTEM,
		name: "dict_u32".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint32,
	};

	let id = txn.intern_values(&dict, vec![Value::Utf8("test".to_string())]).unwrap()[0];
	assert_eq!(id, DictionaryEntryId::U32(1));
	assert_eq!(id.id_type(), ValueType::Uint32);
}

#[test]
fn a_find_in_a_query_transaction_answers_through_the_checked_registry() {
	let mut txn = create_test_admin_transaction();
	let dict = test_dictionary();
	let stored = Value::Utf8("a".to_string());
	let never_stored = Value::Utf8("never".to_string());
	let forged = Value::Utf8("forged".to_string());
	let id = txn.intern_values(&dict, vec![stored.clone()]).unwrap()[0];

	let ctx = Arc::new(TransactionContext::system(txn.context().runtime.clone()));
	let hash = xxh3_128(&to_stdvec(&forged).unwrap()).0.to_be_bytes();
	let mut poisoned = Vec::with_capacity(16 + 5);
	poisoned.extend_from_slice(&7u128.to_be_bytes());
	poisoned.extend_from_slice(b"other");
	let slot = DictionaryEntryKey::new(dict.id, hash);
	let mut write = txn.single.begin_command(&ctx, [&DictionaryEntryKey::encoded(dict.id, hash)]).unwrap();
	write.set(vec![(slot.clone(), EncodedPodRow::new(&poisoned))]).unwrap();
	write.commit().unwrap();
	drop(write);

	let mut query = QueryTransaction::new(
		txn.multi.begin_query(txn.multi.generate_transaction_id()).unwrap(),
		txn.single.clone(),
		ctx,
	);
	query.set_dictionary_allocators(txn.dictionary_allocators().unwrap());

	let found = Transaction::Query(&mut query).find_in_dictionary(&dict, &[stored, never_stored]).unwrap();
	assert_eq!(found, vec![Some(id), None]);

	let err = Transaction::Query(&mut query).find_in_dictionary(&dict, &[forged]).unwrap_err();
	assert!(
		err.to_string().to_lowercase().contains("collision"),
		"a hash slot holding different bytes must raise a collision, got: {err}"
	);
}

#[test]
fn test_get_from_dictionary_on_a_query_reads_what_an_admin_reads() {
	let mut txn = create_test_admin_transaction();
	let dict = test_dictionary();
	let ids = txn.intern_values(&dict, vec![Value::Utf8("a".to_string()), Value::Utf8("b".to_string())]).unwrap();
	let probe = [ids[1], ids[0], ids[1], DictionaryEntryId::U64(99)];
	let expected = Transaction::Admin(&mut txn).get_from_dictionary(&dict, &probe).unwrap();
	let mut query = QueryTransaction::new(
		txn.multi.begin_query(txn.multi.generate_transaction_id()).unwrap(),
		txn.single.clone(),
		Arc::new(TransactionContext::system(txn.context().runtime.clone())),
	);
	query.set_dictionary_allocators(txn.dictionary_allocators().unwrap());

	let answered = Transaction::Query(&mut query).get_from_dictionary(&dict, &probe).unwrap();

	assert_eq!(answered, expected);
	assert_eq!(
		answered,
		vec![
			Some(Value::Utf8("b".to_string())),
			Some(Value::Utf8("a".to_string())),
			Some(Value::Utf8("b".to_string())),
			None
		]
	);
}
