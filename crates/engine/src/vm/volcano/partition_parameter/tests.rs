// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use postcard::to_stdvec;
use reifydb_catalog::catalog::{dictionary::DictionaryToCreate, namespace::NamespaceToCreate};
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	expression::reference::VariableExpression,
	interface::catalog::{dictionary::Dictionary, id::object::NamespaceId},
	key::catalog::dictionary::DictionaryEntryKey,
};
use reifydb_evaluate::stack::Variable;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::{admin::AdminTransaction, query::QueryTransaction};
use reifydb_value::{fragment::Fragment, util::hash::xxh3_128};

use super::*;

fn key(text: &str, ty: ValueType) -> PartitionKey {
	PartitionKey::Variable {
		variable: VariableExpression {
			fragment: Fragment::internal(text),
		},
		ty,
	}
}

fn symbols(values: Vec<(&str, Value)>) -> SymbolTable {
	let mut symbols = SymbolTable::new();
	for (name, value) in values {
		symbols.set(name.to_string(), Variable::scalar(value), false).expect("a fresh name");
	}
	symbols
}

fn chosen(keys: &[PartitionKey], values: Vec<(&str, Value)>) -> ScanPartitions {
	let mut admin = create_test_admin_transaction();
	choose_partition(keys, &Catalog::testing(), &mut Transaction::Admin(&mut admin), &symbols(values)).unwrap()
}

fn dictionary_fixture() -> (Catalog, AdminTransaction, Dictionary) {
	let catalog = Catalog::testing();
	let mut admin = create_test_admin_transaction();
	let namespace = catalog
		.create_namespace(
			&mut admin,
			NamespaceToCreate {
				namespace_fragment: None,
				name: "ns".to_string(),
				local_name: "ns".to_string(),
				parent_id: NamespaceId::ROOT,
				grpc: None,
				token: None,
			},
		)
		.unwrap();
	let dictionary = catalog
		.create_dictionary(
			&mut admin,
			DictionaryToCreate {
				name: Fragment::internal("pools"),
				namespace: namespace.id(),
				value_type: ValueType::Utf8,
				id_type: ValueType::Uint32,
			},
		)
		.unwrap();
	(catalog, admin, dictionary)
}

fn through(dictionary: &Dictionary, key: PartitionKey) -> PartitionKey {
	PartitionKey::Dictionary {
		dictionary: dictionary.id,
		key: Box::new(key),
	}
}

fn utf8(text: &str) -> Value {
	Value::Utf8(text.to_string())
}

#[test]
fn a_value_of_another_integer_width_hashes_as_the_declared_type() {
	let keys = [key("$1", ValueType::Int32)];

	assert_eq!(chosen(&keys, vec![("1", Value::Int64(3))]), ScanPartitions::One(Partition::of(&[Value::Int32(3)])));
	assert_eq!(chosen(&keys, vec![("1", Value::Uint8(3))]), ScanPartitions::One(Partition::of(&[Value::Int32(3)])));
	assert_ne!(chosen(&keys, vec![("1", Value::Int64(3))]), ScanPartitions::One(Partition::of(&[Value::Int64(3)])));
}

#[test]
fn a_value_that_cannot_be_the_declared_type_exactly_is_not_pruned() {
	let int32 = [key("$1", ValueType::Int32)];
	let utf8 = [key("$1", ValueType::Utf8)];

	assert_eq!(chosen(&int32, vec![("1", Value::Int64(5_000_000_000))]), ScanPartitions::All);
	assert_eq!(chosen(&int32, vec![("1", Value::Utf8("3".to_string()))]), ScanPartitions::All);
	assert_eq!(chosen(&int32, vec![("1", Value::float64(3.0))]), ScanPartitions::All);
	assert_eq!(chosen(&int32, vec![("1", Value::none())]), ScanPartitions::All);
	assert_eq!(chosen(&int32, vec![]), ScanPartitions::All);
	assert_eq!(chosen(&utf8, vec![("1", Value::Int32(3))]), ScanPartitions::All);
}

#[test]
fn same_type_keys_and_constants_hash_together_in_column_order() {
	let keys = [PartitionKey::Constant(Value::Utf8("eu".to_string())), key("$tier", ValueType::Utf8)];

	assert_eq!(
		chosen(&keys, vec![("tier", Value::Utf8("gold".to_string()))]),
		ScanPartitions::One(Partition::of(&[Value::Utf8("eu".to_string()), Value::Utf8("gold".to_string())]))
	);
}

#[test]
fn a_column_layout_never_prunes() {
	let keys = [key("$1", ValueType::Int32)];
	let admin = create_test_admin_transaction();
	let mut query = QueryTransaction::new(
		admin.multi.begin_query(admin.multi.generate_transaction_id()).unwrap(),
		admin.single.clone(),
		Arc::new(TransactionContext::system(admin.context().runtime.clone())),
	);
	query.layout = ScanLayout::Column;

	assert_eq!(
		choose_partition(
			&keys,
			&Catalog::testing(),
			&mut Transaction::Query(&mut query),
			&symbols(vec![("1", Value::Int32(3))])
		)
		.unwrap(),
		ScanPartitions::All
	);
}

#[test]
fn a_stored_dictionary_key_hashes_as_its_id_like_the_writer() {
	let (catalog, mut admin, dictionary) = dictionary_fixture();
	let id = admin.intern_values(&dictionary, vec![utf8("pool-a")]).unwrap()[0];
	let constant = [through(&dictionary, PartitionKey::Constant(utf8("pool-a")))];
	let variable = [through(&dictionary, key("$pool", ValueType::Utf8))];
	let symbols = symbols(vec![("pool", utf8("pool-a"))]);
	let mut txn = Transaction::Admin(&mut admin);

	let expected = ScanPartitions::One(Partition::of(&[Value::DictionaryId(id)]));
	assert_eq!(choose_partition(&constant, &catalog, &mut txn, &symbols).unwrap(), expected);
	assert_eq!(choose_partition(&variable, &catalog, &mut txn, &symbols).unwrap(), expected);
	assert_ne!(expected, ScanPartitions::One(Partition::of(&[utf8("pool-a")])));
}

#[test]
fn a_dictionary_key_never_stored_scans_nothing_not_everything() {
	let (catalog, mut admin, dictionary) = dictionary_fixture();
	admin.intern_values(&dictionary, vec![utf8("pool-a")]).unwrap();
	let miss = [through(&dictionary, key("$pool", ValueType::Utf8))];
	let with_other = [through(&dictionary, key("$pool", ValueType::Utf8)), key("$tier", ValueType::Int32)];
	let symbols = symbols(vec![("pool", utf8("never")), ("tier", Value::Int64(5_000_000_000))]);
	let mut txn = Transaction::Admin(&mut admin);

	assert_eq!(choose_partition(&miss, &catalog, &mut txn, &symbols).unwrap(), ScanPartitions::Nothing);
	assert_eq!(choose_partition(&with_other, &catalog, &mut txn, &symbols).unwrap(), ScanPartitions::Nothing);
}

#[test]
fn an_unresolved_dictionary_key_reads_every_partition() {
	let (catalog, mut admin, dictionary) = dictionary_fixture();
	let keys = [through(&dictionary, key("$pool", ValueType::Utf8))];
	let mut txn = Transaction::Admin(&mut admin);

	assert_eq!(choose_partition(&keys, &catalog, &mut txn, &symbols(vec![])).unwrap(), ScanPartitions::All);
	assert_eq!(
		choose_partition(&keys, &catalog, &mut txn, &symbols(vec![("pool", Value::Int32(3))])).unwrap(),
		ScanPartitions::All
	);
}

#[test]
fn a_dictionary_in_list_keeps_its_hits_and_drops_its_misses() {
	let (catalog, mut admin, dictionary) = dictionary_fixture();
	let ids = admin.intern_values(&dictionary, vec![utf8("pool-a"), utf8("pool-b")]).unwrap();
	let some = [through(
		&dictionary,
		PartitionKey::In(vec![
			PartitionKey::Constant(utf8("pool-a")),
			PartitionKey::Constant(utf8("never")),
			PartitionKey::Constant(utf8("pool-b")),
		]),
	)];
	let none_found = [through(&dictionary, PartitionKey::In(vec![PartitionKey::Constant(utf8("never"))]))];
	let mut txn = Transaction::Admin(&mut admin);

	let mut expected: Vec<Partition> =
		ids.iter().map(|id| Partition::of(&[Value::DictionaryId(id.clone())])).collect();
	expected.sort_unstable_by(|a, b| b.cmp(a));
	assert_eq!(
		choose_partitions(&some, &catalog, &mut txn, &symbols(vec![])).unwrap(),
		Some(ScanPartitions::Many(expected))
	);
	assert_eq!(
		choose_partitions(&none_found, &catalog, &mut txn, &symbols(vec![])).unwrap(),
		Some(ScanPartitions::Nothing)
	);
}

#[test]
fn a_dictionary_hash_collision_fails_instead_of_pruning() {
	let (catalog, mut admin, dictionary) = dictionary_fixture();
	let forged = utf8("forged");
	let hash = xxh3_128(&to_stdvec(&forged).unwrap()).0.to_be_bytes();
	let mut poisoned = Vec::with_capacity(16 + 5);
	poisoned.extend_from_slice(&7u128.to_be_bytes());
	poisoned.extend_from_slice(b"other");
	let ctx = Arc::new(TransactionContext::system(admin.context().runtime.clone()));
	let mut write = admin.single.begin_command(&ctx, [&DictionaryEntryKey::encoded(dictionary.id, hash)]).unwrap();
	write.set(vec![(DictionaryEntryKey::new(dictionary.id, hash), EncodedPodRow::new(&poisoned))]).unwrap();
	write.commit().unwrap();
	drop(write);
	let keys = [through(&dictionary, PartitionKey::Constant(forged))];

	let err = choose_partition(&keys, &catalog, &mut Transaction::Admin(&mut admin), &symbols(vec![])).unwrap_err();
	assert!(err.to_string().to_lowercase().contains("collision"), "got: {err}");
}
