// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// This file includes and modifies code from the skipdb project (https:
// //github.com/al8n/skipdb), originally licensed under the Apache License,
// Version 2.0. Original copyright:
// Copyright (c) 2024 Al Liu
//
// The original Apache License can be found at:
// http: //www.apache.org/licenses/LICENSE-2.0

use std::sync::Arc;

use reifydb_model::{
	interface::catalog::{
		id::{index::IndexId, object::TableId},
		object::ObjectId,
	},
	key::{any::TaggedKey, bound::TaggedKeyBoundRange, catalog::index::IndexEntryKey},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::multi::{RangeScope, transaction::write::MultiWriteTransaction};

use super::test_multi;
use crate::{
	as_key, as_values, from_bytes, from_key,
	multi::transaction::{FromKey, FromRow},
};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn prefix_range(prefix: u8) -> TaggedKeyBoundRange {
	// string content encodes inverted, so the 'a' group shares the tail prefix !a.
	IndexEntryKey::key_prefix_range(ObjectId::Table(TableId::persistent(1)), IndexId::primary(1u64), &[!prefix])
}

#[test]
fn test_write_skew() {
	// Two transactions read both balances and each zeroes a different one; committing both would
	// drop the total below the constraint every reader believed it was upholding.
	let a999 = as_key!(999);
	let a888 = as_key!(888);

	let engine = test_multi();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(a999.clone(), as_values!(100u64))]).unwrap();
	txn.set(vec![(a888.clone(), as_values!(100u64))]).unwrap();
	txn.commit().unwrap();
	assert_eq!(2, engine.version().unwrap());

	fn get_bal(txn: &mut MultiWriteTransaction, k: &TaggedKey) -> u64 {
		let sv = txn.get(&system_ctx(), &[k.clone()]).unwrap().pop().flatten().unwrap();
		let val = sv.bytes();
		from_bytes!(u64, val)
	}

	let mut txn1 = engine.begin_command(engine.generate_transaction_id()).unwrap();

	let mut sum = get_bal(&mut txn1, &a999);
	sum += get_bal(&mut txn1, &a888);
	assert_eq!(200, sum);
	txn1.set(vec![(a999.clone(), as_values!(0u64))]).unwrap(); // deducts 100 from a999

	let mut sum = get_bal(&mut txn1, &a999);
	assert_eq!(0, sum);
	sum += get_bal(&mut txn1, &a888);
	assert_eq!(100, sum);

	// txn1 stays uncommitted so txn2 begins on the same snapshot.
	let mut txn2 = engine.begin_command(engine.generate_transaction_id()).unwrap();

	let mut sum = get_bal(&mut txn2, &a999);
	sum += get_bal(&mut txn2, &a888);
	assert_eq!(200, sum);
	txn2.set(vec![(a888.clone(), as_values!(0u64))]).unwrap(); // deducts 100 from a888

	let mut sum = get_bal(&mut txn2, &a999);
	assert_eq!(100, sum);
	sum += get_bal(&mut txn2, &a888);
	assert_eq!(100, sum);

	txn1.commit().unwrap();
	let err = txn2.commit().unwrap_err();
	assert!(err.to_string().contains("conflict"));

	assert_eq!(3, engine.version().unwrap());
}

#[test]
fn test_black_white() {
	// https://wiki.postgresql.org/wiki/SSI#Black_and_White
	let engine = test_multi();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	for i in 1..=10 {
		if i % 2 == 1 {
			txn.set(vec![(as_key!(i), as_values!("black".to_string()))]).unwrap();
		} else {
			txn.set(vec![(as_key!(i), as_values!("white".to_string()))]).unwrap();
		}
	}
	txn.commit().unwrap();

	let mut white = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let indices = white
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|sv| {
			if sv.bytes == as_values!("black".to_string()) {
				Some(sv.key.clone())
			} else {
				None
			}
		})
		.collect::<Vec<_>>();

	for i in indices {
		white.set(vec![(i.clone(), as_values!("white".to_string()))]).unwrap();
	}

	let mut black = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let indices = black
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|sv| {
			if sv.bytes == as_values!("white".to_string()) {
				Some(sv.key.clone())
			} else {
				None
			}
		})
		.collect::<Vec<_>>();

	for i in indices {
		black.set(vec![(i.clone(), as_values!("black".to_string()))]).unwrap();
	}

	black.commit().unwrap();
	let err = white.commit().unwrap_err();
	assert!(err.to_string().contains("conflict"));

	let rx = engine.begin_query(engine.generate_transaction_id()).unwrap();
	let result: Vec<_> = rx
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(result.len(), 10);

	result.iter().for_each(|sv| {
		assert_eq!(sv.bytes, as_values!("black".to_string()));
	})
}

#[test]
fn test_overdraft_protection() {
	// https://wiki.postgresql.org/wiki/SSI#Overdraft_Protection
	let engine = test_multi();

	let key = as_key!("karen");

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(key.clone(), as_values!(1000))]).unwrap();
	txn.commit().unwrap();

	let mut txn1 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let money =
		from_bytes!(i32, *txn1.get(&system_ctx(), &[key.clone()]).unwrap().pop().flatten().unwrap().bytes());
	txn1.set(vec![(key.clone(), as_values!(money - 500))]).unwrap();

	let mut txn2 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let money =
		from_bytes!(i32, *txn2.get(&system_ctx(), &[key.clone()]).unwrap().pop().flatten().unwrap().bytes());
	txn2.set(vec![(key.clone(), as_values!(money - 500))]).unwrap();

	txn1.commit().unwrap();
	let err = txn2.commit().unwrap_err();
	assert!(err.to_string().contains("conflict"));

	let rx = engine.begin_query(engine.generate_transaction_id()).unwrap();
	let money = from_bytes!(i32, *rx.get(&system_ctx(), &[key.clone()]).unwrap().pop().flatten().unwrap().bytes());
	assert_eq!(money, 500);
}

#[test]
fn test_primary_colors() {
	// https://wiki.postgresql.org/wiki/SSI#Primary_Colors
	let engine = test_multi();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	for i in 1..=9000 {
		if i % 3 == 1 {
			txn.set(vec![(as_key!(i), as_values!("red".to_string()))]).unwrap();
		} else if i % 3 == 2 {
			txn.set(vec![(as_key!(i), as_values!("yellow".to_string()))]).unwrap();
		} else {
			txn.set(vec![(as_key!(i), as_values!("blue".to_string()))]).unwrap();
		}
	}
	txn.commit().unwrap();

	let mut red = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let indices: Vec<_> = red
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 15000)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|sv| {
			if sv.bytes == as_values!("yellow".to_string()) {
				Some(sv.key.clone())
			} else {
				None
			}
		})
		.collect();
	for i in indices {
		red.set(vec![(i.clone(), as_values!("red".to_string()))]).unwrap();
	}

	let mut yellow = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let indices: Vec<_> = yellow
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 15000)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|sv| {
			if sv.bytes == as_values!("blue".to_string()) {
				Some(sv.key.clone())
			} else {
				None
			}
		})
		.collect();
	for i in indices {
		yellow.set(vec![(i.clone(), as_values!("yellow".to_string()))]).unwrap();
	}

	let mut red_two = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let indices: Vec<_> = red_two
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 15000)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|sv| {
			if sv.bytes == as_values!("blue".to_string()) {
				Some(sv.key.clone())
			} else {
				None
			}
		})
		.collect();
	for i in indices {
		red_two.set(vec![(i.clone(), as_values!("red".to_string()))]).unwrap();
	}

	red.commit().unwrap();
	let err = red_two.commit().unwrap_err();
	assert!(err.to_string().contains("conflict"));

	let err = yellow.commit().unwrap_err();
	assert!(err.to_string().contains("conflict"));

	let rx = engine.begin_query(engine.generate_transaction_id()).unwrap();
	let result: Vec<_> = rx
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 15000)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(result.len(), 9000);

	let mut red_count = 0;
	let mut yellow_count = 0;
	let mut blue_count = 0;

	result.iter().for_each(|sv| {
		let value = from_bytes!(String, sv.bytes);
		match value.as_str() {
			"red" => red_count += 1,
			"yellow" => yellow_count += 1,
			"blue" => blue_count += 1,
			_ => unreachable!(),
		}
	});

	assert_eq!(red_count, 6000);
	assert_eq!(blue_count, 3000);
	assert_eq!(yellow_count, 0);
}

#[test]
fn test_intersecting_data() {
	// https://wiki.postgresql.org/wiki/SSI#Intersecting_Data
	let engine = test_multi();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(as_key!("a1"), as_values!(10u64))]).unwrap();
	txn.set(vec![(as_key!("a2"), as_values!(20u64))]).unwrap();
	txn.set(vec![(as_key!("b1"), as_values!(100u64))]).unwrap();
	txn.set(vec![(as_key!("b2"), as_values!(200u64))]).unwrap();
	txn.commit().unwrap();
	assert_eq!(2, engine.version().unwrap());

	let mut txn1 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let val = txn1
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|tv| {
			let key = from_key!(String, &tv.key);
			let value = from_bytes!(u64, tv.bytes);
			if key.starts_with('a') {
				Some(value)
			} else {
				None
			}
		})
		.sum::<u64>();

	txn1.set(vec![(as_key!("b3"), as_values!(30))]).unwrap();
	assert_eq!(30, val);

	let mut txn2 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let val = txn2
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|tv| {
			let key = from_key!(String, &tv.key);
			let value = from_bytes!(u64, tv.bytes);
			if key.starts_with('b') {
				Some(value)
			} else {
				None
			}
		})
		.sum::<u64>();

	txn2.set(vec![(as_key!("a3"), as_values!(300u64))]).unwrap();
	assert_eq!(300, val);

	txn2.commit().unwrap();
	let err = txn1.commit().unwrap_err();
	assert!(err.to_string().contains("conflict"));

	let mut txn3 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let val = txn3
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|tv| {
			let key = from_key!(String, &tv.key);
			let value = from_bytes!(u64, tv.bytes);
			if key.starts_with('a') {
				Some(value)
			} else {
				None
			}
		})
		.sum::<u64>();

	assert_eq!(330, val);
}

#[test]
fn test_intersecting_data2() {
	// https://wiki.postgresql.org/wiki/SSI#Intersecting_Data
	let engine = test_multi();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(as_key!("a1"), as_values!(10u64))]).unwrap();
	txn.set(vec![(as_key!("b1"), as_values!(100u64))]).unwrap();
	txn.set(vec![(as_key!("b2"), as_values!(200u64))]).unwrap();
	txn.commit().unwrap();
	assert_eq!(2, engine.version().unwrap());

	let mut txn1 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let val = txn1
		.range(&system_ctx(), prefix_range(b'a'), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.map(|tv| from_bytes!(u64, tv.bytes))
		.sum::<u64>();

	txn1.set(vec![(as_key!("b3"), as_values!(10))]).unwrap();
	assert_eq!(10, val);

	let mut txn2 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let val = txn2
		.range(&system_ctx(), prefix_range(b'b'), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.map(|tv| from_bytes!(u64, tv.bytes))
		.sum::<u64>();

	assert_eq!(300, val);
	txn2.set(vec![(as_key!("a3"), as_values!(300u64))]).unwrap();
	txn2.commit().unwrap();

	let err = txn1.commit().unwrap_err();
	assert!(err.to_string().contains("conflict"));

	let mut txn3 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let val = txn3
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|tv| {
			let key = from_key!(String, &tv.key);
			let value = from_bytes!(u64, tv.bytes);
			if key.starts_with('a') {
				Some(value)
			} else {
				None
			}
		})
		.sum::<u64>();
	assert_eq!(310, val);
}

#[test]
fn test_intersecting_data3() {
	// https://wiki.postgresql.org/wiki/SSI#Intersecting_Data
	let engine = test_multi();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(as_key!("b1"), as_values!(100u64))]).unwrap();
	txn.set(vec![(as_key!("b2"), as_values!(200u64))]).unwrap();
	txn.commit().unwrap();
	assert_eq!(2, engine.version().unwrap());

	let mut txn1 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let val = txn1
		.range(&system_ctx(), prefix_range(b'a'), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.map(|tv| from_bytes!(u64, tv.bytes))
		.sum::<u64>();
	txn1.set(vec![(as_key!("b3"), as_values!(0u64))]).unwrap();
	assert_eq!(0, val);

	let mut txn2 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let val = txn2
		.range(&system_ctx(), prefix_range(b'b'), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.map(|tv| from_bytes!(u64, tv.bytes))
		.sum::<u64>();

	txn2.set(vec![(as_key!("a3"), as_values!(300u64))]).unwrap();
	assert_eq!(300, val);
	txn2.commit().unwrap();
	let err = txn1.commit().unwrap_err();
	assert!(err.to_string().contains("conflict"));

	let mut txn3 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let val = txn3
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.into_iter()
		.filter_map(|tv| {
			let key = from_key!(String, &tv.key);
			let value = from_bytes!(u64, tv.bytes);
			if key.starts_with('a') {
				Some(value)
			} else {
				None
			}
		})
		.sum::<u64>();

	assert_eq!(300, val);
}
