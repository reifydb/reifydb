// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;

pub fn empty_key() -> EncodedKey {
	EncodedKey::new(Vec::new())
}

#[cfg(test)]
pub mod tests {
	use std::{
		ops::Bound::{self, Excluded, Included, Unbounded},
		slice::from_ref,
	};

	use reifydb_codec::row::{bytes::EncodedBytes, pod::EncodedPodRow};
	use reifydb_core::{
		interface::{catalog::flow::OperatorId, store::RangePage},
		key::{
			any::TaggedKey,
			operator::state::{GroupStateRange, OperatorStateKey},
		},
		state::timer::StateStore,
	};
	use reifydb_test_harness::engine::TestEngine;
	use reifydb_transaction::multi::RangeScope;
	use reifydb_value::error::ValueError;

	use super::*;
	use crate::{
		operator::{
			host::{HostContext, TxnHostContext},
			state::test_utils::test::*,
		},
		transaction::{FlowTransaction, deferred::DeferredTransaction, mock::FlowTxn},
	};

	fn host(txn: &mut DeferredTransaction, operator: OperatorId) -> TxnHostContext<'_, DeferredTransaction> {
		TxnHostContext::new(txn, operator)
	}

	fn test_key_range(start: Bound<&str>, end: Bound<&str>) -> GroupStateRange {
		// Fixture keys share one group and keyspace, so a keyspace range spans exactly the old byte range.
		let (group, keyspace, _) = OperatorStateKey::decode_inner(test_key("any").as_slice()).unwrap();
		let suffix = |name: &str| OperatorStateKey::decode_inner(test_key(name).as_slice()).unwrap().2.to_vec();
		GroupStateRange::Keyspace {
			group,
			keyspace,
			start: start.map(suffix),
			end: end.map(suffix),
		}
	}

	fn scan_all(txn: &mut DeferredTransaction, operator: OperatorId) -> Vec<(EncodedKey, EncodedBytes)> {
		// production reads are all keyspace-scoped; an unscoped sweep must exist only in tests
		txn.range(OperatorStateKey::node_range(operator), RangeScope::All, RangePage::uniform(1024))
			.map(|row| {
				row.map(|multi| match &multi.key {
					TaggedKey::OperatorState(state_key) => (state_key.inner(), multi.bytes),
					_ => (multi.key.encode(), multi.bytes),
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()
			.unwrap()
	}

	#[test]
	fn test_state_get_existing() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(1);
		let key = test_key("get");
		let row = test_row();

		host(&mut txn, operator_id).state_set(vec![(key.clone(), row.clone())]).unwrap();

		let result = host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten();
		assert!(result.is_some());
		assert_row_eq(&result.unwrap(), &row);
	}

	#[test]
	fn test_state_get_non_existing() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(1);
		let key = test_key("nonexistent");

		let result = host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten();
		assert!(result.is_none());
	}

	#[test]
	fn test_state_set_and_update() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(1);
		let key = test_key("set");
		let row1 = EncodedPodRow::new(&[1, 2, 3]);
		let row2 = EncodedPodRow::new(&[4, 5, 6]);

		host(&mut txn, operator_id).state_set(vec![(key.clone(), row1.clone())]).unwrap();
		let result = host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().unwrap();
		assert_row_eq(&result, &row1);

		host(&mut txn, operator_id).state_set(vec![(key.clone(), row2.clone())]).unwrap();
		let result = host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().unwrap();
		assert_row_eq(&result, &row2);
	}

	#[test]
	fn test_state_remove() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(1);
		let key = test_key("remove");
		host(&mut txn, operator_id).state_set(vec![(key.clone(), test_row())]).unwrap();
		assert!(host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().is_some());

		host(&mut txn, operator_id).state_remove(from_ref(&key)).unwrap();
		assert!(host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().is_none());
	}

	#[test]
	fn test_state_range() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(1);

		let keys = vec!["a", "b", "c", "d", "e"];
		for key_suffix in &keys {
			let key = test_key(key_suffix);
			host(&mut txn, operator_id).state_set(vec![(key.clone(), test_row())]).unwrap();
		}

		let range = test_key_range(Included("b"), Excluded("d"));
		let entries = host(&mut txn, operator_id).state_range_limited(range, None).unwrap();

		// b and c, but not the excluded end d.
		assert_eq!(entries.len(), 2);
	}

	#[test]
	fn test_state_range_open_ended() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(1);

		for i in 0..5 {
			let key = test_key(&format!("range_{}", i));
			host(&mut txn, operator_id).state_set(vec![(key.clone(), test_row())]).unwrap();
		}

		let entries = {
			let range = test_key_range(Unbounded, Excluded("range_3"));
			let stream =
				txn.range(range.for_operator(operator_id), RangeScope::All, RangePage::uniform(1024));
			let mut entries = Vec::new();
			for result in stream {
				entries.push(result.unwrap());
			}
			entries
		};
		assert_eq!(entries.len(), 3); // range_0, range_1, range_2

		let entries = {
			let range = test_key_range(Included("range_3"), Unbounded);
			let stream =
				txn.range(range.for_operator(operator_id), RangeScope::All, RangePage::uniform(1024));
			let mut entries = Vec::new();
			for result in stream {
				entries.push(result.unwrap());
			}
			entries
		};
		assert_eq!(entries.len(), 2); // range_3, range_4
	}

	#[test]
	fn test_empty_key() {
		let key = empty_key();
		assert_eq!(key.len(), 0);
		assert!(key.as_ref().is_empty());
	}

	#[test]
	fn test_multiple_nodes_isolation() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let node1 = OperatorId(1);
		let node2 = OperatorId(2);
		let key = test_key("shared");
		let row1 = EncodedPodRow::new(&[1]);
		let row2 = EncodedPodRow::new(&[2]);

		host(&mut txn, node1).state_set(vec![(key.clone(), row1.clone())]).unwrap();
		host(&mut txn, node2).state_set(vec![(key.clone(), row2.clone())]).unwrap();

		let result1 = host(&mut txn, node1).state_get(from_ref(&key)).unwrap().pop().flatten().unwrap();
		let result2 = host(&mut txn, node2).state_get(from_ref(&key)).unwrap().pop().flatten().unwrap();

		assert_row_eq(&result1, &row1);
		assert_row_eq(&result2, &row2);
	}

	#[test]
	fn test_large_values() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(1);
		let key = test_key("large");

		let large_row = EncodedPodRow::new(&[0xAB; 10240]);

		host(&mut txn, operator_id).state_set(vec![(key.clone(), large_row.clone())]).unwrap();
		let result = host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().unwrap();

		assert_row_eq(&result, &large_row);
	}

	#[test]
	fn test_simple_state_get_set() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(1);
		let key = test_key("simple_test");
		let row = test_row();

		assert!(host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().is_none());

		host(&mut txn, operator_id).state_set(vec![(key.clone(), row.clone())]).unwrap();
		let result = host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten();
		assert!(result.is_some());
		assert_row_eq(&result.unwrap(), &row);
	}

	#[test]
	fn test_simple_state_remove() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(1);
		let key = test_key("remove_test");
		host(&mut txn, operator_id).state_set(vec![(key.clone(), test_row())]).unwrap();
		assert!(host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().is_some());

		host(&mut txn, operator_id).state_remove(from_ref(&key)).unwrap();
		assert!(host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().is_none());
	}

	#[test]
	fn test_simple_state_range() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(2);

		for i in 0..10 {
			let key = test_key(&format!("{:02}", i)); // padded so the keys sort numerically
			host(&mut txn, operator_id)
				.state_set(vec![(key.clone(), EncodedPodRow::new(&[i as u8]))])
				.unwrap();
		}

		let range = test_key_range(Included("02"), Excluded("05"));
		let range_result = host(&mut txn, operator_id).state_range_limited(range, None).unwrap();

		// 02, 03, 04 - the end bound is exclusive.
		assert_eq!(range_result.len(), 3);
		// The range path is untyped, so the payload only surfaces once the row header is stripped.
		for (offset, expected) in [(0usize, 2u8), (1, 3), (2, 4)] {
			let row = EncodedPodRow::from(range_result[offset].1.clone());
			assert_eq!(row.body()[0], expected);
		}
	}

	#[test]
	fn test_operator_isolation() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator1 = OperatorId(10);
		let operator2 = OperatorId(20);
		let shared_key = test_key("shared");

		let row1 = EncodedPodRow::new(&[1]);
		let row2 = EncodedPodRow::new(&[2]);

		host(&mut txn, operator1).state_set(vec![(shared_key.clone(), row1.clone())]).unwrap();
		host(&mut txn, operator2).state_set(vec![(shared_key.clone(), row2.clone())]).unwrap();

		let result1 =
			host(&mut txn, operator1).state_get(from_ref(&shared_key)).unwrap().pop().flatten().unwrap();
		let result2 =
			host(&mut txn, operator2).state_get(from_ref(&shared_key)).unwrap().pop().flatten().unwrap();

		assert_row_eq(&result1, &row1);
		assert_row_eq(&result2, &row2);
	}

	#[test]
	fn test_empty_range() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(4);

		for i in 0..5 {
			let key = test_key(&format!("item_{}", i));
			host(&mut txn, operator_id).state_set(vec![(key.clone(), test_row())]).unwrap();
		}

		// A range that sorts entirely after the stored keys.
		let range = test_key_range(Included("z_aaa"), Excluded("z_zzz"));
		let range_result = host(&mut txn, operator_id).state_range_limited(range, None).unwrap();

		assert_eq!(range_result.len(), 0);
	}

	#[test]
	fn test_overwrite_existing_key() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(5);
		let key = test_key("overwrite");

		let row2 = EncodedPodRow::new(&[2, 2, 2]);

		host(&mut txn, operator_id).state_set(vec![(key.clone(), EncodedPodRow::new(&[1, 1, 1]))]).unwrap();
		host(&mut txn, operator_id).state_set(vec![(key.clone(), row2.clone())]).unwrap();

		let result = host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().unwrap();
		assert_row_eq(&result, &row2);
	}

	#[test]
	fn test_remove_non_existent_key() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(6);
		let key = test_key("absent");

		host(&mut txn, operator_id).state_remove(from_ref(&key)).unwrap();

		assert!(host(&mut txn, operator_id).state_get(from_ref(&key)).unwrap().pop().flatten().is_none());
	}

	#[test]
	fn test_scan_after_partial_removal() {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let operator_id = OperatorId(7);

		for i in 0..5 {
			let key = test_key(&format!("partial_{}", i));
			host(&mut txn, operator_id)
				.state_set(vec![(key.clone(), EncodedPodRow::new(&[i as u8]))])
				.unwrap();
		}

		host(&mut txn, operator_id).state_remove(from_ref(&test_key("partial_1"))).unwrap();
		host(&mut txn, operator_id).state_remove(from_ref(&test_key("partial_3"))).unwrap();

		// 0, 2 and 4 survive.
		let remaining = scan_all(&mut txn, operator_id);
		assert_eq!(remaining.len(), 3);
	}
}
