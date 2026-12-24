// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc, thread};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::interface::store::{MultiVersionCommit, MultiVersionGet};
use reifydb_model::{
	common::CommitVersion,
	delta::{Delta, SetPre},
	interface::catalog::id::buffer::QueueId,
	key::{any::TaggedKey, queue::QueueDeduplicationKey},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_store_multi::store::StandardMultiStore;
use reifydb_value::util::cowvec::CowVec;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn encoded_bytes(bytes: &[u8]) -> EncodedBytes {
	EncodedBytes(CowVec::new(bytes.to_vec()))
}

#[test]
fn concurrent_reads_during_writes_no_deadlock() {
	// The "memory" config is a real /dev/shm WAL file, so reader threads against the pool while the
	// writer connection commits exercise the same multi-connection WAL path an on-disk config uses.
	let (store, _guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	let key: TaggedKey =
		QueueDeduplicationKey::new(QueueId(1), b"k".iter().map(|b| !b).collect::<Vec<u8>>()).into();

	MultiVersionCommit::commit(
		&store,
		CowVec::new(vec![Delta::Set {
			key: key.clone(),
			bytes: encoded_bytes(b"v0"),
			pre: SetPre::Unknown,
		}]),
		CommitVersion(1),
	)
	.unwrap();

	let last: u64 = 200;

	let readers: Vec<_> = (0..4)
		.map(|_| {
			let store = store.clone();
			let key = key.clone();
			thread::spawn(move || {
				for _ in 0..500 {
					// v0 was committed before any reader started, so None is never correct here.
					let got = store
						.get(&system_ctx(), from_ref(&key), CommitVersion(u64::MAX))
						.unwrap()
						.remove(0);
					assert!(got.is_some());
				}
			})
		})
		.collect();

	for v in 2..=last {
		MultiVersionCommit::commit(
			&store,
			CowVec::new(vec![Delta::Set {
				key: key.clone(),
				bytes: encoded_bytes(format!("v{v}").as_bytes()),
				pre: SetPre::Unknown,
			}]),
			CommitVersion(v),
		)
		.unwrap();
	}

	for reader in readers {
		reader.join().expect("reader thread panicked (deadlock or read error)");
	}

	let final_value = store.get(&system_ctx(), from_ref(&key), CommitVersion(u64::MAX)).unwrap().remove(0).unwrap();
	assert_eq!(final_value.bytes.as_slice(), format!("v{last}").as_bytes());
}
