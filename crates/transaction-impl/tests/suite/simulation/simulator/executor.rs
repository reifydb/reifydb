// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	sync::Arc,
};

use reifydb_codec::{
	key::{deserializer::KeyDeserializer, encoded::EncodedKey, serializer::KeySerializer},
	row::bytes::EncodedBytes,
};
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		id::{index::IndexId, object::TableId},
		object::ObjectId,
	},
	key::{bound::TaggedKeyBoundRange, catalog::index::IndexEntryKey},
	value::index::encoded::EncodedIndexKey,
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::multi::{
	RangeScope,
	transaction::{MultiTransaction, read::MultiReadTransaction, write::MultiWriteTransaction},
};
use reifydb_transaction_impl::multi::transaction::testing_multi_transaction;
use reifydb_value::util::cowvec::CowVec;

use super::schedule::{Op, Schedule, Step, TxId};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

#[derive(Debug)]
pub enum OpResult {
	Ok,
	Value(Option<Vec<u8>>),
	ScanResult(Vec<(Vec<u8>, Vec<u8>)>),
	Committed,
	Error(String),
}

#[derive(Debug)]
pub struct StepResult {
	pub step_index: usize,
	pub tx_id: TxId,
	pub op: Op,
	pub result: OpResult,
}

#[derive(Debug)]
pub struct ExecutionTrace {
	pub results: Vec<StepResult>,
	pub final_state: BTreeMap<String, String>,
	pub committed: HashMap<TxId, CommitVersion>,
}

impl ExecutionTrace {
	/// None when the step at `step_index` was not a Get, which is a test-authoring error rather
	/// than a missing value; a Get that read nothing is `Some(None)`.
	pub fn get_value(&self, step_index: usize) -> Option<&Option<Vec<u8>>> {
		match &self.results[step_index].result {
			OpResult::Value(v) => Some(v),
			_ => None,
		}
	}
}

enum TxHandle {
	Read(MultiReadTransaction),
	Write(Box<MultiWriteTransaction>),
}

pub struct Executor {
	engine: MultiTransaction,
}

fn encode_key(key: &str) -> IndexEntryKey {
	// extend_raw appends the tail verbatim, so encoded order matches the raw key order.
	IndexEntryKey::new(
		ObjectId::Table(TableId::persistent(1)),
		IndexId::primary(1u64),
		EncodedIndexKey::new(key.as_bytes()),
	)
}

fn encode_bytes(value: &str) -> EncodedBytes {
	let mut ser = KeySerializer::new();
	ser.extend_str(value);
	EncodedBytes(CowVec::new(ser.finish().as_slice().to_vec()))
}

pub fn decode_key(key: &EncodedKey) -> String {
	match IndexEntryKey::decode(key) {
		Some(key) => String::from_utf8_lossy(key.key.as_ref()).into_owned(),
		None => format!("<raw:{}>", hex::encode(key.as_ref())),
	}
}

fn decode_values(bytes: &[u8]) -> String {
	KeyDeserializer::from_bytes(bytes).read_str().unwrap_or_else(|_| format!("<raw:{}>", hex::encode(bytes)))
}

mod hex {
	pub fn encode(bytes: &[u8]) -> String {
		bytes.iter().map(|b| format!("{:02x}", b)).collect()
	}
}

impl Executor {
	pub fn new() -> Self {
		Self {
			engine: testing_multi_transaction(),
		}
	}

	pub fn run(&mut self, schedule: &Schedule) -> ExecutionTrace {
		let mut handles: HashMap<TxId, TxHandle> = HashMap::new();
		let mut results: Vec<StepResult> = Vec::new();
		let mut committed: HashMap<TxId, CommitVersion> = HashMap::new();

		for (step_index, step) in schedule.steps.iter().enumerate() {
			let Step {
				tx_id,
				op,
			} = step;
			let tx_id = *tx_id;

			let result = match op {
				Op::BeginCommand => {
					match self.engine.begin_command(self.engine.generate_transaction_id()) {
						Ok(tx) => {
							handles.insert(tx_id, TxHandle::Write(Box::new(tx)));
							OpResult::Ok
						}
						Err(e) => OpResult::Error(format!("{}", e)),
					}
				}
				Op::BeginQuery => {
					match self.engine.begin_query(self.engine.generate_transaction_id()) {
						Ok(rx) => {
							handles.insert(tx_id, TxHandle::Read(rx));
							OpResult::Ok
						}
						Err(e) => OpResult::Error(format!("{}", e)),
					}
				}
				Op::Set {
					key,
					value,
				} => match handles.get_mut(&tx_id) {
					Some(TxHandle::Write(tx)) => {
						match tx.set(vec![(encode_key(key).into(), encode_bytes(value))]) {
							Ok(()) => OpResult::Ok,
							Err(e) => {
								handles.remove(&tx_id);
								OpResult::Error(format!("{}", e))
							}
						}
					}
					Some(TxHandle::Read(_)) => {
						OpResult::Error("cannot set on read transaction".into())
					}
					None => OpResult::Error("transaction not found".into()),
				},
				Op::Get {
					key,
				} => match handles.get_mut(&tx_id) {
					Some(TxHandle::Write(tx)) => match tx
						.get(&system_ctx(), &[encode_key(key).into()])
						.map(|mut found| found.pop().flatten())
					{
						Ok(Some(tv)) => OpResult::Value(Some(tv.bytes().to_vec())),
						Ok(None) => OpResult::Value(None),
						Err(e) => {
							handles.remove(&tx_id);
							OpResult::Error(format!("{}", e))
						}
					},
					Some(TxHandle::Read(rx)) => match rx
						.get(&system_ctx(), &[encode_key(key).into()])
						.map(|mut found| found.pop().flatten())
					{
						Ok(Some(tv)) => OpResult::Value(Some(tv.bytes().to_vec())),
						Ok(None) => OpResult::Value(None),
						Err(e) => {
							handles.remove(&tx_id);
							OpResult::Error(format!("{}", e))
						}
					},
					None => OpResult::Error("transaction not found".into()),
				},
				Op::Remove {
					key,
				} => match handles.get_mut(&tx_id) {
					Some(TxHandle::Write(tx)) => {
						match tx.remove(&system_ctx(), vec![(encode_key(key).into(), None)]) {
							Ok(()) => OpResult::Ok,
							Err(e) => {
								handles.remove(&tx_id);
								OpResult::Error(format!("{}", e))
							}
						}
					}
					Some(TxHandle::Read(_)) => {
						OpResult::Error("cannot remove on read transaction".into())
					}
					None => OpResult::Error("transaction not found".into()),
				},
				Op::Scan => match handles.get_mut(&tx_id) {
					Some(TxHandle::Write(tx)) => {
						match tx.range(
							&system_ctx(),
							TaggedKeyBoundRange::all(),
							RangeScope::All,
							1024,
						)
						.collect::<Result<Vec<_>, _>>()
						{
							Ok(items) => {
								let pairs = items
									.iter()
									.map(|mv| {
										(
											mv.key.encode()
												.as_ref()
												.to_vec(),
											mv.bytes.to_vec(),
										)
									})
									.collect();
								OpResult::ScanResult(pairs)
							}
							Err(e) => {
								handles.remove(&tx_id);
								OpResult::Error(format!("{}", e))
							}
						}
					}
					Some(TxHandle::Read(rx)) => {
						match rx.range(
							&system_ctx(),
							TaggedKeyBoundRange::all(),
							RangeScope::All,
							1024,
						)
						.collect::<Result<Vec<_>, _>>()
						{
							Ok(items) => {
								let pairs = items
									.iter()
									.map(|mv| {
										(
											mv.key.encode()
												.as_ref()
												.to_vec(),
											mv.bytes.to_vec(),
										)
									})
									.collect();
								OpResult::ScanResult(pairs)
							}
							Err(e) => {
								handles.remove(&tx_id);
								OpResult::Error(format!("{}", e))
							}
						}
					}
					None => OpResult::Error("transaction not found".into()),
				},
				Op::Commit => match handles.remove(&tx_id) {
					Some(TxHandle::Write(mut tx)) => match tx.commit() {
						Ok(version) => {
							committed.insert(tx_id, version);
							OpResult::Committed
						}
						Err(e) => OpResult::Error(format!("{}", e)),
					},
					Some(TxHandle::Read(_)) => {
						OpResult::Error("cannot commit read transaction".into())
					}
					None => OpResult::Error("transaction not found".into()),
				},
				Op::Rollback => match handles.remove(&tx_id) {
					Some(TxHandle::Write(mut tx)) => match tx.rollback() {
						Ok(()) => OpResult::Ok,
						Err(e) => OpResult::Error(format!("{}", e)),
					},
					Some(TxHandle::Read(_)) => OpResult::Ok,
					None => OpResult::Error("transaction not found".into()),
				},
			};

			results.push(StepResult {
				step_index,
				tx_id,
				op: op.clone(),
				result,
			});
		}

		// Dropping rolls back whatever the schedule left uncommitted, so the final state below
		// reflects only committed work.
		drop(handles);

		let final_state = self.read_final_state();

		ExecutionTrace {
			results,
			final_state,
			committed,
		}
	}

	fn read_final_state(&self) -> BTreeMap<String, String> {
		let rx = self.engine.begin_query(self.engine.generate_transaction_id()).unwrap();
		let items: Vec<_> = rx
			.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
			.collect::<Result<Vec<_>, _>>()
			.unwrap();

		let mut state = BTreeMap::new();
		for mv in items {
			let key = decode_key(&mv.key.encode());
			let value = decode_values(mv.bytes.as_ref());
			state.insert(key, value);
		}
		state
	}
}
