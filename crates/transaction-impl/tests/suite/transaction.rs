// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// This file includes and modifies code from the toydb project (https://github.com/erikgrinaker/toydb),
// originally licensed under the Apache License, Version 2.0.
// Original copyright:
//   Copyright (c) 2024 Erik Grinaker
//
// The original Apache License can be found at:
//   http://www.apache.org/licenses/LICENSE-2.0

use std::{
	borrow::Cow, collections::HashMap, error::Error as StdError, fmt::Write as _, ops::Bound, path::Path, sync::Arc,
};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::EncodedBytes,
};
use reifydb_core::{event::EventBus, interface::store::MultiVersionRow};
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		id::{index::IndexId, object::TableId},
		object::ObjectId,
	},
	key::{
		any::{
			TaggedKey,
			field::{Field, KeyFields},
		},
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		catalog::index::IndexEntryKey,
		tag::KeyTag,
	},
	testing::ProfileConfig,
	util::encoding::{
		binary::decode_binary,
		format::{Formatter, raw::Raw},
	},
	value::index::encoded::EncodedIndexKey,
};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{
		RuntimeContext,
		clock::{Clock, MockClock},
		rng::Rng,
		transaction::TransactionContext,
	},
	pool::Pools,
	version_epoch::VersionEpoch,
};
use reifydb_store_multi::MultiStore;
use reifydb_testing_core::testscript::{
	command::Command,
	runner::{Runner, run_path},
};
use reifydb_transaction_api::multi::RangeScope;
use reifydb_transaction_impl::{
	multi::transaction::{MultiTransactionImpl, read::MultiReadTransactionImpl, write::MultiWriteTransactionImpl},
	wal::{memory_wal, replay},
};
use reifydb_value::util::cowvec::CowVec;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

enum TransactionHandle {
	Read(MultiReadTransactionImpl),
	Write(Box<MultiWriteTransactionImpl>),
}
use test_each_file::test_each_path;

test_each_path! { in "crates/transaction-impl/tests/scripts/multi" as serializable_multi => test_serializable }
test_each_path! { in "crates/transaction-impl/tests/scripts/all" as serializable_all => test_serializable }

fn test_serializable(path: &Path) {
	let multi_store = MultiStore::testing_memory();
	let actor_system = ActorSystem::new(Pools::default(), Clock::testing());
	let spawner = actor_system.spawner();
	let bus = EventBus::new(&spawner);
	let wal = memory_wal(Clock::Mock(MockClock::from_millis(1000))).unwrap();
	let recovery = replay(&wal, multi_store.commit(), CommitVersion(0), CommitVersion(0));
	let engine = MultiTransactionImpl::new(
		multi_store,
		bus,
		spawner,
		Clock::Mock(MockClock::from_millis(1000)),
		VersionEpoch::new(),
		Rng::seeded(42),
		Arc::new(ProfileConfig),
		wal,
		recovery,
	)
	.unwrap();

	run_path(&mut MvccRunner::new(engine), path).expect("testfailed")
}

pub struct MvccRunner {
	engine: MultiTransactionImpl,
	transactions: HashMap<String, TransactionHandle>,
}

impl MvccRunner {
	fn new(engine: MultiTransactionImpl) -> Self {
		Self {
			engine,
			transactions: HashMap::new(),
		}
	}

	fn get_transaction(&mut self, prefix: &Option<String>) -> Result<&'_ mut TransactionHandle, Box<dyn StdError>> {
		let name = Self::tx_name(prefix)?;
		self.transactions.get_mut(name).ok_or(format!("unknown transaction {name}").into())
	}

	fn tx_name(prefix: &Option<String>) -> Result<&str, Box<dyn StdError>> {
		prefix.as_deref().ok_or("no tx name".into())
	}

	/// Rejects a `name: command` prefix on commands that are not scoped to a transaction.
	fn no_tx(command: &Command) -> Result<(), Box<dyn StdError>> {
		if let Some(name) = &command.prefix {
			return Err(format!("can't run {} with tx {name}", command.name).into());
		}
		Ok(())
	}
}

impl Runner for MvccRunner {
	fn run(&mut self, command: &Command) -> Result<String, Box<dyn StdError>> {
		let mut output = String::new();
		let tags = command.tags.clone();

		match command.name.as_str() {
			// tx: begin [readonly] [version=VERSION]
			"begin" => {
				let name = Self::tx_name(&command.prefix)?;
				if self.transactions.contains_key(name) {
					return Err(format!("tx {name} already exists").into());
				}
				let mut args = command.consume_args();
				let readonly = match args.next_pos().map(|a| a.value.as_str()) {
					Some("readonly") => true,
					None => false,
					Some(v) => {
						return Err(format!("invalid argument{v}").into());
					}
				};

				let version = args.lookup_parse("version")?;
				args.reject_rest()?;
				let t = match readonly {
					true => TransactionHandle::Read(
						MultiReadTransactionImpl::new(
							self.engine.clone(),
							self.engine.generate_transaction_id(),
							version,
						)
						.unwrap(),
					),
					false => TransactionHandle::Write(Box::new(
						MultiWriteTransactionImpl::new(
							self.engine.clone(),
							self.engine.generate_transaction_id(),
						)
						.unwrap(),
					)),
				};

				self.transactions.insert(name.to_string(), t);
			}

			// tx: commit
			"commit" => {
				let name = Self::tx_name(&command.prefix)?;
				let t = self.transactions.remove(name).ok_or(format!("unknown tx {name}"))?;
				command.consume_args().reject_rest()?;

				match t {
					TransactionHandle::Read(_) => {
						unreachable!("can not call commit on rx")
					}
					TransactionHandle::Write(mut tx) => {
						tx.commit()?;
					}
				}
			}

			// tx: remove KEY...
			"remove" => {
				let t = self.get_transaction(&command.prefix)?;
				let mut args = command.consume_args();
				for arg in args.rest_pos() {
					let key = script_key(decode_binary(&arg.value));

					match t {
						TransactionHandle::Read(_) => {
							unreachable!("can not call remove on rx")
						}
						TransactionHandle::Write(tx) => {
							tx.remove(&system_ctx(), vec![(key.clone().into(), None)])
								.unwrap();
						}
					}
				}
				args.reject_rest()?;
			}

			// tx: unset KEY=VALUE...
			"unset" => {
				let t = self.get_transaction(&command.prefix)?;
				let mut args = command.consume_args();
				for kv in args.rest_key() {
					let key = script_key(decode_binary(kv.key.as_ref().unwrap()));
					let row = EncodedBytes(CowVec::new(decode_binary(&kv.value)));
					match t {
						TransactionHandle::Read(_) => {
							unreachable!("can not call unset on rx")
						}
						TransactionHandle::Write(tx) => {
							tx.remove_with_pre(vec![(key.into(), row)]).unwrap();
						}
					}
				}
				args.reject_rest()?;
			}

			"version" => {
				command.consume_args().reject_rest()?;
				let t = self.get_transaction(&command.prefix)?;
				let version = match t {
					TransactionHandle::Read(rx) => rx.version(),
					TransactionHandle::Write(tx) => tx.version(),
				};
				writeln!(output, "{}", version)?;
			}

			// tx: get KEY...
			"get" => {
				let name = Self::tx_name(&command.prefix)?;
				let mut t =
					self.transactions.remove(name).ok_or(format!("unknown transaction {name}"))?;

				let mut args = command.consume_args();
				for arg in args.rest_pos() {
					let key = EncodedKey::new(decode_binary(&arg.value));
					let stored = script_key(key.as_slice().to_vec());

					let value = match &mut t {
						TransactionHandle::Read(rx) => rx
							.get(&system_ctx(), &[stored.clone().into()])
							.map(|mut found| found.pop().flatten())
							.map(|r| r.map(|tv| tv.bytes().to_vec())),
						TransactionHandle::Write(tx) => tx
							.get(&system_ctx(), &[stored.clone().into()])
							.map(|mut found| found.pop().flatten())
							.map(|r| r.map(|tv| tv.bytes().to_vec())),
					}
					.unwrap();

					let fmtkv = Raw::key_maybe_value(&key, value.as_ref());
					writeln!(output, "{fmtkv}")?;
				}
				args.reject_rest()?;
				self.transactions.insert(name.to_string(), t);
			}

			// import KEY=VALUE...
			"import" => {
				Self::no_tx(command)?;
				let mut args = command.consume_args();

				let mut tx = MultiWriteTransactionImpl::new(
					self.engine.clone(),
					self.engine.generate_transaction_id(),
				)
				.unwrap();

				for kv in args.rest_key() {
					let key = script_key(decode_binary(kv.key.as_ref().unwrap()));
					let row = EncodedBytes(CowVec::new(decode_binary(&kv.value)));
					if row.is_empty() {
						tx.remove(&system_ctx(), vec![(key.clone().into(), None)]).unwrap();
					} else {
						tx.set(vec![(key.clone().into(), row)]).unwrap();
					}
				}
				args.reject_rest()?;
				tx.commit()?;
			}

			// tx: rollback
			"rollback" => {
				let name = Self::tx_name(&command.prefix)?;
				let t = self.transactions.remove(name).ok_or(format!("unknown tx {name}"))?;
				command.consume_args().reject_rest()?;

				match t {
					TransactionHandle::Read(_) => {
						unreachable!("can not call rollback on rx")
					}
					TransactionHandle::Write(mut tx) => {
						tx.rollback()?;
					}
				}
			}

			// tx: scan
			"scan" => {
				let name = Self::tx_name(&command.prefix)?;
				let mut t =
					self.transactions.remove(name).ok_or(format!("unknown transaction {name}"))?;
				let args = command.consume_args();
				args.reject_rest()?;

				let mut kvs: Vec<(EncodedKey, Vec<u8>)> = Vec::new();
				match &mut t {
					TransactionHandle::Read(rx) => {
						let items: Vec<_> = rx
							.range(
								&system_ctx(),
								TaggedKeyBoundRange::all(),
								RangeScope::All,
								1024,
							)
							.collect::<Result<Vec<_>, _>>()
							.unwrap();
						for multi in items {
							kvs.push((script_raw(&multi.key), multi.bytes.to_vec()));
						}
					}
					TransactionHandle::Write(tx) => {
						let items: Vec<_> = tx
							.range(
								&system_ctx(),
								TaggedKeyBoundRange::all(),
								RangeScope::All,
								1024,
							)
							.collect::<Result<Vec<_>, _>>()
							.unwrap();
						for item in items {
							kvs.push((script_raw(&item.key), item.bytes.to_vec()));
						}
					}
				}

				for (key, value) in kvs {
					writeln!(output, "{}", Raw::key_value(&key, &value))?;
				}
				self.transactions.insert(name.to_string(), t);
			}

			// range RANGE [reverse=BOOL]
			"range" => {
				let name = Self::tx_name(&command.prefix)?;
				let mut t =
					self.transactions.remove(name).ok_or(format!("unknown transaction {name}"))?;

				let mut args = command.consume_args();
				let reverse = args.lookup_parse("reverse")?.unwrap_or(false);
				let range = script_range(EncodedKeyRange::parse(
					args.next_pos().map(|a| a.value.as_str()).unwrap_or(".."),
				));
				args.reject_rest()?;

				match &mut t {
					TransactionHandle::Read(rx) => {
						if !reverse {
							let items: Vec<_> = rx
								.range(&system_ctx(), range, RangeScope::All, 1024)
								.collect::<Result<Vec<_>, _>>()
								.unwrap();
							print_rx(&mut output, items.into_iter())
						} else {
							let items: Vec<_> = rx
								.range_rev(&system_ctx(), range, RangeScope::All, 1024)
								.collect::<Result<Vec<_>, _>>()
								.unwrap();
							print_rx(&mut output, items.into_iter())
						}
					}
					TransactionHandle::Write(tx) => {
						if !reverse {
							let items: Vec<_> = tx
								.range(&system_ctx(), range, RangeScope::All, 1024)
								.collect::<Result<Vec<_>, _>>()
								.unwrap();
							print_rx(&mut output, items.into_iter())
						} else {
							let items: Vec<_> = tx
								.range_rev(&system_ctx(), range, RangeScope::All, 1024)
								.collect::<Result<Vec<_>, _>>()
								.unwrap();
							print_rx(&mut output, items.into_iter())
						}
					}
				}
				self.transactions.insert(name.to_string(), t);
			}

			// prefix PREFIX [reverse=BOOL] [version=VERSION]
			"prefix" => {
				let name = Self::tx_name(&command.prefix)?;
				let mut t =
					self.transactions.remove(name).ok_or(format!("unknown transaction {name}"))?;

				let mut args = command.consume_args();
				let reverse = args.lookup_parse("reverse")?.unwrap_or(false);
				let range =
					script_prefix(&decode_binary(&args.next_pos().ok_or("prefixnot given")?.value));
				args.reject_rest()?;

				let items: Vec<MultiVersionRow<TaggedKey>> = match (&mut t, reverse) {
					(TransactionHandle::Read(rx), false) => rx
						.range(&system_ctx(), range, RangeScope::All, 1024)
						.collect::<Result<Vec<_>, _>>(),
					(TransactionHandle::Read(rx), true) => rx
						.range_rev(&system_ctx(), range, RangeScope::All, 1024)
						.collect::<Result<Vec<_>, _>>(),
					(TransactionHandle::Write(tx), false) => tx
						.range(&system_ctx(), range, RangeScope::All, 1024)
						.collect::<Result<Vec<_>, _>>(),
					(TransactionHandle::Write(tx), true) => tx
						.range_rev(&system_ctx(), range, RangeScope::All, 1024)
						.collect::<Result<Vec<_>, _>>(),
				}
				.unwrap();
				print_rx(&mut output, items.into_iter());
				self.transactions.insert(name.to_string(), t);
			}

			// tx: set KEY=VALUE...
			"set" => {
				let t = self.get_transaction(&command.prefix)?;
				let mut args = command.consume_args();
				for kv in args.rest_key() {
					let key = script_key(decode_binary(kv.key.as_ref().unwrap()));
					let row = EncodedBytes(CowVec::new(decode_binary(&kv.value)));
					match t {
						TransactionHandle::Read(_) => {
							unreachable!("can not call set on rx")
						}
						TransactionHandle::Write(tx) => {
							tx.set(vec![(key.clone().into(), row)]).unwrap();
						}
					}
				}
				args.reject_rest()?;
			}

			// tx: set_as_of_inclusive VERSION
			"set_as_of_inclusive" => {
				let t = self.get_transaction(&command.prefix)?;
				let mut args = command.consume_args();
				let version = args
					.next_pos()
					.ok_or("version not provided")?
					.value
					.parse::<CommitVersion>()
					.map_err(|_| "invalid version number")?;

				args.reject_rest()?;

				match t {
					TransactionHandle::Read(rx) => {
						rx.read_as_of_version_inclusive(version);
					}
					TransactionHandle::Write(tx) => {
						tx.read_as_of_version_inclusive(version)?;
					}
				}
			}

			// tx: set_as_of_exclusive VERSION
			"set_as_of_exclusive" => {
				let t = self.get_transaction(&command.prefix)?;
				let mut args = command.consume_args();
				let version = args
					.next_pos()
					.ok_or("version not provided")?
					.value
					.parse::<CommitVersion>()
					.map_err(|_| "invalid version number")?;

				args.reject_rest()?;

				match t {
					TransactionHandle::Read(rx) => {
						rx.read_as_of_version_exclusive(version);
					}
					TransactionHandle::Write(tx) => {
						tx.read_as_of_version_exclusive(version);
					}
				}
			}

			name => {
				return Err(format!("invalid command {name}").into());
			}
		}

		if let Some(tag) = tags.iter().next() {
			return Err(format!("unknown tag {tag}").into());
		}

		Ok(output)
	}
}

fn script_key(raw: Vec<u8>) -> IndexEntryKey {
	// extend_raw appends the tail verbatim, so encoded order matches the script's raw byte order.
	IndexEntryKey::new(ObjectId::Table(TableId::persistent(1)), IndexId::primary(1u64), EncodedIndexKey::new(raw))
}

fn script_raw(key: &TaggedKey) -> EncodedKey {
	let TaggedKey::IndexEntry(entry) = key else {
		panic!("script key must be an index entry")
	};
	EncodedKey::new(entry.key.as_ref())
}

fn script_prefix(raw: &[u8]) -> TaggedKeyBoundRange {
	let key = script_key(raw.to_vec());
	let fields: Vec<Field<'static>> = key
		.fields()
		.into_iter()
		.map(|field| match field {
			Field::RawAsc(encoding, bytes) => Field::RawAsc(encoding, Cow::Owned(bytes.into_owned())),
			Field::BytesDesc(encoding, bytes) => Field::BytesDesc(encoding, Cow::Owned(bytes.into_owned())),
			Field::UAsc(width, value) => Field::UAsc(width, value),
			Field::UDesc(width, value) => Field::UDesc(width, value),
		})
		.collect();
	TaggedKeyBoundRange::prefix(KeyTag::IndexEntry, fields)
}

fn script_bound(bound: Bound<EncodedKey>) -> Bound<TaggedKeyBound> {
	match bound {
		Bound::Included(key) => {
			Bound::Included(TaggedKeyBound::Key(script_key(key.as_slice().to_vec()).into()))
		}
		Bound::Excluded(key) => {
			Bound::Excluded(TaggedKeyBound::Key(script_key(key.as_slice().to_vec()).into()))
		}
		Bound::Unbounded => Bound::Unbounded,
	}
}

fn script_range(range: EncodedKeyRange) -> TaggedKeyBoundRange {
	TaggedKeyBoundRange {
		start: script_bound(range.start),
		end: script_bound(range.end),
	}
}

fn print_rx<I>(output: &mut String, iter: I)
where
	I: Iterator<Item = MultiVersionRow<TaggedKey>>,
{
	for sv in iter {
		let fmtkv = Raw::key_value(&script_raw(&sv.key), sv.bytes.as_slice());
		writeln!(output, "{fmtkv}").unwrap();
	}
}
