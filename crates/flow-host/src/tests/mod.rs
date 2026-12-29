// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	cell::RefCell,
	marker::PhantomData,
	slice::from_ref,
	sync::atomic::{AtomicU64, Ordering},
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, pod::EncodedPodRow, view::Row},
};
use reifydb_flow_async::{
	operator::{TargetedDiffs, host::TxnHostContext},
	transaction::{FlowTransaction, deferred::DeferredTransaction, substrate::operator_section},
};
use reifydb_model::{
	common::{CommitVersion, OperatorClass},
	interface::catalog::{dictionary::Dictionary, flow::OperatorId, id::object::NamespaceId, namespace::Namespace},
	key::operator::state::{GroupStateKey, group::GroupId, range::unmanaged_key_in},
	state::timer::StateStore,
};
use reifydb_sdk::{
	error::SdkError,
	flow::port::{
		GuestPort, GuestPortClient, HostPort, HostPortClient, dispatch_host_port,
		shim::{
			extern_c::{ExternCGuest, ExternCTable},
			loopback::HostLoopback,
		},
	},
};
use reifydb_store_operator::{api::StateWrite, types::classify_slice};
use reifydb_testing::{engine::TestEngine, sdk::operator::transaction::FlowTxn};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		duration::Duration,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use reifydb_wal::lsn::Lsn;

use crate::{
	dispatcher::HostDispatcher,
	emit::EmitCheck,
	shim::extern_c::{ExternC, back::BackCalls},
};

mod paths;

pub(crate) const OPERATOR: OperatorId = OperatorId(7);
pub(crate) const MEMBER: OperatorId = OperatorId(8);
pub(crate) const MINTS: DictionaryId = DictionaryId(41);
pub(crate) const WIRES: [Wire; 3] = [Wire::Direct, Wire::Bytes, Wire::ExternC];

static LSN: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Wire {
	Direct,
	Bytes,
	ExternC,
}

impl Wire {
	pub(crate) fn reach<R>(self, port: &mut impl HostPort, guest: impl FnOnce(&mut dyn HostPort) -> R) -> R {
		match self {
			Wire::Direct => guest(port),
			Wire::Bytes => guest(&mut HostPortClient {
				transport: HostLoopback::new(port),
			}),
			Wire::ExternC => {
				BackCalls::new(&mut |message| dispatch_host_port(port, message)).open(|host| {
					guest(&mut HostPortClient {
						transport: host,
					})
				})
			}
		}
	}
}

thread_local! {
	static NEXT: RefCell<Option<Box<dyn Any>>> = const { RefCell::new(None) };
}

struct Next<G>(PhantomData<G>);

impl<G: GuestPort + Send + 'static> ExternCGuest for Next<G> {
	type Port = G;

	fn port() -> G {
		let next = NEXT.take().expect("no guest is waiting to be made");
		*next.downcast().expect("another guest is waiting to be made")
	}
}

pub(crate) fn over_extern_c<G: GuestPort + Send + 'static>(guest: G) -> GuestPortClient<ExternC> {
	NEXT.set(Some(Box::new(guest)));
	extern_c::<Next<G>>()
}

pub(crate) fn extern_c<G: ExternCGuest>() -> GuestPortClient<ExternC> {
	GuestPortClient {
		// SAFETY: the table is a local value of this binary, so its functions stay loaded.
		transport: unsafe { ExternC::new(&ExternCTable::of::<G>()) }.unwrap(),
	}
}

pub(crate) struct Fixture {
	engine: TestEngine,
	pub(crate) txn: DeferredTransaction,
}

impl Fixture {
	pub(crate) fn new() -> Self {
		let engine = TestEngine::new();
		let txn = engine.flow_txn().deferred();
		Self {
			engine,
			txn,
		}
	}

	pub(crate) fn host(&mut self) -> TxnHostContext<'_, DeferredTransaction> {
		TxnHostContext::with_forget(&mut self.txn, OPERATOR, Some(Duration::from_seconds(60).unwrap()))
			.with_member_states(vec![MEMBER])
	}

	pub(crate) fn call<R>(
		&mut self,
		wire: Wire,
		class: OperatorClass,
		guest: impl FnOnce(&mut dyn HostPort) -> R,
	) -> (R, Result<TargetedDiffs, ValueError>) {
		let output = EmitCheck::declared("scripted", &[]);
		let mut host = self.host();
		let mut dispatcher = HostDispatcher::new(&mut host, OPERATOR, class, &output);
		let answer = wire.reach(&mut dispatcher, guest);
		(answer, dispatcher.finish())
	}

	pub(crate) fn answered<R>(
		&mut self,
		wire: Wire,
		class: OperatorClass,
		guest: impl FnOnce(&mut dyn HostPort) -> Result<R, SdkError>,
	) -> R {
		let (answer, finished) = self.call(wire, class, guest);
		finished.unwrap_or_else(|failure| panic!("the call fails on {wire:?}: {failure}"));
		answer.unwrap()
	}

	pub(crate) fn commit(&mut self) {
		let store = self.engine.inner().operator_state();
		let (slice, existed) = operator_section(&store, self.txn.pending(), &[], &[]).unwrap();
		let lsn = Lsn::new(LSN.fetch_add(1, Ordering::Relaxed));
		store.apply_batch_with_checkpoints(
			&classify_slice(&slice, &existed),
			&[],
			&[],
			&slice.forgets,
			Some(lsn),
		)
		.unwrap();
		self.txn = self.engine.flow_txn().deferred();
	}

	pub(crate) fn stored(&mut self, key: &GroupStateKey) -> Option<EncodedPodRow> {
		self.host().state_get(from_ref(key)).unwrap().pop().flatten()
	}

	pub(crate) fn dictionary(&mut self, values: &[Value]) -> Vec<DictionaryEntryId> {
		self.dictionary_as(MINTS, values)
	}

	fn dictionary_as(&mut self, id: DictionaryId, values: &[Value]) -> Vec<DictionaryEntryId> {
		let dictionary = utf8_dictionary(id);
		let cache = self.txn.catalog().cache();
		cache.set_namespace(NamespaceId::SYSTEM, CommitVersion(1), Some(Namespace::system()));
		cache.set_dictionary(id, CommitVersion(1), Some(dictionary.clone()));
		self.txn.dictionary_allocators()
			.intern_batch(&dictionary, values)
			.unwrap()
			.into_iter()
			.map(|interned| interned.id)
			.collect()
	}
}

fn utf8_dictionary(id: DictionaryId) -> Dictionary {
	Dictionary {
		id,
		namespace: NamespaceId::SYSTEM,
		name: "mints".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint32,
	}
}

pub(crate) fn mint_id_type() -> ValueType {
	ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))
}

pub(crate) fn mint_cell(id: DictionaryEntryId) -> Value {
	Value::dictionary_id(id, TypeSpec::bare(ValueType::Utf8))
}

pub(crate) fn group(id: u8) -> GroupId {
	GroupId::of(&EncodedKey::new([id]))
}

pub(crate) fn key(id: u64) -> GroupStateKey {
	key_in(GroupId::ROOT, id)
}

pub(crate) fn key_in(group: GroupId, id: u64) -> GroupStateKey {
	unmanaged_key_in(group, &id.to_be_bytes()).expect("eight bytes fit the keyspace").into()
}

pub(crate) fn pod(byte: u8) -> EncodedPodRow {
	EncodedPodRow::new(&[byte])
}

pub(crate) fn at(millis: u64) -> DateTime {
	DateTime::from_millis(millis as i64)
}

pub(crate) fn emitted(cells: impl IntoIterator<Item = Value>, number: u64) -> Row {
	let cells = cells.into_iter().chain([Value::Uint64(number), Value::DateTime(at(number))]);
	Row::new(Vec::new().into(), cells.collect::<Vec<_>>().into())
}

pub(crate) fn layout(columns: &[(&str, ValueType, bool, Option<DictionaryId>)]) -> RowLayout {
	RowLayout::overlay(columns.iter().map(|(name, value_type, optional, dictionary_id)| {
		(
			name.to_string(),
			FieldType {
				value_type: value_type.clone(),
				optional: *optional,
				bytes_max: None,
				dictionary_id: *dictionary_id,
				sumtype: None,
				none_only: false,
			},
		)
	}))
	.unwrap()
}
