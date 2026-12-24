// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(any(test, feature = "testing"))]
use std::collections::BTreeMap;
use std::{slice, sync::Arc};

#[cfg(any(test, feature = "testing"))]
use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, shape::registered::RegisteredRowShape},
};
#[cfg(any(test, feature = "testing"))]
use reifydb_flow::txn::{Emit, Find, FlowBatch, FlowGet, Intern, Resolve};
#[cfg(any(test, feature = "testing"))]
use reifydb_model::row::row_shape_from_columns;
use reifydb_model::{
	flow::dag::FlowDag,
	interface::{
		catalog::{
			dictionary::Dictionary,
			id::object::{NamespaceId, TableId, ViewId},
			namespace::Namespace,
			object::ObjectId,
			sumtype::SumType,
			table::Table,
			view::View,
		},
		change::Diff,
	},
};
use reifydb_runtime::context::clock::MockClock;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		sumtype::SumTypeId,
	},
};

use crate::txn::{Changes, ClockNow, Lookup};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Continue {
	Yes,
	Crash,
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
	Land,
	Err(ValueError),
}

#[derive(Debug, PartialEq)]
pub enum LookupOutcome {
	Clean,
	Absent,
	Err(ValueError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupTarget {
	Flows,
	View(ViewId),
	Table(TableId),
	Dictionary(DictionaryId),
}

pub trait SyncHooks: Send + Sync {
	fn on_write(&self, _key: &EncodedKey) -> Outcome {
		Outcome::Land
	}

	fn on_emit(&self, _view: ViewId) -> Outcome {
		Outcome::Land
	}

	fn on_intern(&self, _dictionary: DictionaryId) -> Outcome {
		Outcome::Land
	}

	fn on_find(&self, _dictionary: DictionaryId) -> Outcome {
		Outcome::Land
	}

	fn on_resolve(&self, _dictionary: DictionaryId) -> Outcome {
		Outcome::Land
	}

	fn on_lookup(&self, _target: LookupTarget) -> LookupOutcome {
		LookupOutcome::Clean
	}

	fn on_call(&self, _call: u64) -> Continue {
		Continue::Yes
	}
}

pub struct NoFaults;

impl SyncHooks for NoFaults {}

#[derive(Clone)]
pub struct InstalledHooks(pub Arc<dyn SyncHooks>);

pub struct TestingTxn<T> {
	txn: T,
	hooks: Arc<dyn SyncHooks>,
	calls: u64,
}

impl<T> TestingTxn<T> {
	pub fn over(txn: T, hooks: Arc<dyn SyncHooks>) -> Self {
		Self {
			txn,
			hooks,
			calls: 0,
		}
	}

	pub fn txn(&self) -> &T {
		&self.txn
	}

	pub fn calls(&self) -> u64 {
		self.calls
	}

	fn call(&mut self) {
		self.calls += 1;
		let call = self.calls;
		if self.hooks.on_call(call) == Continue::Crash {
			panic!("simulated crash at call {call}");
		}
	}
}

impl<T: Changes> Changes for TestingTxn<T> {
	fn cursor(&self) -> usize {
		self.txn.cursor()
	}

	fn entries_from(&self, at: usize) -> &[(ObjectId, Diff)] {
		self.txn.entries_from(at)
	}

	fn set_cursor(&mut self, at: usize) {
		self.txn.set_cursor(at)
	}
}

impl<T: FlowGet> FlowGet for TestingTxn<T> {
	fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		self.txn.get(keys)
	}
}

impl<T: FlowBatch> FlowBatch for TestingTxn<T> {
	fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		for (key, row) in keys.into_iter().zip(rows) {
			self.call();
			match self.hooks.on_write(&key) {
				Outcome::Land => self.txn.set(vec![key], vec![row])?,
				Outcome::Err(error) => return Err(error),
			}
		}
		Ok(())
	}

	fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		for key in keys {
			self.call();
			match self.hooks.on_write(&key) {
				Outcome::Land => self.txn.remove(vec![key])?,
				Outcome::Err(error) => return Err(error),
			}
		}
		Ok(())
	}
}

impl<T: Emit> Emit for TestingTxn<T> {
	fn emit<F>(&mut self, view: ViewId, rows: usize, build: F) -> Result<(), ValueError>
	where
		F: FnOnce(&mut Self) -> Result<Diff, ValueError>,
	{
		let diff = build(self)?;
		self.call();
		match self.hooks.on_emit(view) {
			Outcome::Land => self.txn.emit(view, rows, |_| Ok(diff)),
			Outcome::Err(error) => Err(error),
		}
	}
}

impl<T: Lookup> Lookup for TestingTxn<T> {
	fn transactional_flows(&mut self) -> Result<Vec<FlowDag>, ValueError> {
		match self.hooks.on_lookup(LookupTarget::Flows) {
			LookupOutcome::Clean => self.txn.transactional_flows(),
			LookupOutcome::Absent => Ok(Vec::new()),
			LookupOutcome::Err(error) => Err(error),
		}
	}

	fn view(&mut self, id: ViewId) -> Result<View, ValueError> {
		match self.hooks.on_lookup(LookupTarget::View(id)) {
			LookupOutcome::Clean => self.txn.view(id),
			LookupOutcome::Absent => panic!("lookup of view {id} cannot be absent"),
			LookupOutcome::Err(error) => Err(error),
		}
	}

	fn view_shape(&mut self, view: &View) -> Result<RegisteredRowShape, ValueError> {
		self.txn.view_shape(view)
	}

	fn namespace(&mut self, id: NamespaceId) -> Result<Namespace, ValueError> {
		self.txn.namespace(id)
	}

	fn table(&mut self, id: TableId) -> Result<Table, ValueError> {
		match self.hooks.on_lookup(LookupTarget::Table(id)) {
			LookupOutcome::Clean => self.txn.table(id),
			LookupOutcome::Absent => panic!("lookup of table {id} cannot be absent"),
			LookupOutcome::Err(error) => Err(error),
		}
	}
	fn sumtype(&mut self, id: SumTypeId) -> Result<SumType, ValueError> {
		self.txn.sumtype(id)
	}
}

impl<T: Resolve> Resolve for TestingTxn<T> {
	fn dictionary(&mut self, id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		match self.hooks.on_lookup(LookupTarget::Dictionary(id)) {
			LookupOutcome::Clean => self.txn.dictionary(id),
			LookupOutcome::Absent => Ok(None),
			LookupOutcome::Err(error) => Err(error),
		}
	}

	fn resolve(
		&mut self,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		for _ in ids {
			if let Outcome::Err(error) = self.hooks.on_resolve(dictionary.id) {
				return Err(error);
			}
		}
		self.txn.resolve(dictionary, ids)
	}
}

impl<T: Find> Find for TestingTxn<T> {
	fn find(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		for _ in values {
			if let Outcome::Err(error) = self.hooks.on_find(dictionary.id) {
				return Err(error);
			}
		}
		self.txn.find(dictionary, values)
	}
}

impl<T: Intern> Intern for TestingTxn<T> {
	fn intern(&mut self, dictionary: &Dictionary, values: &[Value]) -> Result<Vec<DictionaryEntryId>, ValueError> {
		let mut ids = Vec::with_capacity(values.len());
		for value in values {
			self.call();
			match self.hooks.on_intern(dictionary.id) {
				Outcome::Land => ids.extend(self.txn.intern(dictionary, slice::from_ref(value))?),
				Outcome::Err(error) => return Err(error),
			}
		}
		Ok(ids)
	}
}

impl<T: ClockNow> ClockNow for TestingTxn<T> {
	fn now(&self) -> DateTime {
		self.txn.now()
	}
}

#[cfg(any(test, feature = "testing"))]
pub struct TestingTx {
	pub entries: Vec<(ObjectId, Diff)>,
	pub cursor: usize,
	pub rows: BTreeMap<EncodedKey, EncodedBytes>,
	pub emitted: Vec<(ViewId, Diff)>,
	pub flows: Vec<FlowDag>,
	pub views: BTreeMap<ViewId, View>,
	pub namespaces: BTreeMap<NamespaceId, Namespace>,
	pub tables: BTreeMap<TableId, Table>,
	pub dictionaries: BTreeMap<DictionaryId, Dictionary>,
	pub dictionary_values: BTreeMap<DictionaryId, Vec<Value>>,
	pub clock: MockClock,
}

#[cfg(any(test, feature = "testing"))]
impl Default for TestingTx {
	fn default() -> Self {
		Self {
			entries: Vec::new(),
			cursor: 0,
			rows: BTreeMap::new(),
			emitted: Vec::new(),
			flows: Vec::new(),
			views: BTreeMap::new(),
			namespaces: BTreeMap::new(),
			tables: BTreeMap::new(),
			dictionaries: BTreeMap::new(),
			dictionary_values: BTreeMap::new(),
			clock: MockClock::from_millis(0),
		}
	}
}

#[cfg(any(test, feature = "testing"))]
impl Changes for TestingTx {
	fn cursor(&self) -> usize {
		self.cursor
	}

	fn entries_from(&self, at: usize) -> &[(ObjectId, Diff)] {
		if at >= self.entries.len() {
			return &[];
		}
		&self.entries[at..]
	}

	fn set_cursor(&mut self, at: usize) {
		assert!(
			at <= self.entries.len(),
			"cursor {} is past the {} entries of the memory transaction",
			at,
			self.entries.len()
		);
		self.cursor = at;
	}
}

#[cfg(any(test, feature = "testing"))]
impl FlowGet for TestingTx {
	fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		Ok(keys.iter().map(|key| self.rows.get(key).cloned()).collect())
	}
}

#[cfg(any(test, feature = "testing"))]
impl FlowBatch for TestingTx {
	fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		for (key, row) in keys.into_iter().zip(rows) {
			self.rows.insert(key, row);
		}
		Ok(())
	}

	fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		for key in keys {
			self.rows.remove(&key);
		}
		Ok(())
	}
}

#[cfg(any(test, feature = "testing"))]
impl Emit for TestingTx {
	fn emit<F>(&mut self, view: ViewId, _rows: usize, build: F) -> Result<(), ValueError>
	where
		F: FnOnce(&mut Self) -> Result<Diff, ValueError>,
	{
		let diff = build(self)?;
		self.entries.push((ObjectId::view(view), diff.clone()));
		self.emitted.push((view, diff));
		Ok(())
	}
}

#[cfg(any(test, feature = "testing"))]
impl Lookup for TestingTx {
	fn transactional_flows(&mut self) -> Result<Vec<FlowDag>, ValueError> {
		Ok(self.flows.clone())
	}

	fn view(&mut self, id: ViewId) -> Result<View, ValueError> {
		Ok(self.views
			.get(&id)
			.unwrap_or_else(|| panic!("view {} is not in the memory transaction", id))
			.clone())
	}

	fn view_shape(&mut self, view: &View) -> Result<RegisteredRowShape, ValueError> {
		let shape = row_shape_from_columns(view.storage_kind().row_family(), view.columns());
		Ok(RegisteredRowShape::new(shape, RowShapeId(view.id().0 as u32)))
	}

	fn namespace(&mut self, id: NamespaceId) -> Result<Namespace, ValueError> {
		Ok(self.namespaces
			.get(&id)
			.unwrap_or_else(|| panic!("namespace {} is not in the memory transaction", id))
			.clone())
	}

	fn table(&mut self, id: TableId) -> Result<Table, ValueError> {
		Ok(self.tables
			.get(&id)
			.unwrap_or_else(|| panic!("table {} is not in the memory transaction", id))
			.clone())
	}
	fn sumtype(&mut self, id: SumTypeId) -> Result<SumType, ValueError> {
		panic!("sumtype {} is not in the memory transaction", id)
	}
}

#[cfg(any(test, feature = "testing"))]
impl Resolve for TestingTx {
	fn dictionary(&mut self, id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		Ok(self.dictionaries.get(&id).cloned())
	}

	fn resolve(
		&mut self,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		Ok(ids.iter()
			.map(|id| {
				let offset = id.to_u128().checked_sub(1)?;
				let index = usize::try_from(offset).ok()?;
				self.dictionary_values.get(&dictionary.id).and_then(|values| values.get(index)).cloned()
			})
			.collect())
	}
}

#[cfg(any(test, feature = "testing"))]
impl Find for TestingTx {
	fn find(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		values.iter()
			.map(|value| {
				let Some(index) = self
					.dictionary_values
					.get(&dictionary.id)
					.and_then(|stored| stored.iter().position(|existing| existing == value))
				else {
					return Ok(None);
				};
				DictionaryEntryId::from_u128(index as u128 + 1, dictionary.id_type.clone()).map(Some)
			})
			.collect()
	}
}

#[cfg(any(test, feature = "testing"))]
impl Intern for TestingTx {
	fn intern(&mut self, dictionary: &Dictionary, values: &[Value]) -> Result<Vec<DictionaryEntryId>, ValueError> {
		let mut ids = Vec::with_capacity(values.len());
		for value in values {
			let known = self.dictionary_values.entry(dictionary.id).or_default();
			let index = match known.iter().position(|existing| existing == value) {
				Some(index) => index,
				None => {
					known.push(value.clone());
					known.len() - 1
				}
			};
			ids.push(DictionaryEntryId::from_u128(index as u128 + 1, dictionary.id_type.clone())?);
		}
		Ok(ids)
	}
}

#[cfg(any(test, feature = "testing"))]
impl ClockNow for TestingTx {
	fn now(&self) -> DateTime {
		self.clock.now()
	}
}

#[cfg(test)]
mod tests;
