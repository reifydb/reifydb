// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, num::NonZeroU64, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, shape::registered::RegisteredRowShape},
};
use reifydb_flow::txn::{Emit, Find, FlowBatch, FlowGet, Intern, Resolve};
#[cfg(feature = "testing")]
use reifydb_flow_sync::testing::{InstalledHooks, TestingTxn};
use reifydb_flow_sync::{
	graph::build,
	node::Node,
	run::{flow_sources, run, run_flow},
	txn::{Changes, ClockNow, Lookup},
};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	flow::dag::FlowDag,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			dictionary::Dictionary,
			flow::OperatorId,
			id::object::{NamespaceId, TableId, ViewId},
			namespace::Namespace,
			object::ObjectId,
			sumtype::SumType,
			table::Table,
			view::View,
		},
		change::{Change, ChangeOrigin, Diff},
	},
	internal_err,
	key::{any::TaggedKey, catalog::object::ViewKey},
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		sumtype::SumTypeId,
	},
};
use smallvec::smallvec;

use crate::{backfill, transaction::operation::dictionary::DictionaryOperations, vm::services::Services};

pub(crate) fn sync_transactional_views(services: &Services, tx: Transaction<'_>) -> Result<(), ValueError> {
	let mut txn = FlowTransaction {
		tx,
		catalog: &services.catalog,
		runtime_context: &services.runtime_context,
	};
	#[cfg(feature = "testing")]
	if let Some(InstalledHooks(hooks)) = services.ioc.try_resolve::<InstalledHooks>() {
		return run(&mut TestingTxn::over(txn, hooks), &services.routines, &services.runtime_context);
	}
	run(&mut txn, &services.routines, &services.runtime_context)
}

pub(crate) fn load_flow_diff_need(catalog: &Catalog, tx: &mut Transaction<'_>) -> Result<(), ValueError> {
	if tx.flow_diff_need_loaded() {
		return Ok(());
	}
	let mut objects = BTreeSet::new();
	for flow in catalog.list_transactional_flow_dags(tx)?.iter() {
		objects.extend(flow_sources(flow));
	}
	tx.set_flow_diff_need(objects);
	Ok(())
}

struct ViewBackfill<'a> {
	services: &'a Arc<Services>,
	flow: &'a FlowDag,
	nodes: Vec<(OperatorId, Node)>,
}

impl ViewBackfill<'_> {
	fn feed(&mut self, tx: Transaction<'_>, change: Change) -> Result<(), ValueError> {
		let mut transaction = FlowTransaction {
			tx,
			catalog: &self.services.catalog,
			runtime_context: &self.services.runtime_context,
		};
		#[cfg(feature = "testing")]
		if let Some(InstalledHooks(hooks)) = self.services.ioc.try_resolve::<InstalledHooks>() {
			return run_flow(&mut TestingTxn::over(transaction, hooks), self.flow, &mut self.nodes, change);
		}
		run_flow(&mut transaction, self.flow, &mut self.nodes, change)
	}
}

pub(crate) fn backfill_transactional_view(
	services: &Arc<Services>,
	mut tx: Transaction<'_>,
	view: ViewId,
) -> Result<(), ValueError> {
	let flow = view_flow(&services.catalog, &mut tx, view)?;
	let reading = tx.reborrow();
	let nodes = build_flow(services, reading, &flow)?;
	for (_, node) in &nodes {
		node.check()?;
	}
	let mut backfill = ViewBackfill {
		services,
		flow: &flow,
		nodes,
	};
	let batch_size = query_batch_size(services)?;
	let scanning = tx.reborrow();
	feed_sources(&mut backfill, scanning, batch_size)?;
	skip_tracked_entries(&mut tx);
	Ok(())
}

fn view_flow(catalog: &Catalog, tx: &mut Transaction<'_>, view: ViewId) -> Result<FlowDag, ValueError> {
	match catalog.list_flow_dags_asc(tx)?.into_iter().find(|flow| flow.sink_views().any(|sink| sink == view)) {
		Some(flow) => Ok(flow),
		None => internal_err!("transactional view {:?} has no flow to backfill", view),
	}
}

fn query_batch_size(services: &Services) -> Result<NonZeroU64, ValueError> {
	match NonZeroU64::new(u64::from(services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize))) {
		Some(batch_size) => Ok(batch_size),
		None => internal_err!("QUERY_ROW_BATCH_SIZE is 0, which its config validation rejects"),
	}
}

fn feed_sources(
	backfill: &mut ViewBackfill<'_>,
	tx: Transaction<'_>,
	batch_size: NonZeroU64,
) -> Result<(), ValueError> {
	backfill::run(backfill.services, tx, &flow_sources(backfill.flow), batch_size, |scan, change, _| {
		backfill.feed(scan.transaction().reborrow(), change)
	})
}

fn skip_tracked_entries(tx: &mut Transaction<'_>) {
	let end = tx.flow_entries_from(0).len();
	tx.set_flow_cursor(end);
}

fn build_flow(services: &Services, tx: Transaction<'_>, flow: &FlowDag) -> Result<Vec<(OperatorId, Node)>, ValueError> {
	let mut txn = FlowTransaction {
		tx,
		catalog: &services.catalog,
		runtime_context: &services.runtime_context,
	};
	#[cfg(feature = "testing")]
	if let Some(InstalledHooks(hooks)) = services.ioc.try_resolve::<InstalledHooks>() {
		return build(&mut TestingTxn::over(txn, hooks), flow, &services.routines, &services.runtime_context);
	}
	build(&mut txn, flow, &services.routines, &services.runtime_context)
}

pub(crate) struct FlowTransaction<'a> {
	tx: Transaction<'a>,
	catalog: &'a Catalog,
	runtime_context: &'a RuntimeContext,
}

pub(crate) fn tagged(key: &EncodedKey) -> TaggedKey {
	TaggedKey::decode(key).unwrap_or_else(|| panic!("flow sync produced an undecodable key {key:?}"))
}

impl Changes for FlowTransaction<'_> {
	fn cursor(&self) -> usize {
		self.tx.flow_cursor()
	}

	fn entries_from(&self, at: usize) -> &[(ObjectId, Diff)] {
		self.tx.flow_entries_from(at)
	}

	fn set_cursor(&mut self, at: usize) {
		self.tx.set_flow_cursor(at)
	}
}

impl FlowGet for FlowTransaction<'_> {
	fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		let keys: Vec<TaggedKey> = keys.iter().map(tagged).collect();
		Ok(self.tx.get(&keys)?.into_iter().map(|row| row.map(|row| row.bytes)).collect())
	}
}

impl FlowBatch for FlowTransaction<'_> {
	fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.tx.set(keys.iter().map(tagged).zip(rows).collect())
	}

	fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		let keys: Vec<TaggedKey> = keys.iter().map(tagged).collect();
		let committed = self.tx.get_committed(&keys)?;
		self.tx.remove(keys
			.into_iter()
			.zip(committed)
			.map(|(key, committed)| (key, committed.map(|row| row.bytes)))
			.collect())
	}
}

impl Emit for FlowTransaction<'_> {
	fn emit<F>(&mut self, view: ViewId, _rows: usize, build: F) -> Result<(), ValueError>
	where
		F: FnOnce(&mut Self) -> Result<Diff, ValueError>,
	{
		self.tx.mark_read(&ViewKey::new(view).into())?;
		let diff = build(self)?;
		let object = ObjectId::view(view);
		self.tx.touch_flow_object(object);
		if self.tx.wants_flow_diff(object) {
			let changed_at = self.tx.context().statement.time;
			self.tx.track_flow_change(Change {
				origin: ChangeOrigin::Object(object),
				diffs: smallvec![diff],
				version: ChangeVersion::from(CommitVersion(0)),
				changed_at,
			});
		}
		Ok(())
	}
}

impl Lookup for FlowTransaction<'_> {
	fn transactional_flows(&mut self) -> Result<Vec<FlowDag>, ValueError> {
		Ok(self.catalog.list_transactional_flow_dags(&mut self.tx)?.to_vec())
	}

	fn view(&mut self, id: ViewId) -> Result<View, ValueError> {
		self.catalog.get_view(&mut self.tx, id)
	}

	fn view_shape(&mut self, view: &View) -> Result<RegisteredRowShape, ValueError> {
		self.catalog.find_view_shape(&mut self.tx, view)
	}

	fn namespace(&mut self, id: NamespaceId) -> Result<Namespace, ValueError> {
		self.catalog.get_namespace(&mut self.tx, id)
	}

	fn table(&mut self, id: TableId) -> Result<Table, ValueError> {
		self.catalog.get_table(&mut self.tx, id)
	}

	fn sumtype(&mut self, id: SumTypeId) -> Result<SumType, ValueError> {
		self.catalog.get_sumtype(&mut self.tx, id)
	}
}

impl Resolve for FlowTransaction<'_> {
	fn dictionary(&mut self, id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		self.catalog.find_dictionary(&mut self.tx, id)
	}

	fn resolve(
		&mut self,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		self.tx.get_from_dictionary(dictionary, ids)
	}
}

impl Find for FlowTransaction<'_> {
	fn find(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		self.tx.find_in_dictionary(dictionary, values)
	}
}

impl Intern for FlowTransaction<'_> {
	fn intern(&mut self, dictionary: &Dictionary, values: &[Value]) -> Result<Vec<DictionaryEntryId>, ValueError> {
		self.tx.intern_values(dictionary, values.to_vec())
	}
}

impl ClockNow for FlowTransaction<'_> {
	fn now(&self) -> DateTime {
		self.runtime_context.clock.now()
	}
}

#[cfg(test)]
mod tests;
