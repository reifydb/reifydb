// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod compute;
mod tick;

use std::{collections::BTreeSet, iter::once, sync::Arc};

use arrow_array::{Array, RecordBatch, UInt64Array};
use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	actors::pending::Pending,
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{flow::FlowId, id::object::ViewId, object::ObjectId, view::View},
		change::{Change, ChangeOrigin, Diff},
		commit::CommitEntry,
		consolidate::consolidate_diffs,
		operator::FlowCheckpoint,
	},
	internal_err,
	value::batch::batch,
};
use reifydb_engine::{
	engine::StandardEngine,
	lift::{entry_changed_objects, lift_entry_changes},
};
use reifydb_flow::operator::sink::table::dictionary_lookup_view_columns;
use reifydb_flow_async::{
	engine::{COMPLETENESS_OBJECT, FlowEngineInner, output_watermark_hold::OutputWatermarkHolds},
	transaction::{
		DeferredParams, FlowTransaction, LookupContext, deferred::DeferredTransaction,
		output_watermark::PublishedWatermark,
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		datetime::DateTime,
		identity::IdentityId,
		value_type::{
			ValueType,
			field::{from_field, to_field},
		},
	},
};
use reifydb_wal::lsn::Lsn;

use crate::{commit::committer::FlowSlice, marker::MarkerMap, progress::tracker::FoldShape};

pub struct SliceConfig {
	pub checkpoint_lag: u64,
}

pub struct HoldCache {
	pub(crate) published_watermarks: Vec<PublishedWatermark>,
	pub(crate) holds: OutputWatermarkHolds,
}

pub struct SliceCursor<'a> {
	pub flow_id: FlowId,
	pub source_objects: &'a BTreeSet<ObjectId>,
	pub completeness_objects: Option<&'a BTreeSet<u64>>,
	pub cursor: CommitVersion,
	pub lsn: Lsn,
	pub released: (CommitVersion, Lsn),
	pub durable_cursor: CommitVersion,
	pub fold_shape: FoldShape,
}

pub enum SliceStep {
	Commit {
		slice: FlowSlice,
		advance_to: CommitVersion,
		lsn: Lsn,
		more: bool,
		holds: OutputWatermarkHolds,
	},

	Skip {
		advance_to: CommitVersion,
		lsn: Lsn,
		more: bool,
		holds: OutputWatermarkHolds,
	},
}

pub type UnitMembers = Arc<[(FlowId, ViewId)]>;

pub struct SliceComputer {
	engine: StandardEngine,
	lookup: Option<LookupContext>,
	members: UnitMembers,
	markers: Option<MarkerMap>,
}

impl SliceComputer {
	pub fn new(engine: StandardEngine) -> Self {
		Self {
			engine,
			lookup: None,
			members: Arc::from([]),
			markers: None,
		}
	}

	pub fn with_lookup(&self, lookup: Option<LookupContext>) -> Self {
		Self {
			engine: self.engine.clone(),
			lookup,
			members: Arc::clone(&self.members),
			markers: self.markers.clone(),
		}
	}

	pub fn with_members(&self, members: UnitMembers) -> Self {
		Self {
			engine: self.engine.clone(),
			lookup: self.lookup.clone(),
			members,
			markers: self.markers.clone(),
		}
	}

	pub(crate) fn with_markers(mut self, markers: Option<MarkerMap>) -> Self {
		self.markers = markers;
		self
	}

	fn unit_ids(&self, head: FlowId) -> Vec<FlowId> {
		once(head).chain(self.members.iter().map(|(flow, _)| *flow)).collect()
	}

	pub(crate) fn unit_checkpoints(
		&self,
		head: FlowId,
		checkpoint: FlowCheckpoint,
	) -> Result<Vec<(FlowId, FlowCheckpoint)>, ValueError> {
		let operators = self.engine.operator_state();
		let mut checkpoints = vec![(head, checkpoint)];
		for (member, _) in self.members.iter() {
			let stored = operators.checkpoint_get(*member)?;
			let kept = stored.filter(|stored| stored.version > checkpoint.version).unwrap_or(checkpoint);
			checkpoints.push((*member, kept));
		}
		Ok(checkpoints)
	}

	fn unit_published_watermarks(
		&self,
		flow_engine: &FlowEngineInner,
		head: FlowId,
		version: CommitVersion,
	) -> Vec<PublishedWatermark> {
		self.unit_ids(head)
			.into_iter()
			.flat_map(|flow| flow_engine.published_watermarks(flow, version))
			.collect()
	}

	fn unit_holds(
		&self,
		flow_engine: &FlowEngineInner,
		txn: &mut DeferredTransaction,
		head: FlowId,
	) -> Result<OutputWatermarkHolds, ValueError> {
		let mut holds = OutputWatermarkHolds::new();
		for flow in self.unit_ids(head) {
			holds.extend(flow_engine.holds(txn, flow)?);
		}
		Ok(holds)
	}

	pub(crate) fn resolved_holds(
		&self,
		flow_engine: &mut FlowEngineInner,
		flow_id: FlowId,
		state_version: CommitVersion,
	) -> Result<(OutputWatermarkHolds, Pending), ValueError> {
		let catalog: Catalog = self.engine.catalog();
		let interceptors = self.engine.create_interceptors();

		let mut txn = DeferredTransaction::new(DeferredParams {
			ctx: Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			version: state_version,
			pending: Pending::new(),
			query: None,
			state_query: None,
			catalog,
			interceptors,
			clock: self.engine.clock().clone(),
			substrate: flow_engine.substrate().clone(),
			lookup: None,
		});

		flow_engine.begin_source_watermarks(&mut txn)?;
		for flow in self.unit_ids(flow_id) {
			flow_engine.fold_published_arrivals(&mut txn, flow, state_version)?;
		}
		let holds = self.unit_holds(flow_engine, &mut txn, flow_id)?;
		flow_engine.stage_source_watermarks(&txn);
		flow_engine.record_reads(&mut txn);
		Ok((holds, txn.take_pending()))
	}
}

pub(crate) fn process_unit(
	flow_engine: &mut FlowEngineInner,
	txn: &mut DeferredTransaction,
	head: FlowId,
	members: &[(FlowId, ViewId)],
	changes: Vec<Change>,
) -> Result<(), ValueError> {
	let latest = changes
		.iter()
		.map(|change| (change.version, change.changed_at))
		.max_by_key(|(version, _)| (version.commit, version.source));
	if !members.is_empty() {
		txn.capture_emits();
	}
	flow_engine.process(txn, changes, head)?;
	let Some((version, changed_at)) = latest else {
		return Ok(());
	};
	for (member, parent_view) in members {
		feed_member(flow_engine, txn, *member, *parent_view, version, changed_at)?;
	}
	Ok(())
}

fn feed_member(
	flow_engine: &mut FlowEngineInner,
	txn: &mut DeferredTransaction,
	member: FlowId,
	parent_view: ViewId,
	version: ChangeVersion,
	changed_at: DateTime,
) -> Result<(), ValueError> {
	let diffs = consolidate_diffs(txn.take_emits(parent_view))?;
	if diffs.iter().all(|diff| diff.row_count() == 0) {
		return Ok(());
	}
	let Some(view) = txn.catalog.cache().find_view(parent_view) else {
		return internal_err!("fused parent view {parent_view:?} is not in the catalog");
	};
	let diffs = diffs
		.into_iter()
		.map(|diff| as_dictionary_ids(txn, &view, diff))
		.collect::<Result<Vec<_>, ValueError>>()?;
	let change = Change::from_object(ObjectId::View(parent_view), version, diffs, changed_at);
	flow_engine.process(txn, vec![change], member)
}

fn as_dictionary_ids(txn: &mut DeferredTransaction, view: &View, diff: Diff) -> Result<Diff, ValueError> {
	let mut encode = |batch: RecordBatch| -> Result<RecordBatch, ValueError> {
		let batch = dictionary_lookup_view_columns(txn, view, &batch)?.unwrap_or(batch);
		tag_dictionaries(view, &batch)
	};
	Ok(match diff {
		Diff::Insert {
			post,
			origin,
		} => Diff::Insert {
			post: encode(post)?,
			origin,
		},
		Diff::Update {
			pre,
			post,
			origin,
		} => Diff::Update {
			pre: encode(pre)?,
			post: encode(post)?,
			origin,
		},
		Diff::Remove {
			pre,
			origin,
		} => Diff::Remove {
			pre: encode(pre)?,
			origin,
		},
	})
}

fn tag_dictionaries(view: &View, columns: &RecordBatch) -> Result<RecordBatch, ValueError> {
	let mut tagged = Vec::with_capacity(columns.num_columns());
	for (field, array) in columns.schema_ref().fields().iter().zip(columns.columns()) {
		let dictionary =
			view.columns().iter().find(|column| column.name == *field.name()).and_then(|c| c.dictionary_id);
		let mut field_type = from_field(field)?;
		let untagged_id = field_type.dictionary_id.is_none()
			&& field_type.value_type.as_ref().is_some_and(|t| *t.inner_type() == ValueType::DictionaryId);
		let field = match dictionary {
			Some(dictionary) if untagged_id => {
				field_type.dictionary_id = Some(dictionary);
				Arc::new(to_field(field.name(), &field_type))
			}
			_ => field.clone(),
		};
		tagged.push((field, array.clone()));
	}
	batch(tagged)
}

fn checkpoint_due(advance_to: CommitVersion, durable_cursor: CommitVersion, config: &SliceConfig) -> bool {
	advance_to.0.saturating_sub(durable_cursor.0) > config.checkpoint_lag
}

pub(crate) fn accepts(object: ObjectId, source_objects: &BTreeSet<ObjectId>) -> bool {
	object == COMPLETENESS_OBJECT || source_objects.contains(&object)
}

fn is_relevant(entry: &CommitEntry, source_objects: &BTreeSet<ObjectId>) -> bool {
	entry_changed_objects(entry).iter().any(|object| accepts(*object, source_objects))
}

pub(crate) fn collect_flow_changes(
	engine: &StandardEngine,
	relevant: &[&CommitEntry],
	source_objects: &BTreeSet<ObjectId>,
	completeness_objects: Option<&BTreeSet<u64>>,
) -> Result<Vec<Change>, ValueError> {
	if relevant.is_empty() {
		return Ok(Vec::new());
	}

	let catalog = engine.catalog();
	let mut query = engine.begin_query(IdentityId::system())?;
	let mut txn = Transaction::Query(&mut query);

	let mut out = Vec::new();
	for entry in relevant {
		let lifted = lift_entry_changes(entry, &catalog, &mut txn, |object| accepts(object, source_objects))?;
		out.extend(retain_relevant(lifted, source_objects, completeness_objects));
	}
	Ok(out)
}

pub(crate) fn retain_relevant(
	changes: Vec<Change>,
	source_objects: &BTreeSet<ObjectId>,
	completeness_objects: Option<&BTreeSet<u64>>,
) -> Vec<Change> {
	changes.into_iter()
		.filter(|change| match change.origin {
			ChangeOrigin::Object(object) if object == COMPLETENESS_OBJECT => {
				completeness_wakes(change, completeness_objects)
			}
			ChangeOrigin::Object(object) => source_objects.contains(&object),
			ChangeOrigin::Flow(_) => true,
		})
		.collect()
}

fn completeness_wakes(change: &Change, completeness_objects: Option<&BTreeSet<u64>>) -> bool {
	let Some(admitted) = completeness_objects else {
		return true;
	};
	change.diffs.iter().filter_map(|diff| diff.post()).any(|columns| {
		let Some(objects) = columns
			.column_by_name("object_id")
			.and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
		else {
			return false;
		};
		(0..columns.num_rows()).any(|row| objects.is_valid(row) && admitted.contains(&objects.value(row)))
	})
}

#[cfg(test)]
mod tests;
