// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	iter::once,
	sync::Arc,
};

use arrow_array::{Array, RecordBatch, UInt64Array};
use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	actors::pending::Pending,
	commit::queue::lsn_through,
	common::{ChangeVersion, CommitVersion, SourceVersion},
	interface::{
		catalog::{flow::FlowId, id::ViewId, object::ObjectId, view::View},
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
use tracing::{instrument, trace_span};

use crate::{
	commit::committer::{FlowSlice, produced_output},
	marker::{MarkerMap, written_views},
	progress::tracker::FoldShape,
};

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

	fn unit_checkpoints(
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

	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "flow::slice::compute_pulled", level = "trace", skip_all, fields(item_count = items.len()))]
	pub fn compute_pulled(
		&self,
		flow_engine: &mut FlowEngineInner,
		items: &[Arc<CommitEntry>],
		cursor: SliceCursor,
		advance_to: CommitVersion,
		more: bool,
		config: &SliceConfig,
		hold_cache: &mut Option<HoldCache>,
	) -> Result<SliceStep, ValueError> {
		let start = items.partition_point(|c| c.version.commit <= cursor.cursor);
		let relevant: Vec<&CommitEntry> = items[start..]
			.iter()
			.map(Arc::as_ref)
			.filter(|entry| is_relevant(entry, cursor.source_objects))
			.collect();
		let lsn = lsn_through(items, advance_to, cursor.lsn, cursor.released);
		let source = relevant.iter().map(|entry| entry.version.source).max();
		let changes = collect_flow_changes(
			&self.engine,
			&relevant,
			cursor.source_objects,
			cursor.completeness_objects,
		)?;
		if changes.is_empty() {
			let published_watermarks =
				self.unit_published_watermarks(flow_engine, cursor.flow_id, advance_to);
			if !checkpoint_due(advance_to, cursor.durable_cursor, config)
				&& let Some(cache) = hold_cache.as_ref()
				&& cache.published_watermarks == published_watermarks
			{
				return Ok(SliceStep::Skip {
					advance_to,
					lsn,
					more,
					holds: cache.holds.clone(),
				});
			}
			let step = self.skip_or_checkpoint(
				flow_engine,
				cursor.flow_id,
				FlowCheckpoint {
					version: advance_to,
					lsn,
				},
				cursor.durable_cursor,
				more,
				config,
			)?;
			*hold_cache = match &step {
				SliceStep::Skip {
					holds,
					..
				} => Some(HoldCache {
					published_watermarks,
					holds: holds.clone(),
				}),
				SliceStep::Commit {
					..
				} => None,
			};
			return Ok(step);
		}
		*hold_cache = None;

		let input_markers = self.markers.as_ref().and_then(|markers| markers.input_markers(&changes));
		let read_at = input_markers.as_ref().map(|_| self.engine.clock().instant());
		if let (Some(input), Some(read_at)) = (&input_markers, &read_at) {
			let age_us = u64::try_from(input.age(read_at).as_micros()).unwrap_or(u64::MAX);
			drop(trace_span!("flow::slice::input_age", flow_id = cursor.flow_id.0, age_us));
		}
		let mut groups: BTreeMap<SourceVersion, Vec<Change>> = BTreeMap::new();
		for change in changes {
			groups.entry(change.version.source).or_default().push(change);
		}
		if cursor.fold_shape == FoldShape::Collapsed && groups.len() > 1 {
			let changes: Vec<Change> = groups.into_values().flatten().collect();
			let version = ChangeVersion {
				commit: changes
					.iter()
					.map(|change| change.version.commit)
					.max()
					.expect("a fold holds changes"),
				source: changes
					.iter()
					.map(|change| change.version.source)
					.max()
					.expect("a fold holds changes"),
			};
			let mut by_origin: Vec<(ChangeOrigin, Vec<Change>)> = Vec::new();
			let mut collapsed: Vec<Change> = Vec::new();
			for mut change in changes {
				if change.origin == ChangeOrigin::Object(COMPLETENESS_OBJECT) {
					change.version = version;
					collapsed.push(change);
					continue;
				}
				match by_origin.iter_mut().find(|(origin, _)| *origin == change.origin) {
					Some((_, same)) => same.push(change),
					None => by_origin.push((change.origin.clone(), vec![change])),
				}
			}
			for (_, same) in by_origin {
				let mut merged = Change::merge(same)?;
				merged.version = version;
				collapsed.push(merged);
			}
			groups = BTreeMap::from([(version.source, collapsed)]);
		}
		let sources: Vec<SourceVersion> = groups.keys().copied().collect();
		let (computed, holds) =
			self.compute_layers(flow_engine, cursor.flow_id, advance_to, groups.into_values().collect())?;
		let emitted = computed.iter().any(|(_, emitted)| *emitted);
		let layers: Vec<(SourceVersion, Pending)> = sources
			.into_iter()
			.zip(computed)
			.filter(|(_, (pending, emitted))| produced_output(pending, *emitted))
			.map(|(source, (pending, _))| (source, pending))
			.collect();
		let combined = Pending::merged(layers.iter().map(|(_, pending)| pending.clone()).collect());
		if !produced_output(&combined, emitted) && !checkpoint_due(advance_to, cursor.durable_cursor, config) {
			return Ok(SliceStep::Skip {
				advance_to,
				lsn,
				more,
				holds,
			});
		}

		let written_views = match &input_markers {
			Some(_) => written_views(&combined, &self.members)?,
			None => Vec::new(),
		};
		let checkpoint = FlowCheckpoint {
			version: advance_to,
			lsn,
		};
		Ok(SliceStep::Commit {
			slice: FlowSlice {
				combined,
				checkpoints: self.unit_checkpoints(cursor.flow_id, checkpoint)?,
				checkpoint_deletes: Vec::new(),
				emitted,
				source,
				written_views,
				input_markers,
				flow_id: Some(cursor.flow_id),
				read_at,
				layers,
				owned_queues: Arc::default(),
			},
			advance_to,
			lsn,
			more,
			holds,
		})
	}

	#[allow(clippy::too_many_arguments)]
	fn skip_or_checkpoint(
		&self,
		flow_engine: &mut FlowEngineInner,
		flow_id: FlowId,
		checkpoint: FlowCheckpoint,
		durable_cursor: CommitVersion,
		more: bool,
		config: &SliceConfig,
	) -> Result<SliceStep, ValueError> {
		let advance_to = checkpoint.version;
		let lsn = checkpoint.lsn;
		let (holds, folded) = self.resolved_holds(flow_engine, flow_id, advance_to)?;
		if !checkpoint_due(advance_to, durable_cursor, config) {
			return Ok(SliceStep::Skip {
				advance_to,
				lsn,
				more,
				holds,
			});
		}
		let mut slice = FlowSlice::empty();
		slice.combined = folded;
		slice.checkpoints = self.unit_checkpoints(flow_id, checkpoint)?;
		Ok(SliceStep::Commit {
			slice,
			advance_to,
			lsn,
			more,
			holds,
		})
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
		Ok((holds, txn.take_pending()))
	}

	#[instrument(name = "flow::slice::compute_layers", level = "trace", skip_all, fields(source_count = groups.len()))]
	fn compute_layers(
		&self,
		flow_engine: &mut FlowEngineInner,
		flow_id: FlowId,
		state_version: CommitVersion,
		groups: Vec<Vec<Change>>,
	) -> Result<(Vec<(Pending, bool)>, OutputWatermarkHolds), ValueError> {
		let catalog: Catalog = self.engine.catalog();
		let interceptors = self.engine.create_interceptors();

		let (current, state_lease) = self.engine.acquire_current_snapshot_lease()?;
		let base_query = self
			.engine
			.multi()
			.begin_query_at_version(self.engine.multi().generate_transaction_id(), &state_lease)?;
		let state_query = self
			.engine
			.multi()
			.begin_query_at_version(self.engine.multi().generate_transaction_id(), &state_lease)?;

		let mut query = base_query;
		query.read_as_of_version_inclusive(state_version);

		let mut txn = DeferredTransaction::new(DeferredParams {
			ctx: Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			version: state_version,
			pending: Pending::new(),
			query: Some(query),
			state_query: Some(state_query),
			catalog,
			interceptors,
			clock: self.engine.clock().clone(),
			substrate: flow_engine.substrate().clone(),
			lookup: self.lookup.clone(),
		});
		txn.snapshot = current;

		flow_engine.begin_source_watermarks(&mut txn)?;
		let mut emitted = Vec::with_capacity(groups.len());
		for (index, changes) in groups.into_iter().enumerate() {
			if index > 0 {
				txn.pending.push_layer();
			}
			txn.emitted = false;
			process_unit(flow_engine, &mut txn, flow_id, &self.members, changes)?;
			emitted.push(txn.emitted);
		}
		let holds = self.unit_holds(flow_engine, &mut txn, flow_id)?;
		flow_engine.stage_source_watermarks(&txn);

		let layers = txn.take_pending().into_layers();
		Ok((layers.into_iter().zip(emitted).collect(), holds))
	}

	pub fn tick(
		&self,
		flow_engine: &mut FlowEngineInner,
		flow_id: FlowId,
		cursor: CommitVersion,
	) -> Result<(Pending, bool, OutputWatermarkHolds), ValueError> {
		let (state_version, lease) = self.engine.acquire_current_snapshot_lease()?;
		let query = self
			.engine
			.multi()
			.begin_query_at_version(self.engine.multi().generate_transaction_id(), &lease)?;
		let state_query = self
			.engine
			.multi()
			.begin_query_at_version(self.engine.multi().generate_transaction_id(), &lease)?;

		let mut txn = DeferredTransaction::new(DeferredParams {
			ctx: Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			version: state_version,
			pending: Pending::new(),
			query: Some(query),
			state_query: Some(state_query),
			catalog: self.engine.catalog(),
			interceptors: self.engine.create_interceptors(),
			clock: self.engine.clock().clone(),
			substrate: flow_engine.substrate().clone(),
			lookup: self.lookup.clone(),
		});

		flow_engine.begin_source_watermarks(&mut txn)?;
		if !self.members.is_empty() {
			txn.capture_emits();
		}
		flow_engine.process_tick(&mut txn, flow_id, cursor)?;
		let version = ChangeVersion::from(cursor);
		let changed_at = self.engine.clock().now();
		for (member, parent_view) in self.members.iter() {
			feed_member(flow_engine, &mut txn, *member, *parent_view, version, changed_at)?;
			flow_engine.process_tick(&mut txn, *member, cursor)?;
		}

		let holds = self.unit_holds(flow_engine, &mut txn, flow_id)?;
		flow_engine.stage_source_watermarks(&txn);
		let emitted = txn.emitted;
		Ok((txn.take_pending(), emitted, holds))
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
mod tests {
	use reifydb_core::{
		common::ChangeVersion,
		interface::{
			catalog::{
				flow::OperatorId,
				id::{TableId, ViewId},
			},
			change::Diff,
		},
		value::batch::{empty_batch, from_rows},
	};
	use reifydb_value::value::{Value, datetime::DateTime};
	use smallvec::smallvec;

	use super::*;

	fn change(origin: ChangeOrigin, version: u64) -> Change {
		Change {
			origin,
			version: ChangeVersion::from(CommitVersion(version)),
			diffs: smallvec![Diff::Insert {
				post: empty_batch(),
				origin: None,
			}],
			changed_at: DateTime::default(),
		}
	}

	#[test]
	fn object_changes_match_source_objects() {
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();
		let lifted = vec![
			change(ChangeOrigin::Object(ObjectId::Table(TableId(1))), 5),
			change(ChangeOrigin::Object(ObjectId::Table(TableId(2))), 5),
			change(ChangeOrigin::Object(ObjectId::View(ViewId(9))), 5),
		];

		let out = retain_relevant(lifted, &sources, None);

		assert_eq!(out.len(), 1);
		assert!(matches!(out[0].origin, ChangeOrigin::Object(ObjectId::Table(TableId(1)))));
	}

	#[test]
	fn flow_origin_changes_always_included() {
		// The lift emits object origins only, so a flow origin must never be dropped by the filter.
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();

		let out = retain_relevant(vec![change(ChangeOrigin::Flow(OperatorId(42)), 5)], &sources, None);

		assert_eq!(out.len(), 1);
		assert!(matches!(out[0].origin, ChangeOrigin::Flow(OperatorId(42))));
	}

	#[test]
	fn unrelated_object_changes_excluded() {
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();
		let lifted = vec![
			change(ChangeOrigin::Object(ObjectId::Table(TableId(2))), 5),
			change(ChangeOrigin::Object(ObjectId::View(ViewId(3))), 6),
		];

		let out = retain_relevant(lifted, &sources, None);

		assert!(out.is_empty());
	}

	#[test]
	fn completeness_changes_survive_a_source_set_that_excludes_them() {
		// In no flow's source set, so without the carve-out the slice is empty and short-circuits.
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();
		assert!(
			!sources.contains(&COMPLETENESS_OBJECT),
			"the fixture must exclude the completeness table or nothing is proven"
		);
		let lifted = vec![
			change(ChangeOrigin::Object(COMPLETENESS_OBJECT), 5),
			change(ChangeOrigin::Object(ObjectId::Table(TableId(2))), 5),
		];

		let out = retain_relevant(lifted, &sources, None);

		assert!(
			out.iter().any(|c| matches!(c.origin, ChangeOrigin::Object(o) if o == COMPLETENESS_OBJECT)),
			"the completeness change must survive a source set that excludes it"
		);
		assert_eq!(out.len(), 1, "the unrelated table must still be filtered out");
	}

	#[test]
	fn changes_gathered_across_multiple_commit_log_entries_in_order() {
		// collect_flow_changes concatenates per-record output, so the filter must preserve order.
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();
		let lifted = vec![
			change(ChangeOrigin::Object(ObjectId::Table(TableId(1))), 5),
			change(ChangeOrigin::Object(ObjectId::Table(TableId(1))), 7),
		];

		let out = retain_relevant(lifted, &sources, None);

		assert_eq!(out.len(), 2);
		assert_eq!(out[0].version, ChangeVersion::from(CommitVersion(5)));
		assert_eq!(out[1].version, ChangeVersion::from(CommitVersion(7)));
	}

	fn completeness_change(objects: &[u64]) -> Change {
		Change {
			origin: ChangeOrigin::Object(COMPLETENESS_OBJECT),
			version: ChangeVersion::from(CommitVersion(5)),
			diffs: smallvec![Diff::insert(
				from_rows(
					&["object_id", "complete_through"],
					&objects.iter()
						.map(|o| vec![Value::Uint8(*o), Value::DateTime(DateTime::default())])
						.collect::<Vec<_>>(),
				)
				.unwrap()
			)],
			changed_at: DateTime::default(),
		}
	}

	#[test]
	fn an_assertion_outside_the_upstream_closure_does_not_wake_the_flow() {
		// Nothing upstream of the flow moved, so waking it commits a slice that can fold nothing.
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();
		let admitted: BTreeSet<u64> = [1].into_iter().collect();

		let out = retain_relevant(vec![completeness_change(&[77])], &sources, Some(&admitted));

		assert!(out.is_empty(), "an assertion by an unrelated object must leave the slice empty");
	}

	#[test]
	fn an_assertion_inside_the_upstream_closure_still_wakes_the_flow() {
		// The change is the wake signal, so dropping this one strands the flow with no way to recompute.
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();
		let admitted: BTreeSet<u64> = [1].into_iter().collect();

		let out = retain_relevant(vec![completeness_change(&[1])], &sources, Some(&admitted));

		assert_eq!(out.len(), 1, "an ancestor's assertion must survive the filter");
	}

	#[test]
	fn one_admitted_object_among_many_wakes_the_flow() {
		// Assertions batch several objects into one row set; requiring all of them would drop the wake.
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();
		let admitted: BTreeSet<u64> = [3].into_iter().collect();

		let out = retain_relevant(vec![completeness_change(&[77, 88, 3, 99])], &sources, Some(&admitted));

		assert_eq!(out.len(), 1, "a single ancestor among unrelated assertions must still wake the flow");
	}

	#[test]
	fn an_absent_admission_set_keeps_the_unconditional_wake() {
		// A flow whose closure could not be resolved must degrade to waking on every assertion, never to
		// silence.
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();

		let out = retain_relevant(vec![completeness_change(&[77])], &sources, None);

		assert_eq!(out.len(), 1, "no admission set must mean admit, not reject");
	}

	#[test]
	fn a_retracted_assertion_carries_no_post_image_and_wakes_nothing() {
		// A delete has no post image to read an id from, and admitting it blindly would restore the full
		// fan-out.
		let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId(1))].into_iter().collect();
		let admitted: BTreeSet<u64> = [1].into_iter().collect();
		let pre = from_rows(
			&["object_id", "complete_through"],
			&[vec![Value::Uint8(1), Value::DateTime(DateTime::default())]],
		)
		.unwrap();
		let retraction = Change {
			origin: ChangeOrigin::Object(COMPLETENESS_OBJECT),
			version: ChangeVersion::from(CommitVersion(5)),
			diffs: smallvec![Diff::remove(pre)],
			changed_at: DateTime::default(),
		};

		let out = retain_relevant(vec![retraction], &sources, Some(&admitted));

		assert!(out.is_empty(), "a retraction asserts nothing and must not wake the flow");
	}
}

#[cfg(test)]
mod integration {
	use std::{
		collections::HashSet,
		fmt::Debug,
		slice::from_ref,
		sync::{Arc, Mutex, OnceLock, mpsc},
		thread::{ThreadId, current, sleep},
	};

	use reifydb_core::{
		actors::pending::PendingWrite,
		commit::{
			position::ReaderPosition,
			queue::{CommitPull, CommitQueue},
			tracker::WriteTracker,
		},
		common::TimeDomain,
		flow::{
			dag::FlowDag,
			operator::{FlowNode, OperatorDef},
		},
		interface::{
			catalog::{
				flow::{FlowEdge, OperatorId},
				id::{SeriesId, TableId, ViewId},
			},
			change::Diff,
			commit::FlowWal,
		},
		key::tag::KeyTag,
		marker::{LatencyReader, Marker, MarkerEntry, MarkerSink},
		util::ioc::IocContainer,
	};
	use reifydb_flow::txn::FlowGet;
	use reifydb_flow_async::{
		engine::output_watermark_hold::OutputWatermarkHold,
		operator::{metrics::OperatorSampleRegistry, provider::EmptyOperatorProvider},
		transaction::{
			read::{ReadFrom, read_from},
			source_watermark::SourceWatermarks,
			substrate::FlowSubstrate,
		},
	};
	use reifydb_runtime::context::{
		RuntimeContext, clock::Instant, spawner::Spawner, transaction::TransactionContext,
	};
	use reifydb_test_harness::engine::TestEngine;
	use reifydb_transaction::transaction::Transaction;
	use reifydb_value::{
		byte_size::ByteSize,
		factory::time::at_millis,
		value::{duration::Duration, identity::IdentityId},
	};
	use reifydb_wal::sync::WalMode;
	use tracing::{
		Event, Metadata, Subscriber,
		field::{Field, Visit},
		span::{Attributes, Id, Record},
		subscriber::set_global_default,
	};

	use super::*;
	use crate::{
		commit::{
			committer::{Committer, CommitterActor, CommitterHandle, CommitterMessage},
			persist,
			quiescence::FlowMaterialization,
		},
		discovery::routing,
		marker::MarkerPlane,
		progress::tracker::FlowPositionTracker,
	};

	fn system_ctx() -> Arc<TransactionContext> {
		Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
	}

	fn spawn_committer(engine: &StandardEngine) -> CommitterHandle {
		let committer = Committer::new(
			engine.clone(),
			FlowPositionTracker::new(),
			FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new()),
			engine.operator_state(),
		);
		engine.spawner().spawn_flow("slice-test-committer", CommitterActor::new(committer))
	}

	fn commit(committer: &CommitterHandle, slice: FlowSlice) -> CommitVersion {
		let (sender, receiver) = mpsc::channel();
		let sent = committer
			.actor_ref()
			.send(CommitterMessage::Slice {
				slice,
				reply: Box::new(move |result| {
					let _ = sender.send(result);
				}),
			})
			.is_ok();
		assert!(sent, "the committer must accept the slice");
		receiver.recv_timeout(Duration::from_seconds_const(10).to_std())
			.expect("slice reply timed out")
			.expect("commit slice")
	}

	fn commit_queue(engine: &StandardEngine) -> CommitQueue {
		engine.ioc().resolve::<CommitQueue>().expect("test harness must register the commit queue")
	}

	fn checkpoint_at(version: u64) -> FlowCheckpoint {
		FlowCheckpoint {
			version: CommitVersion(version),
			lsn: Lsn::new(version + 1_000),
		}
	}

	fn checkpoint_versions(slice: &FlowSlice) -> Vec<(FlowId, CommitVersion)> {
		slice.checkpoints.iter().map(|(flow, checkpoint)| (*flow, checkpoint.version)).collect()
	}

	fn view_row_count(te: &TestEngine, rql: &str) -> usize {
		te.query(rql).first().map(|f| f.row_count()).unwrap_or(0)
	}

	#[allow(clippy::too_many_arguments)]
	fn pull_step(
		engine: &StandardEngine,
		computer: &SliceComputer,
		flow_engine: &mut FlowEngineInner,
		cursor: SliceCursor,
		config: &SliceConfig,
	) -> Option<SliceStep> {
		// The actor's drain path in miniature; None stands in for its "nothing to do" return.
		let safe = commit_queue(engine).released_through().min(engine.done_until());
		if safe <= cursor.cursor {
			return None;
		}
		let CommitPull::Hit {
			entries: items,
			advance_to,
			more,
		} = (match commit_queue(engine).pull(cursor.cursor, safe, ByteSize::from_bytes(u64::MAX)) {
			CommitPull::Behind => {
				let loaded = engine
					.ioc()
					.resolve::<FlowWal>()
					.expect("test harness must register the flow wal")
					.log
					.read((cursor.cursor, Lsn::new(0)), safe, ByteSize::from_bytes(u64::MAX))
					.expect("the commit log reads the range below the queue");
				CommitPull::Hit {
					entries: loaded.entries,
					advance_to: loaded.advance_to,
					more: loaded.more,
				}
			}
			hit => hit,
		})
		else {
			unreachable!("a behind pull is loaded from the commit log above");
		};
		Some(computer
			.compute_pulled(flow_engine, &items, cursor, advance_to, more, config, &mut None)
			.expect("compute_pulled"))
	}

	fn build_flow_engine(engine: &StandardEngine) -> FlowEngineInner {
		FlowEngineInner::new(
			engine.catalog(),
			engine.executor().routines.clone(),
			RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
			Arc::new(EmptyOperatorProvider),
			FlowSubstrate::with_dictionary(
				engine.dictionary_allocators(),
				engine.operator_state(),
				WriteTracker::detached(),
			),
			OperatorSampleRegistry::new(),
		)
	}

	fn seeding_txn(
		engine: &StandardEngine,
		flow_engine: &FlowEngineInner,
		version: CommitVersion,
	) -> DeferredTransaction {
		let (_current, lease) = engine.acquire_current_snapshot_lease().unwrap();
		let mut query = engine
			.multi()
			.begin_query_at_version(engine.multi().generate_transaction_id(), &lease)
			.unwrap();
		let state_query = engine
			.multi()
			.begin_query_at_version(engine.multi().generate_transaction_id(), &lease)
			.unwrap();
		query.read_as_of_version_inclusive(version);

		DeferredTransaction::new(DeferredParams {
			ctx: system_ctx(),
			version,
			pending: Pending::new(),
			query: Some(query),
			state_query: Some(state_query),
			catalog: engine.catalog(),
			interceptors: engine.create_interceptors(),
			clock: engine.clock().clone(),
			substrate: flow_engine.substrate().clone(),
			lookup: None,
		})
	}

	#[test]
	fn a_quiet_flow_still_holds_a_output_watermark_from_state_restored_before_any_change_arrives() {
		// A producer with no incoming rows must still claim its output watermark at startup, or its consumer
		// stays pinned at the epoch forever.
		let te = TestEngine::builder().with_commit_queue().build();
		let engine = te.inner().clone();
		let mut flow_engine = build_flow_engine(&engine);
		let flow = FlowId(1);
		let version = CommitVersion(5);

		let mut builder = FlowDag::builder(flow);
		builder.add_node(FlowNode::new(
			OperatorId(1),
			OperatorDef::SourceSeries {
				series: SeriesId(1),
				time_domain: TimeDomain::Event,
			},
		));
		builder.add_node(FlowNode::new(
			OperatorId(3),
			OperatorDef::SinkTableView {
				view: ViewId(3),
			},
		));
		builder.add_edge(FlowEdge::new(1, builder.id(), OperatorId(1), OperatorId(3))).unwrap();
		flow_engine.register_flow_dag(builder.build());
		flow_engine.add_sink(flow, OperatorId(3), ObjectId::View(ViewId(3)));

		let mut seed = seeding_txn(&engine, &flow_engine, version);
		SourceWatermarks::advance(OperatorId(1), &mut seed, at_millis(30_000)).unwrap();
		// "Restored state" means the output watermark row is in the store; an uncommitted advance is not
		// restored state.
		let seeded = seed.take_pending();
		persist(&engine.operator_state(), &seeded);

		let computer = SliceComputer::new(engine.clone());
		let (held, _) = computer.resolved_holds(&mut flow_engine, flow, version).unwrap();

		assert_eq!(
			held,
			vec![OutputWatermarkHold {
				object: ObjectId::View(ViewId(3)),
				output_watermark: at_millis(30_000)
			}],
			"resolved_holds must read the seeded output watermark through the shared substrate"
		);
	}

	#[test]
	fn skip_or_checkpoint_persists_only_beyond_checkpoint_lag() {
		// The threshold is load-bearing twice over: at or below the lag an idle flow must not
		// commit on every batch, and beyond it its durable checkpoint must move, because commit log
		// compaction is gated on the minimum durable checkpoint across flows.
		let te = TestEngine::builder().with_commit_queue().build();
		let engine = te.inner().clone();
		let mut flow_engine = build_flow_engine(&engine);
		let computer = SliceComputer::new(engine.clone());
		let config = SliceConfig {
			checkpoint_lag: 10,
		};

		match computer
			.skip_or_checkpoint(
				&mut flow_engine,
				FlowId(7),
				checkpoint_at(25),
				CommitVersion(15),
				false,
				&config,
			)
			.unwrap()
		{
			SliceStep::Skip {
				advance_to,
				more,
				holds: _,
				..
			} => {
				assert_eq!(advance_to, CommitVersion(25));
				assert!(!more);
			}
			_ => panic!("an advance of exactly checkpoint_lag must stay in memory, not commit"),
		}

		match computer
			.skip_or_checkpoint(
				&mut flow_engine,
				FlowId(7),
				checkpoint_at(26),
				CommitVersion(15),
				true,
				&config,
			)
			.unwrap()
		{
			SliceStep::Commit {
				slice,
				advance_to,
				more,
				holds: _,
				..
			} => {
				assert_eq!(advance_to, CommitVersion(26));
				assert!(more);
				assert_eq!(slice.checkpoints, vec![(FlowId(7), checkpoint_at(26))]);
				assert!(
					slice.combined.iter_sorted().next().is_none(),
					"a checkpoint-only slice must carry no data writes"
				);
			}
			_ => panic!("an advance beyond checkpoint_lag must persist a durable checkpoint - commit log \
				 compaction is gated on the minimum durable checkpoint across flows"),
		}
	}

	#[test]
	fn deferred_view_materializes_through_slice_step() {
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::t { id: int4, val: int4 }");
		te.admin("CREATE DEFERRED VIEW app::v { id: int4, val: int4 } AS { FROM app::t MAP { id, val } }");
		te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}, {id: 3, val: 30}]");

		let engine = te.inner().clone();
		let mut query = engine.begin_query(IdentityId::system()).expect("query");
		let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
		let flow_id = flows.first().expect("one flow").id;
		drop(query);

		let mut flow_engine = build_flow_engine(&engine);
		{
			let mut txn = engine.begin_command(IdentityId::system()).expect("command");
			let flow = engine
				.catalog()
				.get_flow_dag(&mut Transaction::Command(&mut txn), flow_id)
				.expect("load flow");
			flow_engine.register(&mut txn, flow).expect("register");
			txn.rollback().expect("rollback registration probe");
		}

		let source_objects = {
			let graph = flow_engine.get_dependency_graph();
			let registered = |f: FlowId| f == flow_id;
			let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
			routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
		};

		let computer = SliceComputer::new(engine.clone());
		let committer = spawn_committer(&engine);
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};

		let mut cursor = CommitVersion(0);
		let mut durable = CommitVersion(0);
		let mut committed_any = false;

		// commit log production is async, so the drain has to spin until the producer catches up.
		for _ in 0..400 {
			match pull_step(
				&engine,
				&computer,
				&mut flow_engine,
				SliceCursor {
					flow_id,
					source_objects: &source_objects,
					completeness_objects: None,
					cursor,
					lsn: Lsn::new(0),
					released: (CommitVersion(0), Lsn::new(0)),
					durable_cursor: durable,
					fold_shape: FoldShape::PerSource,
				},
				&config,
			) {
				Some(SliceStep::Commit {
					slice,
					advance_to,
					..
				}) => {
					commit(&committer, slice);
					cursor = advance_to;
					durable = advance_to;
					committed_any = true;
				}
				Some(SliceStep::Skip {
					advance_to,
					..
				}) => {
					cursor = advance_to;
				}
				None => {
					if view_row_count(&te, "FROM app::v") == 3 {
						break;
					}
					sleep(Duration::from_milliseconds_const(5).to_std());
				}
			}
		}

		assert!(committed_any, "expected at least one slice to commit view rows");
		let frames = te.query("FROM app::v");
		assert_eq!(
			frames.first().map(|f| f.row_count()).unwrap_or(0),
			3,
			"deferred view should materialize all three source rows"
		);
	}

	#[test]
	fn pinned_slice_reads_prior_commit_from_the_store() {
		// Output rows commit above the version pinning the next slice, so a store read that misses them loses
		// the flow's own rows.
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::t { id: int4, val: int4 }");
		te.admin("CREATE DEFERRED VIEW app::v { id: int4, val: int4 } AS { FROM app::t MAP { id, val } }");
		te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}]");

		let engine = te.inner().clone();
		let mut query = engine.begin_query(IdentityId::system()).expect("query");
		let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
		let flow_id = flows.first().expect("one flow").id;
		drop(query);

		let mut flow_engine = build_flow_engine(&engine);
		{
			let mut txn = engine.begin_command(IdentityId::system()).expect("command");
			let flow = engine
				.catalog()
				.get_flow_dag(&mut Transaction::Command(&mut txn), flow_id)
				.expect("load flow");
			flow_engine.register(&mut txn, flow).expect("register");
			txn.rollback().expect("rollback registration probe");
		}

		let source_objects = {
			let graph = flow_engine.get_dependency_graph();
			let registered = |f: FlowId| f == flow_id;
			let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
			routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
		};

		let computer = SliceComputer::new(engine.clone());
		let committer = spawn_committer(&engine);
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};

		let mut cursor = CommitVersion(0);

		for _ in 0..400 {
			match pull_step(
				&engine,
				&computer,
				&mut flow_engine,
				SliceCursor {
					flow_id,
					source_objects: &source_objects,
					completeness_objects: None,
					cursor,
					lsn: Lsn::new(0),
					released: (CommitVersion(0), Lsn::new(0)),
					durable_cursor: cursor,
					fold_shape: FoldShape::PerSource,
				},
				&config,
			) {
				Some(SliceStep::Commit {
					slice,
					advance_to,
					..
				}) => {
					// An upstream commit grabs a version after the chunk was computed
					// but before the flow output commits, so the flow's own rows land
					// above the window the next slice is pinned to.
					te.command("INSERT app::t [{id: 3, val: 30}]");
					let row_keys: Vec<_> = slice
						.combined
						.iter_sorted()
						.filter(|(k, w)| {
							matches!(KeyTag::of(k), Some(KeyTag::Row))
								&& matches!(w, PendingWrite::Set(_))
						})
						.map(|(k, _)| k.clone())
						.collect();
					assert!(!row_keys.is_empty(), "the slice must have produced view rows");
					let commit_version = commit(&committer, slice);
					assert!(
						commit_version.0 > advance_to.0 + 1,
						"the slice output must commit beyond the read window pinned at chunk_end"
					);

					let mut pinned = DeferredTransaction::new(DeferredParams {
						ctx: system_ctx(),
						version: advance_to,
						pending: Pending::new(),
						query: Some(engine
							.multi()
							.begin_query(engine.multi().generate_transaction_id())
							.unwrap()),
						state_query: Some(engine
							.multi()
							.begin_query(engine.multi().generate_transaction_id())
							.unwrap()),
						catalog: engine.catalog(),
						interceptors: engine.create_interceptors(),
						clock: engine.clock().clone(),
						substrate: flow_engine.substrate().clone(),
						lookup: None,
					});
					for key in &row_keys {
						assert!(
							pinned.get(from_ref(key)).unwrap().pop().flatten().is_some(),
							"a txn pinned below the flow's commit version must read the flow's own rows from the store"
						);
					}
					return;
				}
				Some(SliceStep::Skip {
					advance_to,
					..
				}) => {
					cursor = advance_to;
				}
				None => {
					sleep(Duration::from_milliseconds_const(5).to_std());
				}
			}
		}
		panic!("no slice committed within the budget");
	}

	#[test]
	fn a_flow_never_commits_a_key_it_would_later_read_through_the_pinned_query() {
		// A Query-routed write is read back through the query pinned at the cursor, which never sees the flow's
		// own later commit.
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::t { id: int4, g: int4, ts: datetime } with { time: event(ts) }");
		te.admin("CREATE DEFERRED VIEW app::v { g: int4, total: int8 } \
			 AS { FROM app::t AGGREGATE { total: math::count(id) } BY { g } }");
		te.command(
			r#"INSERT app::t [{id: 1, g: 1, ts: "1970-01-01T00:00:00Z"},
			                   {id: 2, g: 1, ts: "1970-01-01T00:01:00Z"},
			                   {id: 3, g: 2, ts: "1970-01-01T00:02:00Z"}]"#,
		);

		let engine = te.inner().clone();
		let mut query = engine.begin_query(IdentityId::system()).expect("query");
		let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
		let flow_id = flows.first().expect("one flow").id;
		drop(query);

		let mut flow_engine = build_flow_engine(&engine);
		{
			let mut txn = engine.begin_command(IdentityId::system()).expect("command");
			let flow = engine
				.catalog()
				.get_flow_dag(&mut Transaction::Command(&mut txn), flow_id)
				.expect("load flow");
			flow_engine.register(&mut txn, flow).expect("register");
			txn.rollback().expect("rollback registration probe");
		}

		let source_objects = {
			let graph = flow_engine.get_dependency_graph();
			let registered = |f: FlowId| f == flow_id;
			let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
			routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
		};

		let computer = SliceComputer::new(engine.clone());
		let committer = spawn_committer(&engine);
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};

		let mut cursor = CommitVersion(0);
		let mut durable = CommitVersion(0);
		let mut committed_kinds: HashSet<Option<KeyTag>> = HashSet::new();
		let mut stale_reads: HashSet<Option<KeyTag>> = HashSet::new();

		for _ in 0..400 {
			match pull_step(
				&engine,
				&computer,
				&mut flow_engine,
				SliceCursor {
					flow_id,
					source_objects: &source_objects,
					completeness_objects: None,
					cursor,
					lsn: Lsn::new(0),
					released: (CommitVersion(0), Lsn::new(0)),
					durable_cursor: durable,
					fold_shape: FoldShape::PerSource,
				},
				&config,
			) {
				Some(SliceStep::Commit {
					slice,
					advance_to,
					..
				}) => {
					let mut live_keys = Vec::new();
					for (key, write) in slice.combined.iter_sorted() {
						committed_kinds.insert(KeyTag::of(key));
						if read_from(key) == ReadFrom::Query {
							stale_reads.insert(KeyTag::of(key));
						}
						if matches!(write, PendingWrite::Set(_)) {
							live_keys.push(key.clone());
						}
					}
					commit(&committer, slice);
					// Asserted for operator state as well as rows, since both must resolve from the
					// store alone.
					let mut pinned = DeferredTransaction::new(DeferredParams {
						ctx: system_ctx(),
						version: advance_to,
						pending: Pending::new(),
						query: Some(engine
							.multi()
							.begin_query(engine.multi().generate_transaction_id())
							.unwrap()),
						state_query: Some(engine
							.multi()
							.begin_query(engine.multi().generate_transaction_id())
							.unwrap()),
						catalog: engine.catalog(),
						interceptors: engine.create_interceptors(),
						clock: engine.clock().clone(),
						substrate: flow_engine.substrate().clone(),
						lookup: None,
					});
					for key in &live_keys {
						assert!(
							pinned.get(from_ref(key)).unwrap().pop().flatten().is_some(),
							"{:?} must resolve from the store with no pending writes",
							KeyTag::of(key)
						);
					}

					cursor = advance_to;
					durable = advance_to;
				}
				Some(SliceStep::Skip {
					advance_to,
					..
				}) => {
					cursor = advance_to;
				}
				None => {
					if view_row_count(&te, "FROM app::v") == 2 {
						break;
					}
					sleep(Duration::from_milliseconds_const(5).to_std());
				}
			}
		}

		assert_eq!(view_row_count(&te, "FROM app::v"), 2, "the aggregate never materialized its two groups");
		// Without both classes present the routing assertion below would pass vacuously; an
		// aggregate is used because it writes operator state as well as view rows.
		assert!(
			committed_kinds.contains(&Some(KeyTag::OperatorState)),
			"expected the aggregate to commit operator state, saw only {committed_kinds:?}"
		);
		assert!(
			committed_kinds.contains(&Some(KeyTag::Row)),
			"expected the aggregate to commit view rows, saw only {committed_kinds:?}"
		);

		assert!(
			stale_reads.is_empty(),
			"a flow committed keys that it would read back through the version-pinned query: {stale_reads:?}. \
			 Those reads cannot see the flow's own commit, so the flow reads stale state for them"
		);
	}
	#[test]
	fn a_step_whose_operators_emit_nothing_skips_the_commit_until_the_checkpoint_is_due() {
		// A no-output step must skip its commit, yet past the checkpoint lag it must persist one or commit log
		// stalls.
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::t { id: int4, val: int4 }");
		te.admin(
			"CREATE DEFERRED VIEW app::v { id: int4, val: int4 } AS { FROM app::t FILTER { val > 100 } MAP { id, val } }",
		);
		te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}]");
		let inserted = te.inner().done_until();

		let engine = te.inner().clone();
		let mut query = engine.begin_query(IdentityId::system()).expect("query");
		let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
		let flow_id = flows.first().expect("one flow").id;
		drop(query);

		let mut flow_engine = build_flow_engine(&engine);
		{
			let mut txn = engine.begin_command(IdentityId::system()).expect("command");
			let flow = engine
				.catalog()
				.get_flow_dag(&mut Transaction::Command(&mut txn), flow_id)
				.expect("load flow");
			flow_engine.register(&mut txn, flow).expect("register");
			txn.rollback().expect("rollback registration probe");
		}

		let source_objects = {
			let graph = flow_engine.get_dependency_graph();
			let registered = |f: FlowId| f == flow_id;
			let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
			routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
		};

		let computer = SliceComputer::new(engine.clone());
		let far = SliceConfig {
			checkpoint_lag: 10_000,
		};

		let mut cursor = CommitVersion(0);
		for _ in 0..400 {
			if cursor >= inserted {
				break;
			}
			match pull_step(
				&engine,
				&computer,
				&mut flow_engine,
				SliceCursor {
					flow_id,
					source_objects: &source_objects,
					completeness_objects: None,
					cursor,
					lsn: Lsn::new(0),
					released: (CommitVersion(0), Lsn::new(0)),
					durable_cursor: CommitVersion(0),
					fold_shape: FoldShape::PerSource,
				},
				&far,
			) {
				Some(SliceStep::Commit {
					slice,
					..
				}) => panic!(
					"a step with no writes and no view changes committed {} writes with emitted {} \
					 while the checkpoint was not due",
					slice.combined.len(),
					slice.emitted
				),
				Some(SliceStep::Skip {
					advance_to,
					..
				}) => cursor = advance_to,
				None => sleep(Duration::from_milliseconds_const(5).to_std()),
			}
		}
		assert!(cursor >= inserted, "the flow never stepped past the filtered insert at {inserted:?}");

		let due = SliceConfig {
			checkpoint_lag: 0,
		};
		match pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &source_objects,
				completeness_objects: None,
				cursor: CommitVersion(0),
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: CommitVersion(0),
				fold_shape: FoldShape::PerSource,
			},
			&due,
		) {
			Some(SliceStep::Commit {
				slice,
				advance_to,
				..
			}) => {
				assert_eq!(checkpoint_versions(&slice), vec![(flow_id, advance_to)]);
				assert!(slice.combined.is_empty(), "the filtered step must carry only its checkpoint");
			}
			Some(SliceStep::Skip {
				advance_to,
				..
			}) => panic!(
				"a step past the checkpoint lag skipped to {advance_to:?} without persisting its checkpoint"
			),
			None => panic!("the insert was already visible, so the replay from zero must produce a step"),
		}
		assert_eq!(view_row_count(&te, "FROM app::v"), 0);
	}

	fn one_view_flow(te: &TestEngine) -> (FlowId, FlowEngineInner, BTreeSet<ObjectId>) {
		let engine = te.inner().clone();
		let mut query = engine.begin_query(IdentityId::system()).expect("query");
		let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
		let flow_id = flows.first().expect("one flow").id;
		drop(query);

		let mut flow_engine = build_flow_engine(&engine);
		{
			let mut txn = engine.begin_command(IdentityId::system()).expect("command");
			let flow = engine
				.catalog()
				.get_flow_dag(&mut Transaction::Command(&mut txn), flow_id)
				.expect("load flow");
			flow_engine.register(&mut txn, flow).expect("register");
			txn.rollback().expect("rollback registration probe");
		}

		let source_objects = {
			let graph = flow_engine.get_dependency_graph();
			let registered = |f: FlowId| f == flow_id;
			let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
			routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
		};
		(flow_id, flow_engine, source_objects)
	}

	fn three_separate_inserts(te: &TestEngine) -> CommitVersion {
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::t { id: int4, val: int4 }");
		te.admin("CREATE DEFERRED VIEW app::v { id: int4, val: int4 } AS { FROM app::t MAP { id, val } }");
		te.command("INSERT app::t [{id: 1, val: 10}]");
		te.command("INSERT app::t [{id: 2, val: 20}]");
		te.command("INSERT app::t [{id: 3, val: 30}]");
		let inserted = te.inner().current_version().expect("current version");
		for _ in 0..400 {
			let safe = commit_queue(te.inner()).released_through().min(te.inner().done_until());
			if safe >= inserted {
				return inserted;
			}
			sleep(Duration::from_milliseconds_const(5).to_std());
		}
		panic!("the commit log producer never caught up to {inserted:?}");
	}

	#[test]
	fn a_folding_flow_folds_every_pending_source_version_into_one_step() {
		// A folding flow that fell behind must catch up in one step, or it stays one commit per version behind.
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		let inserted = three_separate_inserts(&te);
		let engine = te.inner().clone();
		let (flow_id, mut flow_engine, source_objects) = one_view_flow(&te);

		let computer = SliceComputer::new(engine.clone());
		let committer = spawn_committer(&engine);
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};

		let step = pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &source_objects,
				completeness_objects: None,
				cursor: CommitVersion(0),
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: CommitVersion(0),
				fold_shape: FoldShape::PerSource,
			},
			&config,
		)
		.expect("the inserts are visible, so the flow must step");

		match step {
			SliceStep::Commit {
				slice,
				advance_to,
				more,
				..
			} => {
				assert!(!more, "the fold consumed the whole batch, so nothing must be left over");
				assert!(
					advance_to >= inserted,
					"the folded step must advance past the last insert, got {advance_to:?} for {inserted:?}"
				);
				commit(&committer, slice);
				assert_eq!(
					view_row_count(&te, "FROM app::v"),
					3,
					"all three source versions must materialize in the single folded step"
				);
			}
			SliceStep::Skip {
				advance_to,
				..
			} => panic!("the inserts must produce view rows, not a skip to {advance_to:?}"),
		}
	}

	#[test]
	fn a_folding_flow_with_two_sources_folds_every_pending_source_version_into_one_step() {
		// Only routing may make a flow commit per version, or an append is capped at one per version.
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		three_separate_inserts(&te);
		let engine = te.inner().clone();
		let (flow_id, mut flow_engine, source_objects) = one_view_flow(&te);
		let mut merging = source_objects.clone();
		merging.insert(ObjectId::Table(TableId(u64::MAX)));
		assert_eq!(
			merging.len(),
			2,
			"the second source must widen the set, otherwise this repeats the fold test"
		);

		let computer = SliceComputer::new(engine.clone());
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};

		let step = pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &merging,
				completeness_objects: None,
				cursor: CommitVersion(0),
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: CommitVersion(0),
				fold_shape: FoldShape::PerSource,
			},
			&config,
		)
		.expect("the inserts are visible, so the flow must step");

		match step {
			SliceStep::Commit {
				more,
				..
			} => assert!(!more, "a folding flow must take the whole batch even with two sources"),
			SliceStep::Skip {
				advance_to,
				..
			} => panic!("the first insert must produce view rows, not a skip to {advance_to:?}"),
		}
	}

	fn spawn_observed_committer(engine: &StandardEngine) -> (CommitterHandle, FlowMaterialization) {
		let materialization = FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new());
		let committer = Committer::new(
			engine.clone(),
			FlowPositionTracker::new(),
			materialization.clone(),
			engine.operator_state(),
		);
		let handle =
			engine.spawner().spawn_flow("slice-test-observed-committer", CommitterActor::new(committer));
		(handle, materialization)
	}

	fn settled_step(te: &TestEngine) -> SliceStep {
		let engine = te.inner().clone();
		let written = engine.current_version().expect("current version");
		let mut caught_up = false;
		for _ in 0..400 {
			if commit_queue(&engine).released_through().min(engine.done_until()) >= written {
				caught_up = true;
				break;
			}
			sleep(Duration::from_milliseconds_const(5).to_std());
		}
		assert!(caught_up, "the commit log producer never caught up to {written:?}");
		let (flow_id, mut flow_engine, source_objects) = one_view_flow(te);
		let computer = SliceComputer::new(engine.clone());
		pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &source_objects,
				completeness_objects: None,
				cursor: CommitVersion(0),
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: CommitVersion(0),
				fold_shape: FoldShape::PerSource,
			},
			&SliceConfig {
				checkpoint_lag: 10_000,
			},
		)
		.expect("the write is visible, so the flow must step")
	}

	#[test]
	fn a_step_that_writes_view_rows_commits_and_advances_the_materialized_through() {
		// Readers of the view wait on the output watermark; a commit of view rows that does not move it leaves
		// them waiting for rows that are already stored.
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::t { id: int4, val: int4 }");
		te.admin("CREATE DEFERRED VIEW app::v { id: int4, val: int4 } AS { FROM app::t MAP { id, val } }");
		te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}]");
		let (committer, materialization) = spawn_observed_committer(te.inner());

		let SliceStep::Commit {
			slice,
			..
		} = settled_step(&te)
		else {
			panic!("a step that writes view rows must commit them")
		};
		assert!(slice.combined.rows_ordered().next().is_some(), "the step must carry the view rows it wrote");
		let version = commit(&committer, slice);

		assert_eq!(materialization.materialized_through(), version);
		assert_eq!(view_row_count(&te, "FROM app::v"), 2);
	}

	#[test]
	fn a_step_that_writes_only_operator_state_still_commits() {
		// State an operator wrote is what its next step reads; skipping the commit because nothing reached the
		// view loses that state, and the next step computes from what was there before.
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::t { id: int4, g: int4 }");
		te.admin(
			"CREATE DEFERRED VIEW app::v { g: int4, n: int8 } AS { FROM app::t | aggregate { n: math::count(id) } by { g } | filter { n > 1000 } }",
		);
		te.command("INSERT app::t [{id: 1, g: 1}, {id: 2, g: 1}]");

		let SliceStep::Commit {
			slice,
			..
		} = settled_step(&te)
		else {
			panic!("a step that wrote operator state skipped its commit")
		};
		assert!(
			slice.combined.rows_ordered().next().is_none(),
			"the filter drops every aggregate row, so the step must carry no view row"
		);
		assert!(!slice.combined.is_empty(), "the aggregate's state must ride on the commit");
	}

	#[test]
	fn a_ringbuffer_step_whose_capacity_skips_rows_commits_only_the_rows_that_fit() {
		// Rows that never fit are announced but never written; the step must still commit the rows that do
		// fit, and none of the skipped ones may reach the view.
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::t { id: int4, val: int4 }");
		te.admin(
			"CREATE DEFERRED RINGBUFFER VIEW app::v { id: int4, val: int4 } WITH { capacity: 2 } AS { FROM app::t MAP { id, val } }",
		);
		te.command(
			"INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}, {id: 3, val: 30}, {id: 4, val: 40}, {id: 5, val: 50}]",
		);
		let (committer, materialization) = spawn_observed_committer(te.inner());

		let SliceStep::Commit {
			slice,
			..
		} = settled_step(&te)
		else {
			panic!("a step that stored the rows that fit skipped its commit")
		};
		let version = commit(&committer, slice);

		assert_eq!(materialization.materialized_through(), version);
		assert_eq!(view_row_count(&te, "FROM app::v"), 2);
		assert_eq!(view_row_count(&te, "FROM app::v FILTER { id > 3 }"), 2, "only the two newest rows fit");
	}

	#[test]
	fn two_flows_reading_one_backlog_entry_share_its_decoded_columns() {
		// Flow actors lift the backlog's shared commit, so lifting a copy of it would decode it once per flow.
		let te = TestEngine::builder().with_commit_queue().build();
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::t { id: int4, val: int4 }");
		te.admin("CREATE TABLE app::u { id: int4, label: utf8 }");
		let before = te.inner().current_version().expect("current version");
		te.command("INSERT app::t [{id: 1, val: 10}]; INSERT app::u [{id: 2, label: 'b'}]");
		let inserted = te.inner().current_version().expect("current version");
		for _ in 0..400 {
			if commit_queue(te.inner()).released_through().min(te.inner().done_until()) >= inserted {
				break;
			}
			sleep(Duration::from_milliseconds_const(5).to_std());
		}
		let engine = te.inner().clone();
		let CommitPull::Hit {
			entries,
			..
		} = commit_queue(&engine).pull(before, inserted, ByteSize::from_bytes(u64::MAX))
		else {
			panic!("the commit queue must still hold the commits after {before:?}");
		};
		let commit = entries
			.into_iter()
			.find(|entry| entry_changed_objects(entry).len() == 2)
			.expect("one commit writes both tables");
		let objects: Vec<ObjectId> = entry_changed_objects(&commit).iter().copied().collect();
		let (t, u) = (objects[0], objects[1]);

		let first = collect_flow_changes(&engine, &[&*commit], &BTreeSet::from([t]), None)
			.expect("first flow lift");
		let second = collect_flow_changes(&engine, &[&*commit], &BTreeSet::from([t, u]), None)
			.expect("second flow lift");

		let columns_of = |changes: &[Change]| {
			let change = changes
				.iter()
				.find(|change| change.origin == ChangeOrigin::Object(t))
				.expect("the lift holds the change of t");
			change.diffs
				.iter()
				.flat_map(|diff| match diff {
					Diff::Insert {
						post,
						..
					} => post.columns().to_vec(),
					other => panic!("only inserts were committed, got {other:?}"),
				})
				.collect::<Vec<_>>()
		};
		let (a, b) = (columns_of(&first), columns_of(&second));
		assert!(!a.is_empty(), "precondition: t's change carries columns");
		assert_eq!(a.len(), b.len());
		assert!(a.iter().zip(b.iter()).all(|(a, b)| Arc::ptr_eq(a, b)), "the second flow decoded t again");
	}

	const PRODUCER: ObjectId = ObjectId::View(ViewId(9));

	fn producer_fed_flow(engine: &StandardEngine) -> (FlowId, FlowEngineInner) {
		// One source fed by a producer view's published watermark, so an empty pull still has a hold to check.
		let mut flow_engine = build_flow_engine(engine);
		let flow = FlowId(1);
		let mut builder = FlowDag::builder(flow);
		builder.add_node(FlowNode::new(
			OperatorId(1),
			OperatorDef::SourceView {
				view: ViewId(9),
			},
		));
		builder.add_node(FlowNode::new(
			OperatorId(3),
			OperatorDef::SinkTableView {
				view: ViewId(3),
			},
		));
		builder.add_edge(FlowEdge::new(1, builder.id(), OperatorId(1), OperatorId(3))).unwrap();
		flow_engine.register_flow_dag(builder.build());
		flow_engine.add_source(flow, OperatorId(1), PRODUCER);
		flow_engine.add_sink(flow, OperatorId(3), ObjectId::View(ViewId(3)));
		(flow, flow_engine)
	}

	fn empty_pull(
		computer: &SliceComputer,
		flow_engine: &mut FlowEngineInner,
		flow: FlowId,
		from: CommitVersion,
		advance_to: CommitVersion,
		config: &SliceConfig,
		hold_cache: &mut Option<HoldCache>,
	) -> SliceStep {
		let sources = BTreeSet::new();
		computer.compute_pulled(
			flow_engine,
			&[],
			SliceCursor {
				flow_id: flow,
				source_objects: &sources,
				completeness_objects: None,
				cursor: from,
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: CommitVersion(4),
				fold_shape: FoldShape::PerSource,
			},
			advance_to,
			false,
			config,
			hold_cache,
		)
		.expect("empty pull")
	}

	const OWED_SEAL_SPAN_MS: i64 = 1_000;
	const OWED_ROW_MS: i64 = 10_000;

	type OwedSeal = (TestEngine, SliceComputer, FlowEngineInner, FlowId, Arc<std::sync::atomic::AtomicUsize>);

	fn owed_seal_after_skip() -> (OwedSeal, OutputWatermarkHolds) {
		// The watermark must pass the armed seal timer through an empty pull, otherwise nothing is owed.
		use std::sync::atomic::{AtomicUsize, Ordering};

		use reifydb_codec::key::encoded::EncodedKey;
		use reifydb_core::{
			common::ChangeVersion,
			interface::{change::Change, flow::OperatorCapability},
			state::timer::TimerKind,
			value::batch::empty_batch,
		};
		use reifydb_flow_async::{
			operator::{HostOperator, TimedOutput, host::HostContext},
			timer::Timer,
		};
		use reifydb_value::error::ValueError;

		struct SealsLater {
			fired: Arc<AtomicUsize>,
		}

		impl HostOperator for SealsLater {
			fn id(&self) -> OperatorId {
				OperatorId(1)
			}

			fn capabilities(&self) -> &[OperatorCapability] {
				OperatorCapability::STANDARD
			}

			fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
				host.arm_timer(
					at_millis(OWED_ROW_MS + OWED_SEAL_SPAN_MS + 1),
					TimerKind::Seal,
					&EncodedKey::new([1u8]),
				)?;
				Ok(Change::from_flow(
					OperatorId(1),
					change.version,
					Vec::<Diff>::new(),
					change.changed_at,
				))
			}

			fn on_timer(
				&mut self,
				_host: &mut dyn HostContext,
				_timer: Timer,
			) -> Result<Option<TimedOutput>, ValueError> {
				self.fired.fetch_add(1, Ordering::SeqCst);
				Ok(None)
			}

			fn seal_span(&self) -> Option<Duration> {
				Some(Duration::from_milliseconds_const(OWED_SEAL_SPAN_MS))
			}
		}

		let te = TestEngine::builder().with_commit_queue().build();
		let engine = te.inner().clone();
		let (flow, mut flow_engine) = producer_fed_flow(&engine);
		let fired = Arc::new(AtomicUsize::new(0));
		flow_engine.insert_operator(
			flow,
			OperatorId(1),
			Box::new(SealsLater {
				fired: Arc::clone(&fired),
			}),
		);

		let mut arming = seeding_txn(&engine, &flow_engine, CommitVersion(5));
		let input = Change::from_object(
			PRODUCER,
			ChangeVersion::from(CommitVersion(5)),
			vec![Diff::insert(empty_batch())],
			at_millis(0),
		);
		flow_engine.process(&mut arming, vec![input], flow).unwrap();
		persist(&engine.operator_state(), &arming.take_pending());

		let computer = SliceComputer::new(engine.clone());
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};
		let mut hold_cache = None;
		flow_engine.substrate().output_watermarks.publish(PRODUCER, at_millis(40_000), CommitVersion(6));
		let step = empty_pull(
			&computer,
			&mut flow_engine,
			flow,
			CommitVersion(6),
			CommitVersion(7),
			&config,
			&mut hold_cache,
		);
		let holds = match step {
			SliceStep::Skip {
				holds,
				..
			} => holds,
			SliceStep::Commit {
				holds,
				..
			} => holds,
		};
		((te, computer, flow_engine, flow, fired), holds)
	}

	#[test]
	fn a_skip_step_never_publishes_a_hold_past_a_row_it_still_owes() {
		// A hold past an unfired seal timer lets the reader seal first, so the owed row is dropped as late.
		use std::sync::atomic::Ordering;

		let ((_te, _computer, _flow_engine, _flow, fired), holds) = owed_seal_after_skip();
		assert_eq!(holds.len(), 1, "precondition: the flow has one sink, so the step must hold one watermark");

		let owed = fired.load(Ordering::SeqCst) == 0;
		assert!(
			!owed || holds[0].output_watermark <= at_millis(OWED_ROW_MS),
			"the step published complete through {} ms while the seal timer of the row at {OWED_ROW_MS} ms \
			 has not fired, so a reader may seal past a row this flow still owes",
			holds[0].output_watermark.to_millis()
		);
	}

	#[test]
	fn a_tick_that_fires_the_owed_seal_timer_hands_back_the_lifted_hold() {
		// A cap that the firing tick does not lift pins every reader of an idle flow at the owed row.
		use std::sync::atomic::Ordering;

		let ((_te, computer, mut flow_engine, flow, fired), _) = owed_seal_after_skip();
		flow_engine.accept_source_watermarks(false);

		let (_, _, lifted) = computer.tick(&mut flow_engine, flow, CommitVersion(7)).unwrap();

		assert_eq!(fired.load(Ordering::SeqCst), 1, "precondition: the tick must fire the owed seal timer");
		assert_eq!(
			lifted,
			vec![OutputWatermarkHold {
				object: ObjectId::View(ViewId(3)),
				output_watermark: at_millis(40_000 - OWED_SEAL_SPAN_MS),
			}],
			"once the owed timer fired, the tick must hand back the full hold, otherwise it stays capped"
		);
	}

	#[test]
	fn a_tick_fires_the_timer_a_skip_step_left_due() {
		// A skip step fires no timer, so the next tick must, otherwise an idle flow never fires it.
		use std::sync::atomic::{AtomicUsize, Ordering};

		use reifydb_codec::key::encoded::EncodedKey;
		use reifydb_core::{
			common::ChangeVersion,
			interface::{change::Change, flow::OperatorCapability},
			state::timer::{TimerKind, TimerStore},
			value::batch::empty_batch,
		};
		use reifydb_flow_async::{
			operator::{HostOperator, TimedOutput, host::HostContext},
			timer::Timer,
		};
		use reifydb_value::error::ValueError;

		struct ArmsThenCounts {
			fired: Arc<AtomicUsize>,
		}

		impl HostOperator for ArmsThenCounts {
			fn id(&self) -> OperatorId {
				OperatorId(1)
			}

			fn capabilities(&self) -> &[OperatorCapability] {
				OperatorCapability::STANDARD
			}

			fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
				host.arm_timer(at_millis(10_000), TimerKind::Seal, &EncodedKey::new([1u8]))?;
				Ok(Change::from_flow(
					OperatorId(1),
					change.version,
					Vec::<Diff>::new(),
					change.changed_at,
				))
			}

			fn on_timer(
				&mut self,
				_host: &mut dyn HostContext,
				_timer: Timer,
			) -> Result<Option<TimedOutput>, ValueError> {
				self.fired.fetch_add(1, Ordering::SeqCst);
				Ok(None)
			}
		}

		let te = TestEngine::builder().with_commit_queue().build();
		let engine = te.inner().clone();
		let (flow, mut flow_engine) = producer_fed_flow(&engine);
		let fired = Arc::new(AtomicUsize::new(0));
		flow_engine.insert_operator(
			flow,
			OperatorId(1),
			Box::new(ArmsThenCounts {
				fired: Arc::clone(&fired),
			}),
		);

		let mut arming = seeding_txn(&engine, &flow_engine, CommitVersion(5));
		let input = Change::from_object(
			PRODUCER,
			ChangeVersion::from(CommitVersion(5)),
			vec![Diff::insert(empty_batch())],
			at_millis(0),
		);
		flow_engine.process(&mut arming, vec![input], flow).unwrap();
		persist(&engine.operator_state(), &arming.take_pending());
		assert_eq!(
			fired.load(Ordering::SeqCst),
			0,
			"precondition: the timer must stay armed while the flow watermark is below its due time"
		);

		let computer = SliceComputer::new(engine.clone());
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};
		let mut hold_cache = None;
		flow_engine.substrate().output_watermarks.publish(PRODUCER, at_millis(40_000), CommitVersion(6));
		let step = empty_pull(
			&computer,
			&mut flow_engine,
			flow,
			CommitVersion(6),
			CommitVersion(7),
			&config,
			&mut hold_cache,
		);
		match step {
			SliceStep::Skip {
				holds,
				..
			} => assert_eq!(
				holds,
				vec![OutputWatermarkHold {
					object: ObjectId::View(ViewId(3)),
					output_watermark: at_millis(9_999)
				}],
				"precondition: the skip step must fold the producer watermark past the timer's due time, and \
				 hold its output below that still unfired timer"
			),
			SliceStep::Commit {
				..
			} => panic!("precondition: an empty pull below the checkpoint lag must skip"),
		}

		assert_eq!(
			fired.load(Ordering::SeqCst),
			0,
			"precondition: the skip step itself must leave the due timer armed, so the firing is the tick's doing"
		);
		flow_engine.accept_source_watermarks(false);

		computer.tick(&mut flow_engine, flow, CommitVersion(7)).unwrap();

		assert_eq!(
			fired.load(Ordering::SeqCst),
			1,
			"a tick must fire the timer a skip step left due, otherwise it waits for the next input row"
		);
	}

	#[test]
	fn a_output_watermark_that_turns_visible_only_because_the_pull_passed_it_still_reaches_the_fold() {
		// An output watermark that only moves in memory must still reach storage with the next checkpoint,
		// never on its own commit.
		let te = TestEngine::builder().with_commit_queue().build();
		let engine = te.inner().clone();
		let (flow, mut flow_engine) = producer_fed_flow(&engine);
		let computer = SliceComputer::new(engine.clone());
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};
		let mut hold_cache = None;
		flow_engine.substrate().output_watermarks.publish(PRODUCER, at_millis(40_000), CommitVersion(6));

		let first = empty_pull(
			&computer,
			&mut flow_engine,
			flow,
			CommitVersion(4),
			CommitVersion(6),
			&config,
			&mut hold_cache,
		);
		assert!(
			matches!(first, SliceStep::Skip { .. }),
			"precondition: a withheld output watermark folds nothing"
		);
		assert!(hold_cache.is_some(), "precondition: the skipped hold check must be cached");

		let second = empty_pull(
			&computer,
			&mut flow_engine,
			flow,
			CommitVersion(6),
			CommitVersion(7),
			&config,
			&mut hold_cache,
		);
		assert!(
			matches!(second, SliceStep::Skip { .. }),
			"an output-watermark-only advance must not cost a commit of its own"
		);
		flow_engine.accept_source_watermarks(false);

		let third = empty_pull(
			&computer,
			&mut flow_engine,
			flow,
			CommitVersion(7),
			CommitVersion(4 + 10_001),
			&config,
			&mut hold_cache,
		);
		match third {
			SliceStep::Commit {
				slice,
				..
			} => assert!(
				slice.combined.iter_sorted().next().is_some(),
				"the output watermark the producer advanced must ride with the next checkpoint"
			),
			SliceStep::Skip {
				..
			} => panic!("a due checkpoint must commit"),
		}
	}

	#[test]
	fn a_cached_hold_check_never_hides_a_due_checkpoint() {
		// Without the checkpoint check ahead of the cache an idle flow never moves its durable cursor.
		let te = TestEngine::builder().with_commit_queue().build();
		let engine = te.inner().clone();
		let (flow, mut flow_engine) = producer_fed_flow(&engine);
		let computer = SliceComputer::new(engine.clone());
		let config = SliceConfig {
			checkpoint_lag: 10,
		};
		let mut hold_cache = None;

		let first = empty_pull(
			&computer,
			&mut flow_engine,
			flow,
			CommitVersion(4),
			CommitVersion(6),
			&config,
			&mut hold_cache,
		);
		assert!(matches!(first, SliceStep::Skip { .. }), "precondition: within the lag nothing commits");
		assert!(hold_cache.is_some(), "precondition: the skipped hold check must be cached");

		match empty_pull(
			&computer,
			&mut flow_engine,
			flow,
			CommitVersion(6),
			CommitVersion(20),
			&config,
			&mut hold_cache,
		) {
			SliceStep::Commit {
				slice,
				..
			} => assert_eq!(checkpoint_versions(&slice), vec![(flow, CommitVersion(20))]),
			SliceStep::Skip {
				..
			} => panic!("the cached hold check skipped a checkpoint past the lag"),
		}
	}

	#[test]
	fn an_empty_pull_with_unchanged_output_watermarks_reuses_the_cached_holds() {
		// A sentinel hold proves the cached result was returned instead of rebuilding the hold check.
		let te = TestEngine::builder().with_commit_queue().build();
		let engine = te.inner().clone();
		let (flow, mut flow_engine) = producer_fed_flow(&engine);
		let computer = SliceComputer::new(engine.clone());
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};
		let sentinel = OutputWatermarkHold {
			object: ObjectId::View(ViewId(3)),
			output_watermark: at_millis(12_345),
		};
		let mut hold_cache = Some(HoldCache {
			published_watermarks: flow_engine.published_watermarks(flow, CommitVersion(7)),
			holds: vec![sentinel],
		});

		match empty_pull(
			&computer,
			&mut flow_engine,
			flow,
			CommitVersion(6),
			CommitVersion(7),
			&config,
			&mut hold_cache,
		) {
			SliceStep::Skip {
				holds,
				..
			} => assert_eq!(
				holds,
				vec![sentinel],
				"unchanged output watermarks must reuse the cached holds"
			),
			SliceStep::Commit {
				..
			} => panic!(
				"an empty pull with unchanged output watermarks and no checkpoint due must not commit"
			),
		}
	}

	#[derive(Default)]
	struct InputAge {
		flow_id: Option<u64>,
		age_us: Option<u64>,
	}

	impl Visit for InputAge {
		fn record_u64(&mut self, field: &Field, value: u64) {
			match field.name() {
				"flow_id" => self.flow_id = Some(value),
				"age_us" => self.age_us = Some(value),
				_ => {}
			}
		}

		fn record_debug(&mut self, _field: &Field, _value: &dyn Debug) {}
	}

	type AgesByThread = Vec<(ThreadId, Option<u64>, Option<u64>)>;

	#[derive(Default)]
	struct MarkerSpan {
		flow_id: Option<u64>,
		view_id: Option<u64>,
		micros: Option<u64>,
	}

	impl Visit for MarkerSpan {
		fn record_u64(&mut self, field: &Field, value: u64) {
			match field.name() {
				"flow_id" => self.flow_id = Some(value),
				"view_id" => self.view_id = Some(value),
				"hop_us" | "elapsed_us" => self.micros = Some(value),
				_ => {}
			}
		}

		fn record_debug(&mut self, _field: &Field, _value: &dyn Debug) {}
	}

	type MarkerSpanSeen = (&'static str, Option<u64>, Option<u64>, Option<u64>);

	type MarkerSpansByThread = Vec<(ThreadId, MarkerSpanSeen)>;

	#[derive(Clone, Default)]
	struct InputAges {
		seen: Arc<Mutex<AgesByThread>>,
		marker_spans: Arc<Mutex<MarkerSpansByThread>>,
	}

	impl InputAges {
		fn seen(&self) -> Vec<(Option<u64>, Option<u64>)> {
			// Every test shares the recorder, so a test must read only the spans its own thread opened.
			let thread = current().id();
			self.seen
				.lock()
				.unwrap()
				.iter()
				.filter(|(by, ..)| *by == thread)
				.map(|(_, flow, age)| (*flow, *age))
				.collect()
		}

		fn marker_spans(&self) -> Vec<MarkerSpanSeen> {
			// The recorder is shared too for these spans, so only this thread's records may be read.
			let thread = current().id();
			self.marker_spans
				.lock()
				.unwrap()
				.iter()
				.filter(|(by, _)| *by == thread)
				.map(|(_, seen)| *seen)
				.collect()
		}
	}

	impl Subscriber for InputAges {
		fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
			true
		}

		fn new_span(&self, attrs: &Attributes<'_>) -> Id {
			// Every other span on the slice path opens here too, so only the input age may be kept.
			if attrs.metadata().name() == "flow::slice::input_age" {
				let mut age = InputAge::default();
				attrs.record(&mut age);
				self.seen.lock().unwrap().push((current().id(), age.flow_id, age.age_us));
			}
			let name = attrs.metadata().name();
			if name.starts_with("flow::marker::") {
				let mut span = MarkerSpan::default();
				attrs.record(&mut span);
				self.marker_spans
					.lock()
					.unwrap()
					.push((current().id(), (name, span.flow_id, span.view_id, span.micros)));
			}
			Id::from_u64(1)
		}

		fn record(&self, _span: &Id, _values: &Record<'_>) {}

		fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

		fn event(&self, _event: &Event<'_>) {}

		fn enter(&self, _span: &Id) {}

		fn exit(&self, _span: &Id) {}
	}

	fn input_ages() -> &'static InputAges {
		// A recorder scoped to one thread can be switched off by a test on another, so it must be global.
		static RECORDER: OnceLock<InputAges> = OnceLock::new();
		RECORDER.get_or_init(|| {
			let ages = InputAges::default();
			set_global_default(ages.clone()).expect("no other recorder may be installed in this binary");
			ages
		})
	}

	fn marked_at(markers: &MarkerMap, version: CommitVersion, committed_at: Instant) {
		markers.insert(
			version,
			MarkerEntry {
				committed_at: committed_at.clone(),
				writer: Some(Marker {
					id: version,
					t0s: Arc::from([committed_at]),
				}),
				by_view: BTreeMap::new(),
			},
		);
	}

	fn step_with_markers(te: &TestEngine, markers: MarkerMap) -> FlowId {
		let engine = te.inner().clone();
		let (flow_id, mut flow_engine, source_objects) = one_view_flow(te);
		let computer = SliceComputer::new(engine.clone()).with_markers(Some(markers));
		pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &source_objects,
				completeness_objects: None,
				cursor: CommitVersion(0),
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: CommitVersion(0),
				fold_shape: FoldShape::PerSource,
			},
			&SliceConfig {
				checkpoint_lag: 10_000,
			},
		)
		.expect("the inserts are visible, so the flow must step");
		flow_id
	}

	#[test]
	fn a_change_read_after_its_parent_commit_reports_its_age_under_the_reading_flow() {
		// The age must run from the parent commit stamp to the read, otherwise a late read stays invisible.
		let ages = input_ages();
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		let inserted = three_separate_inserts(&te);
		let markers = MarkerMap::new();
		marked_at(&markers, inserted, te.inner().clock().instant());
		te.mock_clock().advance_millis(250);

		let flow_id = step_with_markers(&te, markers);

		assert_eq!(ages.seen(), vec![(Some(flow_id.0), Some(250_000))]);
	}

	#[test]
	fn the_input_age_counts_from_the_newest_parent_commit_in_the_slice() {
		// The hop starts at the newest parent, so an age from the oldest one could never be compared to it.
		let ages = input_ages();
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		let inserted = three_separate_inserts(&te);
		let markers = MarkerMap::new();
		marked_at(&markers, CommitVersion(inserted.0 - 1), te.inner().clock().instant());
		te.mock_clock().advance_millis(100);
		marked_at(&markers, inserted, te.inner().clock().instant());
		te.mock_clock().advance_millis(150);

		let flow_id = step_with_markers(&te, markers);

		assert_eq!(ages.seen(), vec![(Some(flow_id.0), Some(150_000))]);
	}

	#[test]
	fn a_slice_that_reads_no_marked_change_reports_no_input_age() {
		// An age for an unmarked slice has no parent stamp to count from and would only add noise.
		let ages = input_ages();
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		three_separate_inserts(&te);
		te.mock_clock().advance_millis(250);

		step_with_markers(&te, MarkerMap::new());

		assert!(ages.seen().is_empty(), "a slice without input markers must not report an age");
	}

	fn marked_slice(te: &TestEngine, markers: MarkerMap) -> (FlowId, FlowSlice) {
		let engine = te.inner().clone();
		let (flow_id, mut flow_engine, source_objects) = one_view_flow(te);
		let computer = SliceComputer::new(engine.clone()).with_markers(Some(markers));
		let step = pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &source_objects,
				completeness_objects: None,
				cursor: CommitVersion(0),
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: CommitVersion(0),
				fold_shape: FoldShape::PerSource,
			},
			&SliceConfig {
				checkpoint_lag: 10_000,
			},
		)
		.expect("the inserts are visible, so the flow must step");
		match step {
			SliceStep::Commit {
				slice,
				..
			} => (flow_id, slice),
			SliceStep::Skip {
				advance_to,
				..
			} => panic!("the inserts must produce view rows, not a skip to {advance_to:?}"),
		}
	}

	fn read_250ms_after_the_parent_then_stamped_80ms_later(
		te: &TestEngine,
		plane: &MarkerPlane,
	) -> (FlowId, FlowSlice, CommitVersion) {
		let inserted = three_separate_inserts(te);
		marked_at(plane.map(), inserted, te.inner().clock().instant());
		te.mock_clock().advance_millis(250);
		let (flow_id, slice) = marked_slice(te, plane.map().clone());
		te.mock_clock().advance_millis(80);
		let view_commit = CommitVersion(inserted.0 + 1_000);
		plane.map().insert(
			view_commit,
			MarkerEntry {
				committed_at: te.inner().clock().instant(),
				writer: None,
				by_view: BTreeMap::new(),
			},
		);
		(flow_id, slice, view_commit)
	}

	#[test]
	fn a_recorded_sample_reports_its_hop_and_its_read_to_commit_time_under_flow_and_view() {
		// Both spans must come from the stamps the sample used, otherwise they cannot explain a slow hop.
		let ages = input_ages();
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		let ioc = IocContainer::new();
		let plane = MarkerPlane::register(&ioc);
		let (flow_id, slice, view_commit) = read_250ms_after_the_parent_then_stamped_80ms_later(&te, &plane);
		let view = slice.written_views.first().expect("the slice must have written its view").view;

		plane.record(view_commit, &slice);

		assert_eq!(
			ages.marker_spans(),
			vec![
				("flow::marker::hop", Some(flow_id.0), Some(view.0), Some(330_000)),
				("flow::marker::read_to_commit", Some(flow_id.0), Some(view.0), Some(80_000)),
			]
		);
		let recorded = ioc.resolve::<Arc<dyn LatencyReader>>().expect("the plane registers its reader").take();
		assert_eq!(recorded.len(), 1, "exactly the written view must have a sample");
		assert_eq!(
			recorded[0].hop_p100.to_std().as_micros(),
			330_000,
			"the hop span must carry the very value the latency view records"
		);
	}

	#[test]
	fn a_fused_member_reports_a_zero_hop_and_still_its_read_to_commit_time() {
		// A fused member has no hop of its own, so a span that invents one would contradict the latency view.
		let ages = input_ages();
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		let plane = MarkerPlane::register(&IocContainer::new());
		let (flow_id, mut slice, view_commit) =
			read_250ms_after_the_parent_then_stamped_80ms_later(&te, &plane);
		let written = slice.written_views.first_mut().expect("the slice must have written its view");
		written.fused_member = true;
		let view = written.view;

		plane.record(view_commit, &slice);

		assert_eq!(
			ages.marker_spans(),
			vec![
				("flow::marker::hop", Some(flow_id.0), Some(view.0), Some(0)),
				("flow::marker::read_to_commit", Some(flow_id.0), Some(view.0), Some(80_000)),
			]
		);
	}

	#[test]
	fn a_slice_that_wrote_no_view_reports_no_marker_span() {
		// No sample is recorded for such a slice, so a span for it would count a hop that never existed.
		let ages = input_ages();
		let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
		let plane = MarkerPlane::register(&IocContainer::new());
		let (_, mut slice, view_commit) = read_250ms_after_the_parent_then_stamped_80ms_later(&te, &plane);
		slice.written_views.clear();

		plane.record(view_commit, &slice);

		assert!(ages.marker_spans().is_empty(), "a slice without a written view must report no marker span");
	}
}
