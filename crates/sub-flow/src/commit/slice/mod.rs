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
		flow_engine.record_reads(&mut txn);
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
		flow_engine.record_reads(&mut txn);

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
		flow_engine.record_reads(&mut txn);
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
mod tests;
