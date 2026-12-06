// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap, HashSet},
	iter::once,
	num::NonZeroU64,
	sync::Arc,
};

use arrow_array::{Array, RecordBatch, TimestampNanosecondArray};
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	actors::pending::Pending,
	common::{ChangeVersion, CommitVersion, SourceVersion},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			flow::{FlowId, OperatorId},
			id::object::ViewId,
			object::ObjectId,
		},
		change::{Change, Diff},
		operator::FlowCheckpoint,
		store::WalkStep,
	},
	internal_err,
	key::{
		ringbuffer::RingBufferMetadataKey,
		row::{
			RowKey,
			partitioned::PartitionedRowKey,
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
};
use reifydb_engine::{backfill::run, engine::StandardEngine, lift::entry_changed_objects};
use reifydb_flow::txn::FlowBatch;
use reifydb_flow_async::{
	engine::{FlowEngineInner, output_watermark_hold::OutputWatermarkHolds},
	operator::InputOrder,
	transaction::{DeferredParams, FlowTransaction, deferred::DeferredTransaction},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction::{
	multi::{RangeScope, lease::VersionLeaseGuard},
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	value::{
		identity::IdentityId,
		system_columns::{SystemColumn, require_updated_at, system_column},
	},
};
use reifydb_wal::lsn::Lsn;
use rustc_hash::FxHashSet;
use smallvec::smallvec;

use crate::{
	commit::{committer::FlowSlice, merge::StreamRead, slice::process_unit},
	progress::tracker::FlowUpstreams,
};

pub(crate) struct Snapshot {
	pub(crate) version: CommitVersion,
	pub(crate) lsn: Lsn,
	pub(crate) lease: VersionLeaseGuard,
	pub(crate) cuts: HashMap<FlowId, UpstreamCut>,
}

#[derive(Clone, Copy)]
pub(crate) struct UpstreamCut {
	pub(crate) read_to: CommitVersion,
	pub(crate) at: Option<CommitVersion>,
}

pub(crate) fn backfill_reads(
	flow: &FlowDag,
	flow_engine: &FlowEngineInner,
	snapshot: &Snapshot,
	upstreams: &FlowUpstreams,
) -> Vec<(CommitVersion, Vec<ObjectId>)> {
	let mut reads: Vec<(CommitVersion, Vec<ObjectId>)> = Vec::new();
	for source in feed_order(flow, flow_engine) {
		let at = read_at(source, snapshot, upstreams);
		match reads.last_mut() {
			Some((last, sources)) if *last == at => sources.push(source),
			_ => reads.push((at, vec![source])),
		}
	}
	reads
}

fn read_at(source: ObjectId, snapshot: &Snapshot, upstreams: &FlowUpstreams) -> CommitVersion {
	if !matches!(source, ObjectId::View(_)) {
		return snapshot.version;
	}
	upstreams
		.iter()
		.find(|(_, produced)| produced.contains(&source))
		.and_then(|(producer, _)| snapshot.cuts.get(producer))
		.and_then(|cut| cut.at)
		.unwrap_or(snapshot.version)
}

fn lookup_right_inputs(flow: &FlowDag) -> HashSet<OperatorId> {
	flow.get_operator_ids()
		.filter_map(|id| flow.get_operator(&id))
		.filter(|node| matches!(node.ty, OperatorDef::Lookup { .. }))
		.filter_map(|node| node.inputs.get(1).copied())
		.collect()
}

fn feed_order(flow: &FlowDag, flow_engine: &FlowEngineInner) -> Vec<ObjectId> {
	let mut upstream: HashMap<OperatorId, BTreeSet<ObjectId>> = HashMap::new();
	let mut after: BTreeMap<ObjectId, BTreeSet<ObjectId>> = BTreeMap::new();
	let mut sources: BTreeSet<ObjectId> = BTreeSet::new();
	let lookup_rights = lookup_right_inputs(flow);
	for id in flow.topological_order() {
		let Some(node) = flow.get_operator(id) else {
			continue;
		};
		let mut reached: BTreeSet<ObjectId> = match lookup_rights.contains(id) {
			true => BTreeSet::new(),
			false => source_object(node).into_iter().collect(),
		};
		sources.extend(reached.iter().copied());
		for input in &node.inputs {
			if let Some(inputs) = upstream.get(input) {
				reached.extend(inputs.iter().copied());
			}
		}
		for (earlier, later) in ranked_pairs(flow, flow_engine, node) {
			for first in upstream.get(&earlier).into_iter().flatten() {
				for second in upstream.get(&later).into_iter().flatten() {
					if first != second {
						after.entry(*first).or_default().insert(*second);
					}
				}
			}
		}
		upstream.insert(*id, reached);
	}

	let mut blockers: BTreeMap<ObjectId, usize> = sources.iter().map(|source| (*source, 0)).collect();
	for second in after.values().flatten() {
		if let Some(count) = blockers.get_mut(second) {
			*count += 1;
		}
	}
	let mut remaining: BTreeSet<(bool, ObjectId)> =
		sources.iter().map(|source| (!matches!(source, ObjectId::View(_)), *source)).collect();
	let mut order = Vec::with_capacity(remaining.len());
	while let Some(next) = remaining
		.iter()
		.find(|(_, source)| blockers.get(source).is_some_and(|count| *count == 0))
		.or_else(|| remaining.first())
		.copied()
	{
		remaining.remove(&next);
		order.push(next.1);
		for second in after.get(&next.1).into_iter().flatten() {
			if let Some(count) = blockers.get_mut(second) {
				*count -= 1;
			}
		}
	}
	order
}

fn ranked_pairs(flow: &FlowDag, flow_engine: &FlowEngineInner, node: &FlowNode) -> Vec<(OperatorId, OperatorId)> {
	let arity = node.inputs.len();
	let order = flow_engine
		.operator(flow.id, node.id)
		.map(|operator| operator.input_order())
		.unwrap_or(InputOrder::Declared);
	if order == InputOrder::Declared || arity < 2 {
		return Vec::new();
	}
	let mut ranked: Vec<(usize, OperatorId)> =
		node.inputs.iter().enumerate().map(|(index, input)| (order.rank(index, arity), *input)).collect();
	ranked.sort();
	let mut pairs = Vec::new();
	for (index, (_, earlier)) in ranked.iter().enumerate() {
		for (_, later) in &ranked[index + 1..] {
			pairs.push((*earlier, *later));
		}
	}
	pairs
}

fn source_object(node: &FlowNode) -> Option<ObjectId> {
	match &node.ty {
		OperatorDef::SourceView {
			view,
		} => Some(ObjectId::view(*view)),
		ty => ty.source_object_id(),
	}
}

pub(crate) fn upstream_write_after(
	read: &StreamRead,
	from: CommitVersion,
	views: &FxHashSet<ObjectId>,
	version: CommitVersion,
) -> Option<CommitVersion> {
	read.items
		.iter()
		.filter(|entry| entry.version.commit > from && entry.version.source.0 > version.0)
		.find(|entry| entry_changed_objects(entry).iter().any(|object| views.contains(object)))
		.map(|entry| CommitVersion(entry.version.commit.0 - 1))
}
pub(crate) fn compute_unit_backfill(
	engine: &StandardEngine,
	flow_engine: &mut FlowEngineInner,
	flow: &FlowDag,
	members: &[(FlowDag, ViewId)],
	snapshot: &Snapshot,
	reads: &[(CommitVersion, Vec<ObjectId>)],
) -> Result<(FlowSlice, OutputWatermarkHolds), ValueError> {
	let version = snapshot.version;
	let fed: Vec<(FlowId, ViewId)> = members.iter().map(|(member, view)| (member.id, *view)).collect();
	let batch_size = query_batch_size(engine)?;
	let services = engine.services();
	let mut txn = DeferredTransaction::new(DeferredParams {
		ctx: Arc::new(TransactionContext::system(engine.runtime_context().clone())),
		version,
		pending: Pending::new(),
		query: Some(engine
			.multi()
			.begin_query_at_version(engine.multi().generate_transaction_id(), &snapshot.lease)?),
		state_query: Some(engine
			.multi()
			.begin_query_at_version(engine.multi().generate_transaction_id(), &snapshot.lease)?),
		catalog: engine.catalog(),
		interceptors: engine.create_interceptors(),
		clock: engine.clock().clone(),
		substrate: flow_engine.substrate().clone(),
		lookup: None,
	});

	clear_views(engine, &mut txn, flow, &snapshot.lease, batch_size)?;
	for (member, _) in members {
		clear_views(engine, &mut txn, member, &snapshot.lease, batch_size)?;
	}

	for (at, sources) in reads {
		let lease = if *at == version {
			snapshot.lease.clone()
		} else {
			engine.acquire_version_lease(*at)?
		};
		let mut query = engine.begin_query_at_version(&lease, IdentityId::system())?;
		for source in sources {
			run(
				&services,
				Transaction::Query(&mut query),
				&BTreeSet::from([*source]),
				batch_size,
				|_, mut change| {
					change.version = ChangeVersion::from(version);
					for piece in time_runs(change)? {
						process_unit(flow_engine, &mut txn, flow.id, &fed, vec![piece])?;
					}
					Ok(())
				},
			)?;
		}
	}

	let mut holds = flow_engine.holds(&mut txn, flow.id)?;
	for (member, _) in &fed {
		holds.extend(flow_engine.holds(&mut txn, *member)?);
	}
	let emitted = txn.emitted;
	flow_engine.record_reads(&mut txn);

	let slice = FlowSlice {
		combined: txn.take_pending(),
		checkpoints: once(flow.id)
			.chain(fed.iter().map(|(member, _)| *member))
			.map(|id| {
				(
					id,
					FlowCheckpoint {
						version,
						lsn: snapshot.lsn,
					},
				)
			})
			.collect(),
		checkpoint_deletes: Vec::new(),
		emitted,
		source: Some(SourceVersion(version.0)),
		written_views: Vec::new(),
		input_markers: None,
		flow_id: None,
		read_at: None,
		layers: Vec::new(),
		owned_queues: Arc::default(),
	};
	Ok((slice, holds))
}

fn time_runs(change: Change) -> Result<Vec<Change>, ValueError> {
	let mut pieces = Vec::new();
	for diff in change.diffs {
		let Diff::Insert {
			post,
			origin,
		} = diff
		else {
			return internal_err!(
				"a snapshot change from {:?} holds a diff that is not an insert",
				change.origin
			);
		};
		for rows in equal_time_rows(&post)? {
			let Some(changed_at) = require_updated_at(&rows)?.iter().copied().max() else {
				return internal_err!(
					"a snapshot run from {:?} has no updated_at stamps",
					change.origin
				);
			};
			pieces.push(Change {
				origin: change.origin.clone(),
				diffs: smallvec![Diff::Insert {
					post: rows,
					origin: origin.clone(),
				}],
				version: change.version,
				changed_at,
			});
		}
	}
	Ok(pieces)
}

fn equal_time_rows(post: &RecordBatch) -> Result<Vec<RecordBatch>, ValueError> {
	let Some(column) = system_column(post, SystemColumn::Time) else {
		return Ok(vec![post.clone()]);
	};
	let Some(times) = column.as_any().downcast_ref::<TimestampNanosecondArray>() else {
		return internal_err!(
			"system column {} holds arrow type {}",
			SystemColumn::Time.name(),
			column.data_type()
		);
	};
	let at = |row: usize| times.is_valid(row).then(|| times.value(row));
	let mut runs = Vec::new();
	let mut start = 0;
	for row in 1..=post.num_rows() {
		if row == post.num_rows() || at(row) != at(start) {
			runs.push(post.slice(start, row - start));
			start = row;
		}
	}
	Ok(runs)
}

fn clear_views(
	engine: &StandardEngine,
	txn: &mut DeferredTransaction,
	flow: &FlowDag,
	lease: &VersionLeaseGuard,
	batch_size: NonZeroU64,
) -> Result<(), ValueError> {
	let catalog = engine.catalog();
	let mut query = engine.begin_query_at_version(lease, IdentityId::system())?;
	let mut keys: Vec<EncodedKey> = Vec::new();
	for view in flow.sink_views() {
		let storage = catalog.get_view(&mut Transaction::Query(&mut query), view)?.storage_id();
		let ranges = [
			RowKey::full_scan(storage),
			PartitionedRowKey::full_scan(storage),
			SortedViewRowKey::storage_scan(storage),
			PartitionedSortedViewRowKey::storage_scan(storage),
			SeriesRowKeyRange::full_scan(storage, None),
			PartitionedSeriesRowKeyRange::full_scan(storage),
			RingBufferMetadataKey::full_scan_for_storage(storage),
		];
		for range in ranges {
			for row in txn.range(range, RangeScope::All, WalkStep::of(batch_size.get())) {
				keys.push(row?.key.encode());
			}
		}
	}
	txn.remove(keys)?;
	Ok(())
}

fn query_batch_size(engine: &StandardEngine) -> Result<NonZeroU64, ValueError> {
	match NonZeroU64::new(u64::from(engine.catalog().get_config_uint16(ConfigKey::QueryRowBatchSize))) {
		Some(batch_size) => Ok(batch_size),
		None => internal_err!("QUERY_ROW_BATCH_SIZE is 0, which its config validation rejects"),
	}
}

#[cfg(test)]
mod tests;
