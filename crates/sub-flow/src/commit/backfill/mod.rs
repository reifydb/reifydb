// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod clear;

use std::{
	collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
	iter::once,
	num::NonZeroU64,
	sync::Arc,
};

use clear::{clear_views, query_batch_size};
use reifydb_core::{
	interface::{commit::CommitEntry, operator::FlowCheckpoint},
	wal::lsn::Lsn,
};
use reifydb_engine::{backfill::BackfillCursor, engine::StandardEngine, lift::entry_changed_objects};
use reifydb_flow_async::{
	engine::{FlowEngineInner, output_watermark_hold::OutputWatermarkHolds},
	operator::InputOrder,
	transaction::{DeferredParams, FlowTransaction, deferred::DeferredTransaction},
};
use reifydb_model::{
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
		change::Change,
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{
	multi::lease::VersionLeaseGuard,
	transaction::{Transaction, query::QueryTransaction},
	wal::commit_record_limit,
};
use reifydb_value::{error::ValueError, value::identity::IdentityId};
use rustc_hash::FxHashSet;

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

pub(crate) enum UpstreamWrite {
	Before(CommitVersion),
	Straddles(SourceVersion),
}

pub(crate) fn upstream_write_after(
	read: &StreamRead,
	from: CommitVersion,
	views: &FxHashSet<ObjectId>,
	version: CommitVersion,
	first_source: impl Fn(&CommitEntry) -> SourceVersion,
) -> Option<UpstreamWrite> {
	let entry = read
		.items
		.iter()
		.filter(|entry| entry.version.commit > from && entry.version.source.0 > version.0)
		.find(|entry| entry_changed_objects(entry).iter().any(|object| views.contains(object)))?;
	let source = entry.version.source;
	Some(match first_source(entry).0 <= version.0 {
		true => UpstreamWrite::Straddles(source),
		false => UpstreamWrite::Before(CommitVersion(entry.version.commit.0 - 1)),
	})
}

pub(crate) struct BackfillProgress {
	reads: VecDeque<(CommitVersion, Vec<ObjectId>)>,
	open: Option<OpenRead>,
	replay: VecDeque<Vec<Change>>,
	clearing: bool,
	budget: u64,
	pub(crate) inflight: Option<Piece>,
}

struct OpenRead {
	cursor: BackfillCursor,
	query: QueryTransaction,
}

pub(crate) struct Piece {
	pub(crate) consumed: Vec<Vec<Change>>,
	pub(crate) removed: bool,
	pub(crate) cleared: bool,
	pub(crate) last: bool,
}

impl BackfillProgress {
	pub(crate) fn new(reads: Vec<(CommitVersion, Vec<ObjectId>)>, budget: u64) -> Self {
		Self {
			reads: reads.into(),
			open: None,
			replay: VecDeque::new(),
			clearing: true,
			budget,
			inflight: None,
		}
	}

	pub(crate) fn budget(&self) -> u64 {
		self.budget
	}

	#[cfg(reifydb_assertions)]
	pub(crate) fn non_final_in_flight(&self) -> bool {
		self.inflight.as_ref().is_some_and(|piece| !piece.last)
	}

	pub(crate) fn landed(&mut self) -> Option<bool> {
		self.inflight.take().map(|piece| piece.last)
	}

	pub(crate) fn split(&mut self) -> Option<bool> {
		let piece = self.inflight.take()?;
		if piece.cleared {
			self.clearing = true;
		}
		let splittable = (piece.consumed.len() > 1 || piece.removed) && self.budget > 1;
		for batch in piece.consumed.into_iter().rev() {
			self.replay.push_front(batch);
		}
		self.budget = (self.budget / 2).max(1);
		Some(splittable)
	}
}

pub(crate) fn piece_budget(engine: &StandardEngine) -> u64 {
	let configured = engine.catalog().get_config_uint64(ConfigKey::FlowBackfillPieceBytes);
	let capped = commit_record_limit(engine.multi().commit_wal()).as_bytes() / 2;
	configured.min(capped).max(1)
}

pub(crate) fn compute_backfill_piece(
	engine: &StandardEngine,
	flow_engine: &mut FlowEngineInner,
	flow: &FlowDag,
	members: &[(FlowDag, ViewId)],
	snapshot: &Snapshot,
	progress: &mut BackfillProgress,
) -> Result<(FlowSlice, OutputWatermarkHolds), ValueError> {
	let version = snapshot.version;
	let fed: Vec<(FlowId, ViewId)> = members.iter().map(|(member, view)| (member.id, *view)).collect();
	let batch_size = query_batch_size(engine)?;
	let (_, state_lease) = engine.acquire_current_snapshot_lease()?;
	let mut txn = DeferredTransaction::new(DeferredParams {
		ctx: Arc::new(TransactionContext::system(engine.runtime_context().clone())),
		version,
		pending: Pending::new(),
		query: Some(engine
			.multi()
			.begin_query_at_version(engine.multi().generate_transaction_id(), &snapshot.lease)?),
		state_query: Some(engine
			.multi()
			.begin_query_at_version(engine.multi().generate_transaction_id(), &state_lease)?),
		catalog: engine.catalog(),
		interceptors: engine.create_interceptors(),
		clock: engine.clock().clone(),
		substrate: flow_engine.substrate().clone(),
		lookup: None,
	});

	let mut piece = Piece {
		consumed: Vec::new(),
		removed: false,
		cleared: false,
		last: false,
	};
	let mut cleared = !progress.clearing;
	if progress.clearing {
		cleared = true;
		for dag in once(flow).chain(members.iter().map(|(member, _)| member)) {
			if !clear_views(engine, &mut txn, dag, &snapshot.lease, batch_size, progress.budget)? {
				cleared = false;
				break;
			}
		}
		piece.removed = !txn.pending.is_empty();
		if cleared {
			progress.clearing = false;
			piece.cleared = true;
		}
	}

	if cleared {
		while (txn.pending.bytes() as u64) < progress.budget {
			let Some(batch) = next_batch(engine, snapshot, progress, batch_size)? else {
				piece.last = true;
				break;
			};
			for change in batch.iter().cloned() {
				process_unit(flow_engine, &mut txn, flow.id, &fed, vec![change])?;
			}
			piece.consumed.push(batch);
		}
	}

	let mut holds = OutputWatermarkHolds::new();
	if piece.last {
		holds.extend(flow_engine.holds(&mut txn, flow.id)?);
		for (member, _) in &fed {
			holds.extend(flow_engine.holds(&mut txn, *member)?);
		}
	}
	let emitted = txn.emitted;
	flow_engine.record_reads(&mut txn);

	let checkpoints = match piece.last {
		true => once(flow.id)
			.chain(fed.iter().map(|(member, _)| *member))
			.map(|id| {
				(
					id,
					FlowCheckpoint {
						version,
						lsn: snapshot.lsn,
						head: (id != flow.id).then_some(flow.id),
					},
				)
			})
			.collect(),
		false => Vec::new(),
	};
	let slice = FlowSlice {
		combined: txn.take_pending(),
		checkpoints,
		checkpoint_deletes: Vec::new(),
		emitted,
		source: Some(SourceVersion(version.0)),
		written_views: Vec::new(),
		input_markers: None,
		flow_id: None,
		read_at: None,
		first_source: None,
		layers: Vec::new(),
		owned_queues: Arc::default(),
	};
	progress.inflight = Some(piece);
	Ok((slice, holds))
}

fn next_batch(
	engine: &StandardEngine,
	snapshot: &Snapshot,
	progress: &mut BackfillProgress,
	batch_size: NonZeroU64,
) -> Result<Option<Vec<Change>>, ValueError> {
	if let Some(batch) = progress.replay.pop_front() {
		return Ok(Some(batch));
	}
	loop {
		let open = match progress.open.as_mut() {
			Some(open) => open,
			None => {
				let Some((at, sources)) = progress.reads.pop_front() else {
					return Ok(None);
				};
				let lease = if at == snapshot.version {
					snapshot.lease.clone()
				} else {
					engine.acquire_version_lease(at)?
				};
				progress.open.insert(OpenRead {
					cursor: BackfillCursor::new(&engine.services(), &sources),
					query: engine.begin_query_at_version(&lease, IdentityId::system())?,
				})
			}
		};
		match open.cursor.next(Transaction::Query(&mut open.query), batch_size)? {
			Some((mut changes, _)) => {
				for change in &mut changes {
					change.version = ChangeVersion::from(snapshot.version);
				}
				return Ok(Some(changes));
			}
			None => progress.open = None,
		}
	}
}

#[cfg(test)]
mod tests;
