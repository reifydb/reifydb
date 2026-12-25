// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, mem::take, sync::Arc};

use reifydb_core::{
	commit::queue::lsn_through,
	interface::{commit::CommitEntry, operator::FlowCheckpoint},
};
use reifydb_flow_async::engine::{COMPLETENESS_OBJECT, FlowEngineInner};
use reifydb_model::{
	actors::pending::Pending,
	common::{ChangeVersion, CommitVersion, SourceVersion},
	interface::{
		catalog::flow::FlowId,
		change::{Change, ChangeOrigin},
	},
};
use reifydb_value::error::ValueError;
use tracing::{instrument, trace_span};

use crate::{
	commit::{
		committer::{FlowSlice, produced_output},
		slice::{
			HoldCache, SliceComputer, SliceConfig, SliceCursor, SliceStep, checkpoint_due,
			collect_flow_changes, is_relevant,
		},
	},
	marker::written_views,
	progress::tracker::FoldShape,
};

impl SliceComputer {
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "flow::slice::compute_pulled", level = "debug", skip_all, fields(item_count = items.len()))]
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
					head: None,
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
				let mut merged = Change::merge(same, &|_| None)?;
				merged.version = version;
				collapsed.push(merged);
			}
			groups = BTreeMap::from([(version.source, collapsed)]);
		}
		let sources: Vec<SourceVersion> = groups.keys().copied().collect();
		let (computed, holds) =
			self.compute_layers(flow_engine, cursor.flow_id, advance_to, groups.into_values().collect())?;
		let emitted = computed.iter().any(|(_, emitted)| *emitted);
		let KeptWrites {
			combined,
			first_source,
			layers,
		} = kept_writes(kept_layers(sources, computed));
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
			head: None,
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
				first_source,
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
	pub(crate) fn skip_or_checkpoint(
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
}

pub(crate) struct KeptWrites {
	pub combined: Pending,
	pub first_source: Option<SourceVersion>,
	pub layers: Vec<(SourceVersion, Pending)>,
}

pub(crate) fn kept_writes(mut layers: Vec<(SourceVersion, Pending)>) -> KeptWrites {
	let first_source = layers.first().map(|(source, _)| *source);
	if layers.len() < 2 {
		return KeptWrites {
			combined: layers.pop().map(|(_, pending)| pending).unwrap_or_default(),
			first_source,
			layers,
		};
	}
	KeptWrites {
		combined: Pending::merged(layers.iter().map(|(_, pending)| pending.clone()).collect()),
		first_source,
		layers,
	}
}

pub(crate) fn kept_layers(
	sources: Vec<SourceVersion>,
	computed: Vec<(Pending, bool)>,
) -> Vec<(SourceVersion, Pending)> {
	let mut layers: Vec<(SourceVersion, Pending)> = Vec::new();
	let mut carried: Vec<Pending> = Vec::new();
	for (source, (pending, emitted)) in sources.into_iter().zip(computed) {
		if produced_output(&pending, emitted) {
			let kept = match carried.is_empty() {
				true => pending,
				false => {
					carried.push(pending);
					Pending::merged(take(&mut carried))
				}
			};
			layers.push((source, kept));
		} else {
			carried.push(pending);
		}
	}
	if let Some((_, last)) = layers.last_mut()
		&& !carried.is_empty()
	{
		carried.insert(0, take(last));
		*last = Pending::merged(carried);
	}
	layers
}
