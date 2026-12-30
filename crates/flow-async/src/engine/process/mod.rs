// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap};

use reifydb_codec::row::view::{RowBase, RowSlot};
use reifydb_flow::txn::Intern;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion, SourceVersion, TimeDomain},
	flow::dag::FlowDag,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			flow::{FlowId, OperatorId},
			object::ObjectId,
		},
		change::{Change, ChangeOrigin},
	},
	internal_error,
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, datetime::DateTime},
};
use tracing::{Span, field, info, instrument};

use crate::{
	engine::{COMPLETENESS_OBJECT, FlowEngineInner},
	operator::{latest_row_time, row_times},
	transaction::{
		FlowTransaction,
		output_watermark::{OutputWatermarks, PublishedWatermark},
		source_watermark::SourceWatermarks,
	},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SourceArrival {
	pub source: OperatorId,
	pub at: DateTime,
}

pub(crate) type SourceArrivals = Vec<SourceArrival>;

impl FlowEngineInner {
	#[instrument(name = "flow::engine::process_batch", level = "debug", skip(self, txn, changes), fields(
		flow_id = ?flow_id,
		batch_change_count = changes.len(),
		batch_row_count = changes.iter().map(Change::row_count).sum::<usize>(),
		version_count = field::Empty,
		nodes_processed = field::Empty
	))]
	pub fn process<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		changes: Vec<Change>,
		flow_id: FlowId,
	) -> Result<(), ValueError> {
		let flow = match self.flows.get(&flow_id) {
			Some(f) => f.clone(),
			None => return Ok(()),
		};

		let mut by_source: BTreeMap<SourceVersion, Vec<Change>> = BTreeMap::new();
		for change in changes {
			reifydb_assertions! {
				if let Some(version_floor) = txn.lookup_floor() {
					assert!(
						change.version.source.0 >= version_floor.0,
						"flow {} got a change at source {} below its lookup lease floor {}: a lookup downstream reads history that may be gone",
						flow_id.0,
						change.version.source.0,
						version_floor.0
					);
				}
			}
			by_source.entry(change.version.source).or_default().push(change);
		}
		Span::current().record("version_count", by_source.len());

		let topo = flow.topological_order();
		let mut nodes_processed = 0u32;

		for (source, source_changes) in by_source {
			let commit = source_changes
				.iter()
				.map(|change| change.version.commit)
				.max()
				.expect("a source group holds at least one change");
			let version = ChangeVersion {
				commit,
				source,
			};
			nodes_processed += self.process_version(txn, &flow, flow_id, version, source_changes, topo)?;
		}

		Span::current().record("nodes_processed", nodes_processed);
		Ok(())
	}

	pub fn fold_published_arrivals<T: FlowTransaction>(
		&self,
		txn: &mut T,
		flow_id: FlowId,
		version: CommitVersion,
	) -> Result<(), ValueError> {
		let flow = match self.flows.get(&flow_id) {
			Some(f) => f.clone(),
			None => return Ok(()),
		};

		let sources = self.flow_watermark_sources(&flow);

		let (arrivals, mut silent) = published_arrivals(
			&self.sources,
			&self.substrate.output_watermarks,
			flow_id,
			version,
			&sources,
		);
		let (lookup_arrivals, lookup_silent) = published_arrivals(
			&self.lookup_sources,
			&self.substrate.output_watermarks,
			flow_id,
			version,
			&sources,
		);
		silent.extend(lookup_silent);
		warn_unpublished(flow_id, &silent);
		advance_source_watermarks(txn, &lookup_arrivals)?;
		capture_flow_watermark(txn, &sources, &arrivals)
	}

	pub fn published_watermarks(&self, flow_id: FlowId, version: CommitVersion) -> Vec<PublishedWatermark> {
		self.sources
			.iter()
			.chain(self.lookup_sources.iter())
			.filter(|(_, registrations)| registrations.iter().any(|(registered, _)| *registered == flow_id))
			.map(|(object, _)| self.substrate.output_watermarks.resolve(*object, version))
			.collect()
	}

	#[inline]
	fn process_version<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow: &FlowDag,
		flow_id: FlowId,
		version: ChangeVersion,
		source_changes: Vec<Change>,
		topo: &[OperatorId],
	) -> Result<u32, ValueError> {
		let mut pending: HashMap<OperatorId, Vec<Change>> = HashMap::new();
		let mut asserted: BTreeMap<u64, DateTime> = BTreeMap::new();
		for change in source_changes {
			if change.origin == ChangeOrigin::Object(COMPLETENESS_OBJECT) {
				collect_completeness(&change, &mut asserted)?;
				continue;
			}
			self.seed_entry_nodes(flow, flow_id, change, &mut pending);
		}

		let sources = self.flow_watermark_sources(flow);
		let ahead_max = self.catalog.get_config_duration(ConfigKey::FlowAheadMax);
		let mut arrivals: SourceArrivals = Vec::new();
		for (operator_id, changes) in &pending {
			let layouts = self.inbox_layouts(flow_id, changes)?;
			let layout_of = |origin: &ChangeOrigin| match origin {
				ChangeOrigin::Flow(id) => layouts.get(id),
				_ => None,
			};
			let at = if sources.contains(&(*operator_id, TimeDomain::Event)) {
				let times = row_times(changes, &layout_of)?;
				SourceWatermarks::observe(*operator_id, txn, &times, ahead_max)?
			} else {
				latest_row_time(changes, &layout_of)?
			};
			arrivals.extend(at.map(|at| SourceArrival {
				source: *operator_id,
				at,
			}));
		}
		arrivals.extend(completeness_arrivals(&self.sources, flow_id, &asserted));
		let (published, mut silent) = published_arrivals(
			&self.sources,
			&self.substrate.output_watermarks,
			flow_id,
			CommitVersion(version.source.0),
			&sources,
		);
		let (lookup_published, lookup_silent) = published_arrivals(
			&self.lookup_sources,
			&self.substrate.output_watermarks,
			flow_id,
			CommitVersion(version.source.0),
			&sources,
		);
		silent.extend(lookup_silent);
		warn_unpublished(flow_id, &silent);
		arrivals.extend(published);
		advance_source_watermarks(txn, &lookup_published)?;
		capture_flow_watermark(txn, &sources, &arrivals)?;

		let mut nodes_processed = self.run_topology(txn, flow, pending, topo)?;
		nodes_processed += self.dispatch_event_timers(txn, flow, version, topo)?;
		Ok(nodes_processed)
	}

	pub(crate) fn run_topology<T: FlowTransaction + Intern>(
		&mut self,
		txn: &mut T,
		flow: &FlowDag,
		mut pending: HashMap<OperatorId, Vec<Change>>,
		topo: &[OperatorId],
	) -> Result<u32, ValueError> {
		let mut nodes_processed = 0u32;
		for operator_id in topo {
			let inbox = match pending.remove(operator_id) {
				Some(v) if !v.is_empty() => v,
				_ => continue,
			};

			let operator = match flow.get_operator(operator_id) {
				Some(n) => n.clone(),
				None => continue,
			};

			let layouts = self.inbox_layouts(flow.id, &inbox)?;
			let at = latest_row_time(&inbox, &|origin| match origin {
				ChangeOrigin::Flow(id) => layouts.get(id),
				_ => None,
			})?;
			txn.set_batch_time(at);

			let (version, output) = self.dispatch_node(txn, flow.id, &operator, inbox)?;
			nodes_processed += 1;
			output.fan_out(
				operator.id,
				version,
				&operator.outputs,
				operator.ty.members().len(),
				&mut pending,
			)?;
		}
		Ok(nodes_processed)
	}
}

fn completeness_arrivals(
	sources: &BTreeMap<ObjectId, Vec<(FlowId, OperatorId)>>,
	flow_id: FlowId,
	asserted: &BTreeMap<u64, DateTime>,
) -> SourceArrivals {
	let mut out = Vec::new();
	for (object, at) in asserted {
		let resolved: Vec<&Vec<(FlowId, OperatorId)>> = sources
			.iter()
			.filter_map(|(source, registrations)| (*source == *object).then_some(registrations))
			.collect();

		reifydb_assertions! {
			assert!(
				resolved.len() <= 1,
				"every source id is drawn from one sequence, so {object} must name at most \
				 one object; advancing the wrong source is irreversible"
			);
		}

		for registrations in resolved {
			for (registered_flow_id, operator_id) in registrations {
				if *registered_flow_id == flow_id {
					out.push(SourceArrival {
						source: *operator_id,
						at: *at,
					});
				}
			}
		}
	}
	out
}

fn published_arrivals(
	sources: &BTreeMap<ObjectId, Vec<(FlowId, OperatorId)>>,
	output_watermarks: &OutputWatermarks,
	flow_id: FlowId,
	version: CommitVersion,
	counted: &[(OperatorId, TimeDomain)],
) -> (SourceArrivals, Vec<ObjectId>) {
	let mut out = Vec::new();
	let mut silent = Vec::new();
	for (object, registrations) in sources {
		let readers: Vec<OperatorId> = registrations
			.iter()
			.filter_map(|(registered, operator)| (*registered == flow_id).then_some(*operator))
			.collect();
		if readers.is_empty() {
			continue;
		}

		match output_watermarks.resolve(*object, version) {
			PublishedWatermark::Visible(at) => {
				out.extend(readers.into_iter().map(|source| SourceArrival {
					source,
					at,
				}))
			}
			PublishedWatermark::Unpublished
				if matches!(object, ObjectId::View(_))
					&& readers
						.iter()
						.any(|reader| counted.iter().any(|(source, _)| source == reader)) =>
			{
				silent.push(*object)
			}
			PublishedWatermark::Unpublished => {}
			PublishedWatermark::Withheld => {}
		}
	}
	if out.is_empty() {
		silent.clear();
	}
	(out, silent)
}

fn warn_unpublished(flow_id: FlowId, silent: &[ObjectId]) {
	for object in silent {
		info!(
			flow_id = ?flow_id,
			object = ?object,
			"a source object has never published an output watermark; every window below it \
			 stays open until its producing flow publishes"
		);
	}
}

fn collect_completeness(change: &Change, asserted: &mut BTreeMap<u64, DateTime>) -> Result<(), ValueError> {
	for diff in change.diffs.iter() {
		let Some(rows) = diff.post() else {
			continue;
		};
		for row in rows.iter() {
			let Some(base) = row.bases().first() else {
				continue;
			};
			let (Some(objects), Some(instants)) =
				(base_slot(base, "object_id")?, base_slot(base, "complete_through")?)
			else {
				continue;
			};
			let (Value::Uint64(object), Value::DateTime(at)) = (row.value(objects), row.value(instants))
			else {
				continue;
			};

			reifydb_assertions! {
				assert!(
					!asserted.contains_key(&object),
					"the table holds one row per object, so {object} must not assert twice \
					 in one version"
				);
			}

			let slot = asserted.entry(object).or_insert(at);
			*slot = (*slot).max(at);
		}
	}
	Ok(())
}

fn base_slot(base: &RowBase, name: &str) -> Result<Option<RowSlot>, ValueError> {
	base.shape()
		.find_field_index(name)
		.map(|index| {
			Ok(RowSlot::Base {
				base: 0,
				index: u16::try_from(index)
					.map_err(|_| internal_error!("row field {} is out of range", index))?,
			})
		})
		.transpose()
}

fn advance_source_watermarks<T: FlowTransaction>(txn: &mut T, arrivals: &[SourceArrival]) -> Result<(), ValueError> {
	for arrival in arrivals {
		SourceWatermarks::advance(arrival.source, txn, arrival.at)?;
	}
	Ok(())
}

fn capture_flow_watermark<T: FlowTransaction>(
	txn: &mut T,
	sources: &[(OperatorId, TimeDomain)],
	arrivals: &[SourceArrival],
) -> Result<(), ValueError> {
	if !sources.is_empty() {
		let flow_watermark = SourceWatermarks::flow_watermark(sources, txn)?;
		txn.set_flow_watermark(flow_watermark);
	}
	for arrival in arrivals {
		SourceWatermarks::advance(arrival.source, txn, arrival.at)?;
	}
	Ok(())
}

#[cfg(test)]
mod tests;
