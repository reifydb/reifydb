// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod cell_scans;
mod dispatch;
mod flows;
pub mod forget_scans;
pub mod output_watermark_hold;
mod process;
pub mod register;
pub mod row_scans;
mod source_watermarks;
mod tick;
mod timers;

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	sync::Arc,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_core::actors::flow::{CellsScanned, ForgetScanned, ScannedRows};
use reifydb_flow::analyzer::{FlowDependencyGraph, FlowGraphAnalyzer};
use reifydb_model::{
	actors::pending::Pending,
	common::TimeDomain,
	flow::dag::FlowDag,
	interface::catalog::{
		flow::{FlowId, OperatorId},
		id::object::{TableId, ViewId},
		object::ObjectId,
	},
	internal_err,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, clock::Clock};
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	engine::{
		cell_scans::{CellScanRequest, CellScans},
		forget_scans::{ForgetScanRequest, ForgetScans},
		row_scans::{RowScanRequest, RowScans},
	},
	operator::{
		BoxedHostOperator, HostOperator, metrics::OperatorMetricsRegistry, provider::OperatorProvider,
		sink::BoxedDurableSink,
	},
	transaction::{deferred::DeferredTransaction, source_watermark::Reach, substrate::FlowSubstrate},
};

pub const COMPLETENESS_OBJECT: ObjectId = ObjectId::Table(TableId::SOURCE_COMPLETENESS);

pub struct FlowEngineInner {
	pub(crate) catalog: Catalog,
	pub(crate) routines: Routines,
	pub(crate) operators: BTreeMap<(FlowId, OperatorId), BoxedHostOperator>,
	pub(crate) durable_sinks: BTreeMap<(FlowId, OperatorId), BoxedDurableSink>,
	pub(crate) flows: BTreeMap<FlowId, FlowDag>,
	pub(crate) sources: BTreeMap<ObjectId, Vec<(FlowId, OperatorId)>>,
	pub(crate) lookup_sources: BTreeMap<ObjectId, Vec<(FlowId, OperatorId)>>,
	pub(crate) sinks: BTreeMap<ObjectId, Vec<(FlowId, OperatorId)>>,
	pub(crate) sinks_by_flow: BTreeMap<FlowId, Vec<(ObjectId, OperatorId)>>,
	pub(crate) analyzer: FlowGraphAnalyzer,
	pub(crate) runtime_context: RuntimeContext,
	pub(crate) operator_provider: Arc<dyn OperatorProvider>,
	pub(crate) substrate: FlowSubstrate,
	pub(crate) operator_metrics: OperatorMetricsRegistry,
	pub(crate) source_watermarks: HashMap<OperatorId, Reach>,
	pub(crate) dirty_source_watermarks: BTreeSet<OperatorId>,
	pub(crate) source_domains: BTreeMap<(FlowId, OperatorId), TimeDomain>,
	pub(crate) staged_source_watermarks: HashMap<OperatorId, Reach>,
	pub(crate) forget_pass_held: bool,
	pub(crate) forget_scans: ForgetScans,
	pub(crate) row_scans: RowScans,
	pub(crate) cell_scans: CellScans,
	pub(crate) timers_held: bool,
}

impl FlowEngineInner {
	#[instrument(
		name = "flow::engine::new",
		level = "debug",
		skip(catalog, routines, runtime_context, operator_provider, substrate, operator_metrics)
	)]
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		catalog: Catalog,
		routines: Routines,
		runtime_context: RuntimeContext,
		operator_provider: Arc<dyn OperatorProvider>,
		substrate: FlowSubstrate,
		operator_metrics: OperatorMetricsRegistry,
	) -> Self {
		Self {
			catalog,
			routines,
			operators: BTreeMap::new(),
			durable_sinks: BTreeMap::new(),
			flows: BTreeMap::new(),
			sources: BTreeMap::new(),
			lookup_sources: BTreeMap::new(),
			sinks: BTreeMap::new(),
			sinks_by_flow: BTreeMap::new(),
			analyzer: FlowGraphAnalyzer::new(),
			runtime_context,
			operator_provider,
			substrate,
			operator_metrics,
			source_watermarks: HashMap::new(),
			dirty_source_watermarks: BTreeSet::new(),
			source_domains: BTreeMap::new(),
			staged_source_watermarks: HashMap::new(),
			forget_pass_held: false,
			forget_scans: ForgetScans::default(),
			row_scans: RowScans::default(),
			cell_scans: CellScans::default(),
			timers_held: false,
		}
	}

	pub fn request_forget_scan(&mut self) -> Result<Option<ForgetScanRequest>, ValueError> {
		let operators: Vec<OperatorId> = self
			.operators
			.values()
			.filter(|operator| operator.forget().is_some())
			.map(|operator| operator.id())
			.collect();
		if operators.is_empty() {
			return Ok(None);
		}
		let Some(store) = self.substrate.operators.as_ref() else {
			return internal_err!("an engine without an operator store runs an operator with forget");
		};
		self.forget_scans.request(store, &operators)
	}

	pub fn scan_expired_rows(&mut self, enabled: bool) {
		self.row_scans.enable(enabled);
		self.cell_scans.enable(enabled);
	}

	pub fn request_row_scan(&mut self) -> Result<Option<RowScanRequest>, ValueError> {
		let Some(store) = self.substrate.operators.as_ref() else {
			return Ok(None);
		};
		self.row_scans.request(store)
	}

	pub fn accept_row_scan(&mut self, scanned: ScannedRows) {
		self.row_scans.accept(scanned);
	}

	pub fn drop_written_rows(&mut self, pending: &Pending) {
		self.row_scans.written(pending);
		self.cell_scans.written(pending);
	}

	pub fn scan_answered(&self) -> bool {
		self.row_scans.answered() || self.cell_scans.answered()
	}

	pub fn request_cell_scan(&mut self) -> Result<Option<CellScanRequest>, ValueError> {
		let Some(store) = self.substrate.operators.as_ref() else {
			return Ok(None);
		};
		self.cell_scans.request(store)
	}

	pub fn accept_cell_scan(&mut self, scanned: CellsScanned) {
		self.cell_scans.accept(scanned);
	}

	pub fn accept_forget_scan(&mut self, scanned: ForgetScanned) {
		self.forget_scans.accept(scanned);
	}

	#[instrument(name = "flow::engine::sample", level = "debug", skip_all)]
	pub fn sample_operators(&self) {
		for ((_, operator_id), operator) in &self.operators {
			if let Some(sample) = operator.sample() {
				self.operator_metrics.record_sample(*operator_id, sample);
			}
		}
	}

	pub fn record_reads(&self, txn: &mut DeferredTransaction) {
		self.operator_metrics.add_reads(txn.take_read_totals());
	}

	pub fn unregister_operator_metrics(&self) {
		for (_, operator) in self.operators.keys() {
			self.operator_metrics.unregister(*operator);
		}
	}

	pub fn clock(&self) -> &Clock {
		&self.runtime_context.clock
	}

	pub fn substrate(&self) -> &FlowSubstrate {
		&self.substrate
	}

	pub fn operator(&self, flow_id: FlowId, operator_id: OperatorId) -> Option<&dyn HostOperator> {
		self.operators.get(&(flow_id, operator_id)).map(|operator| &**operator)
	}

	pub fn insert_operator(&mut self, flow_id: FlowId, operator_id: OperatorId, operator: BoxedHostOperator) {
		self.operators.insert((flow_id, operator_id), operator);
	}

	pub fn flow_by_id(&self, flow_id: FlowId) -> Option<FlowDag> {
		self.flows.get(&flow_id).cloned()
	}

	pub fn has_sources(&self) -> bool {
		!self.sources.is_empty()
	}

	pub fn flows_for_source_object(&self, object: ObjectId) -> Option<Vec<(FlowId, OperatorId)>> {
		self.sources.get(&object).cloned()
	}

	pub fn flow_ids(&self) -> BTreeSet<FlowId> {
		self.flows.keys().copied().collect()
	}

	pub fn get_dependency_graph(&self) -> FlowDependencyGraph {
		self.analyzer.get_dependency_graph().clone()
	}

	pub fn get_flow_producing_view(&self, view_id: ViewId) -> Option<FlowId> {
		let dependency_graph = self.analyzer.get_dependency_graph();
		self.analyzer.get_flow_producing_view(dependency_graph, view_id)
	}
}
