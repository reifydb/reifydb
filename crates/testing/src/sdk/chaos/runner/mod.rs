// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::Iter, sync::Arc};

use reifydb_sdk::flow::operator::{MountedOperator, OperatorMetadata};

use super::{
	bridge::{OracleClaim, OracleFn, ReplayModel, SamplerWorkload},
	context::ChaosContext,
	schema::ChaosSchema,
	strategy::ColumnRegistry,
};
use crate::{
	chaos::{
		corpus::Corpus,
		operator::{
			compare::{ComparisonResult, Tolerances, compare},
			drive::drive,
			event::{ChaosBatch, ChaosEvent},
			model::Model,
			scenario::Scenario,
			view::{MaterializedView, RowKey},
		},
		seed::derive_seed,
	},
	sdk::in_process::harness::InProcessOperatorHarness,
};

#[derive(Debug)]
pub struct ChaosOutcome {
	pub context: ChaosContext,
	pub batches: Vec<ChaosBatch>,
	pub operator_table: MaterializedView,
	pub oracle_table: MaterializedView,
	pub comparison: ComparisonResult,

	pub corpus: Corpus,

	pub divergence: Option<String>,
}

pub struct ChaosEvents<'outcome> {
	batches: Iter<'outcome, ChaosBatch>,
	events: Iter<'outcome, ChaosEvent>,
}

impl<'outcome> Iterator for ChaosEvents<'outcome> {
	type Item = &'outcome ChaosEvent;

	fn next(&mut self) -> Option<&'outcome ChaosEvent> {
		loop {
			if let Some(event) = self.events.next() {
				return Some(event);
			}
			let batch = self.batches.next()?;
			self.events = batch.iter();
		}
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let lower = self.events.len();
		match self.batches.len() {
			0 => (lower, Some(lower)),
			_ => (lower, None),
		}
	}
}

impl ChaosOutcome {
	pub fn is_match(&self) -> bool {
		self.comparison.is_match() && self.comparison.is_coherent() && self.divergence.is_none()
	}

	#[track_caller]
	pub fn assert_pinned(&self, expected: u64) {
		self.corpus.assert_pinned(expected);
	}

	pub fn fingerprint(&self) -> u64 {
		self.corpus.fingerprint()
	}

	pub fn ops_count(&self) -> usize {
		self.batches.iter().map(|b| b.len()).sum()
	}

	pub fn events(&self) -> ChaosEvents<'_> {
		ChaosEvents {
			batches: self.batches.iter(),
			events: [].iter(),
		}
	}

	pub fn assert_matches(&self) {
		if self.is_match() {
			return;
		}
		let mut header = vec![
			format!("chaos divergence:"),
			format!("  seed: {}", self.context.seed),
			format!("  batches: {}", self.batches.len()),
			format!("  ops: {}", self.ops_count()),
		];
		if let Some(report) = &self.divergence {
			header.push(format!("  the drive loop stopped early: {report}"));
		}
		let report = self.comparison.format_failure(&header, 5);
		panic!("\n{report}");
	}
}

pub struct RunnableChaos<C: MountedOperator + OperatorMetadata + 'static> {
	pub context: ChaosContext,
	pub scenario: Scenario,
	pub schema: Arc<ChaosSchema>,
	pub registry: Arc<ColumnRegistry>,
	pub tolerances: Tolerances,
	pub oracle: OracleFn,
	pub harness: InProcessOperatorHarness<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> RunnableChaos<C> {
	pub fn run(mut self) -> ChaosOutcome {
		let scenario = self.scenario;
		let workload = SamplerWorkload::new(self.schema.clone(), self.registry.clone());
		let mut model = ReplayModel::claiming(OracleClaim {
			context: self.context.clone(),
			oracle: self.oracle.clone(),
			key_columns: self.schema.output_key_columns.clone(),
			tolerances: self.tolerances.clone(),
		});

		let seed = self.context.seed;
		let driven = drive(derive_seed(seed, 1), scenario, &mut self.harness, &workload, &mut model);

		let oracle_table = model.after_drain().map(|claim| claim.view).unwrap_or_else(MaterializedView::empty);

		let operator_table = driven.view.rekey(&RowKey::columns(self.schema.output_key_columns.clone()));
		let comparison = compare(&operator_table, &oracle_table, &self.tolerances);

		ChaosOutcome {
			context: self.context,
			batches: model.into_log(),
			operator_table,
			oracle_table,
			comparison,
			corpus: driven.corpus,
			divergence: driven.divergence,
		}
	}
}

#[cfg(test)]
mod tests;
