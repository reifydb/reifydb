// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use rand::rngs::StdRng;
use reifydb_core::interface::change::Change;
use reifydb_testing_chaos::operator::{
	compare::Tolerances,
	event::{ChaosBatch, ChaosEvent, Row},
	expectation::ViewClaim,
	model::Model,
	view::{MaterializedView, OutputKey},
	workload::{Lanes, Workload},
};
use reifydb_value::value::row_number::RowNumber;

use super::{
	context::ChaosContext,
	schema::ChaosSchema,
	strategy::{ColumnRegistry, RowContent, encode_row, sample_row},
};
use crate::builders::TestChangeBuilder;

#[derive(Clone, Debug)]
pub struct GuestRow {
	pub row: Row,
	pub content: RowContent,
}

pub struct SamplerWorkload {
	schema: Arc<ChaosSchema>,
	registry: Arc<ColumnRegistry>,
	projection: Vec<usize>,
}

impl SamplerWorkload {
	pub fn new(schema: Arc<ChaosSchema>, registry: Arc<ColumnRegistry>) -> Self {
		let projection = (0..schema.output_shape.fields().len()).collect();
		Self {
			schema,
			registry,
			projection,
		}
	}

	fn pinned_columns(&self) -> Vec<String> {
		let mut columns: Vec<String> = self.schema.key_strategy.deriving_columns().to_vec();
		for column in &self.schema.output_key_columns {
			if !columns.contains(column) {
				columns.push(column.clone());
			}
		}
		columns
	}
}

impl Workload for SamplerWorkload {
	type Row = GuestRow;

	fn sample(&self, rng: &mut StdRng, number: RowNumber) -> GuestRow {
		let (row, content) = sample_row(&self.schema, &self.registry, rng, number.0);
		GuestRow {
			row,
			content,
		}
	}

	fn revalue(&self, rng: &mut StdRng, row: &GuestRow) -> GuestRow {
		let target = row.row.number;
		let (_, mut content) = sample_row(&self.schema, &self.registry, rng, target.0);

		for column in self.pinned_columns() {
			if let Some(value) = row.content.get(&column).cloned() {
				content.set(column, value);
			}
		}
		if let Some(constraint) = &self.registry.constraint {
			constraint(&mut content);
		}
		GuestRow {
			row: encode_row(&self.schema, &content, target),
			content,
		}
	}

	fn adopt(&self, live: &GuestRow, incoming: &GuestRow) -> GuestRow {
		GuestRow {
			row: encode_row(&self.schema, &incoming.content, live.row.number),
			content: incoming.content.clone(),
		}
	}

	fn lanes(&self, row: &GuestRow) -> Lanes {
		Lanes {
			number: row.row.number.0,
			group: 0,
			coord: 0,
			value: 0,
		}
	}

	fn insert(&self, rows: &[GuestRow]) -> Change {
		let mut builder = TestChangeBuilder::new();
		for r in rows {
			builder = builder.insert(r.row.clone());
		}
		builder.build()
	}

	fn remove(&self, row: &GuestRow) -> Change {
		TestChangeBuilder::new().remove(row.row.clone()).build()
	}

	fn update(&self, pre: &GuestRow, post: &GuestRow) -> Change {
		TestChangeBuilder::new().update(pre.row.clone(), post.row.clone()).build()
	}

	fn projection(&self) -> &[usize] {
		&self.projection
	}

	fn identity(&self, row: &GuestRow) -> Option<OutputKey> {
		let mut values = Vec::with_capacity(self.schema.output_key_columns.len());
		for column in &self.schema.output_key_columns {
			values.push(row.content.get(column).cloned()?);
		}
		Some(OutputKey::new(values))
	}
}

pub type OracleFn = Arc<dyn Fn(&ChaosContext, &[ChaosBatch]) -> MaterializedView + Send + Sync>;

pub struct OracleClaim {
	pub context: ChaosContext,
	pub oracle: OracleFn,
	pub key_columns: Vec<String>,
	pub tolerances: Tolerances,
}

pub struct ReplayModel {
	batches: Vec<ChaosBatch>,
	pending: Vec<ChaosEvent>,
	claim: Option<OracleClaim>,
	high_water: u64,
	ledger_ms: u64,
}

impl Default for ReplayModel {
	fn default() -> Self {
		Self::new()
	}
}

impl ReplayModel {
	pub fn new() -> Self {
		Self {
			batches: Vec::new(),
			pending: Vec::new(),
			claim: None,
			high_water: 0,
			ledger_ms: 0,
		}
	}

	pub fn claiming(claim: OracleClaim) -> Self {
		Self {
			claim: Some(claim),
			..Self::new()
		}
	}

	pub fn into_log(mut self) -> Vec<ChaosBatch> {
		self.close_batch();
		self.batches
	}

	pub fn log(&self) -> Vec<ChaosBatch> {
		let mut out = self.batches.clone();
		if !self.pending.is_empty() {
			out.push(ChaosBatch::new(self.pending.clone()));
		}
		out
	}

	fn close_batch(&mut self) {
		if !self.pending.is_empty() {
			self.batches.push(ChaosBatch::new(mem::take(&mut self.pending)));
		}
	}

	fn observe(&mut self, row: &Row) {
		if let Some(at) = row.shape.time(&row.encoded).map(|time| time.to_epoch_millis()).filter(|&ms| ms > 0) {
			self.high_water = self.high_water.max(at as u64);
		}
	}
}

impl Model<GuestRow> for ReplayModel {
	type Expectation = Option<ViewClaim>;

	fn admit(&mut self, row: &GuestRow) -> bool {
		self.observe(&row.row);
		self.pending.push(ChaosEvent::Insert {
			row_number: row.row.number,
			row: row.row.clone(),
		});
		true
	}

	fn retract(&mut self, row: &GuestRow) {
		self.observe(&row.row);
		self.pending.push(ChaosEvent::Remove {
			row_number: row.row.number,
			row: row.row.clone(),
		});
	}

	fn update(&mut self, pre: &GuestRow, post: &GuestRow) {
		self.observe(&post.row);
		self.pending.push(ChaosEvent::Update {
			row_number: post.row.number,
			pre: pre.row.clone(),
			post: post.row.clone(),
		});
	}

	fn advance_ledger(&mut self, at_ms: u64) {
		self.ledger_ms = self.ledger_ms.max(at_ms);
	}

	fn live(&self) -> Option<ViewClaim> {
		None
	}

	fn all(&self) -> Option<ViewClaim> {
		None
	}

	fn after_drain(&self) -> Option<ViewClaim> {
		let claim = self.claim.as_ref()?;
		let log = self.log();
		let context = ChaosContext {
			drain_at_ms: self.ledger_ms,
			..claim.context.clone()
		};
		Some(ViewClaim::new(
			(claim.oracle)(&context, &log),
			claim.key_columns.clone(),
			claim.tolerances.clone(),
		))
	}

	fn step_complete(&mut self) {
		self.close_batch();
	}

	fn high_water(&self) -> u64 {
		self.high_water
	}
}

#[cfg(test)]
mod tests;
