// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! The one source operator, built from each of the four source kinds, over inserts, updates and removes.
//!
//! All four kinds share one `apply`, so the matrix is not four contracts but a guard on the column
//! shapes each kind builds. What is actually under test is dictionary decode, the only thing a
//! source does: a plain column passes through untouched and a sweep over one would prove nothing.
//!
//! The retracted half is NOT covered here and cannot be: a folded view keys an update's `pre` by row
//! number and never reads its values, so a decode that skips `pre` passes every iteration. That half
//! is held by `regression/update_pre_fidelity.rs`, which reads the diffs directly.

pub mod oracle;
pub mod workload;

use std::{collections::HashMap, sync::Arc};

use rand::RngExt;
use reifydb_codec::row::{layout::RowLayout, shape::RowFamily};
use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::{
			flow::OperatorId,
			id::{
				buffer::RingBufferId,
				object::{NamespaceId, TableId, ViewId},
			},
			ringbuffer::RingBuffer,
			series::SeriesKey,
			table::Table,
			view::{SeriesView, View, ViewKind},
		},
		change::Change,
		flow::OperatorCapability,
	},
};
use reifydb_flow::operator::source::SourceOperator;
use reifydb_flow_async::operator::{HostOperator, host::HostContext};
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_chaos::{
	corpus::Corpus,
	fuzz::{run_reported, split},
	operator::{
		drive as driver,
		scenario::{BatchSize, Scenario},
	},
};
use reifydb_value::error::ValueError;

use crate::{
	framework::harness::Harness,
	operators::source::{
		oracle::SourceOracle,
		workload::{SourceWorkload, VALUE_COLUMN},
	},
};

pub const SOURCE: OperatorId = OperatorId(0);

const NAMESPACE: &str = "chaos";
const DICTIONARY: &str = "syms";

pub const MATRIX: [Kind; 4] = [Kind::Series, Kind::Table, Kind::View, Kind::RingBuffer];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
	Series,
	Table,
	View,
	RingBuffer,
}

/// United here because `Harness` is generic over a concrete `HostOperator`.
pub enum SourceOp {
	Series(SourceOperator),
	Table(SourceOperator),
	View(SourceOperator),
	RingBuffer(SourceOperator),
}

impl HostOperator for SourceOp {
	fn id(&self) -> OperatorId {
		match self {
			SourceOp::Series(o) => HostOperator::id(o),
			SourceOp::Table(o) => HostOperator::id(o),
			SourceOp::View(o) => HostOperator::id(o),
			SourceOp::RingBuffer(o) => HostOperator::id(o),
		}
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		match self {
			SourceOp::Series(o) => HostOperator::capabilities(o),
			SourceOp::Table(o) => HostOperator::capabilities(o),
			SourceOp::View(o) => HostOperator::capabilities(o),
			SourceOp::RingBuffer(o) => HostOperator::capabilities(o),
		}
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		match self {
			SourceOp::Series(o) => o.apply(host, change),
			SourceOp::Table(o) => o.apply(host, change),
			SourceOp::View(o) => o.apply(host, change),
			SourceOp::RingBuffer(o) => o.apply(host, change),
		}
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		match self {
			SourceOp::Series(o) => HostOperator::output_layout(o),
			SourceOp::Table(o) => HostOperator::output_layout(o),
			SourceOp::View(o) => HostOperator::output_layout(o),
			SourceOp::RingBuffer(o) => HostOperator::output_layout(o),
		}
	}
}

// The defs only have to name the two columns; a source reads its column list for `output_layout`
// and never consults it while decoding.
fn series_view() -> View {
	View::Series(SeriesView {
		id: ViewId(42),
		namespace: NamespaceId(1),
		name: "src".to_string(),
		kind: ViewKind::Deferred,
		columns: vec![],
		primary_key: None,
		partition_by: vec![],
		key: SeriesKey::Integer {
			column: VALUE_COLUMN.to_string(),
		},
		tag: None,
		sort: vec![],
	})
}

fn table() -> Table {
	Table {
		id: TableId(7),
		namespace: NamespaceId(1),
		name: "src".to_string(),
		columns: vec![],
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	}
}

fn ringbuffer() -> RingBuffer {
	RingBuffer {
		id: RingBufferId(11),
		namespace: NamespaceId(1),
		name: "src".to_string(),
		columns: vec![],
		primary_key: None,
		capacity: 64,
		partition_by: vec![],
		time: TimeSource::Processing,
	}
}

pub fn build(kind: Kind) -> SourceOp {
	match kind {
		Kind::Series => SourceOp::Series(
			SourceOperator::from_columns(SOURCE, &[], HashMap::new(), RowFamily::Series).unwrap(),
		),
		Kind::Table => SourceOp::Table(
			SourceOperator::from_columns(SOURCE, &table().columns, HashMap::new(), RowFamily::Table)
				.unwrap(),
		),
		Kind::View => SourceOp::View(
			SourceOperator::from_columns(
				SOURCE,
				series_view().columns(),
				HashMap::new(),
				RowFamily::Series,
			)
			.unwrap(),
		),
		Kind::RingBuffer => SourceOp::RingBuffer(
			SourceOperator::from_columns(
				SOURCE,
				&ringbuffer().columns,
				HashMap::new(),
				RowFamily::RingBuffer,
			)
			.unwrap(),
		),
	}
}

fn declare(engine: &TestEngine) {
	engine.admin(&format!("CREATE NAMESPACE {NAMESPACE}"));
	engine.admin(&format!("CREATE DICTIONARY {NAMESPACE}::{DICTIONARY} FOR utf8 AS uint16"));
}

#[derive(Debug, Clone)]
pub struct Params {
	pub kind: Kind,
	pub steps: u32,
	pub batch_max: u32,
	pub live_max: usize,
	pub remove_pct: u32,
	pub update_pct: u32,
}

pub fn drive(seed: u64, params: Params) -> Corpus {
	let mut harness = Harness::with_engine(|engine, _| {
		declare(engine);
		build(params.kind)
	})
	.with_dictionaries();

	let catalog = harness.engine().inner().catalog().clone();
	let namespace = catalog.cache().find_namespace_by_name(NAMESPACE).expect("the namespace was declared");
	let dictionary = catalog
		.cache()
		.find_dictionary_by_name(namespace.id(), DICTIONARY)
		.expect("the dictionary was declared");

	let workload = SourceWorkload {
		dictionary,
		registry: harness.dictionary_registry(),
		interned: Default::default(),
	};
	let mut model = SourceOracle::new(Arc::clone(&workload.interned));

	driver::drive(
		seed,
		Scenario::mixed(params.steps)
			.with_batch(BatchSize::Geometric {
				p: 0.45,
				max: params.batch_max,
			})
			.with_mix(params.remove_pct, params.update_pct, 0)
			.with_live_max(params.live_max),
		&mut harness,
		&workload,
		&mut model,
	)
	.assert_clean()
	.corpus
}

pub fn params(kind: Kind) -> Params {
	Params {
		kind,
		steps: 60,
		batch_max: 5,
		live_max: 24,
		remove_pct: 20,
		update_pct: 35,
	}
}

pub fn random_params(seed: u64) -> (u64, Params) {
	let (mut rng, sequence_seed) = split(seed);
	let batch_max = rng.random_range(1..=8u32);
	let params = Params {
		kind: MATRIX[rng.random_range(0..MATRIX.len())],
		batch_max,
		steps: rng.random_range(30..=90u32).min((320 / batch_max).max(30)),
		live_max: rng.random_range(8..=40usize),
		remove_pct: rng.random_range(5..=35u32),
		update_pct: rng.random_range(20..=50u32),
	};
	(sequence_seed, params)
}

pub fn drive_random(seed: u64) {
	let (sequence_seed, params) = random_params(seed);
	let run = params.clone();
	run_reported("source_random_chaos", sequence_seed, &params, || {
		drive(sequence_seed, run);
	});
}
