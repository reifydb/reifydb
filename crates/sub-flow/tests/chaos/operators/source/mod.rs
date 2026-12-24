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

use std::sync::Arc;

use rand::RngExt;
use reifydb_codec::row::{
	layout::RowLayout,
	shape::{RowFamily, id::RowShapeId},
};
use reifydb_flow::operator::source::SourceOperator;
use reifydb_flow_async::operator::{HostOperator, OperatorOutput, host::HostContext};
use reifydb_model::{
	common::{CommitVersion, TimeSource},
	interface::{
		catalog::{
			column::{Column, ColumnIndex},
			flow::OperatorId,
			id::{
				buffer::RingBufferId,
				column::ColumnId,
				object::{NamespaceId, TableId, ViewId},
			},
			ringbuffer::RingBuffer,
			series::SeriesKey,
			table::Table,
			view::{RingBufferView, SeriesView, TableView, View, ViewKind},
		},
		change::Change,
		flow::OperatorCapability,
	},
};
use reifydb_testing::{
	chaos::{
		corpus::Corpus,
		fuzz::{run_reported, split},
		operator::{
			drive as driver,
			scenario::{BatchSize, Scenario},
		},
	},
	engine::TestEngine,
};
use reifydb_value::{
	error::ValueError,
	value::{constraint::TypeConstraint, dictionary::DictionaryId, value_type::ValueType},
};

use crate::{
	framework::harness::Harness,
	operators::source::{
		oracle::SourceOracle,
		workload::{SYMBOL_COLUMN, SourceWorkload, VALUE_COLUMN},
	},
};

pub const SOURCE: OperatorId = OperatorId(0);

const NAMESPACE: &str = "chaos";
const DICTIONARY: &str = "syms";

pub const MATRIX: [Kind; 6] =
	[Kind::Series, Kind::Table, Kind::ViewTable, Kind::ViewRingBuffer, Kind::ViewSeries, Kind::RingBuffer];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
	Series,
	Table,
	ViewTable,
	ViewRingBuffer,
	ViewSeries,
	RingBuffer,
}

impl Kind {
	fn view(self, dictionary: DictionaryId) -> Option<View> {
		match self {
			Kind::ViewTable => Some(table_view(dictionary)),
			Kind::ViewRingBuffer => Some(ringbuffer_view(dictionary)),
			Kind::ViewSeries => Some(series_view(dictionary)),
			Kind::Series | Kind::Table | Kind::RingBuffer => None,
		}
	}

	pub fn family(self, dictionary: DictionaryId) -> RowFamily {
		match self {
			Kind::Series => RowFamily::Series,
			Kind::Table => RowFamily::Table,
			Kind::RingBuffer => RowFamily::RingBuffer,
			Kind::ViewTable | Kind::ViewRingBuffer | Kind::ViewSeries => {
				self.view(dictionary).expect("a view kind builds a view").storage_kind().row_family()
			}
		}
	}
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

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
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
fn columns(dictionary: DictionaryId) -> Vec<Column> {
	vec![
		Column {
			id: ColumnId(1),
			name: SYMBOL_COLUMN.to_string(),
			constraint: TypeConstraint::of(ValueType::Utf8),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: Some(dictionary),
		},
		Column {
			id: ColumnId(2),
			name: VALUE_COLUMN.to_string(),
			constraint: TypeConstraint::of(ValueType::Int64),
			properties: vec![],
			index: ColumnIndex(1),
			auto_increment: false,
			dictionary_id: None,
		},
	]
}

fn table_view(dictionary: DictionaryId) -> View {
	View::Table(TableView {
		id: ViewId(43),
		namespace: NamespaceId(1),
		name: "src".to_string(),
		kind: ViewKind::Deferred,
		columns: columns(dictionary),
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		sort: vec![],
	})
}

fn ringbuffer_view(dictionary: DictionaryId) -> View {
	View::RingBuffer(RingBufferView {
		id: ViewId(44),
		namespace: NamespaceId(1),
		name: "src".to_string(),
		kind: ViewKind::Deferred,
		columns: columns(dictionary),
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		capacity: 64,
		sort: vec![],
	})
}

fn series_view(dictionary: DictionaryId) -> View {
	View::Series(SeriesView {
		id: ViewId(42),
		namespace: NamespaceId(1),
		name: "src".to_string(),
		kind: ViewKind::Deferred,
		columns: columns(dictionary),
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		key: SeriesKey::Integer {
			column: VALUE_COLUMN.to_string(),
		},
		tag: None,
		sort: vec![],
	})
}

fn table(dictionary: DictionaryId) -> Table {
	Table {
		id: TableId::persistent(7),
		namespace: NamespaceId(1),
		name: "src".to_string(),
		columns: columns(dictionary),
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	}
}

fn ringbuffer(dictionary: DictionaryId) -> RingBuffer {
	RingBuffer {
		id: RingBufferId::persistent(11),
		namespace: NamespaceId(1),
		name: "src".to_string(),
		columns: columns(dictionary),
		row_shape: RowShapeId(1),
		primary_key: None,
		capacity: 64,
		partition_by: vec![],
		time: TimeSource::Processing,
	}
}

pub fn build(kind: Kind, dictionary: DictionaryId) -> SourceOp {
	match kind {
		Kind::Series => SourceOp::Series(
			SourceOperator::from_columns(SOURCE, &columns(dictionary), RowFamily::Series).unwrap(),
		),
		Kind::Table => SourceOp::Table(
			SourceOperator::from_columns(SOURCE, &table(dictionary).columns, RowFamily::Table).unwrap(),
		),
		Kind::ViewTable | Kind::ViewRingBuffer | Kind::ViewSeries => {
			let view = kind.view(dictionary).expect("a view kind builds a view");
			SourceOp::View(
				SourceOperator::from_columns(SOURCE, view.columns(), view.storage_kind().row_family())
					.unwrap(),
			)
		}
		Kind::RingBuffer => SourceOp::RingBuffer(
			SourceOperator::from_columns(SOURCE, &ringbuffer(dictionary).columns, RowFamily::RingBuffer)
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
		let catalog = engine.inner().catalog();
		let cache = catalog.cache();
		let namespace = cache
			.find_namespace_by_name_at(NAMESPACE, CommitVersion(u64::MAX))
			.expect("the namespace was declared");
		let dictionary = cache
			.find_dictionary_by_name_at(namespace.id(), DICTIONARY, CommitVersion(u64::MAX))
			.expect("the dictionary was declared");
		build(params.kind, dictionary.id)
	})
	.with_dictionaries();

	let catalog = harness.engine().inner().catalog().clone();
	let namespace = catalog
		.cache()
		.find_namespace_by_name_at(NAMESPACE, CommitVersion(u64::MAX))
		.expect("the namespace was declared");
	let dictionary = catalog
		.cache()
		.find_dictionary_by_name_at(namespace.id(), DICTIONARY, CommitVersion(u64::MAX))
		.expect("the dictionary was declared");

	let workload = SourceWorkload {
		family: params.kind.family(dictionary.id),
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
