// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! The three view sinks, partitioned and not, over inserts, updates and removes.
//!
//! A sink's output is compared off the view rows it writes rather than off `apply`, because the
//! stored rows are what commit log carries to every consumer. A step's writes are folded against the rows
//! already stored into the insert, update or remove a reader of the view would observe.
//!
//! Table and series sinks look close to an identity, which is why the layouts are driven separately:
//! what is under test is that coercion preserves values and that a partitioned write reaches the same
//! rows as an unpartitioned one. The ring buffer is where the oracle earns its keep, and the only
//! kind whose view is a proper subset of what arrived.

pub mod oracle;

use std::collections::HashMap;

use rand::RngExt;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::EncodedBytes,
		layout::RowLayout,
		shape::{RowFamily, RowShape, id::RowShapeId, registered::RegisteredRowShape},
		view::{Row, RowBase},
	},
};
use reifydb_flow::operator::sink::table::TableSink;
use reifydb_flow_async::{
	operator::sink::{
		DurableSink, ringbuffer_view::SinkRingBufferViewOperator, series_view::SinkSeriesViewOperator,
	},
	transaction::deferred::DeferredTransaction,
};
use reifydb_model::{
	actors::pending::PendingWrite,
	delta::RemoveVisibility,
	interface::{
		catalog::{
			column::{Column, ColumnIndex},
			flow::OperatorId,
			id::{
				column::ColumnId,
				object::{NamespaceId, ViewId},
			},
			namespace::Namespace,
			partition::PartitionColumn,
			series::SeriesKey,
			storage::StorageId,
			view::{RingBufferView, SeriesView, TableView, View, ViewKind},
		},
		change::{Change, Diff},
		flow::OperatorCapability,
		resolved::{ResolvedNamespace, view::ResolvedView},
	},
	key::any::TaggedKey,
	row::row_shape_from_columns,
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_testing::{
	chaos::{
		corpus::Corpus,
		fuzz::{run_reported, split},
		operator::{
			drive as driver,
			scenario::{BatchSize, Scenario},
			subject::Subject,
		},
	},
	sdk::builders::row_layout,
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, constraint::TypeConstraint, row_number::RowNumber, value_type::ValueType},
};

use crate::{
	framework::harness::Harness,
	operators::{aggregate::workload::AggregateWorkload, sink::oracle::SinkOracle},
};

const SINK: OperatorId = OperatorId(1);
const VIEW: ViewId = ViewId(42);
const NAMESPACE: NamespaceId = NamespaceId(1);

/// The partition column. The workload must hold it fixed across an update: a partitioned sink
/// refuses one that repartitions, which is a different path from the one under test.
const GROUP_COLUMN: &str = "g";
const VALUE_COLUMN: &str = "v";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
	Table,
	Series,

	/// Bounds a lane, not the sink as a whole.
	Ring {
		capacity: u64,
	},
}

impl Kind {
	/// None where the sink keeps everything it is given.
	fn capacity(self) -> Option<usize> {
		match self {
			Kind::Ring {
				capacity,
			} => Some(capacity as usize),
			_ => None,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
	Unpartitioned,
	Partitioned,
}

impl Layout {
	fn partition_by(self) -> Vec<PartitionColumn> {
		match self {
			Layout::Unpartitioned => vec![],
			Layout::Partitioned => vec![PartitionColumn::stored(GROUP_COLUMN)],
		}
	}
}

fn column(id: u64, name: &str, ty: ValueType, index: u8) -> Column {
	Column {
		id: ColumnId(id),
		name: name.to_string(),
		constraint: TypeConstraint::of(ty),
		properties: vec![],
		index: ColumnIndex(index),
		auto_increment: false,
		dictionary_id: None,
	}
}

// Matches generator::shape so a corpus row coerces without conversion. No dictionary column: those
// need a catalog-backed harness, and are recorded as uncovered rather than faked here.
fn columns() -> Vec<Column> {
	vec![column(1, GROUP_COLUMN, ValueType::Int32, 0), column(2, VALUE_COLUMN, ValueType::Int64, 1)]
}

fn namespace() -> Namespace {
	Namespace::Local {
		id: NAMESPACE,
		name: "chaos".to_string(),
		local_name: "chaos".to_string(),
		parent_id: NamespaceId::ROOT,
	}
}

fn resolved(def: View) -> ResolvedView {
	ResolvedView::new(
		Fragment::internal("sink"),
		ResolvedNamespace::new(Fragment::internal("chaos"), namespace()),
		def,
	)
}

/// United here because `Harness` is generic over a concrete `HostOperator`.
pub enum SinkOp {
	Table(TableSink),
	Series(SinkSeriesViewOperator),
	Ring(SinkRingBufferViewOperator),
}

impl DurableSink for SinkOp {
	fn id(&self) -> OperatorId {
		match self {
			SinkOp::Table(o) => o.id(),
			SinkOp::Series(o) => o.id(),
			SinkOp::Ring(o) => o.id(),
		}
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		match self {
			SinkOp::Table(o) => o.capabilities(),
			SinkOp::Series(o) => o.capabilities(),
			SinkOp::Ring(o) => o.capabilities(),
		}
	}

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError> {
		match self {
			SinkOp::Table(o) => DurableSink::apply(o, txn, change),
			SinkOp::Series(o) => o.apply(txn, change),
			SinkOp::Ring(o) => o.apply(txn, change),
		}
	}
}

pub fn build(kind: Kind, layout: Layout, runtime: RuntimeContext) -> SinkOp {
	let partition_by = layout.partition_by();

	match kind {
		Kind::Table => {
			let def = View::Table(TableView {
				id: VIEW,
				namespace: NAMESPACE,
				name: "sink_table".to_string(),
				kind: ViewKind::Deferred,
				columns: columns(),
				row_shape: RowShapeId(1),
				primary_key: None,
				partition_by: partition_by.clone(),
				sort: vec![],
			});
			let shape = RegisteredRowShape::new(
				row_shape_from_columns(RowFamily::Table, def.columns()),
				RowShapeId(1),
			);
			SinkOp::Table(
				TableSink::new(SINK, def, "ns::sink_table".to_string(), shape, runtime)
					.with_input_layout(Some(input_layout(RowFamily::Table))),
			)
		}
		Kind::Series => {
			let key = SeriesKey::Integer {
				column: VALUE_COLUMN.to_string(),
			};
			let def = View::Series(SeriesView {
				id: VIEW,
				namespace: NAMESPACE,
				name: "sink_series".to_string(),
				kind: ViewKind::Deferred,
				columns: columns(),
				row_shape: RowShapeId(1),
				primary_key: None,
				partition_by: partition_by.clone(),
				key: key.clone(),
				tag: None,
				sort: vec![],
			});
			let shape = RegisteredRowShape::new(
				row_shape_from_columns(RowFamily::Series, def.columns()),
				RowShapeId(1),
			);
			SinkOp::Series(
				SinkSeriesViewOperator::new(SINK, resolved(def), shape, key, partition_by, runtime)
					.with_input_layout(Some(input_layout(RowFamily::Series))),
			)
		}
		Kind::Ring {
			capacity,
		} => {
			let def = View::RingBuffer(RingBufferView {
				id: VIEW,
				namespace: NAMESPACE,
				name: "sink_ring".to_string(),
				kind: ViewKind::Deferred,
				columns: columns(),
				row_shape: RowShapeId(1),
				primary_key: None,
				partition_by: partition_by.clone(),
				capacity,
				sort: vec![],
			});
			let shape = RegisteredRowShape::new(
				row_shape_from_columns(RowFamily::RingBuffer, def.columns()),
				RowShapeId(1),
			);
			SinkOp::Ring(
				SinkRingBufferViewOperator::new(
					SINK,
					resolved(def),
					shape,
					capacity,
					partition_by,
					runtime,
				)
				.with_input_layout(Some(input_layout(RowFamily::RingBuffer))),
			)
		}
	}
}

fn input_layout(family: RowFamily) -> RowLayout {
	row_layout(&row_shape_from_columns(family, &columns())).expect("the sink columns have a layout")
}

/// Turns a step's view-row writes into the `Change` the framework expects.
pub struct SinkSubject {
	harness: Harness<SinkOp>,
	shape: RowShape,
	stored: HashMap<EncodedKey, (RowNumber, EncodedBytes)>,
	next: u64,
}

impl SinkSubject {
	fn new(harness: Harness<SinkOp>, kind: Kind) -> Self {
		let family = match kind {
			Kind::Table => RowFamily::Table,
			Kind::Series => RowFamily::Series,
			Kind::Ring {
				..
			} => RowFamily::RingBuffer,
		};
		Self {
			harness,
			shape: row_shape_from_columns(family, &columns()),
			stored: HashMap::new(),
			next: 0,
		}
	}

	fn decode(&self, number: RowNumber, bytes: &EncodedBytes) -> Result<Vec<Row>, ValueError> {
		Ok(vec![Row::new(
			vec![RowBase::new(bytes.clone(), self.shape.clone(), number)].into(),
			vec![Value::Uint64(number.0)].into(),
		)])
	}

	fn diff_of(&mut self, key: EncodedKey, write: PendingWrite) -> Result<Option<Diff>, ValueError> {
		match write {
			PendingWrite::Set(post) => match self.stored.get(&key).cloned() {
				Some((number, pre)) => {
					let diff =
						Diff::update(self.decode(number, &pre)?, self.decode(number, &post)?);
					self.stored.insert(key, (number, post));
					Ok(Some(diff))
				}
				None => {
					self.next += 1;
					let number = RowNumber(self.next);
					let diff = Diff::insert(self.decode(number, &post)?);
					self.stored.insert(key, (number, post));
					Ok(Some(diff))
				}
			},
			PendingWrite::Remove {
				announce,
			} => match (self.stored.remove(&key), announce) {
				(Some((number, pre)), RemoveVisibility::Announced) => {
					Ok(Some(Diff::remove(self.decode(number, &pre)?)))
				}
				_ => Ok(None),
			},
		}
	}
}

fn is_view_row(key: &EncodedKey) -> bool {
	let view = StorageId::View(VIEW);
	match TaggedKey::decode(key) {
		Some(TaggedKey::Row(key)) => key.storage == view,
		Some(TaggedKey::PartitionedRow(key)) => key.storage == view,
		Some(TaggedKey::SeriesRow(key)) => key.storage == view,
		Some(TaggedKey::PartitionedSeriesRow(key)) => key.storage == view,
		_ => false,
	}
}

impl Subject for SinkSubject {
	fn apply(&mut self, change: Change) -> Result<Change, ValueError> {
		let version = change.version;
		let changed_at = change.changed_at;
		let step = self.harness.apply_sink(change)?;

		let mut diffs: Vec<Diff> = Vec::new();
		for (key, write) in step.writes {
			if !is_view_row(&key) {
				continue;
			}
			if let Some(diff) = self.diff_of(key, write)? {
				diffs.push(diff);
			}
		}
		Ok(Change::from_flow(SINK, version, diffs, changed_at))
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(Some(row_layout(&self.shape)?))
	}

	fn tick(&mut self, _at_ms: u64) -> Result<Option<Change>, ValueError> {
		// No sink seals on the generic timer. Row-TTL eviction needs a timer kind the subject cannot
		// carry, so it stays uncovered and the sweeps keep tick_pct at 0.
		Ok(None)
	}
}

#[derive(Debug, Clone)]
pub struct Params {
	pub kind: Kind,
	pub layout: Layout,
	pub groups: i32,
	pub value_ceiling: i64,
	pub steps: u32,
	pub batch_max: u32,
	pub live_max: usize,
	pub remove_pct: u32,
	pub update_pct: u32,
}

pub fn drive(seed: u64, params: Params) -> Corpus {
	let harness = Harness::new(|runtime| build(params.kind, params.layout, runtime));
	let mut subject = SinkSubject::new(harness, params.kind);
	let workload = AggregateWorkload {
		groups: params.groups,
		value_ceiling: params.value_ceiling,
	};
	let mut model = SinkOracle::new(params.kind.capacity(), params.layout == Layout::Partitioned);

	driver::drive(
		seed,
		Scenario::mixed(params.steps)
			.with_batch(BatchSize::Geometric {
				p: 0.45,
				max: params.batch_max,
			})
			.with_mix(params.remove_pct, params.update_pct, 0)
			.with_live_max(params.live_max),
		&mut subject,
		&workload,
		&mut model,
	)
	.assert_clean()
	.corpus
}

pub fn random_params(seed: u64) -> (u64, Params) {
	let (mut rng, sequence_seed) = split(seed);
	let batch_max = rng.random_range(1..=8u32);
	let live_max = rng.random_range(8..=40usize);
	let kind = match rng.random_range(0..3u32) {
		0 => Kind::Table,
		1 => Kind::Series,
		// Drawn against live_max so both the evicting and non-evicting regimes are reached.
		_ => Kind::Ring {
			capacity: rng.random_range(1..=(live_max as u64 + 4)),
		},
	};
	let layout = match rng.random_range(0..2u32) {
		0 => Layout::Unpartitioned,
		_ => Layout::Partitioned,
	};
	let params = Params {
		kind,
		layout,
		groups: rng.random_range(1..=5i32),
		value_ceiling: rng.random_range(4..=100i64),
		batch_max,
		steps: rng.random_range(30..=90u32).min((320 / batch_max).max(30)),
		live_max,
		remove_pct: rng.random_range(5..=35u32),
		update_pct: rng.random_range(20..=50u32),
	};
	(sequence_seed, params)
}

pub fn drive_random(seed: u64) {
	let (sequence_seed, params) = random_params(seed);
	let run = params.clone();
	run_reported("sink_random_chaos", sequence_seed, &params, || {
		drive(sequence_seed, run);
	});
}

/// One per cell, so a regression names the cell it broke.
pub fn params(kind: Kind, layout: Layout) -> Params {
	Params {
		kind,
		layout,
		groups: 3,
		value_ceiling: 40,
		steps: 60,
		batch_max: 5,
		live_max: 24,
		remove_pct: 20,
		update_pct: 35,
	}
}
