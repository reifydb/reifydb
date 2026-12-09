// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	alloc::{GlobalAlloc, Layout},
	hint::black_box,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb::{Database, embedded};
use reifydb_allocator::backend::ALLOCATOR as BACKEND;
use reifydb_benches::{BenchReport, env_flag, env_usize};
use reifydb_core::value::{
	batch::{
		batch,
		combine::concat,
		select::{filter, take_rows},
	},
	column::{builder::ColumnBuilder, factory, nulls::with_nulls},
};
use reifydb_runtime::context::clock::Clock;
use reifydb_store_column::{
	block::{BlockData, ColumnChunks},
	compress::Compressor,
	native::ColumnWriter,
	reader::BlockReader,
	session::new_session,
};
use reifydb_value::value::{
	Value,
	column_view::ColumnView,
	datetime::DateTime,
	decimal::Decimal,
	duration::Duration,
	system_columns::SystemColumn,
	uuid::Uuid7,
	value_type::{ValueType, field::from_field},
};
use uuid::Uuid;

const ROWS_DEFAULT: usize = 1_000_000;
const REPEATS_DEFAULT: usize = 5;
const CHUNK_ROWS: usize = 65_536;
const SCAN_BATCH: usize = 1_024;
const CONCAT_BATCHES: usize = 16;
const INSERT_BATCH: usize = 1_000;
const GROUPS: u64 = 1_000;

struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);

fn count(size: usize) {
	ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
	ALLOCATED_BYTES.fetch_add(size as u64, Ordering::Relaxed);
}

// SAFETY: every method forwards its arguments unchanged to jemalloc, which upholds the GlobalAlloc contract.
unsafe impl GlobalAlloc for Counting {
	unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
		count(layout.size());
		// SAFETY: the caller's layout guarantees are passed to jemalloc unchanged.
		unsafe { BACKEND.alloc(layout) }
	}

	unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
		count(layout.size());
		// SAFETY: the caller's layout guarantees are passed to jemalloc unchanged.
		unsafe { BACKEND.alloc_zeroed(layout) }
	}

	unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
		// SAFETY: ptr was returned by this allocator for exactly this layout, as the caller guarantees.
		unsafe { BACKEND.dealloc(ptr, layout) }
	}

	unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
		count(new_size);
		// SAFETY: ptr, layout and new_size satisfy the realloc contract, as the caller guarantees.
		unsafe { BACKEND.realloc(ptr, layout, new_size) }
	}
}

#[global_allocator]
static GLOBAL: Counting = Counting;

struct Sample {
	elapsed: Duration,
	allocations: u64,
	bytes: u64,
}

fn measure<S, T>(repeats: usize, mut setup: impl FnMut() -> S, mut run: impl FnMut(S) -> T) -> Sample {
	let mut samples: Vec<Sample> = (0..repeats)
		.map(|_| {
			let input = setup();
			let allocations = ALLOCATIONS.load(Ordering::Relaxed);
			let bytes = ALLOCATED_BYTES.load(Ordering::Relaxed);
			let started = Clock::Real.instant();
			let output = run(input);
			let elapsed = started.elapsed().into();
			let sample = Sample {
				elapsed,
				allocations: ALLOCATIONS.load(Ordering::Relaxed) - allocations,
				bytes: ALLOCATED_BYTES.load(Ordering::Relaxed) - bytes,
			};
			drop(black_box(output));
			sample
		})
		.collect();
	samples.sort_by_key(|sample| sample.elapsed);
	samples.swap_remove(samples.len() / 2)
}

fn record(report: &mut BenchReport, label: &str, rows: usize, sample: Sample) {
	let label = format!("{label} allocs={} alloc_bytes={}", sample.allocations, sample.bytes);
	report.record_throughput(&label, rows as u64, sample.elapsed.to_std());
}

fn mix(i: usize) -> u64 {
	let mut z = (i as u64).wrapping_add(0x9e37_79b9_7f4a_7c15);
	z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
	z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
	z ^ (z >> 31)
}

fn unit(i: usize) -> f64 {
	(mix(i) >> 11) as f64 / (1u64 << 53) as f64
}

fn group(i: usize) -> i32 {
	(mix(i) % GROUPS) as i32
}

fn name(i: usize) -> String {
	format!("user_{i}")
}

fn maybe(i: usize) -> Option<i32> {
	(!i.is_multiple_of(7)).then_some(i as i32)
}

fn uuid7(i: usize) -> Uuid7 {
	Uuid7(Uuid::from_u128(((i as u128 + 1) << 80) | (0x7 << 76) | (0x2 << 62)))
}

fn stamp(i: usize) -> DateTime {
	DateTime::from_nanos(i as i64)
}

fn value_sets(rows: usize) -> Vec<(&'static str, ValueType, Vec<Value>)> {
	let values = |f: fn(usize) -> Value| (0..rows).map(f).collect::<Vec<_>>();
	vec![
		("bool", ValueType::Bool, values(|i| Value::Bool(mix(i) & 1 == 0))),
		("int32", ValueType::Int32, values(|i| Value::Int32(mix(i) as i32))),
		("int64", ValueType::Int64, values(|i| Value::Int64(mix(i) as i64))),
		("float64", ValueType::Float64, values(|i| Value::float64(unit(i)))),
		(
			"datetime",
			ValueType::DateTime,
			values(|i| {
				Value::DateTime(DateTime::from_nanos(
					i64::try_from(mix(i) >> 2).expect("bench datetime fits in i64 nanos"),
				))
			}),
		),
		("uuid7", ValueType::Uuid7, values(|i| Value::Uuid7(uuid7(i)))),
		("utf8", ValueType::Utf8, values(|i| Value::Utf8(name(i)))),
		("decimal", ValueType::DECIMAL, values(|i| Value::Decimal(Decimal::from((mix(i) % 1_000_000) as i64)))),
		(
			"option_int32",
			ValueType::Option(Box::new(ValueType::Int32)),
			values(|i| maybe(i).map(Value::Int32).unwrap_or_else(|| Value::none_of(ValueType::Int32))),
		),
	]
}

fn columns_fixture(start: usize, end: usize) -> RecordBatch {
	let rows = start..end;
	batch(vec![
		factory::int64("id", rows.clone().map(|i| i as i64)),
		factory::int32("g", rows.clone().map(group)),
		factory::float64("v", rows.clone().map(unit)),
		factory::utf8("name", rows.clone().map(name)),
		masked(
			factory::int32("maybe", rows.clone().map(|i| maybe(i).unwrap_or_default())),
			rows.clone().map(|i| maybe(i).is_some()).collect::<Vec<_>>(),
		),
		factory::uuid7("uid", rows.map(uuid7)),
	])
	.expect("bench columns share one length")
}

fn block_data(rows: usize, compressor: &Compressor) -> Arc<BlockData> {
	let schema = vec![
		(SystemColumn::RowNumbers.name().to_string(), ValueType::Uint64, false),
		(SystemColumn::CreatedAt.name().to_string(), ValueType::DateTime, false),
		(SystemColumn::UpdatedAt.name().to_string(), ValueType::DateTime, false),
		("id".to_string(), ValueType::Int64, false),
		("g".to_string(), ValueType::Int32, false),
		("v".to_string(), ValueType::Float64, false),
		("name".to_string(), ValueType::Utf8, false),
		("maybe".to_string(), ValueType::Int32, true),
	];
	let mut per_column: Vec<Option<ColumnChunks>> = vec![None; schema.len()];
	for start in (0..rows).step_by(CHUNK_ROWS) {
		let chunk = start..(start + CHUNK_ROWS).min(rows);
		let parts = [
			factory::uint64(SystemColumn::RowNumbers.name(), chunk.clone().map(|i| i as u64 + 1)),
			factory::datetime(SystemColumn::CreatedAt.name(), chunk.clone().map(stamp)),
			factory::datetime(SystemColumn::UpdatedAt.name(), chunk.clone().map(stamp)),
			factory::int64("id", chunk.clone().map(|i| i as i64)),
			factory::int32("g", chunk.clone().map(group)),
			factory::float64("v", chunk.clone().map(unit)),
			factory::utf8("name", chunk.clone().map(name)),
			masked(
				factory::int32("maybe", chunk.clone().map(|i| maybe(i).unwrap_or_default())),
				chunk.map(|i| maybe(i).is_some()).collect::<Vec<_>>(),
			),
		];
		for ((slot, part), (_, ty, _)) in per_column.iter_mut().zip(parts).zip(&schema) {
			let field_type = from_field(&part.0).expect("bench field has a field type");
			let view = ColumnView::try_from(&part).expect("bench chunk has a view");
			let mut writer = ColumnWriter::new(&field_type);
			for row in 0..view.len() {
				writer.append_value(view.get_value(row)).expect("bench cell writes");
			}
			let array = writer.finish();
			let compressed = compressor.compress(ty.clone(), field_type, array).expect("bench chunk compresses");
			match slot {
				None => *slot = Some(compressed),
				Some(column) => column.chunks.extend(compressed.chunks),
			}
		}
	}
	Arc::new(BlockData::new(Arc::new(schema), per_column.into_iter().map(|c| c.expect("rows > 0")).collect()))
}

fn bench_push(report: &mut BenchReport, rows: usize, repeats: usize) {
	for (label, ty, values) in value_sets(rows) {
		let sample = measure(
			repeats,
			|| values.clone(),
			|values| {
				let mut builder = ColumnBuilder::with_capacity(ty.clone(), rows);
				for value in values {
					builder.push_value(value);
				}
				builder.finish(label)
			},
		);
		record(report, &format!("push_value/{label}"), rows, sample);
	}

	let sample = measure(
		repeats,
		|| (),
		|()| {
			let mut builder = ColumnBuilder::with_capacity(ValueType::Int32, rows);
			for i in 0..rows {
				builder.push(mix(i) as i32);
			}
			builder.finish("int32")
		},
	);
	record(report, "push/int32", rows, sample);

	let names: Vec<String> = (0..rows).map(name).collect();
	let sample = measure(
		repeats,
		|| (),
		|()| {
			let mut builder = ColumnBuilder::with_capacity(ValueType::Utf8, rows);
			for name in &names {
				builder.push(name.as_str());
			}
			builder.finish("utf8")
		},
	);
	record(report, "push/utf8", rows, sample);
}

fn bench_columns(report: &mut BenchReport, rows: usize, repeats: usize) {
	let columns = columns_fixture(0, rows);

	let mask = BooleanBuffer::collect_bool(rows, |i| mix(i) & 1 == 0);
	let sample = measure(
		repeats,
		|| columns.clone(),
		|columns| filter(&columns, &mask).expect("filter keeps column lengths aligned"),
	);
	record(report, "filter/half", rows, sample);

	let indices: Vec<usize> = (0..rows / 10).map(|i| (mix(i) % rows as u64) as usize).collect();
	let sample = measure(repeats, || (), |()| take_rows(&columns, &indices).unwrap());
	record(report, "take/random_tenth", indices.len(), sample);

	let per_batch = rows.div_ceil(CONCAT_BATCHES);
	let batches: Vec<RecordBatch> = (0..rows)
		.step_by(per_batch)
		.map(|start| columns_fixture(start, (start + per_batch).min(rows)))
		.collect();
	let sample = measure(repeats, || batches.clone(), |batches| concat(&batches).expect("batches share one shape"));
	record(report, "concat/16", rows, sample);

	let session = new_session();
	let data = block_data(rows, &Compressor::new(session.clone()));
	let sample = measure(
		repeats,
		|| (),
		|()| {
			let mut seen = 0usize;
			for batch in BlockReader::new(Arc::clone(&data), SCAN_BATCH, session.clone()) {
				seen += batch.expect("block batch materializes").len();
			}
			assert_eq!(seen, rows, "block scan must return every row");
			seen
		},
	);
	record(report, "block_scan/full", rows, sample);
}

fn insert_statement(start: usize, end: usize) -> String {
	let rows: Vec<String> = (start..end)
		.map(|i| {
			let maybe = maybe(i).map(|m| m.to_string()).unwrap_or_else(|| "none".to_string());
			format!(
				"{{ id: {i}, g: {}, v: {:.6}, name: '{}', maybe: {maybe} }}",
				group(i),
				unit(i),
				name(i)
			)
		})
		.collect();
	format!("INSERT bench::facts [{}]", rows.join(", "))
}

fn seeded_database(report: &mut BenchReport, rows: usize) -> Database {
	let db = embedded::memory().build().expect("embedded database builds");
	db.admin_as_root("create namespace bench", ()).expect("namespace is created");
	db.admin_as_root(
		"create table bench::facts { id: int64, g: int32, v: float64, name: utf8, maybe: Option(int32) }",
		(),
	)
	.expect("table is created");
	let statements: Vec<String> = (0..rows)
		.step_by(INSERT_BATCH)
		.map(|start| insert_statement(start, (start + INSERT_BATCH).min(rows)))
		.collect();
	let sample = measure(
		1,
		|| (),
		|()| {
			for statement in &statements {
				db.command_as_root(statement, ()).expect("insert batch commits");
			}
		},
	);
	record(report, "engine/insert", rows, sample);
	db
}

fn bench_engine(report: &mut BenchReport, rows: usize, repeats: usize) {
	let db = seeded_database(report, rows);
	let queries = [
		("engine/scan", "from bench::facts"),
		("engine/filter", "from bench::facts filter v > 0.5"),
		("engine/sort", "from bench::facts sort { v }"),
		("engine/group_by", "from bench::facts aggregate { total: math::sum(v), n: math::count(v) } by { g }"),
		("engine/distinct", "from bench::facts distinct { g }"),
	];
	for (label, rql) in queries {
		let sample = measure(repeats, || (), |()| db.query_as_root(rql, ()).expect("bench query executes"));
		record(report, label, rows, sample);
	}
}

fn main() {
	let rows = env_usize("ROWS", ROWS_DEFAULT);
	let engine_rows = env_usize("ENGINE_ROWS", rows);
	let repeats = env_usize("REPEATS", REPEATS_DEFAULT);
	println!("rows={rows} engine_rows={engine_rows} repeats={repeats}");

	let mut report = BenchReport::new("columns");
	bench_push(&mut report, rows, repeats);
	bench_columns(&mut report, rows, repeats);
	if !env_flag("SKIP_ENGINE") {
		bench_engine(&mut report, engine_rows, repeats);
	}
	report.save();
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
