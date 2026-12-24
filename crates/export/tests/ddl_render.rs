// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_export::{
	model::{NameResolver, ResolvedDictionary, ResolvedSumType, ResolvedVariant},
	render::ddl::{
		render_dictionary, render_enum, render_namespace, render_queue, render_ringbuffer, render_series,
		render_table,
	},
};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column::{Column, ColumnIndex},
		dictionary::Dictionary,
		id::{
			buffer::{QueueId, RingBufferId, SeriesId},
			column::ColumnId,
			object::{NamespaceId, TableId},
		},
		partition::PartitionColumn,
		queue::{Queue, QueueDispatch, QueueDone, QueueRetry},
		ringbuffer::RingBuffer,
		series::{Series, SeriesEncoding, SeriesKey, TimestampPrecision},
		storage::StorageId,
		sumtype::{Field, SumType, SumTypeKind, Variant},
		table::Table,
	},
	row::{RowSettings, Ttl},
};
use reifydb_value::value::{
	Value,
	constraint::{Constraint, TypeConstraint, bytes::FieldBytes},
	dictionary::DictionaryId,
	duration::Duration,
	sumtype::SumTypeId,
	value_type::{ValueType, type_spec::TypeSpec},
};

const NS: u64 = 100;
const DICT: u64 = 7;
const SUM: u64 = 9;
const SUM2: u64 = 11;

fn resolver() -> NameResolver {
	let mut r = NameResolver::empty();
	r.namespaces.insert(NS, "sales".to_string());
	r.dictionaries.insert(
		DICT,
		ResolvedDictionary {
			qualified_name: "sales::tokens".to_string(),
			value_type: ValueType::Utf8,
		},
	);
	r.sumtypes.insert(
		SUM,
		ResolvedSumType {
			qualified_name: "sales::status".to_string(),
			variants: vec![
				ResolvedVariant {
					tag: 0,
					name: "active".to_string(),
					fields: vec![],
				},
				ResolvedVariant {
					tag: 1,
					name: "inactive".to_string(),
					fields: vec![],
				},
			],
		},
	);
	r.sumtypes.insert(
		SUM2,
		ResolvedSumType {
			qualified_name: "sales::shape".to_string(),
			variants: vec![
				ResolvedVariant {
					tag: 0,
					name: "circle".to_string(),
					fields: vec!["radius".to_string()],
				},
				ResolvedVariant {
					tag: 1,
					name: "rectangle".to_string(),
					fields: vec!["width".to_string(), "height".to_string()],
				},
			],
		},
	);
	r
}

fn column(id: u64, name: &str, constraint: TypeConstraint) -> Column {
	Column {
		id: ColumnId(id),
		name: name.to_string(),
		constraint,
		properties: vec![],
		index: ColumnIndex(id as u8),
		auto_increment: false,
		dictionary_id: None,
	}
}

fn table(name: &str, columns: Vec<Column>) -> Table {
	Table {
		id: TableId::persistent(1),
		namespace: NamespaceId(NS),
		name: name.to_string(),
		columns,
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	}
}

#[test]
fn table_with_plain_and_constrained_columns() {
	let t = table(
		"orders",
		vec![
			column(0, "id", TypeConstraint::of(ValueType::Int32)),
			column(
				1,
				"name",
				TypeConstraint::with_constraint(
					ValueType::Utf8,
					Constraint::BytesMax(FieldBytes::new(50)),
				),
			),
			column(2, "note", TypeConstraint::optional_of(ValueType::Utf8)),
		],
	);
	assert_eq!(
		render_table(&t, None, &resolver(), false).unwrap(),
		"CREATE TABLE sales::orders { id: int32, name: utf8(50), note: option(utf8) } WITH { time: processing };"
	);
	assert_eq!(
		render_table(&t, None, &resolver(), true).unwrap(),
		"CREATE TABLE IF NOT EXISTS sales::orders { id: int32, name: utf8(50), note: option(utf8) } WITH { time: processing };"
	);
}

#[test]
fn table_with_dictionary_column_via_constraint() {
	let t = table(
		"t",
		vec![column(
			0,
			"code",
			TypeConstraint::dictionary(
				DictionaryId(DICT),
				ValueType::Uint32,
				TypeSpec::bare(ValueType::Utf8),
			),
		)],
	);
	assert_eq!(
		render_table(&t, None, &resolver(), false).unwrap(),
		"CREATE TABLE sales::t { code: utf8 with { dictionary: sales::tokens } } WITH { time: processing };"
	);
}

#[test]
fn table_with_dictionary_column_via_dictionary_id_field() {
	let mut col = column(0, "code", TypeConstraint::of(ValueType::Utf8));
	col.dictionary_id = Some(DictionaryId(DICT));
	assert_eq!(
		render_table(&table("t", vec![col]), None, &resolver(), false).unwrap(),
		"CREATE TABLE sales::t { code: utf8 with { dictionary: sales::tokens } } WITH { time: processing };"
	);
}

#[test]
fn table_with_sumtype_column() {
	let t = table("t", vec![column(0, "state", TypeConstraint::sumtype(SumTypeId(SUM)))]);
	assert_eq!(
		render_table(&t, None, &resolver(), false).unwrap(),
		"CREATE TABLE sales::t { state: sales::status } WITH { time: processing };"
	);
}

#[test]
fn ring_buffer_with_partition_by() {
	let rb = RingBuffer {
		id: RingBufferId::persistent(1),
		namespace: NamespaceId(NS),
		name: "events".to_string(),
		columns: vec![
			column(0, "id", TypeConstraint::of(ValueType::Int32)),
			column(1, "region", TypeConstraint::of(ValueType::Utf8)),
		],
		row_shape: RowShapeId(1),
		capacity: 1000,
		primary_key: None,
		partition_by: vec![PartitionColumn::stored("region")],
		time: TimeSource::Processing,
	};
	assert_eq!(
		render_ringbuffer(&rb, None, &resolver()).unwrap(),
		"CREATE RINGBUFFER sales::events { id: int32, region: utf8 } WITH { capacity: 1000, partition: { by: { region } }, time: processing };"
	);
}

#[test]
fn a_dictionary_partition_column_renders_with_its_key_form() {
	// both forms must survive the export, otherwise a re-created table is refused or keyed the other way.
	let mut mint = column(0, "mint", TypeConstraint::of(ValueType::Utf8));
	mint.dictionary_id = Some(DictionaryId(DICT));
	let mut pool = column(2, "pool", TypeConstraint::of(ValueType::Utf8));
	pool.dictionary_id = Some(DictionaryId(DICT));
	let mut t = table("swaps", vec![mint, column(1, "day", TypeConstraint::of(ValueType::Int32)), pool]);
	t.partition_by =
		vec![PartitionColumn::value("mint"), PartitionColumn::stored("day"), PartitionColumn::stored("pool")];

	assert_eq!(
		render_table(&t, None, &resolver(), false).unwrap(),
		"CREATE TABLE sales::swaps { mint: utf8 with { dictionary: sales::tokens }, day: int32, pool: utf8 with { dictionary: sales::tokens } } WITH { partition: { by: { dictionary::value(mint), day, dictionary::id(pool) } }, time: processing };"
	);
}

#[test]
fn series_datetime_key_with_precision_and_tag() {
	let series = Series {
		id: SeriesId::persistent(1),
		namespace: NamespaceId(NS),
		name: "metrics".to_string(),
		columns: vec![
			column(0, "ts", TypeConstraint::of(ValueType::DateTime)),
			column(1, "value", TypeConstraint::of(ValueType::Int32)),
		],
		row_shape: RowShapeId(1),
		tag: Some(SumTypeId(SUM)),
		key: SeriesKey::DateTime {
			column: "ts".to_string(),
			precision: TimestampPrecision::Millisecond,
		},
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
		encoding: None,
	};
	assert_eq!(
		render_series(&series, None, None, &resolver()).unwrap(),
		"CREATE SERIES sales::metrics { ts: datetime, value: int32 } WITH { key: ts, tag: sales::status, precision: millisecond, time: processing };"
	);
}

#[test]
fn series_integer_key_has_no_precision() {
	let series = Series {
		id: SeriesId::persistent(2),
		namespace: NamespaceId(NS),
		name: "seq".to_string(),
		columns: vec![
			column(0, "k", TypeConstraint::of(ValueType::Int64)),
			column(1, "value", TypeConstraint::of(ValueType::Int32)),
		],
		row_shape: RowShapeId(1),
		tag: None,
		key: SeriesKey::Integer {
			column: "k".to_string(),
		},
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
		encoding: None,
	};
	assert_eq!(
		render_series(&series, None, None, &resolver()).unwrap(),
		"CREATE SERIES sales::seq { k: int64, value: int32 } WITH { key: k, time: processing };"
	);
}

fn one_hour_ttl() -> RowSettings {
	RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_hours_const(1),
		}),
	}
}

#[test]
fn table_with_processing_time_and_row_ttl() {
	// A table without other WITH keys must still gain a WITH block, else time and ttl are lost on re-import.
	let mut t = table("t", vec![column(0, "id", TypeConstraint::of(ValueType::Int32))]);
	t.time = TimeSource::Processing;
	assert_eq!(
		render_table(&t, Some(&one_hour_ttl()), &resolver(), false).unwrap(),
		"CREATE TABLE sales::t { id: int32 } WITH { time: processing, row: { ttl: 1h } };"
	);
}

#[test]
fn an_exported_volatile_table_renders_durability_volatile() {
	// Without the durability key a volatile table re-imports as persistent and starts writing to disk.
	let mut t = table("t", vec![column(0, "id", TypeConstraint::of(ValueType::Int32))]);
	t.id = TableId::volatile(1);
	assert_eq!(
		render_table(&t, None, &resolver(), false).unwrap(),
		"CREATE TABLE sales::t { id: int32 } WITH { time: processing, durability: volatile };"
	);
	assert_eq!(
		render_table(&t, Some(&one_hour_ttl()), &resolver(), false).unwrap(),
		"CREATE TABLE sales::t { id: int32 } WITH { time: processing, durability: volatile, row: { ttl: 1h } };"
	);
}

#[test]
fn an_exported_volatile_ringbuffer_renders_durability_volatile() {
	// Without the durability key a volatile ring buffer re-imports as persistent and starts writing to disk.
	let rb = RingBuffer {
		id: RingBufferId::volatile(1),
		namespace: NamespaceId(NS),
		name: "events".to_string(),
		columns: vec![column(0, "id", TypeConstraint::of(ValueType::Int32))],
		row_shape: RowShapeId(1),
		capacity: 1000,
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	};
	assert_eq!(
		render_ringbuffer(&rb, None, &resolver()).unwrap(),
		"CREATE RINGBUFFER sales::events { id: int32 } WITH { capacity: 1000, time: processing, durability: volatile };"
	);
}

#[test]
fn ring_buffer_with_partition_time_and_row_ttl() {
	// time must follow the existing keys and precede row, otherwise exports of older objects change byte for byte.
	let rb = RingBuffer {
		id: RingBufferId::persistent(1),
		namespace: NamespaceId(NS),
		name: "events".to_string(),
		columns: vec![
			column(0, "id", TypeConstraint::of(ValueType::Int32)),
			column(1, "region", TypeConstraint::of(ValueType::Utf8)),
		],
		row_shape: RowShapeId(1),
		capacity: 1000,
		primary_key: None,
		partition_by: vec![PartitionColumn::stored("region")],
		time: TimeSource::Processing,
	};
	assert_eq!(
		render_ringbuffer(&rb, Some(&one_hour_ttl()), &resolver()).unwrap(),
		"CREATE RINGBUFFER sales::events { id: int32, region: utf8 } WITH { capacity: 1000, partition: { by: { region } }, time: processing, row: { ttl: 1h } };"
	);
}

#[test]
fn series_with_event_time_and_full_row_settings() {
	// Without event(ts) the series stamps processing time; without durability volatile it re-imports as persistent.
	let series = Series {
		id: SeriesId::volatile(1),
		namespace: NamespaceId(NS),
		name: "metrics".to_string(),
		columns: vec![
			column(0, "ts", TypeConstraint::of(ValueType::DateTime)),
			column(1, "value", TypeConstraint::of(ValueType::Int32)),
		],
		row_shape: RowShapeId(1),
		tag: None,
		key: SeriesKey::DateTime {
			column: "ts".to_string(),
			precision: TimestampPrecision::Millisecond,
		},
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Event {
			ts: "ts".to_string(),
		},
		encoding: None,
	};
	assert_eq!(
		render_series(&series, Some(&one_hour_ttl()), None, &resolver()).unwrap(),
		"CREATE SERIES sales::metrics { ts: datetime, value: int32 } WITH { key: ts, precision: millisecond, time: event(ts), durability: volatile, row: { ttl: 1h } };"
	);
}

#[test]
fn series_with_column_encoding_keeps_name_and_param_order() {
	// Without the column block the re-imported series stores plain blocks; reordered params change the config
	// bytes.
	let series = Series {
		id: SeriesId::persistent(1),
		namespace: NamespaceId(NS),
		name: "metrics".to_string(),
		columns: vec![
			column(0, "ts", TypeConstraint::of(ValueType::DateTime)),
			column(1, "value", TypeConstraint::of(ValueType::Int32)),
		],
		row_shape: RowShapeId(1),
		tag: None,
		key: SeriesKey::DateTime {
			column: "ts".to_string(),
			precision: TimestampPrecision::Millisecond,
		},
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
		encoding: Some(SeriesEncoding {
			name: "delta".to_string(),
			config: vec![],
		}),
	};
	let config = vec![
		("column".to_string(), Value::Utf8("value".to_string())),
		("base".to_string(), Value::Utf8("first".to_string())),
	];
	assert_eq!(
		render_series(&series, None, Some(&config), &resolver()).unwrap(),
		"CREATE SERIES sales::metrics { ts: datetime, value: int32 } WITH { key: ts, precision: millisecond, time: processing, column: { encoding: { delta: { column: value, base: first } } } };"
	);
}

#[test]
fn dictionary_definition() {
	let dict = Dictionary {
		id: DictionaryId(DICT),
		namespace: NamespaceId(NS),
		name: "tokens".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint32,
	};
	assert_eq!(
		render_dictionary(&dict, &resolver(), false).unwrap(),
		"CREATE DICTIONARY sales::tokens FOR utf8 AS uint32;"
	);
}

#[test]
fn enum_plain_and_with_fields() {
	let plain = SumType {
		id: SumTypeId(SUM),
		namespace: NamespaceId(NS),
		name: "status".to_string(),
		variants: vec![
			Variant {
				tag: 1,
				name: "Inactive".to_string(),
				fields: vec![],
			},
			Variant {
				tag: 0,
				name: "Active".to_string(),
				fields: vec![],
			},
		],
		kind: SumTypeKind::Enum,
	};
	assert_eq!(render_enum(&plain, &resolver(), false).unwrap(), "CREATE ENUM sales::status { Active, Inactive };");

	let shaped = SumType {
		id: SumTypeId(SUM),
		namespace: NamespaceId(NS),
		name: "shape".to_string(),
		variants: vec![Variant {
			tag: 0,
			name: "Circle".to_string(),
			fields: vec![Field {
				name: "radius".to_string(),
				field_type: TypeConstraint::of(ValueType::Float64),
			}],
		}],
		kind: SumTypeKind::Enum,
	};
	assert_eq!(
		render_enum(&shaped, &resolver(), false).unwrap(),
		"CREATE ENUM sales::shape { Circle { radius: float64 } };"
	);
}

#[test]
fn namespace_definition() {
	let ns = reifydb_model::interface::catalog::namespace::Namespace::Local {
		id: NamespaceId(NS),
		name: "sales".to_string(),
		local_name: "sales".to_string(),
		parent_id: NamespaceId::ROOT,
	};
	assert_eq!(render_namespace(&ns, false), "CREATE NAMESPACE sales;");
	assert_eq!(render_namespace(&ns, true), "CREATE NAMESPACE IF NOT EXISTS sales;");
}

#[test]
fn enum_unit_column_collapses_tag_to_logical() {
	// An enum column is stored physically as `<col>_tag` (Uint8 + SumType constraint);
	// export must collapse it back to the logical `state: sales::status`.
	let t = table(
		"t",
		vec![
			column(0, "id", TypeConstraint::of(ValueType::Int32)),
			column(1, "state_tag", TypeConstraint::sumtype(SumTypeId(SUM))),
		],
	);
	assert_eq!(
		render_table(&t, None, &resolver(), false).unwrap(),
		"CREATE TABLE sales::t { id: int32, state: sales::status } WITH { time: processing };"
	);
}

#[test]
fn enum_structured_column_absorbs_field_columns() {
	// A structured-variant enum column expands to a `_tag` column plus one Option column per
	// variant field (`shape_circle_radius`, ...); export must absorb the field columns and emit
	// only the single logical `shape: sales::shape`.
	let opt_f8 = || TypeConstraint::optional_of(ValueType::Float64);
	let t = table(
		"t",
		vec![
			column(0, "id", TypeConstraint::of(ValueType::Int32)),
			column(1, "shape_tag", TypeConstraint::sumtype(SumTypeId(SUM2))),
			column(2, "shape_circle_radius", opt_f8()),
			column(3, "shape_rectangle_width", opt_f8()),
			column(4, "shape_rectangle_height", opt_f8()),
		],
	);
	assert_eq!(
		render_table(&t, None, &resolver(), false).unwrap(),
		"CREATE TABLE sales::t { id: int32, shape: sales::shape } WITH { time: processing };"
	);
}

fn queue(done: QueueDone, retry: QueueRetry, partition_by: &[&str], ordered_by: Option<&str>) -> Queue {
	Queue {
		id: QueueId(1),
		namespace: NamespaceId(NS),
		name: "jobs".to_string(),
		columns: vec![
			column(1, "id", TypeConstraint::of(ValueType::Int32)),
			column(2, "kind", TypeConstraint::of(ValueType::Utf8)),
		],
		row_shape: RowShapeId(1),
		partition_by: partition_by.iter().map(|s| PartitionColumn::stored(*s)).collect(),
		dispatch: QueueDispatch::Fifo {
			ordered_by: ordered_by.map(|s| s.to_string()),
		},
		deduplicate: None,
		done,
		retry,
		time: TimeSource::Processing,
	}
}

#[test]
fn queue_with_all_options() {
	// Durations must come back quoted, or the emitted statement will not re-parse.
	let q = queue(
		QueueDone {
			ttl: Some(Duration::from_days(7).unwrap()),
		},
		QueueRetry {
			attempts: 9,
			backoff: Duration::from_seconds_const(30),
		},
		&["kind"],
		Some("id"),
	);

	assert_eq!(
		render_queue(&q, &resolver()).unwrap(),
		"CREATE QUEUE sales::jobs { id: int32, kind: utf8 } WITH { partition: { by: { kind } }, time: processing, fifo: { ordered_by: id }, retention: { done: 7d }, retry: { attempts: 9, backoff: 30s } };"
	);
}

#[test]
fn queue_with_only_defaults_still_renders_the_dispatch_block() {
	// The dispatch block is mandatory for the export to re-parse, but emitting the inner defaults
	// would hard-code today's values into every exported schema.
	let q = queue(QueueDone::default(), QueueRetry::default(), &[], None);

	assert_eq!(
		render_queue(&q, &resolver()).unwrap(),
		"CREATE QUEUE sales::jobs { id: int32, kind: utf8 } WITH { time: processing, fifo: {} };"
	);
}

#[test]
fn queue_with_event_time_renders_its_time_column() {
	// Without time in the export a re-imported queue silently falls back to processing time.
	let mut q = queue(QueueDone::default(), QueueRetry::default(), &[], None);
	q.time = TimeSource::Event {
		ts: "id".to_string(),
	};

	assert_eq!(
		render_queue(&q, &resolver()).unwrap(),
		"CREATE QUEUE sales::jobs { id: int32, kind: utf8 } WITH { time: event(id), fifo: {} };"
	);
}

#[test]
fn queue_renders_every_partition_column_in_order() {
	// Reordering the columns would re-hash every partition value after an import.
	let q = queue(QueueDone::default(), QueueRetry::default(), &["kind", "id"], None);

	assert_eq!(
		render_queue(&q, &resolver()).unwrap(),
		"CREATE QUEUE sales::jobs { id: int32, kind: utf8 } WITH { partition: { by: { kind, id } }, time: processing, fifo: {} };"
	);
}

#[test]
fn ring_buffer_with_visible_ttl_eviction_keeps_partition_before_and_time_and_row_after() {
	// The eviction key must sit between partition and time, otherwise exports of older objects shift byte for byte.
	let rb = RingBuffer {
		id: RingBufferId::persistent(1),
		namespace: NamespaceId(NS),
		name: "events".to_string(),
		columns: vec![
			column(0, "id", TypeConstraint::of(ValueType::Int32)),
			column(1, "region", TypeConstraint::of(ValueType::Utf8)),
		],
		row_shape: RowShapeId(1),
		capacity: 1000,
		primary_key: None,
		partition_by: vec![PartitionColumn::stored("region")],
		time: TimeSource::Processing,
	};
	assert_eq!(
		render_ringbuffer(&rb, Some(&one_hour_ttl()), &resolver_with_visible_ttl(StorageId::RingBuffer(rb.id)))
			.unwrap(),
		"CREATE RINGBUFFER sales::events { id: int32, region: utf8 } WITH { capacity: 1000, partition: { by: { region } }, eviction: { ttl: visible }, time: processing, row: { ttl: 1h } };"
	);
}

fn resolver_with_visible_ttl(storage: StorageId) -> NameResolver {
	let mut r = resolver();
	r.visible_ttl.insert(storage);
	r
}

#[test]
fn table_with_visible_ttl_eviction() {
	// Dropping the key on export would re-import the table with silent expiry and stop downstream retractions.
	let t = table("orders", vec![column(0, "id", TypeConstraint::of(ValueType::Int32))]);
	assert_eq!(
		render_table(&t, Some(&one_hour_ttl()), &resolver_with_visible_ttl(StorageId::Table(t.id)), false)
			.unwrap(),
		"CREATE TABLE sales::orders { id: int32 } WITH { time: processing, row: { ttl: 1h }, eviction: { ttl: visible } };"
	);
	assert_eq!(
		render_table(&t, Some(&one_hour_ttl()), &resolver(), false).unwrap(),
		"CREATE TABLE sales::orders { id: int32 } WITH { time: processing, row: { ttl: 1h } };",
		"the silent default must never be printed"
	);
}

#[test]
fn series_with_visible_ttl_eviction() {
	// Dropping the key on export would re-import the series with silent expiry and stop downstream retractions.
	let series = Series {
		id: SeriesId::persistent(1),
		namespace: NamespaceId(NS),
		name: "metrics".to_string(),
		columns: vec![
			column(0, "ts", TypeConstraint::of(ValueType::DateTime)),
			column(1, "value", TypeConstraint::of(ValueType::Int32)),
		],
		row_shape: RowShapeId(1),
		tag: None,
		key: SeriesKey::DateTime {
			column: "ts".to_string(),
			precision: TimestampPrecision::Millisecond,
		},
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
		encoding: None,
	};
	assert_eq!(
		render_series(
			&series,
			Some(&one_hour_ttl()),
			None,
			&resolver_with_visible_ttl(StorageId::Series(series.id))
		)
		.unwrap(),
		"CREATE SERIES sales::metrics { ts: datetime, value: int32 } WITH { key: ts, precision: millisecond, time: processing, row: { ttl: 1h }, eviction: { ttl: visible } };"
	);
}
