// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, str::FromStr, sync::Arc};

use arrow_array::RecordBatch;
use reifydb_catalog::catalog::{
	dictionary::DictionaryToCreate,
	namespace::NamespaceToCreate,
	table::{TableColumnToCreate, TableToCreate},
};
use reifydb_codec::row::{bytes::RowBuilder, shape::RowShape};
use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::{id::object::NamespaceId, table::Table},
		resolved::{ResolvedNamespace, column::ResolvedColumn, object::ResolvedObject, table::ResolvedTable},
	},
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_routine_abi::value_call::split_batch;
use reifydb_rql::{nodes::InlineDataNode, query::QueryPlan};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		blob::Blob,
		column_view::ColumnView,
		constraint::{TypeConstraint, precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		duration::Duration,
		identity::IdentityId,
		system_columns::column_view,
		time::Time,
		uuid::Uuid4,
		value_type::ValueType,
	},
};

use super::{CastRows, ColumnPipeline, input_slots, intern_dictionary_columns};
use crate::{
	transaction::operation::dictionary::DictionaryOperations,
	vm::{
		instruction::dml::coerce::{InputFragments, coerce_value_to_column_type},
		services::Services,
		volcano::query::{QueryContext, query_budget},
	},
};

struct Fixture {
	services: Arc<Services>,
	txn: AdminTransaction,
	table: Table,
	shape: RowShape,
	context: QueryContext,
}

struct Spec {
	name: &'static str,
	input: Option<ValueType>,
	target: ValueType,
	values: Vec<Value>,
	auto_increment: bool,
	dictionary: bool,
}

fn spec(name: &'static str, input: ValueType, target: ValueType, values: Vec<Value>) -> Spec {
	Spec {
		name,
		input: Some(input),
		target,
		values,
		auto_increment: false,
		dictionary: false,
	}
}

fn option(ty: ValueType) -> ValueType {
	ValueType::Option(Box::new(ty))
}

fn decimal(precision: u8, scale: u8) -> ValueType {
	ValueType::decimal(Precision::new(precision), Scale::new(scale))
}

fn dec(text: &str) -> Value {
	Value::Decimal(Decimal::from_str(text).unwrap())
}

fn none(ty: ValueType) -> Value {
	Value::none_of(ty)
}

fn specs() -> Vec<Spec> {
	let uuid = Uuid4::generate();
	let identity = IdentityId::system();
	let date = Date::from_ymd(2024, 2, 29).unwrap();
	let time = Time::from_hms(13, 14, 15).unwrap();
	let duration = Duration::from_seconds(90).unwrap();
	let at = DateTime::from_millis(1_700_000_000_000);
	vec![
		Spec {
			name: "id",
			input: Some(option(ValueType::Int32)),
			target: ValueType::Int32,
			values: vec![Value::Int32(1), none(ValueType::Int32), Value::Int32(3), none(ValueType::Int32)],
			auto_increment: true,
			dictionary: false,
		},
		Spec {
			name: "seq",
			input: None,
			target: ValueType::Uint64,
			values: vec![],
			auto_increment: true,
			dictionary: false,
		},
		spec(
			"b",
			ValueType::Bool,
			ValueType::Bool,
			vec![Value::Bool(true), Value::Bool(false), Value::Bool(true), Value::Bool(false)],
		),
		spec(
			"ob",
			option(ValueType::Bool),
			option(ValueType::Bool),
			vec![none(ValueType::Bool), Value::Bool(true), none(ValueType::Bool), Value::Bool(false)],
		),
		spec(
			"i1",
			ValueType::Int8,
			ValueType::Int8,
			vec![Value::Int8(-128), Value::Int8(0), Value::Int8(7), Value::Int8(127)],
		),
		spec(
			"i2",
			ValueType::Int16,
			ValueType::Int64,
			vec![Value::Int16(7), Value::Int16(-3), Value::Int16(0), Value::Int16(i16::MAX)],
		),
		spec(
			"i4",
			option(ValueType::Int32),
			option(ValueType::Int32),
			vec![none(ValueType::Int32), Value::Int32(2), none(ValueType::Int32), Value::Int32(-4)],
		),
		spec(
			"i8",
			ValueType::Int64,
			option(ValueType::Int64),
			vec![Value::Int64(i64::MIN), Value::Int64(1), Value::Int64(2), Value::Int64(i64::MAX)],
		),
		spec(
			"i16",
			ValueType::Int128,
			ValueType::Int128,
			vec![Value::Int128(i128::MIN), Value::Int128(0), Value::Int128(5), Value::Int128(i128::MAX)],
		),
		spec(
			"u1",
			ValueType::Uint8,
			option(ValueType::Uint8),
			vec![Value::Uint8(0), Value::Uint8(255), Value::Uint8(1), Value::Uint8(2)],
		),
		spec(
			"u2",
			ValueType::Uint16,
			ValueType::Uint32,
			vec![Value::Uint16(0), Value::Uint16(u16::MAX), Value::Uint16(1), Value::Uint16(2)],
		),
		spec(
			"u8",
			ValueType::Uint64,
			ValueType::Uint64,
			vec![Value::Uint64(0), Value::Uint64(u64::MAX), Value::Uint64(1), Value::Uint64(2)],
		),
		spec(
			"u16",
			option(ValueType::Uint128),
			option(ValueType::Uint128),
			vec![
				Value::Uint128(u128::MAX),
				none(ValueType::Uint128),
				Value::Uint128(1),
				none(ValueType::Uint128),
			],
		),
		spec(
			"f4",
			ValueType::Float32,
			ValueType::Float32,
			vec![
				Value::float32(1.5_f32),
				Value::float32(-2.5_f32),
				Value::float32(0.0_f32),
				Value::float32(3.25_f32),
			],
		),
		spec(
			"f8",
			option(ValueType::Float64),
			option(ValueType::Float64),
			vec![none(ValueType::Float64), Value::float64(0.5), Value::float64(-2.5), Value::float64(1e10)],
		),
		spec(
			"f84",
			ValueType::Float64,
			ValueType::Float32,
			vec![Value::float64(1.5), Value::float64(-0.25), Value::float64(2.0), Value::float64(8.0)],
		),
		spec(
			"s",
			ValueType::Utf8,
			ValueType::Utf8,
			vec![
				Value::Utf8("x".into()),
				Value::Utf8(String::new()),
				Value::Utf8("long enough text".into()),
				Value::Utf8("y".into()),
			],
		),
		Spec {
			name: "os",
			input: Some(option(ValueType::Utf8)),
			target: option(ValueType::Utf8),
			values: vec![
				Value::Utf8("x".into()),
				none(ValueType::Utf8),
				Value::Utf8("y".into()),
				Value::Utf8("x".into()),
			],
			auto_increment: false,
			dictionary: true,
		},
		Spec {
			name: "r",
			input: Some(ValueType::Utf8),
			target: ValueType::Utf8,
			values: vec![
				Value::Utf8("a".into()),
				Value::Utf8("y".into()),
				Value::Utf8("a".into()),
				Value::Utf8("z".into()),
			],
			auto_increment: false,
			dictionary: true,
		},
		spec(
			"bl",
			ValueType::Blob,
			option(ValueType::Blob),
			vec![
				Value::Blob(Blob::new(vec![0xde, 0xad])),
				Value::Blob(Blob::new(vec![])),
				Value::Blob(Blob::new(vec![1])),
				Value::Blob(Blob::new(vec![2, 3, 4])),
			],
		),
		spec("m", decimal(10, 4), decimal(12, 2), vec![dec("1.5"), dec("2.25"), dec("3"), dec("-0.5")]),
		spec(
			"om",
			option(decimal(12, 2)),
			option(decimal(12, 2)),
			vec![none(decimal(12, 2)), dec("7.25"), dec("0"), none(decimal(12, 2))],
		),
		spec("d", ValueType::Date, ValueType::Date, vec![Value::Date(date); 4]),
		spec(
			"dt",
			option(ValueType::DateTime),
			option(ValueType::DateTime),
			vec![Value::DateTime(at), none(ValueType::DateTime), Value::DateTime(at), Value::DateTime(at)],
		),
		spec("t", ValueType::Time, ValueType::Time, vec![Value::Time(time); 4]),
		spec("du", ValueType::Duration, option(ValueType::Duration), vec![Value::Duration(duration); 4]),
		spec("u4", ValueType::Uuid4, ValueType::Uuid4, vec![Value::Uuid4(uuid); 4]),
		spec("u7", ValueType::Uuid7, option(ValueType::Uuid7), vec![Value::Uuid7(identity.value()); 4]),
		spec("id7", ValueType::IdentityId, ValueType::IdentityId, vec![Value::IdentityId(identity); 4]),
		spec(
			"txt",
			ValueType::Utf8,
			ValueType::Int32,
			vec![
				Value::Utf8("12".into()),
				Value::Utf8("-7".into()),
				Value::Utf8("0".into()),
				Value::Utf8("2147483647".into()),
			],
		),
		Spec {
			name: "gone",
			input: None,
			target: option(ValueType::Int32),
			values: vec![],
			auto_increment: false,
			dictionary: false,
		},
	]
}

fn input(specs: &[Spec]) -> RecordBatch {
	batch(specs
		.iter()
		.filter_map(|spec| {
			let ty = spec.input.clone()?;
			let mut builder = ColumnBuilder::with_capacity(ty, spec.values.len());
			for value in &spec.values {
				builder.push_value(value.clone());
			}
			Some(builder.finish(spec.name))
		})
		.collect())
	.unwrap()
}

fn fixture(specs: &[Spec]) -> Fixture {
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let namespace = services
		.catalog
		.create_namespace(
			&mut txn,
			NamespaceToCreate {
				namespace_fragment: None,
				name: "ns".to_string(),
				local_name: "ns".to_string(),
				parent_id: NamespaceId::ROOT,
				grpc: None,
				token: None,
			},
		)
		.unwrap();
	let dictionary = services
		.catalog
		.create_dictionary(
			&mut txn,
			DictionaryToCreate {
				name: Fragment::internal("d"),
				namespace: namespace.id(),
				value_type: ValueType::Utf8,
				id_type: ValueType::Uint16,
			},
		)
		.unwrap();
	let columns = specs
		.iter()
		.map(|spec| TableColumnToCreate {
			name: Fragment::internal(spec.name),
			fragment: Fragment::internal(spec.name),
			constraint: TypeConstraint::unconstrained(spec.target.clone()),
			properties: vec![],
			auto_increment: spec.auto_increment,
			dictionary_id: spec.dictionary.then_some(dictionary.id),
		})
		.collect();
	let table = services
		.catalog
		.create_table(
			&mut txn,
			TableToCreate {
				name: Fragment::internal("t"),
				namespace: namespace.id(),
				columns,
				primary_key_columns: None,
				partition_by: vec![],
				time: TimeSource::None,
			},
		)
		.unwrap();
	let shape = services.catalog.get_or_create_table_shape(&mut Transaction::Admin(&mut txn), &table).unwrap();
	let resolved_namespace = ResolvedNamespace::new(Fragment::internal("ns"), namespace);
	let context = QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::Table(ResolvedTable::new(
			Fragment::internal("t"),
			resolved_namespace,
			table.clone(),
		))),
		batch_size: 128,
		params: Params::None,
		symbols: SymbolTable::new(),
		identity: IdentityId::system(),
		memory: query_budget(&services),
		statement: txn.context().statement,
	};
	Fixture {
		services,
		txn,
		table,
		shape,
		context,
	}
}

fn per_cell_rows(fixture: &mut Fixture, input: &RecordBatch) -> Vec<Vec<u8>> {
	let mut txn = Transaction::Admin(&mut fixture.txn);
	let mut rows = Vec::new();
	for row in 0..input.num_rows() {
		let mut encoded = fixture.shape.allocate_table();
		for (index, column) in fixture.table.columns.iter().enumerate() {
			let mut value = column_view(input, &column.name)
				.unwrap()
				.map(|view| view.get_value(row))
				.unwrap_or_else(Value::none);
			if column.auto_increment && matches!(value, Value::None { .. }) {
				let drawn = fixture
					.services
					.catalog
					.column_sequence_next_values(&mut txn, fixture.table.id, column.id, 1)
					.unwrap();
				value = ColumnView::try_from(&drawn).unwrap().get_value(0);
			}
			let resolved = ResolvedColumn::new(
				Fragment::internal(&column.name),
				fixture.context.source.clone().unwrap(),
				column.clone(),
			);
			let mut value = coerce_value_to_column_type(
				value,
				column.constraint.get_type(),
				resolved,
				&fixture.context,
			)
			.unwrap();
			column.constraint.coerce(&mut value).unwrap();
			let value = match column.dictionary_id {
				Some(id) => {
					let dictionary = fixture
						.services
						.catalog
						.find_dictionary(&mut txn, id)
						.unwrap()
						.unwrap();
					match value {
						Value::None {
							..
						} => dictionary.id_type.none().to_value(),
						value => txn.intern_values(&dictionary, vec![value]).unwrap()[0]
							.to_value(),
					}
				}
				None => value,
			};
			fixture.shape.set_value(&mut encoded, index, &value);
		}
		rows.push(encoded.as_slice().to_vec());
	}
	rows
}

fn pipeline_rows(fixture: &mut Fixture, input: &RecordBatch) -> Vec<Vec<u8>> {
	let fragments = InputFragments::of(&QueryPlan::InlineData(InlineDataNode {
		rows: vec![],
	}));
	let pipeline = ColumnPipeline {
		columns: &fixture.table.columns,
		sequences: Some(fixture.table.id.into()),
		series_key: None,
		fragments: &fragments,
		context: &fixture.context,
		variant_tags: &HashMap::new(),
	};
	let mut txn = Transaction::Admin(&mut fixture.txn);
	let (layout, input_rows) = split_batch(input).unwrap();
	let slots = input_slots(&layout, &fixture.table.columns);
	let mut cast = CastRows::default();
	for row in &input_rows {
		pipeline.cast_row(row, &slots, &mut cast).unwrap();
	}
	pipeline.fill_sequences(&fixture.services, &mut txn, &mut cast).unwrap();
	intern_dictionary_columns(
		&fixture.services.catalog,
		&mut txn,
		pipeline.columns,
		pipeline.series_key,
		&mut cast,
	)
	.unwrap();
	(0..cast.len())
		.map(|row| {
			let mut encoded = fixture.shape.allocate_table();
			cast.write(&fixture.shape, row, &mut encoded);
			encoded.as_slice().to_vec()
		})
		.collect()
}

#[test]
fn insert_and_update_store_the_same_rows_for_every_type() {
	let specs = specs();
	let input = input(&specs);
	let expected = per_cell_rows(&mut fixture(&specs), &input);
	let actual = pipeline_rows(&mut fixture(&specs), &input);

	assert_eq!(actual.len(), expected.len());
	for (row, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
		assert_eq!(actual, expected, "row {row} differs from the per-cell write");
	}
}
