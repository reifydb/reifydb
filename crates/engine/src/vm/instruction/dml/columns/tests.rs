// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, str::FromStr, sync::Arc};

use reifydb_catalog::catalog::{
	dictionary::DictionaryToCreate,
	namespace::NamespaceToCreate,
	table::{TableColumnToCreate, TableToCreate},
};
use reifydb_codec::row::{
	bytes::RowBuilder,
	layout::RowLayout,
	shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
	view::Row,
};
use reifydb_model::{
	common::TimeSource,
	interface::{
		catalog::{
			column::{Column, ColumnIndex},
			id::{column::ColumnId, durability::Durability, object::NamespaceId},
			partition::PartitionColumn as DeclaredPartition,
			table::Table,
		},
		resolved::{ResolvedNamespace, column::ResolvedColumn, object::ResolvedObject, table::ResolvedTable},
	},
	partition::{partition_of_exact_values, stored_partitions_of_rows},
	value::rows::typed_rows,
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_rql_plan::{
	nodes::{InlineDataNode, inline::InlineRows},
	query::QueryPlan,
};
use reifydb_testing::engine::{TestAdminTransaction, create_test_admin_transaction};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		blob::Blob,
		constraint::{TypeConstraint, precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::{DictionaryEntryId, DictionaryId},
		duration::Duration,
		identity::IdentityId,
		partition::Partition,
		time::Time,
		uuid::Uuid4,
		value_type::{
			ValueType,
			field::FieldType,
			interned::{TypeEntry, TypeRef},
			type_spec::TypeSpec,
		},
	},
};

use super::{CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, row_partitions};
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
	txn: TestAdminTransaction,
	table: Table,
	shape: RegisteredRowShape,
	context: QueryContext,
}

struct Spec {
	name: &'static str,
	input: Option<TypeSpec>,
	target: TypeSpec,
	values: Vec<Value>,
	auto_increment: bool,
	dictionary: bool,
}

fn spec(name: &'static str, input: TypeSpec, target: TypeSpec, values: Vec<Value>) -> Spec {
	Spec {
		name,
		input: Some(input),
		target,
		values,
		auto_increment: false,
		dictionary: false,
	}
}

fn option(ty: ValueType) -> TypeSpec {
	TypeSpec::optional(ty)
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
			target: TypeSpec::bare(ValueType::Int32),
			values: vec![Value::Int32(1), none(ValueType::Int32), Value::Int32(3), none(ValueType::Int32)],
			auto_increment: true,
			dictionary: false,
		},
		Spec {
			name: "seq",
			input: None,
			target: TypeSpec::bare(ValueType::Uint64),
			values: vec![],
			auto_increment: true,
			dictionary: false,
		},
		spec(
			"b",
			TypeSpec::bare(ValueType::Bool),
			TypeSpec::bare(ValueType::Bool),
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
			TypeSpec::bare(ValueType::Int8),
			TypeSpec::bare(ValueType::Int8),
			vec![Value::Int8(-128), Value::Int8(0), Value::Int8(7), Value::Int8(127)],
		),
		spec(
			"i2",
			TypeSpec::bare(ValueType::Int16),
			TypeSpec::bare(ValueType::Int64),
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
			TypeSpec::bare(ValueType::Int64),
			option(ValueType::Int64),
			vec![Value::Int64(i64::MIN), Value::Int64(1), Value::Int64(2), Value::Int64(i64::MAX)],
		),
		spec(
			"i16",
			TypeSpec::bare(ValueType::Int128),
			TypeSpec::bare(ValueType::Int128),
			vec![Value::Int128(i128::MIN), Value::Int128(0), Value::Int128(5), Value::Int128(i128::MAX)],
		),
		spec(
			"u1",
			TypeSpec::bare(ValueType::Uint8),
			option(ValueType::Uint8),
			vec![Value::Uint8(0), Value::Uint8(255), Value::Uint8(1), Value::Uint8(2)],
		),
		spec(
			"u2",
			TypeSpec::bare(ValueType::Uint16),
			TypeSpec::bare(ValueType::Uint32),
			vec![Value::Uint16(0), Value::Uint16(u16::MAX), Value::Uint16(1), Value::Uint16(2)],
		),
		spec(
			"u8",
			TypeSpec::bare(ValueType::Uint64),
			TypeSpec::bare(ValueType::Uint64),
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
			TypeSpec::bare(ValueType::Float32),
			TypeSpec::bare(ValueType::Float32),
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
			TypeSpec::bare(ValueType::Float64),
			TypeSpec::bare(ValueType::Float32),
			vec![Value::float64(1.5), Value::float64(-0.25), Value::float64(2.0), Value::float64(8.0)],
		),
		spec(
			"s",
			TypeSpec::bare(ValueType::Utf8),
			TypeSpec::bare(ValueType::Utf8),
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
			input: Some(TypeSpec::bare(ValueType::Utf8)),
			target: TypeSpec::bare(ValueType::Utf8),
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
			TypeSpec::bare(ValueType::Blob),
			option(ValueType::Blob),
			vec![
				Value::Blob(Blob::new(vec![0xde, 0xad])),
				Value::Blob(Blob::new(vec![])),
				Value::Blob(Blob::new(vec![1])),
				Value::Blob(Blob::new(vec![2, 3, 4])),
			],
		),
		spec(
			"m",
			TypeSpec::bare(decimal(10, 4)),
			TypeSpec::bare(decimal(12, 2)),
			vec![dec("1.5"), dec("2.25"), dec("3"), dec("-0.5")],
		),
		spec(
			"om",
			option(decimal(12, 2)),
			option(decimal(12, 2)),
			vec![none(decimal(12, 2)), dec("7.25"), dec("0"), none(decimal(12, 2))],
		),
		spec("d", TypeSpec::bare(ValueType::Date), TypeSpec::bare(ValueType::Date), vec![Value::Date(date); 4]),
		spec(
			"dt",
			option(ValueType::DateTime),
			option(ValueType::DateTime),
			vec![Value::DateTime(at), none(ValueType::DateTime), Value::DateTime(at), Value::DateTime(at)],
		),
		spec("t", TypeSpec::bare(ValueType::Time), TypeSpec::bare(ValueType::Time), vec![Value::Time(time); 4]),
		spec(
			"du",
			TypeSpec::bare(ValueType::Duration),
			option(ValueType::Duration),
			vec![Value::Duration(duration); 4],
		),
		spec(
			"u4",
			TypeSpec::bare(ValueType::Uuid4),
			TypeSpec::bare(ValueType::Uuid4),
			vec![Value::Uuid4(uuid); 4],
		),
		spec(
			"u7",
			TypeSpec::bare(ValueType::Uuid7),
			option(ValueType::Uuid7),
			vec![Value::Uuid7(identity.value()); 4],
		),
		spec(
			"id7",
			TypeSpec::bare(ValueType::IdentityId),
			TypeSpec::bare(ValueType::IdentityId),
			vec![Value::IdentityId(identity); 4],
		),
		spec(
			"txt",
			TypeSpec::bare(ValueType::Utf8),
			TypeSpec::bare(ValueType::Int32),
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

fn input(specs: &[Spec]) -> (RowLayout, Vec<Row>) {
	typed_rows(
		specs.iter()
			.filter_map(|spec| {
				let ty = spec.input.clone()?;
				Some((
					spec.name.to_string(),
					FieldType {
						optional: ty.optional,
						..FieldType::from(ty.value_type)
					},
					spec.values.clone(),
				))
			})
			.collect(),
	)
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
			constraint: match spec.target.optional {
				true => TypeConstraint::optional_of(spec.target.value_type.clone()),
				false => TypeConstraint::of(spec.target.value_type.clone()),
			},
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
				time: TimeSource::Processing,
				durability: Durability::Persistent,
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
		io: None,
		returning: None,
	};
	Fixture {
		services,
		txn,
		table,
		shape,
		context,
	}
}

fn per_cell_rows(fixture: &mut Fixture, input: &(RowLayout, Vec<Row>)) -> Vec<Vec<u8>> {
	let (layout, input_rows) = input;
	let mut txn = Transaction::Admin(&mut fixture.txn);
	let mut rows = Vec::new();
	for row in input_rows {
		let mut encoded = fixture.shape.allocate_table();
		for (index, column) in fixture.table.columns.iter().enumerate() {
			let mut value = layout
				.columns()
				.iter()
				.find(|field| field.name == column.name)
				.map(|field| row.value(field.slot))
				.unwrap_or_else(Value::none);
			if column.auto_increment && matches!(value, Value::None { .. }) {
				let drawn = fixture
					.services
					.catalog
					.column_sequence_next_values(&mut txn, fixture.table.id, column.id, 1)
					.unwrap();
				value = drawn[0].clone();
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
						none @ Value::None {
							..
						} => none,
						value => txn.intern_values(&dictionary, vec![value]).unwrap()[0]
							.to_value(TypeRef::of(TypeEntry::Spec(TypeSpec::bare(
								column.constraint.get_type(),
							)))),
					}
				}
				None => value,
			};
			fixture.shape.set_value(&mut encoded, index, &value).expect("test row value must encode");
		}
		rows.push(encoded.as_slice().to_vec());
	}
	rows
}

fn pipeline_rows(fixture: &mut Fixture, input: &(RowLayout, Vec<Row>)) -> Vec<Vec<u8>> {
	let fragments = InputFragments::of(&QueryPlan::InlineData(InlineDataNode {
		rows: InlineRows::Rows(vec![]),
	}));
	let pipeline = ColumnPipeline {
		columns: &fixture.table.columns,
		sequences: Some(fixture.table.id.into()),
		series_key: None,
		fragments: &fragments,
		context: &fixture.context,
		variant_tags: &HashMap::new(),
		keeps_stored: false,
	};
	let mut txn = Transaction::Admin(&mut fixture.txn);
	let (layout, input_rows) = input;
	let slots = input_slots(layout, &fixture.table.columns);
	let mut cast = CastRows::default();
	for row in input_rows {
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
			cast.write(&fixture.shape, row, &mut encoded).unwrap();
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

type PartitionColumn = (&'static str, TypeConstraint, Vec<Value>);

fn partition_columns(columns: &[PartitionColumn]) -> Vec<Column> {
	columns.iter()
		.enumerate()
		.map(|(index, (name, constraint, _))| Column {
			id: ColumnId(index as u64 + 1),
			name: name.to_string(),
			constraint: constraint.clone(),
			properties: vec![],
			index: ColumnIndex(index as u8),
			auto_increment: false,
			dictionary_id: None,
		})
		.collect()
}

fn partition_rows(columns: &[PartitionColumn]) -> Vec<Vec<Value>> {
	(0..columns[0].2.len()).map(|row| columns.iter().map(|(_, _, values)| values[row].clone()).collect()).collect()
}

fn write_path_partitions(columns: &[PartitionColumn]) -> (Vec<Partition>, Vec<Partition>) {
	let partition_by: Vec<DeclaredPartition> =
		columns.iter().map(|(name, _, _)| DeclaredPartition::stored(*name)).collect();
	let rows = partition_rows(columns);
	let mut txn = create_test_admin_transaction();
	let partitions = row_partitions(
		&Services::testing().catalog,
		&mut Transaction::Admin(&mut txn),
		&partition_columns(columns),
		&partition_by,
		rows.iter().map(Vec::as_slice),
	)
	.unwrap();
	(partitions.rows, partitions.distinct)
}

fn stored_partitions(columns: &[PartitionColumn]) -> Vec<Partition> {
	let shape = RowShape::new(
		RowFamily::Table,
		columns.iter().map(|(name, constraint, _)| RowShapeField::new(*name, constraint.clone())).collect(),
	);
	let rows: Vec<_> = partition_rows(columns)
		.iter()
		.map(|values| {
			let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
			for (index, value) in values.iter().enumerate() {
				shape.set_value(&mut row, index, value).expect("test row value must encode");
			}
			row.freeze().into_bytes()
		})
		.collect();
	let indices: Vec<usize> = (0..columns.len()).collect();
	stored_partitions_of_rows(&shape, &indices, &rows).unwrap()
}

fn partition_cases() -> Vec<Vec<PartitionColumn>> {
	let plain = TypeConstraint::of;
	let utf8 = || -> PartitionColumn {
		("s", plain(ValueType::Utf8), ["a", "b", "a", "c", "b"].into_iter().map(Value::utf8).collect())
	};
	let optional_int = || -> PartitionColumn {
		(
			"o",
			TypeConstraint::optional_of(ValueType::Int32),
			vec![Value::Int32(1), Value::none(), Value::Int32(1), Value::none(), Value::Int32(2)],
		)
	};
	vec![
		vec![utf8()],
		vec![("i", plain(ValueType::Int32), [1, 2, 1, 3, 2].into_iter().map(Value::Int32).collect())],
		vec![optional_int()],
		vec![(
			"u",
			TypeConstraint::optional_of(ValueType::Utf8),
			vec![Value::none(), Value::utf8("x"), Value::none(), Value::utf8("y"), Value::utf8("x")],
		)],
		vec![(
			"d",
			TypeConstraint::dictionary(DictionaryId(1), ValueType::Uint32, TypeSpec::bare(ValueType::Utf8)),
			[7, 8, 7, 9, 8]
				.into_iter()
				.map(|id| DictionaryEntryId::U32(id).to_value(TypeRef::UTF8))
				.collect(),
		)],
		vec![("f", plain(ValueType::Float64), [-0.0, 0.0, 1.5].into_iter().map(Value::float64).collect())],
		vec![
			("b", plain(ValueType::Bool), [true, false, true, true, false].map(Value::Bool).to_vec()),
			(
				"t",
				plain(ValueType::Date),
				[1, 2, 1, 1, 2].map(|day| Value::Date(Date::new(2020, 1, day).unwrap())).to_vec(),
			),
			("w", plain(ValueType::Uint128), [u128::MAX, 0, u128::MAX, 1, 0].map(Value::Uint128).to_vec()),
			(
				"l",
				plain(ValueType::Blob),
				[[1u8].as_slice(), &[], &[1], &[2, 3], &[]]
					.map(|bytes| Value::Blob(Blob::from(bytes.to_vec())))
					.to_vec(),
			),
		],
		vec![utf8(), optional_int()],
	]
}

#[test]
fn batch_partitions_equal_the_partitions_of_the_stored_rows() {
	// the write-path key must equal the stored-row key, otherwise update and delete never find the row.
	for columns in partition_cases() {
		let (rows, _) = write_path_partitions(&columns);

		let names: Vec<&str> = columns.iter().map(|(name, _, _)| *name).collect();
		assert_eq!(rows, stored_partitions(&columns), "{names:?}");
	}
}

#[test]
fn each_distinct_partition_is_listed_once_in_first_seen_order() {
	// a distinct partition must be listed once, otherwise it costs a registry read per row.
	let columns: [PartitionColumn; 1] = [(
		"s",
		TypeConstraint::of(ValueType::Utf8),
		["b", "a", "b", "c", "a"].into_iter().map(Value::utf8).collect(),
	)];
	let of = |s: &str| partition_of_exact_values(&[Value::utf8(s)]).unwrap();

	let (rows, distinct) = write_path_partitions(&columns);

	assert_eq!(rows, vec![of("b"), of("a"), of("b"), of("c"), of("a")]);
	assert_eq!(distinct, vec![of("b"), of("a"), of("c")]);
}
