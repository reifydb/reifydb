// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::RecordBatch;
use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{bytes::RowBuilder, shape::RowShape, table::EncodedTableRowBuilder, view::Row};
use reifydb_core::{
	error::diagnostic::{
		catalog::{namespace_not_found, table_not_found},
		query::column_not_found,
	},
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			namespace::Namespace,
			object::ObjectId,
			policy::{DataOp, PolicyTargetType},
			table::Table,
		},
		resolved::{ResolvedNamespace, object::ResolvedObject, table::ResolvedTable},
	},
	value::batch::single_row,
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::nodes::mutate::InsertTableNode;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, identity::IdentityId, partition::Partition, row_number::RowNumber},
};
use tracing::instrument;

use super::{
	columns::{
		CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, row_partitions, sumtype_variant_tags,
	},
	context::TableTarget,
	input::{drain_rows, unknown_column},
	primary_key::{self, PrimaryKeyEncoder, Violation, checked_primary_keys, primary_key_index},
	returning::{Image, PreImage, evaluate_returning, image_rows},
};
use crate::{
	partition::resolve_partitions,
	policy::PolicyEvaluator,
	transaction::operation::table::{TableInsert, TableOperations},
	vm::{
		instruction::dml::{coerce::InputFragments, time::RowTime},
		services::Services,
		volcano::{
			compile::compile,
			layout::RowLayout,
			query::{QueryContext, QueryNode, query_budget},
		},
	},
};

#[instrument(name = "mutate::table::insert", level = "trace", skip_all)]
pub(crate) fn insert_table(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertTableNode,
	symbols: &mut SymbolTable,
	caller: IdentityId,
) -> Result<RecordBatch, ValueError> {
	let InsertTableNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, table) = resolve_insert_table_target(services, txn, &target)?;
	let shape = services.catalog.get_or_create_table_shape(txn, &table)?;
	let target_data = TableTarget {
		namespace: &namespace,
		table: &table,
		fragment: target.identifier(),
	};
	let context =
		build_insert_table_query_context(services, &target_data, symbols, caller, txn.context().statement);
	let fragments = InputFragments::of(&input);
	let mut input_node = compile(*input, txn, context.clone())?;
	let rows = drain_rows(&mut input_node, txn, &context)?;

	let mut encoded = validate_and_encode_input_rows(
		services,
		txn,
		&target_data,
		&shape,
		&context,
		symbols,
		input_node.layout(),
		&rows,
		&fragments,
	)?;
	let row_numbers = write_table_rows(
		&services.catalog,
		txn,
		&table,
		&shape,
		&mut encoded,
		&Violation::At(target_data.fragment),
	)?;
	let total_rows = encoded.rows.len();
	if total_rows == 0 {
		return insert_table_result(namespace.name(), &table.name, 0);
	}

	if let Some(returning_exprs) = &returning {
		let posts: Vec<Image> = row_numbers
			.iter()
			.copied()
			.zip(encoded.rows)
			.map(|(row_number, row)| Image {
				row_number,
				bytes: row.freeze_bytes(),
				shape: shape.clone(),
			})
			.collect();
		let images = image_rows(&services.catalog, txn, &shape, &table.columns, posts, PreImage::Absent)?;
		let statement = txn.context().statement;
		return evaluate_returning(services, symbols, returning_exprs, images, caller, &statement);
	}
	insert_table_result(namespace.name(), &table.name, total_rows as u64)
}

#[derive(Default)]
pub(crate) struct EncodedTableRows {
	pub(crate) rows: Vec<EncodedTableRowBuilder>,
	pub(crate) partitions: Vec<Partition>,
	pub(crate) distinct: Vec<(Partition, Vec<Value>)>,
}

pub(crate) fn table_batch_partitions(table: &Table, cast: &CastRows, encoded: &mut EncodedTableRows) {
	let partitions = row_partitions(&table.columns, &table.partition_by, cast.rows());
	encoded.partitions.extend(partitions.rows);
	encoded.distinct.extend(partitions.distinct);
}

pub(crate) fn write_table_rows(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	table: &Table,
	shape: &RowShape,
	encoded: &mut EncodedTableRows,
	violation: &Violation<'_>,
) -> Result<Vec<RowNumber>, ValueError> {
	resolve_partitions(txn, ObjectId::Table(table.id), &encoded.distinct, &mut HashMap::new())?;
	if encoded.rows.is_empty() {
		return Ok(Vec::new());
	}

	let pk_def = primary_key::get_primary_key(catalog, txn, table)?;
	let checked = match &pk_def {
		Some(pk) => {
			let encoder = PrimaryKeyEncoder::new(pk, table)?;
			let keys = checked_primary_keys(txn, table, pk, &encoder, shape, &encoded.rows, violation)?;
			Some((pk, encoder.key_columns(), keys))
		}
		None => None,
	};

	let row_numbers = catalog.next_row_number_batch(txn, table.id, encoded.rows.len() as u64)?;
	assert_eq!(row_numbers.len(), encoded.rows.len());

	let (index, key_columns) = match checked {
		Some((pk, key_columns, keys)) => (primary_key_index(table, pk, keys, &row_numbers), key_columns),
		None => (Vec::new(), Vec::new()),
	};
	txn.insert_table(
		table,
		shape,
		TableInsert {
			ids: &row_numbers,
			partitions: &encoded.partitions,
			rows: &mut encoded.rows,
			index,
			key_columns: &key_columns,
		},
	)?;
	Ok(row_numbers)
}

#[inline]
fn resolve_insert_table_target(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &ResolvedTable,
) -> Result<(Namespace, Table), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};
	let table_name = target.name();
	let Some(table) = services.catalog.find_table_by_name(txn, namespace.id(), table_name)? else {
		let fragment = target.identifier().clone();
		return_error!(table_not_found(fragment.clone(), namespace_name, table_name,));
	};
	Ok((namespace, table))
}

#[inline]
fn build_insert_table_query_context(
	services: &Arc<Services>,
	target: &TableTarget<'_>,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
) -> Arc<QueryContext> {
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let table_ident = Fragment::internal(target.table.name.clone());
	let resolved_table = ResolvedTable::new(table_ident, resolved_namespace, target.table.clone());
	Arc::new(QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::Table(resolved_table)),
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: Params::None,
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
	})
}

#[allow(clippy::too_many_arguments)]
fn validate_and_encode_input_rows(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &TableTarget<'_>,
	shape: &RowShape,
	context: &Arc<QueryContext>,
	symbols: &SymbolTable,
	layout: &RowLayout,
	rows: &[Row],
	fragments: &InputFragments,
) -> Result<EncodedTableRows, ValueError> {
	let variant_tags = sumtype_variant_tags(&services.catalog, txn, &target.table.columns)?;
	let pipeline = ColumnPipeline {
		columns: &target.table.columns,
		sequences: Some(target.table.id.into()),
		series_key: None,
		fragments,
		context,
		variant_tags: &variant_tags,
	};
	let mut cast = CastRows::default();
	if !rows.is_empty() {
		let evaluator = PolicyEvaluator::new(services, symbols);
		let compiled = evaluator.compile_write_policies(
			txn,
			target.namespace.name(),
			&target.table.name,
			DataOp::Insert,
			PolicyTargetType::Table,
		)?;
		if let Some(compiled) = &compiled {
			let policies = evaluator.bind_rows(compiled, layout, txn.identity(), false);
			for row in rows {
				policies.enforce(row)?;
			}
		}
		if let Some(unknown) =
			unknown_column(layout, |name| target.table.columns.iter().any(|c| c.name == name))
		{
			return_error!(column_not_found(fragments.column(unknown)));
		}
		let slots = input_slots(layout, &target.table.columns);
		for row in rows {
			pipeline.cast_row(row, &slots, &mut cast)?;
		}
	}
	intern_dictionary_columns(&services.catalog, txn, pipeline.columns, pipeline.series_key, &mut cast)?;
	pipeline.fill_sequences(services, txn, &mut cast)?;

	let times = RowTime::new(&target.table.name, &target.table.time, shape);
	let now = services.runtime_context.clock.now();
	let mut encoded = EncodedTableRows::default();
	for index in 0..cast.len() {
		let mut row = shape.allocate_table();
		cast.write(shape, index, &mut row);
		row.set_timestamps(now, now);
		if let Some(time) = times.inserted(&row, now)? {
			row.set_time(time);
		}
		encoded.rows.push(row);
	}
	table_batch_partitions(target.table, &cast, &mut encoded);
	Ok(encoded)
}

#[inline]
fn insert_table_result(namespace: &str, table: &str, inserted: u64) -> Result<RecordBatch, ValueError> {
	single_row([
		("namespace", Value::Utf8(namespace.to_string())),
		("table", Value::Utf8(table.to_string())),
		("inserted", Value::Uint64(inserted)),
	])
}
