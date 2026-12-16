// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::RowBuilder, layout::RowLayout, shape::RowShape, table::EncodedTableRowBuilder, view::Row,
};
use reifydb_core::{
	error::diagnostic::{
		catalog::{namespace_not_found, table_not_found},
		query::column_not_found,
	},
	expression::Expression,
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
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::nodes::mutate::InsertTableNode;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, identity::IdentityId, partition::Partition, row_number::RowNumber, sumtype::SumTypeId},
};
use tracing::instrument;

use super::{
	columns::{
		CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, row_partitions, sumtype_variant_tags,
	},
	context::TableTarget,
	input::{DmlInput, unknown_column},
	primary_key::{self, PrimaryKeyEncoder, Violation, checked_primary_keys, primary_key_index},
	returning::{Image, PreImage, evaluate_returning, image_rows},
};
use crate::{
	partition::resolve_partitions,
	policy::PolicyEvaluator,
	transaction::operation::table::{TableInsert, TableOperations},
	vm::{
		instruction::{
			dml::{coerce::InputFragments, time::RowTime},
			result::result_rows,
		},
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, query_budget},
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
) -> Result<Variable, ValueError> {
	let (input, write) = prepare_insert_table(services, txn, plan, symbols, caller)?;
	let (input_node, rows) = input.drain(txn)?;
	write.write(services, txn, symbols, input_node.layout(), &rows)
}

pub(crate) struct TableInsertWrite {
	target: ResolvedTable,
	namespace: Namespace,
	table: Table,
	shape: RowShape,
	context: Arc<QueryContext>,
	fragments: InputFragments,
	returning: Option<Vec<Expression>>,
	caller: IdentityId,
}

pub(crate) fn prepare_insert_table(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertTableNode,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<(DmlInput, TableInsertWrite), ValueError> {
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
	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	let context = build_insert_table_query_context(services, &target_data, symbols, caller, statement);
	let fragments = InputFragments::of(&input);
	let input_node = compile(*input, txn, context.clone())?;
	let input = DmlInput::new(input_node, (*context).clone());
	let write = TableInsertWrite {
		target,
		namespace,
		table,
		shape,
		context,
		fragments,
		returning,
		caller,
	};
	Ok((input, write))
}

impl TableInsertWrite {
	pub(crate) fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let fragment = self.target.identifier();
		let target_data = TableTarget {
			namespace: &self.namespace,
			table: &self.table,
			fragment,
		};
		let insert = InsertInput {
			services,
			symbols,
			target: &target_data,
			shape: &self.shape,
			context: &self.context,
			fragments: &self.fragments,
			layout,
			rows,
		};
		let mut encoded = insert.encode(txn)?;
		let violation = Violation::At(fragment);
		let row_numbers =
			write_table_rows(&services.catalog, txn, &self.table, &self.shape, &mut encoded, &violation)?;
		let total_rows = encoded.rows.len();
		if total_rows == 0 {
			return insert_table_result(&target_data, 0);
		}

		let Some(returning_exprs) = &self.returning else {
			return insert_table_result(&target_data, total_rows);
		};
		let posts = build_inserted_images(&row_numbers, encoded.rows, &self.shape);
		let images =
			image_rows(&services.catalog, txn, &self.shape, &self.table.columns, posts, PreImage::Absent)?;
		let transaction_context = txn.context();
		let statement = transaction_context.statement;
		evaluate_returning(services, symbols, returning_exprs, images, self.caller, &statement)
	}
}

fn build_inserted_images(row_numbers: &[RowNumber], rows: Vec<EncodedTableRowBuilder>, shape: &RowShape) -> Vec<Image> {
	row_numbers
		.iter()
		.copied()
		.zip(rows)
		.map(|(row_number, row)| Image {
			row_number,
			bytes: row.freeze_bytes(),
			shape: shape.clone(),
		})
		.collect()
}

#[derive(Default)]
pub(crate) struct EncodedTableRows {
	pub(crate) rows: Vec<EncodedTableRowBuilder>,
	pub(crate) partitions: Vec<Partition>,
	pub(crate) distinct: Vec<Partition>,
}

pub(crate) fn table_batch_partitions(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	table: &Table,
	cast: &CastRows,
	encoded: &mut EncodedTableRows,
) -> Result<(), ValueError> {
	let partitions = row_partitions(catalog, txn, &table.columns, &table.partition_by, cast.rows())?;
	encoded.partitions.extend(partitions.rows);
	encoded.distinct.extend(partitions.distinct);
	Ok(())
}

pub(crate) fn write_table_rows(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	table: &Table,
	shape: &RowShape,
	encoded: &mut EncodedTableRows,
	violation: &Violation<'_>,
) -> Result<Vec<RowNumber>, ValueError> {
	resolve_partitions(txn, ObjectId::Table(table.id), &encoded.distinct, &mut HashSet::new())?;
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

struct InsertInput<'a> {
	services: &'a Arc<Services>,
	symbols: &'a SymbolTable,
	target: &'a TableTarget<'a>,
	shape: &'a RowShape,
	context: &'a QueryContext,
	fragments: &'a InputFragments,
	layout: &'a RowLayout,
	rows: &'a [Row],
}

impl InsertInput<'_> {
	fn encode(&self, transaction: &mut Transaction<'_>) -> Result<EncodedTableRows, ValueError> {
		let catalog = &self.services.catalog;
		let variant_tags = sumtype_variant_tags(catalog, transaction, &self.target.table.columns)?;
		let pipeline = self.build_pipeline(&variant_tags);
		let mut cast = self.cast_rows(transaction, &pipeline)?;
		intern_dictionary_columns(catalog, transaction, pipeline.columns, pipeline.series_key, &mut cast)?;
		pipeline.fill_sequences(self.services, transaction, &mut cast)?;
		let mut encoded = self.encode_rows(&cast)?;
		table_batch_partitions(catalog, transaction, self.target.table, &cast, &mut encoded)?;
		Ok(encoded)
	}

	fn build_pipeline<'p>(&'p self, variant_tags: &'p HashMap<SumTypeId, Vec<u8>>) -> ColumnPipeline<'p> {
		ColumnPipeline {
			columns: &self.target.table.columns,
			sequences: Some(self.target.table.id.into()),
			series_key: None,
			fragments: self.fragments,
			context: self.context,
			variant_tags,
		}
	}

	fn cast_rows(
		&self,
		transaction: &mut Transaction<'_>,
		pipeline: &ColumnPipeline<'_>,
	) -> Result<CastRows, ValueError> {
		let mut cast = CastRows::default();
		if self.rows.is_empty() {
			return Ok(cast);
		}
		self.enforce_policies(transaction)?;
		self.refuse_unknown_columns()?;
		let slots = input_slots(self.layout, &self.target.table.columns);
		for row in self.rows {
			pipeline.cast_row(row, &slots, &mut cast)?;
		}
		Ok(cast)
	}

	fn enforce_policies(&self, transaction: &mut Transaction<'_>) -> Result<(), ValueError> {
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		let compiled = evaluator.compile_write_policies(
			transaction,
			self.target.namespace.name(),
			&self.target.table.name,
			DataOp::Insert,
			PolicyTargetType::Table,
		)?;
		let Some(compiled) = &compiled else {
			return Ok(());
		};
		let policies = evaluator.bind_rows(compiled, self.layout, transaction.identity(), false);
		for row in self.rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn refuse_unknown_columns(&self) -> Result<(), ValueError> {
		let columns = &self.target.table.columns;
		if let Some(unknown) = unknown_column(self.layout, |name| columns.iter().any(|c| c.name == name)) {
			return_error!(column_not_found(self.fragments.column(unknown)));
		}
		Ok(())
	}

	fn encode_rows(&self, cast: &CastRows) -> Result<EncodedTableRows, ValueError> {
		let shape = self.shape;
		let times = RowTime::new(&self.target.table.name, &self.target.table.time, shape);
		let now = self.services.runtime_context.clock.now();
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
		Ok(encoded)
	}
}

#[inline]
fn insert_table_result(target: &TableTarget<'_>, inserted: usize) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "table", "inserted"],
		vec![vec![
			Value::Utf8(target.namespace.name().to_string()),
			Value::Utf8(target.table.name.clone()),
			Value::Uint64(inserted as u64),
		]],
	)
}
