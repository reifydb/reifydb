// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
use reifydb_core::{
	expression::Expression,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			key::PrimaryKey,
			namespace::Namespace,
			object::ObjectId,
			policy::{DataOp, PolicyTargetType},
			storage::StorageId,
			table::Table,
		},
		resolved::{ResolvedNamespace, object::ResolvedObject, table::ResolvedTable},
	},
	key::any::TaggedKey,
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::nodes::mutate::DeleteTableNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, identity::IdentityId, partition::Partition, row_number::RowNumber},
};

use super::{
	context::{TableTarget, WriteExecCtx},
	input::{DmlInput, RowAddress},
	primary_key::{self, PrimaryKeyIndex},
	returning::{PreImage, evaluate_returning, image_rows, table_images},
};
use crate::{
	error::EngineError,
	partition::{forget_empty_partitions, row_key_from_partition},
	policy::PolicyEvaluator,
	transaction::operation::table::TableOperations,
	vm::{
		instruction::result::result_rows,
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, query_budget},
		},
	},
};

pub(crate) fn delete(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: DeleteTableNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let (input, write) = prepare_delete_table(services, txn, plan, params, symbols, caller)?;
	let (input_node, rows) = input.drain(txn)?;
	write.write(services, txn, symbols, input_node.layout(), &rows)
}

pub(crate) struct TableDeleteWrite {
	target: ResolvedTable,
	namespace: Namespace,
	table: Table,
	returning: Option<Vec<Expression>>,
	caller: IdentityId,
}

pub(crate) fn prepare_delete_table(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: DeleteTableNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<(DmlInput, TableDeleteWrite), ValueError> {
	let DeleteTableNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, table) = resolve_delete_table_target(services, txn, &target)?;
	let resolved_source = build_delete_table_resolved_source(&namespace, &table);
	let context = QueryContext {
		services: services.clone(),
		source: resolved_source,
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params,
		symbols: symbols.clone(),
		identity: caller,
		memory: query_budget(services),
		statement: txn.context().statement,
	};
	let input_node = compile(*input, txn, Arc::new(context.clone()))?;
	let input = DmlInput::new(input_node, context);
	let write = TableDeleteWrite {
		target,
		namespace,
		table,
		returning,
		caller,
	};
	Ok((input, write))
}

impl TableDeleteWrite {
	pub(crate) fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let target_data = TableTarget {
			namespace: &self.namespace,
			table: &self.table,
			fragment: self.target.identifier(),
		};

		let exec = WriteExecCtx {
			services,
			symbols,
		};
		let delete = TableDelete {
			exec: &exec,
			target: &target_data,
		};
		let removed = delete.run(txn, layout, rows)?;
		let deleted_count = removed.len();

		let Some(returning_exprs) = &self.returning else {
			return delete_table_result(&target_data, deleted_count);
		};
		let shape = services.catalog.get_or_create_table_shape(txn, &self.table)?;
		let posts = table_images(&services.catalog, txn, &self.table, &shape, removed)?;
		let images = image_rows(&services.catalog, txn, &shape, &self.table.columns, posts, PreImage::Same)?;
		let transaction_context = txn.context();
		let statement = transaction_context.statement;
		evaluate_returning(services, symbols, returning_exprs, images, self.caller, &statement)
	}
}

#[inline]
fn resolve_delete_table_target(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &ResolvedTable,
) -> Result<(Namespace, Table), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Namespace,
			namespace: namespace_name.to_string(),
			name: String::new(),
			fragment: Fragment::internal(namespace_name),
		}
		.into());
	};
	let Some(table) = services.catalog.find_table_by_name(txn, namespace.id(), target.name())? else {
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Table,
			namespace: namespace_name.to_string(),
			name: target.name().to_string(),
			fragment: target.identifier().clone(),
		}
		.into());
	};
	Ok((namespace, table))
}

#[inline]
fn build_delete_table_resolved_source(namespace: &Namespace, table: &Table) -> Option<ResolvedObject> {
	let namespace_ident = Fragment::internal(namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, namespace.clone());
	let table_ident = Fragment::internal(table.name.clone());
	let resolved_table = ResolvedTable::new(table_ident, resolved_namespace, table.clone());
	Some(ResolvedObject::Table(resolved_table))
}

struct TableDelete<'a> {
	exec: &'a WriteExecCtx<'a>,
	target: &'a TableTarget<'a>,
}

#[derive(Default)]
struct StoredRows {
	ids: Vec<RowNumber>,
	partitions: Vec<Partition>,
	bytes: Vec<EncodedBytes>,
}

impl TableDelete<'_> {
	fn run(
		&self,
		transaction: &mut Transaction<'_>,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let table = self.target.table;
		let catalog = &self.exec.services.catalog;
		let (row_numbers, partitions) =
			collect_rows_to_delete(self.exec, transaction, layout, rows, self.target)?;
		self.require_partitions(&row_numbers, &partitions)?;
		let primary_key = primary_key::get_primary_key(catalog, transaction, table)?;
		let stored = self.read_stored_rows(transaction, row_numbers, &partitions)?;
		self.unindex_rows(transaction, &primary_key, &stored.bytes)?;
		let removed = transaction.remove_from_table(
			catalog,
			table,
			&stored.ids,
			&stored.partitions,
			&stored.bytes,
		)?;
		self.forget_partitions(transaction, &stored.partitions)?;
		Ok(removed)
	}

	fn require_partitions(&self, row_numbers: &[RowNumber], partitions: &[Partition]) -> Result<(), ValueError> {
		if !self.target.table.partition_by.is_empty() && partitions.len() != row_numbers.len() {
			return Err(EngineError::MissingPartitionAddress {
				object: ObjectId::Table(self.target.table.id),
				operation: "DELETE",
			}
			.into());
		}
		Ok(())
	}

	fn read_stored_rows(
		&self,
		transaction: &mut Transaction<'_>,
		row_numbers: Vec<RowNumber>,
		partitions: &[Partition],
	) -> Result<StoredRows, ValueError> {
		let row_keys: Vec<TaggedKey> = row_numbers
			.iter()
			.enumerate()
			.map(|(index, &row_number)| {
				row_key_from_partition(self.target.table.id, partitions.get(index).cloned(), row_number)
			})
			.collect();
		let old_rows = transaction.get(&row_keys)?;

		let mut stored = StoredRows::default();
		for (index, (row_number, old_row)) in row_numbers.into_iter().zip(old_rows).enumerate() {
			let Some(old_row) = old_row else {
				continue;
			};
			stored.ids.push(row_number);
			stored.partitions.extend(partitions.get(index).cloned());
			stored.bytes.push(old_row.bytes);
		}
		Ok(stored)
	}

	fn unindex_rows(
		&self,
		transaction: &mut Transaction<'_>,
		primary_key: &Option<PrimaryKey>,
		rows: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let Some(primary_key) = primary_key else {
			return Ok(());
		};
		let mut index = PrimaryKeyIndex::new(primary_key);
		for row in rows {
			index.remove(&self.exec.services.catalog, transaction, self.target.table, row)?;
		}
		index.write(transaction)
	}

	fn forget_partitions(
		&self,
		transaction: &mut Transaction<'_>,
		partitions: &[Partition],
	) -> Result<(), ValueError> {
		let storage = StorageId::Table(self.target.table.id);
		forget_empty_partitions(transaction, storage, partitions.iter().cloned())
	}
}

fn collect_rows_to_delete(
	exec: &WriteExecCtx<'_>,
	txn: &mut Transaction<'_>,
	layout: &RowLayout,
	rows: &[Row],
	target: &TableTarget<'_>,
) -> Result<(Vec<RowNumber>, Vec<Partition>), ValueError> {
	let mut row_numbers_to_delete = Vec::with_capacity(rows.len());
	let mut partitions_to_delete = Vec::new();
	if rows.is_empty() {
		return Ok((row_numbers_to_delete, partitions_to_delete));
	}
	let evaluator = PolicyEvaluator::new(exec.services, exec.symbols);
	let compiled = evaluator.compile_write_policies(
		txn,
		target.namespace.name(),
		&target.table.name,
		DataOp::Delete,
		PolicyTargetType::Table,
	)?;
	if let Some(compiled) = &compiled {
		let policies = evaluator.bind_rows(compiled, layout, txn.identity(), false);
		for row in rows {
			policies.enforce(row)?;
		}
	}
	let address = RowAddress::of(layout);
	if !address.has_row_number() {
		return Err(EngineError::MissingRowNumberColumn.into());
	}
	for row in rows {
		row_numbers_to_delete.push(address.row_number(row)?);
		if let Some(partition) = address.partition(row)? {
			partitions_to_delete.push(partition);
		}
	}
	Ok((row_numbers_to_delete, partitions_to_delete))
}

#[inline]
fn delete_table_result(target: &TableTarget<'_>, deleted: usize) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "table", "deleted"],
		vec![vec![
			Value::Utf8(target.namespace.name().to_string()),
			Value::Utf8(target.table.name.clone()),
			Value::Uint64(deleted as u64),
		]],
	)
}
