// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::{EncodedBytes, read_fingerprint},
	layout::RowLayout,
	shape::{RowShape, fingerprint::RowShapeFingerprint},
	view::Row,
};
use reifydb_core::{
	common::CommitVersion,
	error::diagnostic::catalog::{namespace_not_found, series_not_found},
	expression::Expression,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			namespace::Namespace,
			object::ObjectId,
			policy::{DataOp, PolicyTargetType},
			series::{Series, SeriesPartitionMetadata},
			storage::StorageId,
		},
		resolved::{ResolvedNamespace, buffer::ResolvedSeries, object::ResolvedObject},
	},
	internal_error,
	key::any::TaggedKey,
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_flow::writer::series::{SeriesDeleteTally, SeriesRowAddress, apply_series_metadata_after_delete};
use reifydb_rql::{nodes::mutate::DeleteSeriesNode, query::QueryPlan};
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
	context::{SeriesTarget, WriteExecCtx},
	input::{DmlInput, RowAddress},
	returning::{PreImage, evaluate_returning, image_rows, same_shape_images},
	series_update::keys::series_tag_slot,
};
use crate::{
	error::EngineError,
	lift::lifted_row,
	policy::PolicyEvaluator,
	transaction::operation::series::{emit_series_remove_change, remove_series_rows},
	vm::{
		instruction::result::result_rows,
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, QueryNode, query_budget},
		},
	},
};

#[instrument(name = "mutate::series::delete", level = "trace", skip_all)]
pub(crate) fn delete_series(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: DeleteSeriesNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let (input, write) = prepare_delete_series(services, txn, plan, params, symbols, caller)?;
	let (input_node, rows) = input.drain(txn)?;
	write.write(services, txn, symbols, input_node.layout(), &rows)
}

pub(crate) struct SeriesDeleteWrite {
	namespace: Namespace,
	series: Series,
	wants_diff: bool,
	returning: Option<Vec<Expression>>,
	caller: IdentityId,
}

pub(crate) fn prepare_delete_series(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: DeleteSeriesNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<(DmlInput, SeriesDeleteWrite), ValueError> {
	let DeleteSeriesNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, series) = resolve_delete_series_target(services, txn, &target)?;
	let target_data = SeriesTarget {
		namespace: &namespace,
		series: &series,
	};
	let exec = WriteExecCtx {
		services,
		symbols,
	};
	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	let context = build_series_delete_query_context(&exec, &target_data, &params, caller, statement);
	let input_node = compile_series_delete_input(txn, *input, &context)?;
	let object = ObjectId::series(series.id);
	let wants_diff = txn.wants_flow_diff(object);
	let input = DmlInput::new(input_node, context);
	let write = SeriesDeleteWrite {
		namespace,
		series,
		wants_diff,
		returning,
		caller,
	};
	Ok((input, write))
}

impl SeriesDeleteWrite {
	pub(crate) fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let series = &self.series;
		let target_data = SeriesTarget {
			namespace: &self.namespace,
			series,
		};
		let exec = WriteExecCtx {
			services,
			symbols,
		};
		let has_returning = self.returning.is_some();
		let delete = SeriesDelete {
			exec: &exec,
			target: &target_data,
			has_returning,
			wants_diff: self.wants_diff,
		};
		let deleted = delete.run(txn, layout, rows)?;
		let count = deleted.count();
		write_deleted_metadata(services, txn, series, deleted.by_partition)?;

		let Some(returning_exprs) = &self.returning else {
			return delete_series_result(&target_data, count);
		};
		let shape = services.catalog.get_or_create_series_shape(txn, series)?;
		let posts = same_shape_images(&shape, deleted.returned);
		let images = image_rows(&services.catalog, txn, &shape, &series.columns, posts, PreImage::Same)?;
		let returning_context = txn.context();
		let returning_statement = returning_context.statement;
		evaluate_returning(services, symbols, returning_exprs, images, self.caller, &returning_statement)
	}
}

fn write_deleted_metadata(
	services: &Services,
	transaction: &mut Transaction<'_>,
	series: &Series,
	deleted: HashMap<Partition, SeriesDeleteTally>,
) -> Result<(), ValueError> {
	let (partitions, tallies): (Vec<Partition>, Vec<SeriesDeleteTally>) = deleted.into_iter().unzip();
	let found = services.catalog.find_series_metadata(transaction, series.id, &partitions)?;
	let updates: Vec<_> = partitions
		.into_iter()
		.zip(tallies)
		.zip(found)
		.filter_map(|((partition, tally), metadata)| {
			let mut metadata = metadata?;
			apply_series_metadata_after_delete(&mut metadata, &tally);
			let change = move |latest: &mut SeriesPartitionMetadata| -> Result<(), ValueError> {
				apply_series_metadata_after_delete(latest, &tally);
				Ok(())
			};
			Some((partition, metadata, change))
		})
		.collect();
	services.catalog.update_series_metadata_rebased_txn(transaction, series.id, updates)
}

#[inline]
fn resolve_delete_series_target(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &ResolvedSeries,
) -> Result<(Namespace, Series), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};
	let series_name = target.name();
	let Some(series) = services.catalog.find_series_by_name(txn, namespace.id(), series_name)? else {
		let fragment = Fragment::internal(target.name());
		return_error!(series_not_found(fragment, namespace_name, series_name));
	};
	Ok((namespace, series))
}

#[derive(Default)]
struct DeletedSeriesRows {
	by_partition: HashMap<Partition, SeriesDeleteTally>,
	returned: Vec<(RowNumber, EncodedBytes)>,
}

impl DeletedSeriesRows {
	fn count(&self) -> u64 {
		self.by_partition.values().map(|tally| tally.count).sum()
	}
}

#[inline]
fn build_series_delete_query_context(
	exec: &WriteExecCtx<'_>,
	target: &SeriesTarget<'_>,
	params: &Params,
	identity: IdentityId,
	statement: StatementContext,
) -> QueryContext {
	let series = target.series;
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let series_ident = Fragment::internal(series.name.clone());
	let resolved_series = ResolvedSeries::new(series_ident, resolved_namespace, series.clone());
	QueryContext {
		services: exec.services.clone(),
		source: Some(ResolvedObject::Series(resolved_series)),
		batch_size: exec.services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: params.clone(),
		symbols: exec.symbols.clone(),
		identity,
		memory: query_budget(exec.services),
		statement,
	}
}

#[inline]
fn compile_series_delete_input(
	txn: &mut Transaction<'_>,
	input_plan: QueryPlan,
	context: &QueryContext,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile(input_plan, txn, Arc::new(context.clone()))
}

struct SeriesDelete<'a> {
	exec: &'a WriteExecCtx<'a>,
	target: &'a SeriesTarget<'a>,
	has_returning: bool,
	wants_diff: bool,
}

struct SeriesCandidate {
	key: TaggedKey,
	partition: Partition,
	key_value: u64,
	row_number: RowNumber,
}

struct StoredSeriesRow {
	candidate: SeriesCandidate,
	bytes: EncodedBytes,
}

#[derive(Default)]
struct SeriesRemoval {
	deleted: DeletedSeriesRows,
	removed: SeriesRemovedRows,
	entries: Vec<(TaggedKey, EncodedBytes)>,
}

impl SeriesDelete<'_> {
	fn run(
		&self,
		transaction: &mut Transaction<'_>,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<DeletedSeriesRows, ValueError> {
		let deleted = DeletedSeriesRows::default();
		if rows.is_empty() {
			return Ok(deleted);
		}
		self.enforce_policies(transaction, layout, rows)?;
		self.refuse_missing_partition(layout)?;
		let keys = series_delete_keys(self.target.series, layout, rows)?;
		let candidates = self.build_candidates(layout, rows, &keys)?;
		let found = self.read_stored(transaction, candidates)?;
		let committed = read_committed(transaction, &found)?;
		let removal = self.collect_removal(found, committed);
		self.remove(transaction, removal)
	}

	fn enforce_policies(
		&self,
		transaction: &mut Transaction<'_>,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<(), ValueError> {
		let evaluator = PolicyEvaluator::new(self.exec.services, self.exec.symbols);
		let compiled = evaluator.compile_write_policies(
			transaction,
			self.target.namespace.name(),
			&self.target.series.name,
			DataOp::Delete,
			PolicyTargetType::Series,
		)?;
		let Some(compiled) = compiled else {
			return Ok(());
		};
		let policies = evaluator.bind_rows(&compiled, layout, transaction.identity(), false);
		for row in rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn refuse_missing_partition(&self, layout: &RowLayout) -> Result<(), ValueError> {
		let series = self.target.series;
		let address = RowAddress::of(layout);
		if series.partition_by.is_empty() || address.has_partition() {
			return Ok(());
		}
		Err(EngineError::MissingPartitionAddress {
			object: ObjectId::series(series.id),
			operation: "DELETE",
		}
		.into())
	}

	fn build_candidates(
		&self,
		layout: &RowLayout,
		rows: &[Row],
		keys: &[u64],
	) -> Result<Vec<SeriesCandidate>, ValueError> {
		let series = self.target.series;
		let address = RowAddress::of(layout);
		let tag_slot = series_tag_slot(layout, series.tag.is_some());
		let partitioned = !series.partition_by.is_empty();
		let mut candidates = Vec::with_capacity(rows.len());
		for (row, key_value) in rows.iter().zip(keys) {
			let row_number = address.row_number(row)?;
			let partition = match partitioned {
				true => address.partition(row)?.ok_or_else(|| {
					internal_error!(
						"delete of series {} reads a row without a partition",
						series.name
					)
				})?,
				false => Partition::default(),
			};
			let key = SeriesRowAddress {
				storage: StorageId::series(series.id),
				partition: partitioned.then_some(partition.clone()),
				variant_tag: tag_slot.and_then(|slot| row.u8(slot)),
				key: *key_value,
				sequence: u64::from(row_number),
			}
			.tagged();
			candidates.push(SeriesCandidate {
				key,
				partition,
				key_value: *key_value,
				row_number,
			});
		}
		Ok(candidates)
	}

	fn read_stored(
		&self,
		transaction: &mut Transaction<'_>,
		candidates: Vec<SeriesCandidate>,
	) -> Result<Vec<StoredSeriesRow>, ValueError> {
		let series = self.target.series;
		let keys: Vec<TaggedKey> = candidates.iter().map(|candidate| candidate.key.clone()).collect();
		let stored = transaction.get(&keys)?;
		candidates
			.into_iter()
			.zip(stored)
			.map(|(candidate, entry)| match entry {
				Some(entry) => Ok(StoredSeriesRow {
					candidate,
					bytes: entry.bytes,
				}),
				None => Err(ValueError::from(EngineError::SeriesRowSealed {
					series: series.name.clone(),
					column: series.key.column().to_string(),
					key: series.key_from_u64(candidate.key_value).to_string(),
				})),
			})
			.collect()
	}

	fn collect_removal(&self, found: Vec<StoredSeriesRow>, committed: Vec<Option<EncodedBytes>>) -> SeriesRemoval {
		let mut removal = SeriesRemoval::default();
		for (stored, committed) in found.into_iter().zip(committed) {
			let candidate = stored.candidate;
			let logged = committed.unwrap_or_else(|| stored.bytes.clone());
			if self.has_returning {
				removal.deleted.returned.push((candidate.row_number, stored.bytes));
			}
			removal.deleted
				.by_partition
				.entry(candidate.partition)
				.or_default()
				.record(candidate.key_value);
			removal.removed.row_numbers.push(candidate.row_number);
			if self.wants_diff {
				removal.removed.pres.push(logged.clone());
			}
			removal.entries.push((candidate.key, logged));
		}
		removal
	}

	fn remove(
		&self,
		transaction: &mut Transaction<'_>,
		removal: SeriesRemoval,
	) -> Result<DeletedSeriesRows, ValueError> {
		let row_numbers = &removal.removed.row_numbers;
		remove_series_rows(transaction, self.target.series, row_numbers, removal.entries)?;
		if row_numbers.is_empty() {
			return Ok(removal.deleted);
		}
		let object = ObjectId::series(self.target.series.id);
		transaction.touch_flow_object(object);
		if self.wants_diff {
			self.emit_removed(transaction, removal.removed)?;
		}
		Ok(removal.deleted)
	}

	fn emit_removed(
		&self,
		transaction: &mut Transaction<'_>,
		removed: SeriesRemovedRows,
	) -> Result<(), ValueError> {
		let pre = removed_rows(&self.exec.services.catalog, transaction, removed)?;
		emit_series_remove_change(transaction, self.target.series, pre);
		Ok(())
	}
}

fn read_committed(
	transaction: &mut Transaction<'_>,
	found: &[StoredSeriesRow],
) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
	if found.is_empty() {
		return Ok(Vec::new());
	}
	let keys: Vec<TaggedKey> = found.iter().map(|stored| stored.candidate.key.clone()).collect();
	let committed = transaction.get_committed(&keys)?;
	Ok(committed.into_iter().map(|entry| entry.map(|entry| entry.bytes)).collect())
}

fn series_delete_keys(series: &Series, layout: &RowLayout, rows: &[Row]) -> Result<Vec<u64>, ValueError> {
	let key_column = series.key.column();
	let slot =
		layout.user_columns().find(|column| column.name == key_column).map(|column| column.slot).ok_or_else(
			|| {
				internal_error!(
					"delete of series {} has no key column {} in its input",
					series.name,
					key_column
				)
			},
		)?;
	rows.iter()
		.map(|row| {
			series.key.key_to_u64(row.value(slot)).ok_or_else(|| {
				internal_error!("delete of series {} reads a row without a key", series.name)
			})
		})
		.collect()
}

#[derive(Default)]
struct SeriesRemovedRows {
	row_numbers: Vec<RowNumber>,
	pres: Vec<EncodedBytes>,
}

fn removed_rows(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	removed: SeriesRemovedRows,
) -> Result<Vec<Row>, ValueError> {
	let mut shapes: HashMap<RowShapeFingerprint, RowShape> = HashMap::new();
	removed.row_numbers
		.iter()
		.zip(removed.pres)
		.map(|(row_number, bytes)| {
			let fingerprint = read_fingerprint(&bytes);
			let shape = match shapes.get(&fingerprint) {
				Some(shape) => shape.clone(),
				None => {
					let shape =
						catalog.get_or_load_row_shape(fingerprint, txn)?.ok_or_else(|| {
							internal_error!(
								"row shape {:?} of a removed series row is not found",
								fingerprint
							)
						})?;
					shapes.insert(fingerprint, shape.clone());
					shape
				}
			};
			Ok(lifted_row(shape, *row_number, bytes, CommitVersion(0), true))
		})
		.collect()
}

#[inline]
fn delete_series_result(target: &SeriesTarget<'_>, deleted: u64) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "series", "deleted"],
		vec![vec![
			Value::Utf8(target.namespace.name().to_string()),
			Value::Utf8(target.series.name.to_string()),
			Value::Uint64(deleted),
		]],
	)
}

#[cfg(test)]
mod tests;
