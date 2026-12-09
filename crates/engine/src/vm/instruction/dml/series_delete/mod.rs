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
	input::{RowAddress, drain_rows},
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
	let has_tag = series.tag.is_some();
	let has_returning = returning.is_some();

	let exec = WriteExecCtx {
		services,
		symbols,
	};
	let input_plan = input.expect("DELETE on a series requires a filter pipeline");
	let (deleted_by_partition, returned_rows) = run_series_delete_with_input(
		&exec,
		txn,
		*input_plan,
		&target_data,
		&params,
		has_tag,
		has_returning,
		caller,
	)?;

	let deleted_count: u64 = deleted_by_partition.values().map(|tally| tally.count).sum();
	let (partitions, tallies): (Vec<Partition>, Vec<SeriesDeleteTally>) = deleted_by_partition.into_iter().unzip();
	let found = services.catalog.find_series_metadata(txn, series.id, &partitions)?;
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
	services.catalog.update_series_metadata_rebased_txn(txn, series.id, updates)?;

	if let Some(returning_exprs) = &returning {
		let shape = services.catalog.get_or_create_series_shape(txn, &series)?;
		let posts = same_shape_images(&shape, returned_rows);
		let images = image_rows(&services.catalog, txn, &shape, &series.columns, posts, PreImage::Same)?;
		let statement = txn.context().statement;
		return evaluate_returning(services, symbols, returning_exprs, images, caller, &statement);
	}
	delete_series_result(namespace.name(), &series.name, deleted_count)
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

type SeriesDeleteOutcome = (HashMap<Partition, SeriesDeleteTally>, Vec<(RowNumber, EncodedBytes)>);

fn run_series_delete_with_input(
	exec: &WriteExecCtx<'_>,
	txn: &mut Transaction<'_>,
	input_plan: QueryPlan,
	target: &SeriesTarget<'_>,
	params: &Params,
	has_tag: bool,
	has_returning: bool,
	caller: IdentityId,
) -> Result<SeriesDeleteOutcome, ValueError> {
	let context = build_series_delete_query_context(exec, target, params, caller, txn.context().statement);
	let mut input_node = compile_series_delete_input(txn, input_plan, &context)?;
	drive_series_delete_input(exec, txn, &mut input_node, &context, target, has_tag, has_returning)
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

#[inline]
fn drive_series_delete_input(
	exec: &WriteExecCtx<'_>,
	txn: &mut Transaction<'_>,
	input_node: &mut Box<dyn QueryNode>,
	context: &QueryContext,
	target: &SeriesTarget<'_>,
	has_tag: bool,
	has_returning: bool,
) -> Result<SeriesDeleteOutcome, ValueError> {
	let series = target.series;
	let mut deleted_by_partition: HashMap<Partition, SeriesDeleteTally> = HashMap::new();
	let mut returned_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	let object = ObjectId::series(series.id);
	let wants_diff = txn.wants_flow_diff(object);
	let input = drain_rows(input_node, txn, context)?;
	if input.is_empty() {
		return Ok((deleted_by_partition, returned_rows));
	}
	let layout = input_node.layout();
	let evaluator = PolicyEvaluator::new(exec.services, exec.symbols);
	if let Some(compiled) = evaluator.compile_write_policies(
		txn,
		target.namespace.name(),
		&series.name,
		DataOp::Delete,
		PolicyTargetType::Series,
	)? {
		let policies = evaluator.bind_rows(&compiled, layout, txn.identity(), false);
		for row in &input {
			policies.enforce(row)?;
		}
	}
	let address = RowAddress::of(layout);
	let partitioned = !series.partition_by.is_empty();
	if partitioned && !address.has_partition() {
		return Err(EngineError::MissingPartitionAddress {
			object,
			operation: "DELETE",
		}
		.into());
	}
	let keys = series_delete_keys(series, layout, &input)?;
	let tag_slot = series_tag_slot(layout, has_tag);
	let mut removed = SeriesRemovedRows::default();
	let mut removals: Vec<(TaggedKey, EncodedBytes)> = Vec::new();
	let mut candidates = Vec::with_capacity(input.len());
	for (row_idx, row) in input.iter().enumerate() {
		let row_number = address.row_number(row)?;
		let key_value = keys[row_idx];
		let partition = if partitioned {
			address.partition(row)?.ok_or_else(|| {
				internal_error!("delete of series {} reads a row without a partition", series.name)
			})?
		} else {
			Partition::default()
		};
		let key = SeriesRowAddress {
			storage: StorageId::series(series.id),
			partition: partitioned.then_some(partition),
			variant_tag: tag_slot.and_then(|slot| row.u8(slot)),
			key: key_value,
			sequence: u64::from(row_number),
		}
		.tagged();
		candidates.push((key, partition, key_value, row_number));
	}
	let candidate_keys: Vec<TaggedKey> = candidates.iter().map(|(key, ..)| key.clone()).collect();
	let found: Vec<_> = candidates
		.into_iter()
		.zip(txn.get(&candidate_keys)?)
		.map(|((key, partition, key_value, row_number), pre_entry)| match pre_entry {
			Some(pre_entry) => Ok((key, pre_entry.bytes, partition, key_value, row_number)),
			None => Err(ValueError::from(EngineError::SeriesRowSealed {
				series: series.name.clone(),
				column: series.key.column().to_string(),
				key: series.key_from_u64(key_value).to_string(),
			})),
		})
		.collect::<Result<_, _>>()?;
	let committed_rows = if found.is_empty() {
		Vec::new()
	} else {
		let found_keys: Vec<TaggedKey> = found.iter().map(|(key, ..)| key.clone()).collect();
		txn.get_committed(&found_keys)?
	};
	for ((key, encoded_bytes, partition, key_value, row_number), committed) in found.into_iter().zip(committed_rows)
	{
		let pre_for_commit_log = committed.map_or_else(|| encoded_bytes.clone(), |v| v.bytes);
		if has_returning {
			returned_rows.push((row_number, encoded_bytes));
		}
		deleted_by_partition.entry(partition).or_default().record(key_value);
		removed.row_numbers.push(row_number);
		if wants_diff {
			removed.pres.push(pre_for_commit_log.clone());
		}
		removals.push((key, pre_for_commit_log));
	}
	remove_series_rows(txn, series, &removed.row_numbers, removals)?;
	if removed.row_numbers.is_empty() {
		return Ok((deleted_by_partition, returned_rows));
	}
	txn.touch_flow_object(object);
	if wants_diff {
		let pre = removed_rows(&exec.services.catalog, txn, removed)?;
		emit_series_remove_change(txn, series, pre);
	}
	Ok((deleted_by_partition, returned_rows))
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
fn delete_series_result(namespace: &str, series: &str, deleted: u64) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "series", "deleted"],
		vec![vec![Value::Utf8(namespace.to_string()), Value::Utf8(series.to_string()), Value::Uint64(deleted)]],
	)
}

#[cfg(test)]
mod tests;
