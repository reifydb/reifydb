// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod keys;
pub(crate) mod metadata;
pub(crate) mod variant_tag;

use std::{collections::HashMap, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_codec::row::{bytes::EncodedBytes, series::EncodedSeriesRowBuilder, shape::RowShape};
use reifydb_core::{
	error::diagnostic::{
		catalog::{namespace_not_found, series_not_found},
		query::column_not_found,
	},
	expression::Expression,
	interface::{
		catalog::{
			namespace::Namespace,
			object::ObjectId,
			policy::{DataOp, PolicyTargetType},
			series::{Series, SeriesPartitionMetadata},
		},
		resolved::buffer::ResolvedSeries,
	},
	key::any::TaggedKey,
	value::column::{builder::ColumnBuilder, write::check_digest_write},
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::nodes::mutate::InsertSeriesNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	reifydb_assertions, return_error,
	value::{
		Value,
		column_view::ColumnView,
		identity::IdentityId,
		partition::Partition,
		row_number::RowNumber,
		system_columns::{column_view, user_columns},
	},
};
use tracing::instrument;

use super::{
	columns::{ColumnPipeline, Failure, input_views, intern_dictionary_columns, sumtype_variant_tags},
	context::SeriesTarget,
	returning::{decode_returning_dictionaries, decode_rows_to_columns, evaluate_returning, with_absent_pre_image},
};
use crate::{
	partition::resolve_partitions,
	policy::PolicyEvaluator,
	transaction::operation::series::{SeriesRows, write_series_rows},
	vm::{
		instruction::dml::{
			coerce::InputFragments,
			series_insert::{
				keys::{
					assign_series_keys, build_insert_series_query_context, generate_partition_keys,
					generate_series_key, series_batch_partitions, series_key_partitioned,
				},
				metadata::{
					insert_series_result, track_series_insert_flow_change,
					write_inserted_series_metadata,
				},
				variant_tag::VariantTags,
			},
			time::{RowTime, populator_index},
		},
		services::Services,
		volcano::{compile::compile, query::QueryNode},
	},
};

#[instrument(name = "mutate::series::insert", level = "trace", skip_all)]
pub(crate) fn insert_series(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertSeriesNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<RecordBatch, ValueError> {
	let InsertSeriesNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, series) = resolve_insert_series_target(services, txn, &target)?;
	let mut metadata: HashMap<Partition, SeriesPartitionMetadata> = HashMap::new();
	let mut inserted_keys: HashMap<Partition, Vec<u64>> = HashMap::new();
	let context = build_insert_series_query_context(
		services,
		&SeriesTarget {
			namespace: &namespace,
			series: &series,
		},
		&params,
		symbols,
		caller,
		txn.context().statement,
	);
	let fragments = InputFragments::of(&input);
	let mut input_node = compile(*input, txn, context.clone());

	let tag = series.tag.map(|tag_id| services.catalog.get_sumtype(txn, tag_id)).transpose()?;
	let key_column_name = series.key.column();
	let has_returning = returning.is_some();
	let mut returned_rows: Vec<(RowNumber, EncodedBytes)> = if has_returning {
		Vec::with_capacity(16)
	} else {
		Vec::new()
	};

	input_node.initialize(txn, &context)?;
	let shape = services.catalog.get_or_create_series_shape(txn, &series)?;

	let variant_tags = sumtype_variant_tags(&services.catalog, txn, &series.columns)?;
	let pipeline = ColumnPipeline {
		columns: &series.columns,
		sequences: None,
		series_key: Some(&series.key),
		fragments: &fragments,
		context: &context,
		variant_tags: &variant_tags,
	};
	let key_index = series.columns.iter().position(|column| column.name == key_column_name);
	let populator = populator_index(&series.time, &shape);
	let key_partitioned = series_key_partitioned(&series);

	let mut mutable_context = (*context).clone();
	let mut verified: HashMap<Partition, Vec<Value>> = HashMap::new();
	let mut builders: Vec<EncodedSeriesRowBuilder> = Vec::new();
	let mut storage_keys: Vec<TaggedKey> = Vec::new();
	let mut partitions: Vec<Partition> = Vec::new();
	let mut row_numbers: Vec<RowNumber> = Vec::new();
	let mut batches_changed: Vec<(Vec<(FieldRef, ArrayRef)>, usize)> = Vec::new();
	let object = ObjectId::series(series.id);
	let wants_diff = txn.wants_flow_diff(object);
	while let Some(columns) = input_node.next(txn, &mut mutable_context)? {
		enforce_series_write_policies(services, symbols, txn, &namespace, &series, &columns)?;
		if let Some((unknown, _)) = user_columns(&columns).find(|(field, _)| {
			!(series.columns.iter().any(|c| &c.name == field.name())
				|| (tag.is_some() && field.name() == "tag"))
		}) {
			return_error!(column_not_found(fragments.column(unknown.name())));
		}
		for column in &series.columns {
			if let Some(input) = column_view(&columns, &column.name)? {
				check_digest_write(&input, &column.constraint.get_type(), || {
					Fragment::internal(&column.name)
				})?;
			}
		}
		let rows = columns.num_rows();
		if rows == 0 {
			continue;
		}

		let tag_view = match tag {
			Some(_) => column_view(&columns, "tag")?,
			None => None,
		};
		let (tags, tag_failure) = match (tag.as_ref(), tag_view.as_ref()) {
			(Some(sumtype), Some(view)) => {
				let mut resolver = VariantTags::new(sumtype, rows);
				for row in 0..rows {
					resolver.push(view.get_value(row));
				}
				let (tags, failure) = resolver.finish();
				(tags, failure.map(|(row, error)| Failure::after_key(&pipeline, row, error)))
			}
			(Some(_), None) => (vec![Some(0); rows], None),
			(None, _) => (vec![None; rows], None),
		};
		let inputs = input_views(&columns, &series.columns)?;
		let mut batches = [pipeline.cast_target_columns(&inputs, rows, tag_failure)?];
		let mut keys = match key_index {
			Some(index) => series.key.keys_to_u64(&batches[0].view(index)?),
			None => vec![None; rows],
		};
		let mut emitted = Vec::new();
		if wants_diff {
			emitted.reserve(series.columns.len());
			for (index, column) in series.columns.iter().enumerate() {
				if Some(index) != key_index {
					let mut builder =
						ColumnBuilder::with_capacity(column.constraint.get_type(), rows);
					builder.append_values(&batches[0].view(index)?)?;
					emitted.push(builder.finish(&column.name));
				}
			}
		}
		intern_dictionary_columns(&services.catalog, txn, pipeline.columns, pipeline.series_key, &mut batches)?;
		let [cast] = batches;

		if key_partitioned {
			generate_partition_keys(services, &series, &mut keys)?;
		}
		let given_key_column = key_partitioned
			.then(|| keys.iter().copied().collect::<Option<Vec<u64>>>())
			.flatten()
			.map(|keys| series.key_column_data(keys));
		let given_key_view = given_key_column.as_ref().map(ColumnView::try_from).transpose()?;
		let batch = series_batch_partitions(&series, &cast, given_key_view.as_ref())?;
		resolve_partitions(txn, ObjectId::Series(series.id), &batch.distinct, &mut verified)?;
		let assigned = assign_series_keys(
			&services.catalog,
			txn,
			&series,
			&batch.rows,
			keys,
			&tags,
			&mut metadata,
			|metadata| generate_series_key(services, &series, metadata),
		)?;
		for (row, &key) in assigned.keys.iter().enumerate() {
			inserted_keys.entry(batch.rows.get(row).copied().unwrap_or_default()).or_default().push(key);
		}

		let key_column = series.key_column_data(assigned.keys);
		let mut batch_builders: Vec<EncodedSeriesRowBuilder> =
			(0..rows).map(|_| shape.allocate_series()).collect();
		let mut views = Vec::with_capacity(series.columns.len());
		views.push(ColumnView::try_from(&key_column)?);
		for index in 0..series.columns.len() {
			if Some(index) != key_index {
				views.push(cast.view(index)?);
			}
		}
		shape.write_columns(&mut batch_builders, &views)?;
		let now = services.runtime_context.clock.now();
		let times =
			RowTime::new(&series.name, &series.time, &shape, populator.map(|index| views[index].clone()));
		for (index, builder) in batch_builders.iter_mut().enumerate() {
			builder.set_timestamps(now, now);
			if let Some(time) = times.inserted(index, builder, now)? {
				builder.set_time(time);
			}
		}

		if wants_diff {
			let mut changed = Vec::with_capacity(1 + emitted.len());
			changed.push(key_column);
			changed.extend(emitted);
			batches_changed.push((changed, rows));
		}
		builders.extend(batch_builders);
		storage_keys.extend(assigned.storage);
		row_numbers.extend(assigned.row_numbers);
		partitions.extend(batch.rows);
	}

	let written = write_series_rows(
		txn,
		&series,
		&shape,
		SeriesRows {
			keys: storage_keys,
			partitions: &partitions,
			rows: builders,
		},
	)?;
	let inserted_count = written.len() as u64;
	if !written.is_empty() {
		txn.touch_flow_object(object);
	}
	let mut at = 0;
	for (changed, rows) in batches_changed {
		track_series_insert_flow_change(
			txn,
			&series,
			changed,
			&row_numbers[at..at + rows],
			&written[at..at + rows],
		)?;
		at += rows;
	}
	if has_returning {
		returned_rows.extend(row_numbers.iter().copied().zip(written.iter().cloned()));
	}

	reifydb_assertions! {
		let collected = returned_rows.len() as u64;
		assert!(
			!has_returning || collected == inserted_count,
			"each inserted series row must contribute exactly one RETURNING row; a mismatch means \
			 decode_rows_to_columns would emit a row count that disagrees with what was committed, \
			 silently corrupting the RETURNING result (inserted={inserted_count}, collected={collected})"
		);
	}

	finalize_series_insert(
		services,
		txn,
		symbols,
		&namespace,
		&series,
		&shape,
		metadata,
		inserted_keys,
		inserted_count,
		&returning,
		&returned_rows,
		caller,
	)
}

fn enforce_series_write_policies(
	services: &Arc<Services>,
	symbols: &SymbolTable,
	txn: &mut Transaction<'_>,
	namespace: &Namespace,
	series: &Series,
	columns: &RecordBatch,
) -> Result<(), ValueError> {
	PolicyEvaluator::new(services, symbols).enforce_write_policies(
		txn,
		namespace.name(),
		&series.name,
		DataOp::Insert,
		columns,
		PolicyTargetType::Series,
	)
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn finalize_series_insert(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
	namespace: &Namespace,
	series: &Series,
	shape: &RowShape,
	metadata_by_partition: HashMap<Partition, SeriesPartitionMetadata>,
	mut inserted_keys: HashMap<Partition, Vec<u64>>,
	inserted_count: u64,
	returning: &Option<Vec<Expression>>,
	returned_rows: &[(RowNumber, EncodedBytes)],
	caller: IdentityId,
) -> Result<RecordBatch, ValueError> {
	let now = services.runtime_context.clock.now();
	let updates: Vec<(Partition, SeriesPartitionMetadata, Vec<u64>)> = metadata_by_partition
		.into_iter()
		.map(|(partition, metadata)| {
			let keys = inserted_keys.remove(&partition).unwrap_or_default();
			(partition, metadata, keys)
		})
		.collect();
	let numbered_by_partition = series.partition_by.is_empty();
	write_inserted_series_metadata(&services.catalog, txn, series, updates, now, numbered_by_partition)?;

	if let Some(returning_exprs) = returning {
		let columns = decode_rows_to_columns(shape, returned_rows)?;
		let columns = decode_returning_dictionaries(services, txn, &series.columns, columns)?;
		let columns = with_absent_pre_image(columns)?;
		return evaluate_returning(
			services,
			symbols,
			returning_exprs,
			columns,
			caller,
			&txn.context().statement,
		);
	}
	insert_series_result(namespace.name(), &series.name, inserted_count)
}

#[inline]
fn resolve_insert_series_target(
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
