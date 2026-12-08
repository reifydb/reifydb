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
	value::column::{builder::ColumnBuilder, write::check_digest_write_type},
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::nodes::mutate::InsertSeriesNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	reifydb_assertions, return_error,
	value::{Value, identity::IdentityId, partition::Partition, row_number::RowNumber, value_type::ValueType},
};
use tracing::instrument;

use super::{
	columns::{CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, sumtype_variant_tags},
	context::SeriesTarget,
	input::{drain_rows, unknown_column},
	returning::{PreImage, evaluate_returning, image_rows, same_shape_images},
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
					generate_series_key, series_key_partitioned, series_row_partitions,
				},
				metadata::{
					insert_series_result, track_series_insert_flow_change,
					write_inserted_series_metadata,
				},
				variant_tag::VariantTags,
			},
			time::RowTime,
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
	let mut input_node = compile(*input, txn, context.clone())?;
	let tag = series.tag.map(|tag_id| services.catalog.get_sumtype(txn, tag_id)).transpose()?;
	let key_column_name = series.key.column();
	let has_returning = returning.is_some();
	let input = drain_rows(&mut input_node, txn, &context)?;
	let layout = input_node.layout();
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
	let key_partitioned = series_key_partitioned(&series);
	let object = ObjectId::series(series.id);
	let wants_diff = txn.wants_flow_diff(object);
	let mut cast = CastRows::default();
	let mut tags: Vec<Option<u8>> = Vec::with_capacity(input.len());
	if !input.is_empty() {
		let evaluator = PolicyEvaluator::new(services, symbols);
		let compiled = evaluator.compile_write_policies(
			txn,
			namespace.name(),
			&series.name,
			DataOp::Insert,
			PolicyTargetType::Series,
		)?;
		if let Some(compiled) = &compiled {
			let policies = evaluator.bind_rows(compiled, layout, txn.identity(), false);
			for row in &input {
				policies.enforce(row)?;
			}
		}
		if let Some(unknown) = unknown_column(layout, |name| {
			series.columns.iter().any(|c| c.name == name) || (tag.is_some() && name == "tag")
		}) {
			return_error!(column_not_found(fragments.column(unknown)));
		}
		let slots = input_slots(layout, &series.columns);
		for (column, slot) in series.columns.iter().zip(&slots) {
			let Some(slot) = slot else {
				continue;
			};
			let Some(input_column) = layout.columns().iter().find(|input| input.slot == *slot) else {
				continue;
			};
			if input.iter().any(|row| !matches!(row.value(*slot), Value::None { .. })) {
				let actual = input_column.field_type.value_type.clone().unwrap_or(ValueType::Any);
				check_digest_write_type(actual.inner_type(), &column.constraint.get_type(), || {
					Fragment::internal(&column.name)
				})?;
			}
		}
		let tag_slot = match tag {
			Some(_) => layout.user_columns().find(|column| column.name == "tag").map(|column| column.slot),
			None => None,
		};
		let mut resolver = tag.as_ref().map(VariantTags::new);
		for row in &input {
			pipeline.cast_row(row, &slots, &mut cast)?;
			tags.push(match (&mut resolver, tag_slot) {
				(Some(resolver), Some(slot)) => Some(resolver.tag(row.value(slot))?),
				(Some(_), None) => Some(0),
				(None, _) => None,
			});
		}
	}
	let emitted = match wants_diff && !cast.is_empty() {
		true => Some(emitted_columns(&series, &cast, key_index)?),
		false => None,
	};
	intern_dictionary_columns(&services.catalog, txn, pipeline.columns, pipeline.series_key, &mut cast)?;

	let mut metadata: HashMap<Partition, SeriesPartitionMetadata> = HashMap::new();
	let mut inserted_keys: HashMap<Partition, Vec<u64>> = HashMap::new();
	let mut builders: Vec<EncodedSeriesRowBuilder> = Vec::with_capacity(cast.len());
	let mut storage_keys: Vec<TaggedKey> = Vec::new();
	let mut partitions: Vec<Partition> = Vec::new();
	let mut row_numbers: Vec<RowNumber> = Vec::new();
	let mut changed: Option<Vec<(FieldRef, ArrayRef)>> = None;
	if !cast.is_empty() {
		let mut keys: Vec<Option<u64>> = (0..cast.len())
			.map(|row| match key_index {
				Some(index) => series.key.key_to_u64(cast.value(row, index).clone()),
				None => None,
			})
			.collect();
		if key_partitioned {
			generate_partition_keys(services, &series, &mut keys)?;
		}
		let given_keys = key_partitioned.then(|| keys.iter().copied().collect::<Option<Vec<u64>>>()).flatten();
		let batch = series_row_partitions(&series, &cast, given_keys.as_deref())?;
		resolve_partitions(txn, ObjectId::Series(series.id), &batch.distinct, &mut HashMap::new())?;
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
		let now = services.runtime_context.clock.now();
		let times = RowTime::new(&series.name, &series.time, &shape);
		for (row, &key) in assigned.keys.iter().enumerate() {
			let mut values = Vec::with_capacity(series.columns.len());
			values.push(series.key_from_u64(key));
			values.extend(cast
				.row(row)
				.iter()
				.enumerate()
				.filter(|(index, _)| Some(*index) != key_index)
				.map(|(_, value)| value.clone()));
			let mut builder = shape.allocate_series();
			shape.set_values(&mut builder, &values);
			builder.set_timestamps(now, now);
			if let Some(time) = times.inserted(&builder, now)? {
				builder.set_time(time);
			}
			builders.push(builder);
		}
		if let Some(emitted) = emitted {
			let mut columns = Vec::with_capacity(1 + emitted.len());
			columns.push(series.key_column_data(assigned.keys));
			columns.extend(emitted);
			changed = Some(columns);
		}
		storage_keys = assigned.storage;
		row_numbers = assigned.row_numbers;
		partitions = batch.rows;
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
	if let Some(changed) = changed {
		track_series_insert_flow_change(txn, &series, changed, &row_numbers, &written)?;
	}
	let returned_rows: Vec<(RowNumber, EncodedBytes)> = match has_returning {
		true => row_numbers.iter().copied().zip(written.iter().cloned()).collect(),
		false => Vec::new(),
	};
	reifydb_assertions! {
		let collected = returned_rows.len() as u64;
		assert!(
			!has_returning || collected == inserted_count,
			"each inserted series row must contribute exactly one RETURNING row; a mismatch means \
			 the RETURNING rows disagree with what was committed, \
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
		returned_rows,
		caller,
	)
}

fn emitted_columns(
	series: &Series,
	cast: &CastRows,
	key_index: Option<usize>,
) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
	let mut emitted = Vec::with_capacity(series.columns.len());
	for (index, column) in series.columns.iter().enumerate() {
		if Some(index) == key_index {
			continue;
		}
		let mut builder = ColumnBuilder::with_capacity(column.constraint.get_type(), cast.len());
		for row in 0..cast.len() {
			builder.push_value(cast.value(row, index).clone());
		}
		emitted.push(builder.finish(&column.name));
	}
	Ok(emitted)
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
	returned_rows: Vec<(RowNumber, EncodedBytes)>,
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
		let posts = same_shape_images(shape, returned_rows);
		let images = image_rows(&services.catalog, txn, shape, &series.columns, posts, PreImage::Absent)?;
		let statement = txn.context().statement;
		return evaluate_returning(services, symbols, returning_exprs, images, caller, &statement);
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
