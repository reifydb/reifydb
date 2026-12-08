// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod keys;

use std::sync::Arc;

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	layout::RowLayout,
	series::{EncodedSeriesRow, EncodedSeriesRowBuilder},
	shape::RowShape,
	view::Row,
};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	error::diagnostic::{
		catalog::{namespace_not_found, series_not_found},
		query::column_not_found,
	},
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			namespace::Namespace,
			object::ObjectId,
			policy::{DataOp, PolicyTargetType},
			series::Series,
			storage::StorageId,
		},
		change::{Change, ChangeOrigin, Diff},
		resolved::{ResolvedNamespace, buffer::ResolvedSeries, object::ResolvedObject},
	},
	key::any::TaggedKey,
	partition::PartitionError,
	value::{batch::encoded::decode_cells, column::builder::ColumnBuilder},
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_flow::writer::series::{SeriesRowAddress, SeriesWriter};
use reifydb_rql::nodes::mutate::UpdateSeriesNode;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::{
	interceptor::{WithInterceptors, series_row::SeriesRowInterceptor},
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, identity::IdentityId, partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;
use tracing::instrument;

use super::{
	columns::{CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, sumtype_variant_tags},
	context::SeriesTarget,
	event_time::reject_event_time_assignment,
	input::{RowAddress, drain_rows, row_columns, unknown_column},
	returning::{PreImage, evaluate_returning, image_rows, same_shape_images, with_series_stamps},
};
use crate::{
	error::EngineError,
	policy::PolicyEvaluator,
	transaction::operation::{series::moved_series_partitions, storage::DmlTransaction},
	vm::{
		instruction::{
			dml::{
				coerce::InputFragments,
				series_update::keys::{
					reject_series_row_key_assignment, series_key_slot, series_tag_slot,
					series_update_key,
				},
				time::RowTime,
			},
			result::result_rows,
		},
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, query_budget},
		},
	},
};

#[instrument(name = "mutate::series::update", level = "trace", skip_all)]
pub(crate) fn update_series(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: UpdateSeriesNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let UpdateSeriesNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, series) = resolve_update_series_target(services, txn, &target)?;
	reject_series_row_key_assignment(&namespace, &series, &input)?;
	reject_event_time_assignment("series", &namespace, &series.name, &series.time, &input)?;
	let target_data = SeriesTarget {
		namespace: &namespace,
		series: &series,
	};
	let context = build_update_series_query_context(
		services,
		&target_data,
		&params,
		symbols,
		caller,
		txn.context().statement,
	);
	let fragments = InputFragments::of(&input);
	let mut input_node = compile(*input, txn, Arc::new(context.clone()))?;
	let input = drain_rows(&mut input_node, txn, &context)?;
	let layout = input_node.layout();
	let has_tag = series.tag.is_some();
	let has_returning = returning.is_some();
	let shape = services.catalog.get_or_create_series_shape(txn, &series)?;
	let mut updated_count = 0u64;
	let mut returned_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	let mut pre_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	if !input.is_empty() {
		let updated = run_series_update(
			services,
			symbols,
			txn,
			&target_data,
			&shape,
			&fragments,
			&context,
			layout,
			&input,
			has_tag,
		)?;
		updated_count = updated.posts.len() as u64;
		if has_returning {
			returned_rows.extend(updated.row_numbers.iter().copied().zip(updated.posts.iter().cloned()));
			pre_rows.extend(updated.row_numbers.iter().copied().zip(updated.pres.iter().cloned()));
		}
	}
	if let Some(returning_exprs) = &returning {
		let posts = same_shape_images(&shape, returned_rows);
		let pres = same_shape_images(&shape, pre_rows);
		let images =
			image_rows(&services.catalog, txn, &shape, &series.columns, posts, PreImage::Stored(pres))?;
		let statement = txn.context().statement;
		return evaluate_returning(services, symbols, returning_exprs, images, caller, &statement);
	}
	update_series_result(namespace.name(), &series.name, updated_count)
}

struct UpdatedSeriesRows {
	row_numbers: Vec<RowNumber>,
	posts: Vec<EncodedBytes>,
	pres: Vec<EncodedBytes>,
}

#[allow(clippy::too_many_arguments)]
fn run_series_update(
	services: &Arc<Services>,
	symbols: &SymbolTable,
	txn: &mut Transaction<'_>,
	target: &SeriesTarget<'_>,
	shape: &RowShape,
	fragments: &InputFragments,
	context: &QueryContext,
	layout: &RowLayout,
	input: &[Row],
	has_tag: bool,
) -> Result<UpdatedSeriesRows, ValueError> {
	let series = target.series;
	let object = ObjectId::series(series.id);
	let wants_diff = txn.wants_flow_diff(object);
	let evaluator = PolicyEvaluator::new(services, symbols);
	let compiled = evaluator.compile_write_policies(
		txn,
		target.namespace.name(),
		&series.name,
		DataOp::Update,
		PolicyTargetType::Series,
	)?;
	if let Some(compiled) = &compiled {
		let policies = evaluator.bind_rows(compiled, layout, txn.identity(), false);
		for row in input {
			policies.enforce(row)?;
		}
	}
	if let Some(unknown) = unknown_column(layout, |name| {
		series.columns.iter().any(|c| c.name == name) || (has_tag && name == "tag")
	}) {
		return_error!(column_not_found(fragments.column(unknown)));
	}
	let address = RowAddress::of(layout);
	let partitioned = !series.partition_by.is_empty();
	if partitioned && !address.has_partition() {
		return Err(EngineError::MissingPartitionAddress {
			object,
			operation: "UPDATE",
		}
		.into());
	}
	let key_slot = series_key_slot(series, layout, "update")?;
	let tag_slot = series_tag_slot(layout, has_tag);
	let variant_tags = sumtype_variant_tags(&services.catalog, txn, &series.columns)?;
	let pipeline = ColumnPipeline {
		columns: &series.columns,
		sequences: None,
		series_key: Some(&series.key),
		fragments,
		context,
		variant_tags: &variant_tags,
	};
	let slots = input_slots(layout, &series.columns);
	let mut row_numbers = Vec::with_capacity(input.len());
	let mut sidecar_partitions = Vec::with_capacity(input.len());
	let mut keys = Vec::with_capacity(input.len());
	let mut tags = Vec::with_capacity(input.len());
	let mut cast = CastRows::default();
	for row in input {
		row_numbers.push(address.row_number(row)?);
		sidecar_partitions.push(address.partition(row)?);
		keys.push(series_update_key(series, row, key_slot)?);
		tags.push(tag_slot.and_then(|slot| row.u8(slot)));
		pipeline.cast_row(row, &slots, &mut cast)?;
	}
	intern_dictionary_columns(&services.catalog, txn, pipeline.columns, pipeline.series_key, &mut cast)?;
	let storage_keys: Vec<TaggedKey> = (0..input.len())
		.map(|row| {
			SeriesRowAddress {
				storage: StorageId::series(series.id),
				partition: if partitioned {
					sidecar_partitions[row]
				} else {
					None
				},
				variant_tag: tags[row],
				key: keys[row],
				sequence: u64::from(row_numbers[row]),
			}
			.tagged()
		})
		.collect();
	let key_index = series.columns.iter().position(|column| column.name == series.key.column());
	let mut builders: Vec<EncodedSeriesRowBuilder> = Vec::with_capacity(input.len());
	for (row, &key) in keys.iter().enumerate() {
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
		builders.push(builder);
	}
	let old_rows = txn.get(&storage_keys)?;
	if let Some(compiled) = compiled.as_ref().filter(|compiled| compiled.reads_row()) {
		let olds = same_shape_images(
			shape,
			old_rows.iter().zip(&row_numbers).filter_map(|(row, &row_number)| {
				row.as_ref().map(|row| (row_number, row.bytes.clone()))
			}),
		);
		let images = image_rows(&services.catalog, txn, shape, &series.columns, olds, PreImage::Omitted)?;
		let policies = evaluator.bind_rows(compiled, &images.layout, txn.identity(), true);
		for row in &images.rows {
			policies.enforce(row)?;
		}
	}
	let now = services.runtime_context.clock.now();
	let times = RowTime::new(&series.name, &series.time, shape);
	let mut found = Vec::with_capacity(input.len());
	let mut found_builders = Vec::with_capacity(input.len());
	let mut pres = Vec::with_capacity(input.len());
	for (row, (mut builder, pre)) in builders.into_iter().zip(old_rows).enumerate() {
		let Some(pre) = pre else {
			continue;
		};
		let pre = pre.bytes;
		let old_created_at = EncodedSeriesRow::view(&pre).created_at();
		let old_time = EncodedSeriesRow::view(&pre).time();
		builder.set_timestamps(old_created_at, now);
		if let Some(time) = times.updated(builder.as_slice(), old_time)? {
			builder.set_time(time);
		}
		found.push(row);
		found_builders.push(builder);
		pres.push(pre);
	}
	if !found_builders.is_empty() && !txn.series_row_pre_update_interceptors().is_empty() {
		SeriesRowInterceptor::pre_update(txn, series, &mut found_builders)?;
	}
	let posts: Vec<EncodedBytes> = found_builders.into_iter().map(|builder| builder.freeze_bytes()).collect();
	let expected: Vec<Partition> = if partitioned {
		found.iter().filter_map(|&row| sidecar_partitions[row]).collect()
	} else {
		Vec::new()
	};
	if moved_series_partitions(series, shape, &expected, &posts)? {
		return Err(PartitionError::ImmutablePartitionColumn {
			object,
		}
		.into());
	}
	let posts = if posts.is_empty() {
		posts
	} else {
		let written_keys: Vec<TaggedKey> = found.iter().map(|&row| storage_keys[row].clone()).collect();
		SeriesWriter::new(&mut DmlTransaction::over(txn.reborrow()))
			.update(written_keys.into_iter().zip(posts).collect())?
			.written
	};
	if !posts.is_empty() && !txn.series_row_post_update_interceptors().is_empty() {
		SeriesRowInterceptor::post_update(txn, series, &posts, &pres)?;
	}
	let found_numbers: Vec<RowNumber> = found.iter().map(|&row| row_numbers[row]).collect();
	if !posts.is_empty() {
		txn.touch_flow_object(object);
		if wants_diff {
			let found_rows: Vec<&Row> = found.iter().map(|&row| &input[row]).collect();
			let found_keys: Vec<u64> = found.iter().map(|&row| keys[row]).collect();
			track_series_update_flow_change(
				txn,
				series,
				shape,
				layout,
				SeriesUpdatedRows {
					keys: found_keys,
					row_numbers: found_numbers.clone(),
					rows: found_rows,
					pres: pres.clone(),
					posts: posts.clone(),
				},
			)?;
		}
	}
	Ok(UpdatedSeriesRows {
		row_numbers: found_numbers,
		posts,
		pres,
	})
}

#[inline]
fn resolve_update_series_target(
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

#[inline]
fn build_update_series_query_context(
	services: &Arc<Services>,
	target: &SeriesTarget<'_>,
	params: &Params,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
) -> QueryContext {
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let series_ident = Fragment::internal(target.series.name.clone());
	let resolved_series = ResolvedSeries::new(series_ident, resolved_namespace, target.series.clone());
	QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::Series(resolved_series)),
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: params.clone(),
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
	}
}

struct SeriesUpdatedRows<'r> {
	keys: Vec<u64>,
	row_numbers: Vec<RowNumber>,
	rows: Vec<&'r Row>,
	pres: Vec<EncodedBytes>,
	posts: Vec<EncodedBytes>,
}

fn track_series_update_flow_change(
	txn: &mut Transaction<'_>,
	series: &Series,
	shape: &RowShape,
	layout: &RowLayout,
	updated: SeriesUpdatedRows<'_>,
) -> Result<(), ValueError> {
	let mut pre_columns = Vec::with_capacity(1 + series.columns.len());
	pre_columns.push(series.key_column_data(updated.keys.clone()));
	let fields = shape.fields();
	for (i, column) in series.data_columns().enumerate() {
		let mut builder = ColumnBuilder::with_capacity(fields[i + 1].constraint.get_type(), updated.pres.len());
		decode_cells(&mut builder, &column.name, shape, i + 1, &updated.pres)?;
		pre_columns.push(builder.finish(&column.name));
	}

	let mut post_columns = Vec::with_capacity(1 + series.columns.len());
	post_columns.push(series.key_column_data(updated.keys));
	post_columns.extend(row_columns(layout, &updated.rows, |name| name == series.key.column() || name == "tag"));

	let pre = with_series_stamps(pre_columns, &updated.row_numbers, &updated.pres)?;
	let post = with_series_stamps(post_columns, &updated.row_numbers, &updated.posts)?;
	let changed_at = txn.context().statement.time;
	txn.track_flow_change(Change {
		origin: ChangeOrigin::Object(ObjectId::series(series.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs: smallvec![Diff::update(pre, post)],
		changed_at,
	});
	Ok(())
}

#[inline]
fn update_series_result(namespace: &str, series: &str, updated: u64) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "series", "updated"],
		vec![vec![Value::Utf8(namespace.to_string()), Value::Utf8(series.to_string()), Value::Uint64(updated)]],
	)
}
