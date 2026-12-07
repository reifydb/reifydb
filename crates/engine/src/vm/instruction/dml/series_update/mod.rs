// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod keys;

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	series::{EncodedSeriesRow, EncodedSeriesRowBuilder},
	shape::RowShape,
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
		store::MultiVersionRow,
	},
	key::any::TaggedKey,
	partition::PartitionError,
	value::{
		batch::{encoded::decode_cells, select::take_rows, single_row},
		column::builder::ColumnBuilder,
	},
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_flow::writer::series::{SeriesRowAddress, SeriesWriter};
use reifydb_policy::enforce::CompiledWritePolicies;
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
	value::{
		Value,
		column_view::ColumnView,
		identity::IdentityId,
		partition::Partition,
		row_number::RowNumber,
		system_columns::{partitions, row_numbers, user_columns},
	},
};
use smallvec::smallvec;
use tracing::instrument;

use super::{
	columns::{ColumnPipeline, input_views, intern_dictionary_columns, sumtype_variant_tags},
	context::SeriesTarget,
	event_time::reject_event_time_assignment,
	returning::{
		decode_returning_dictionaries, decode_rows_to_columns, evaluate_returning, with_pre_image,
		with_series_stamps,
	},
};
use crate::{
	error::EngineError,
	policy::PolicyEvaluator,
	transaction::operation::{series::moved_series_partitions, storage::DmlTransaction},
	vm::{
		instruction::dml::{
			coerce::InputFragments,
			series_update::keys::{
				reject_series_row_key_assignment, series_update_keys, series_update_tags,
			},
			time::{RowTime, populator_index},
		},
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, QueryNode, query_budget},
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
) -> Result<RecordBatch, ValueError> {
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
	let mut input_node = compile(*input, txn, Arc::new(context.clone()));
	input_node.initialize(txn, &context)?;

	let has_tag = series.tag.is_some();
	let mut updated_count = 0u64;
	let has_returning = returning.is_some();
	let mut returned_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	let mut pre_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	let variant_tags = sumtype_variant_tags(&services.catalog, txn, &series.columns)?;
	let pipeline = ColumnPipeline {
		columns: &series.columns,
		sequences: None,
		series_key: Some(&series.key),
		fragments: &fragments,
		context: &context,
		variant_tags: &variant_tags,
	};
	let mut statement_shape: Option<RowShape> = None;
	let object = ObjectId::series(series.id);
	let wants_diff = txn.wants_flow_diff(object);

	let evaluator = PolicyEvaluator::new(services, symbols);
	let mut policies: Option<Option<CompiledWritePolicies>> = None;
	let mut mutable_context = context.clone();
	while let Some(columns) = input_node.next(txn, &mut mutable_context)? {
		let row_count = columns.num_rows();
		if row_count == 0 {
			continue;
		}

		if policies.is_none() {
			policies = Some(evaluator.compile_write_policies(
				txn,
				namespace.name(),
				&series.name,
				DataOp::Update,
				PolicyTargetType::Series,
			)?);
		}
		let compiled = policies.as_ref().and_then(Option::as_ref);
		if let Some(compiled) = compiled {
			evaluator.enforce_compiled(compiled, txn.identity(), &columns)?;
		}
		if let Some((unknown, _)) = user_columns(&columns).find(|(field, _)| {
			!(series.columns.iter().any(|c| &c.name == field.name()) || (has_tag && field.name() == "tag"))
		}) {
			return_error!(column_not_found(fragments.column(unknown.name())));
		}

		let row_numbers = row_numbers(&columns)?;
		let partitioned = !series.partition_by.is_empty();
		let sidecar_partitions = partitions(&columns)?;
		if partitioned && sidecar_partitions.len() != row_count {
			return Err(EngineError::MissingPartitionAddress {
				object: ObjectId::series(series.id),
				operation: "UPDATE",
			}
			.into());
		}
		let (converted, key_failure) = series_update_keys(&series, &columns)?;
		let tags = series_update_tags(&columns, has_tag, row_count)?;
		let inputs = input_views(&columns, &series.columns)?;
		let mut batches = [pipeline.cast_target_columns(&inputs, row_count, key_failure)?];
		let keys: Vec<u64> = converted
			.into_iter()
			.map(|key| key.expect("the pipeline fails on the first key that does not convert"))
			.collect();
		let shape = match &statement_shape {
			Some(shape) => shape.clone(),
			None => {
				let shape = services.catalog.get_or_create_series_shape(txn, &series)?;
				statement_shape = Some(shape.clone());
				shape
			}
		};
		intern_dictionary_columns(&services.catalog, txn, pipeline.columns, pipeline.series_key, &mut batches)?;
		let [cast] = batches;

		let storage_keys: Vec<TaggedKey> = (0..row_count)
			.map(|row| {
				SeriesRowAddress {
					storage: StorageId::series(series.id),
					partition: partitioned.then(|| sidecar_partitions[row]),
					variant_tag: tags[row],
					key: keys[row],
					sequence: u64::from(row_numbers[row]),
				}
				.tagged()
			})
			.collect();
		let mut builders: Vec<EncodedSeriesRowBuilder> =
			(0..row_count).map(|_| shape.allocate_series()).collect();
		let key_column = series.key_column_data(keys.clone());
		let mut views = Vec::with_capacity(series.columns.len());
		views.push(ColumnView::try_from(&key_column)?);
		for (index, column) in series.columns.iter().enumerate() {
			if column.name != series.key.column() {
				views.push(cast.view(index)?);
			}
		}
		shape.write_columns(&mut builders, &views)?;
		let old_rows = txn.get(&storage_keys)?;
		enforce_old_row_policies(
			services,
			symbols,
			txn,
			&target_data,
			&old_rows,
			row_numbers,
			&shape,
			compiled,
		)?;
		let now = services.runtime_context.clock.now();
		let times = RowTime::new(
			&series.name,
			&series.time,
			&shape,
			populator_index(&series.time, &shape).map(|index| views[index].clone()),
		);

		let mut found = Vec::with_capacity(row_count);
		let mut found_builders = Vec::with_capacity(row_count);
		let mut pres = Vec::with_capacity(row_count);
		for (row, (mut builder, pre)) in builders.into_iter().zip(old_rows).enumerate() {
			let Some(pre) = pre else {
				continue;
			};
			let pre = pre.bytes;
			let old_created_at = EncodedSeriesRow::view(&pre).created_at();
			let old_time = EncodedSeriesRow::view(&pre).time();
			builder.set_timestamps(old_created_at, now);
			if let Some(time) = times.updated(row, builder.as_slice(), old_time)? {
				builder.set_time(time);
			}
			found.push(row);
			found_builders.push(builder);
			pres.push(pre);
		}

		if !found_builders.is_empty() && !txn.series_row_pre_update_interceptors().is_empty() {
			SeriesRowInterceptor::pre_update(txn, &series, &mut found_builders)?;
		}
		let posts: Vec<EncodedBytes> =
			found_builders.into_iter().map(|builder| builder.freeze_bytes()).collect();
		let expected: Vec<Partition> = if partitioned {
			found.iter().map(|&row| sidecar_partitions[row]).collect()
		} else {
			Vec::new()
		};
		if moved_series_partitions(&series, &shape, &expected, &posts)? {
			return Err(PartitionError::ImmutablePartitionColumn {
				object: ObjectId::series(series.id),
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
			SeriesRowInterceptor::post_update(txn, &series, &posts, &pres)?;
		}

		let found_numbers: Vec<RowNumber> = found.iter().map(|&row| row_numbers[row]).collect();
		if has_returning {
			returned_rows.extend(found_numbers.iter().copied().zip(posts.iter().cloned()));
			pre_rows.extend(found_numbers.iter().copied().zip(pres.iter().cloned()));
		}
		updated_count += posts.len() as u64;
		if posts.is_empty() {
			continue;
		}
		txn.touch_flow_object(object);
		if wants_diff {
			let found_keys: Vec<u64> = found.iter().map(|&row| keys[row]).collect();
			track_series_update_flow_change(
				txn,
				&series,
				&shape,
				&columns,
				SeriesUpdatedRows {
					keys: found_keys,
					row_numbers: found_numbers,
					row_indices: found,
					pres,
					posts,
				},
			)?;
		}
	}

	if let Some(returning_exprs) = &returning {
		let shape = match statement_shape {
			Some(shape) => shape,
			None => services.catalog.get_or_create_series_shape(txn, &series)?,
		};
		let cols = decode_rows_to_columns(&shape, &returned_rows)?;
		let cols = decode_returning_dictionaries(services, txn, &series.columns, cols)?;
		let pre_cols = decode_rows_to_columns(&shape, &pre_rows)?;
		let pre_cols = decode_returning_dictionaries(services, txn, &series.columns, pre_cols)?;
		let cols = with_pre_image(cols, &pre_cols)?;
		return evaluate_returning(services, symbols, returning_exprs, cols, caller, &txn.context().statement);
	}
	update_series_result(namespace.name(), &series.name, updated_count)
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

fn enforce_old_row_policies(
	services: &Arc<Services>,
	symbols: &SymbolTable,
	txn: &mut Transaction<'_>,
	target: &SeriesTarget<'_>,
	rows: &[Option<MultiVersionRow<TaggedKey>>],
	row_numbers: &[RowNumber],
	shape: &RowShape,
	compiled: Option<&CompiledWritePolicies>,
) -> Result<(), ValueError> {
	let Some(compiled) = compiled.filter(|compiled| compiled.reads_row()) else {
		return Ok(());
	};
	let series = target.series;
	let old_rows: Vec<(RowNumber, EncodedBytes)> = rows
		.iter()
		.zip(row_numbers)
		.filter_map(|(row, &row_number)| row.as_ref().map(|row| (row_number, row.bytes.clone())))
		.collect();
	let old_columns = decode_rows_to_columns(shape, &old_rows)?;
	let old_columns = decode_returning_dictionaries(services, txn, &series.columns, old_columns)?;
	PolicyEvaluator::new(services, symbols).enforce_compiled_row_dependent(compiled, txn.identity(), &old_columns)
}

struct SeriesUpdatedRows {
	keys: Vec<u64>,
	row_numbers: Vec<RowNumber>,
	row_indices: Vec<usize>,
	pres: Vec<EncodedBytes>,
	posts: Vec<EncodedBytes>,
}

fn track_series_update_flow_change(
	txn: &mut Transaction<'_>,
	series: &Series,
	shape: &RowShape,
	columns: &RecordBatch,
	updated: SeriesUpdatedRows,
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
	let taken = take_rows(columns, &updated.row_indices)?;
	for (field, array) in user_columns(&taken) {
		if field.name() != series.key.column() && field.name() != "tag" {
			let view = ColumnView::try_from((array, field.as_ref()))?;
			let mut builder = ColumnBuilder::with_capacity(view.get_type(), updated.row_indices.len());
			builder.append_values(&view)?;
			post_columns.push(builder.finish(field.name()));
		}
	}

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
fn update_series_result(namespace: &str, series: &str, updated: u64) -> Result<RecordBatch, ValueError> {
	single_row([
		("namespace", Value::Utf8(namespace.to_string())),
		("series", Value::Utf8(series.to_string())),
		("updated", Value::Uint64(updated)),
	])
}
