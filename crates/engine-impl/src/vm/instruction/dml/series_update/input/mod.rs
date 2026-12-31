// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::take, sync::Arc};

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	layout::RowLayout,
	series::EncodedSeriesRowBuilder,
	shape::{RowShape, registered::RegisteredRowShape},
	view::Row,
};
use reifydb_engine_api::{error::EngineError, lift::lifted_series_rows};
use reifydb_flow::writer::series::{SeriesRowAddress, SeriesWriter};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	delta::SetPre,
	error::diagnostic::query::column_not_found,
	interface::{
		catalog::{
			object::ObjectId,
			policy::{DataOp, PolicyTargetType},
			series::Series,
			storage::StorageId,
		},
		change::{Change, ChangeOrigin, Diff},
	},
	key::{any::TaggedKey, series::SeriesKey},
	partition::PartitionError,
};
use reifydb_policy::enforce::CompiledPolicies;
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_transaction_api::{
	change::{EventTimeAdvance, RowChange},
	interceptor::{WithInterceptors, series_row::SeriesRowInterceptor},
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	return_error,
	util::cowvec::CowVec,
	value::{partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;

use crate::{
	policy::PolicyEvaluator,
	transaction::operation::{series::series_partitions_of_rows, storage::DmlTransaction},
	vm::{
		instruction::dml::{
			coerce::InputFragments,
			columns::{
				CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, keep_stored_values,
				sumtype_variant_tags,
			},
			context::SeriesTarget,
			input::{RowAddress, unknown_column},
			returning::{Image, PreImage, image_rows, same_shape_images},
			series_update::keys::{series_key_slot, series_tag_slot, series_update_key},
			time::RowTime,
		},
		services::Services,
		volcano::query::QueryContext,
	},
};

pub(crate) struct UpdateInput<'a> {
	pub(crate) services: &'a Arc<Services>,
	pub(crate) symbols: &'a SymbolTable,
	pub(crate) target: &'a SeriesTarget<'a>,
	pub(crate) shape: &'a RegisteredRowShape,
	pub(crate) context: &'a QueryContext,
	pub(crate) fragments: &'a InputFragments,
	pub(crate) layout: &'a RowLayout,
	pub(crate) rows: &'a [Row],
}

#[derive(Default)]
struct AddressedRows {
	row_numbers: Vec<RowNumber>,
	partitions: Vec<Option<Partition>>,
	keys: Vec<u64>,
	tags: Vec<Option<u8>>,
	cast: CastRows,
	storage_keys: Vec<TaggedKey>,
	old: Vec<Option<EncodedBytes>>,
}

struct StampedRows {
	builders: Vec<EncodedSeriesRowBuilder>,
	pres: Vec<EncodedBytes>,
}

#[derive(Default)]
pub(crate) struct UpdatedSeriesRows {
	row_numbers: Vec<RowNumber>,
	posts: Vec<EncodedBytes>,
	pres: Vec<EncodedBytes>,
	pub(crate) tags: Vec<Option<u8>>,
}

impl UpdatedSeriesRows {
	pub(crate) fn count(&self) -> usize {
		self.posts.len()
	}

	pub(crate) fn into_images(self, shape: &RowShape) -> (Vec<Image>, Vec<Image>) {
		let posts = same_shape_images(shape, self.row_numbers.iter().copied().zip(self.posts));
		let pres = same_shape_images(shape, self.row_numbers.iter().copied().zip(self.pres));
		(posts, pres)
	}
}

impl UpdateInput<'_> {
	pub(crate) fn run(&self, transaction: &mut Transaction<'_>) -> Result<UpdatedSeriesRows, ValueError> {
		let untouched = UpdatedSeriesRows::default();
		if self.rows.is_empty() {
			return Ok(untouched);
		}
		let series = self.target.series;
		let object = ObjectId::series(series.id);
		let wants_diff = transaction.wants_flow_diff(object);
		let compiled = self.compile_policies(transaction)?;
		self.refuse_unknown_columns()?;
		self.refuse_missing_partition()?;
		let mut rows = self.read_rows(transaction)?;
		let stamped = self.prepare_rows(transaction, &compiled, &mut rows)?;
		let updated = self.write_rows(transaction, rows, stamped)?;
		if updated.posts.is_empty() {
			return Ok(updated);
		}
		transaction.touch_flow_object(object);
		if wants_diff {
			track_series_update_flow_change(transaction, series, self.shape, &updated);
		}
		Ok(updated)
	}

	fn compile_policies(&self, transaction: &mut Transaction<'_>) -> Result<Option<CompiledPolicies>, ValueError> {
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		evaluator.compile_write_policies(
			transaction,
			self.target.namespace.name(),
			&self.target.series.name,
			DataOp::Update,
			PolicyTargetType::Series,
		)
	}

	fn enforce_new_policies(
		&self,
		transaction: &mut Transaction<'_>,
		compiled: &Option<CompiledPolicies>,
		rows: &AddressedRows,
		builders: &[EncodedSeriesRowBuilder],
	) -> Result<(), ValueError> {
		let Some(compiled) = compiled else {
			return Ok(());
		};
		let news = same_shape_images(
			self.shape,
			rows.row_numbers.iter().copied().zip(builders
				.iter()
				.map(|builder| EncodedBytes(CowVec::new(builder.as_slice().to_vec())))),
		);
		let images = image_rows(
			&self.services.catalog,
			transaction,
			self.shape,
			&self.target.series.columns,
			news,
			PreImage::Omitted,
		)?;
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		let policies = evaluator.bind_rows(compiled, &images.layout, transaction.identity(), false);
		for row in &images.rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn refuse_unknown_columns(&self) -> Result<(), ValueError> {
		let series = self.target.series;
		if let Some(unknown) =
			unknown_column(self.layout, &series.columns, |name| series.tag.is_some() && name == "tag")
		{
			return_error!(column_not_found(self.fragments.column(unknown)));
		}
		Ok(())
	}

	fn refuse_missing_partition(&self) -> Result<(), ValueError> {
		let series = self.target.series;
		let address = RowAddress::of(self.layout);
		if series.partition_by.is_empty() || address.has_partition() {
			return Ok(());
		}
		Err(EngineError::MissingPartitionAddress {
			object: ObjectId::series(series.id),
			operation: "UPDATE",
		}
		.into())
	}

	fn read_rows(&self, transaction: &mut Transaction<'_>) -> Result<AddressedRows, ValueError> {
		let catalog = &self.services.catalog;
		let series = self.target.series;
		let address = RowAddress::of(self.layout);
		let key_slot = series_key_slot(series, self.layout, "update")?;
		let tag_slot = series_tag_slot(self.layout, series.tag.is_some());
		let variant_tags = sumtype_variant_tags(catalog, transaction, &series.columns)?;
		let pipeline = ColumnPipeline {
			columns: &series.columns,
			sequences: None,
			series_key: Some(&series.key),
			fragments: self.fragments,
			context: self.context,
			variant_tags: &variant_tags,
			keeps_stored: true,
		};
		let slots = input_slots(self.layout, &series.columns);
		let mut rows = AddressedRows::default();
		for row in self.rows {
			rows.row_numbers.push(address.row_number(row)?);
			rows.partitions.push(address.partition(row)?);
			rows.keys.push(series_update_key(series, row, key_slot)?);
			rows.tags.push(tag_slot.and_then(|slot| row.u8(slot)));
			pipeline.cast_row(row, &slots, &mut rows.cast)?;
		}
		intern_dictionary_columns(catalog, transaction, pipeline.columns, pipeline.series_key, &mut rows.cast)?;
		rows.storage_keys = rows.build_storage_keys(series);
		Ok(rows)
	}

	fn prepare_rows(
		&self,
		transaction: &mut Transaction<'_>,
		compiled: &Option<CompiledPolicies>,
		rows: &mut AddressedRows,
	) -> Result<StampedRows, ValueError> {
		rows.read_old(transaction)?;
		let slots = input_slots(self.layout, &self.target.series.columns);
		keep_stored_values(
			&mut rows.cast,
			&slots,
			&self.target.series.columns,
			rows.old.iter().map(|old| old.as_ref().map(|bytes| (bytes, self.shape.shape()))),
		)?;
		let builders = self.build_rows(rows)?;
		self.enforce_new_policies(transaction, compiled, rows, &builders)?;
		self.enforce_stored_policies(transaction, compiled, rows)?;
		let old = take(&mut rows.old);
		self.stamp_rows(&rows.keys, builders, old)
	}

	fn build_rows(&self, rows: &AddressedRows) -> Result<Vec<EncodedSeriesRowBuilder>, ValueError> {
		let series = self.target.series;
		let key_index = series.columns.iter().position(|column| column.name == series.key.column());
		let mut builders = Vec::with_capacity(rows.keys.len());
		for (row, &key) in rows.keys.iter().enumerate() {
			let mut values = Vec::with_capacity(series.columns.len());
			values.push(series.key_from_u64(key));
			values.extend(rows
				.cast
				.row(row)
				.iter()
				.enumerate()
				.filter(|(index, _)| Some(*index) != key_index)
				.map(|(_, value)| value.clone()));
			let mut builder = self.shape.allocate_series();
			self.shape.set_values(&mut builder, &values)?;
			builders.push(builder);
		}
		Ok(builders)
	}

	fn enforce_stored_policies(
		&self,
		transaction: &mut Transaction<'_>,
		compiled: &Option<CompiledPolicies>,
		rows: &AddressedRows,
	) -> Result<(), ValueError> {
		let Some(compiled) = compiled.as_ref().filter(|compiled| compiled.reads_row()) else {
			return Ok(());
		};
		let olds = same_shape_images(
			self.shape,
			rows.old.iter()
				.zip(&rows.row_numbers)
				.filter_map(|(old, &row_number)| old.as_ref().map(|old| (row_number, old.clone()))),
		);
		let images = image_rows(
			&self.services.catalog,
			transaction,
			self.shape,
			&self.target.series.columns,
			olds,
			PreImage::Omitted,
		)?;
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		let policies = evaluator.bind_rows(compiled, &images.layout, transaction.identity(), true);
		for row in &images.rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn stamp_rows(
		&self,
		keys: &[u64],
		builders: Vec<EncodedSeriesRowBuilder>,
		old: Vec<Option<EncodedBytes>>,
	) -> Result<StampedRows, ValueError> {
		let series = self.target.series;
		let times = RowTime::new(&series.name, &series.time, self.shape);
		let now = self.services.runtime_context.clock.now();
		let mut stamped = StampedRows {
			builders: Vec::with_capacity(builders.len()),
			pres: Vec::with_capacity(builders.len()),
		};
		for (key, (mut builder, pre)) in keys.iter().zip(builders.into_iter().zip(old)) {
			let Some(pre) = pre else {
				return Err(EngineError::SeriesRowSealed {
					series: series.name.clone(),
					column: series.key.column().to_string(),
					key: series.key_from_u64(*key).to_string(),
				}
				.into());
			};
			builder.set_time(times.stamp(builder.as_slice(), now)?);
			stamped.builders.push(builder);
			stamped.pres.push(pre);
		}
		Ok(stamped)
	}

	fn write_rows(
		&self,
		transaction: &mut Transaction<'_>,
		rows: AddressedRows,
		stamped: StampedRows,
	) -> Result<UpdatedSeriesRows, ValueError> {
		let series = self.target.series;
		let posts = intercept_pre_update(transaction, series, stamped.builders)?;
		self.refuse_moved_partitions(transaction, &rows.partitions, &posts)?;
		if !posts.is_empty() {
			transaction.mark_read(&SeriesKey::new(series.id).into())?;
		}
		let posts = write_posts(transaction, rows.storage_keys, posts, &stamped.pres)?;
		track_event_time(transaction, series, self.shape, &posts);
		intercept_post_update(transaction, series, &posts, &stamped.pres)?;
		let updated = UpdatedSeriesRows {
			row_numbers: rows.row_numbers,
			posts,
			pres: stamped.pres,
			tags: rows.tags,
		};
		Ok(updated)
	}

	fn refuse_moved_partitions(
		&self,
		transaction: &mut Transaction<'_>,
		partitions: &[Option<Partition>],
		posts: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let series = self.target.series;
		if series.partition_by.is_empty() {
			return Ok(());
		}
		let expected: Vec<Partition> = partitions.iter().filter_map(|partition| partition.clone()).collect();
		let catalog = &self.services.catalog;
		if series_partitions_of_rows(catalog, transaction, series, self.shape, posts)? != expected {
			return Err(PartitionError::ImmutablePartitionColumn {
				object: ObjectId::series(series.id),
			}
			.into());
		}
		Ok(())
	}
}

impl AddressedRows {
	fn build_storage_keys(&self, series: &Series) -> Vec<TaggedKey> {
		let partitioned = !series.partition_by.is_empty();
		(0..self.keys.len())
			.map(|row| {
				SeriesRowAddress {
					storage: StorageId::series(series.id),
					partition: self.partitions[row].clone().filter(|_| partitioned),
					variant_tag: self.tags[row],
					key: self.keys[row],
					sequence: u64::from(self.row_numbers[row]),
				}
				.tagged()
			})
			.collect()
	}

	fn read_old(&mut self, transaction: &mut Transaction<'_>) -> Result<(), ValueError> {
		let stored = transaction.get(&self.storage_keys)?;
		self.old = stored.into_iter().map(|row| row.map(|row| row.bytes)).collect();
		Ok(())
	}
}

fn intercept_pre_update(
	transaction: &mut Transaction<'_>,
	series: &Series,
	mut builders: Vec<EncodedSeriesRowBuilder>,
) -> Result<Vec<EncodedBytes>, ValueError> {
	if !builders.is_empty() && !transaction.series_row_pre_update_interceptors().is_empty() {
		SeriesRowInterceptor::pre_update(transaction, series, &mut builders)?;
	}
	Ok(builders.into_iter().map(|builder| builder.freeze_bytes()).collect())
}

fn track_event_time(transaction: &mut Transaction<'_>, series: &Series, shape: &RowShape, rows: &[EncodedBytes]) {
	if let Some(advance) = EventTimeAdvance::of(ObjectId::series(series.id), &series.time, shape, rows) {
		transaction.track_row_change(&[RowChange::EventTime(advance)]);
	}
}

fn write_posts(
	transaction: &mut Transaction<'_>,
	keys: Vec<TaggedKey>,
	posts: Vec<EncodedBytes>,
	pres: &[EncodedBytes],
) -> Result<Vec<EncodedBytes>, ValueError> {
	if posts.is_empty() {
		return Ok(posts);
	}
	let rows = keys
		.into_iter()
		.zip(posts)
		.zip(pres)
		.map(|((key, post), pre)| (key, post, SetPre::Present(pre.clone())))
		.collect();
	let written = SeriesWriter::new(&mut DmlTransaction::over(transaction.reborrow())).update(rows)?.written;
	Ok(written)
}

fn intercept_post_update(
	transaction: &mut Transaction<'_>,
	series: &Series,
	posts: &[EncodedBytes],
	pres: &[EncodedBytes],
) -> Result<(), ValueError> {
	if !posts.is_empty() && !transaction.series_row_post_update_interceptors().is_empty() {
		SeriesRowInterceptor::post_update(transaction, series, posts, pres)?;
	}
	Ok(())
}

fn track_series_update_flow_change(
	txn: &mut Transaction<'_>,
	series: &Series,
	shape: &RegisteredRowShape,
	updated: &UpdatedSeriesRows,
) {
	let pre = lifted_series_rows(shape, &updated.row_numbers, &updated.tags, &updated.pres, CommitVersion(0));
	let post = lifted_series_rows(shape, &updated.row_numbers, &updated.tags, &updated.posts, CommitVersion(0));
	let changed_at = txn.context().statement.time;
	txn.track_flow_change(Change {
		origin: ChangeOrigin::Object(ObjectId::series(series.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs: smallvec![Diff::update(pre, post)],
		changed_at,
	});
}

#[cfg(test)]
mod tests;
