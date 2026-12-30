// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::EncodedBytes, series::EncodedSeriesRowBuilder};
use reifydb_model::interface::catalog::series::Series;
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::interceptor::{
	WithInterceptors,
	series_row::{
		SeriesRowInterceptor, SeriesRowPostDeleteContext, SeriesRowPostInsertContext,
		SeriesRowPostUpdateContext, SeriesRowPreDeleteContext, SeriesRowPreInsertContext,
		SeriesRowPreUpdateContext,
	},
};

impl SeriesRowInterceptor {
	pub fn pre_insert(
		txn: &mut impl WithInterceptors,
		series: &Series,
		rows: &mut [EncodedSeriesRowBuilder],
	) -> Result<(), ValueError> {
		let ctx = SeriesRowPreInsertContext::new(series, rows);
		txn.series_row_pre_insert_interceptors().execute(ctx)
	}

	pub fn post_insert(
		txn: &mut impl WithInterceptors,
		series: &Series,
		bytes_slice: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let ctx = SeriesRowPostInsertContext::new(series, bytes_slice);
		txn.series_row_post_insert_interceptors().execute(ctx)
	}

	pub fn pre_update(
		txn: &mut impl WithInterceptors,
		series: &Series,
		rows: &mut [EncodedSeriesRowBuilder],
	) -> Result<(), ValueError> {
		let ctx = SeriesRowPreUpdateContext::new(series, rows);
		txn.series_row_pre_update_interceptors().execute(ctx)
	}

	pub fn post_update(
		txn: &mut impl WithInterceptors,
		series: &Series,
		posts: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let ctx = SeriesRowPostUpdateContext::new(series, posts, pres);
		txn.series_row_post_update_interceptors().execute(ctx)
	}

	pub fn pre_delete(
		txn: &mut impl WithInterceptors,
		series: &Series,
		ids: &[RowNumber],
	) -> Result<(), ValueError> {
		let ctx = SeriesRowPreDeleteContext::new(series, ids);
		txn.series_row_pre_delete_interceptors().execute(ctx)
	}

	pub fn post_delete(
		txn: &mut impl WithInterceptors,
		series: &Series,
		deleted: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let ctx = SeriesRowPostDeleteContext::new(series, deleted);
		txn.series_row_post_delete_interceptors().execute(ctx)
	}
}
