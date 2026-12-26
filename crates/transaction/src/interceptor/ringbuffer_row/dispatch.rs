// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::EncodedBytes, ringbuffer::EncodedRingBufferRowBuilder};
use reifydb_model::interface::catalog::ringbuffer::RingBuffer;
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::interceptor::{
	WithInterceptors,
	ringbuffer_row::{
		RingBufferRowInterceptor, RingBufferRowPostDeleteContext, RingBufferRowPostInsertContext,
		RingBufferRowPostUpdateContext, RingBufferRowPreDeleteContext, RingBufferRowPreInsertContext,
		RingBufferRowPreUpdateContext,
	},
};

impl RingBufferRowInterceptor {
	pub fn pre_insert(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		ringbuffer: &RingBuffer,
		rows: &mut [EncodedRingBufferRowBuilder],
	) -> Result<(), ValueError> {
		let ctx = RingBufferRowPreInsertContext::new(namespace, ringbuffer, rows);
		txn.ringbuffer_row_pre_insert_interceptors().execute(ctx)
	}

	pub fn post_insert(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		ringbuffer: &RingBuffer,
		ids: &[RowNumber],
		bytes_slice: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let ctx = RingBufferRowPostInsertContext::new(namespace, ringbuffer, ids, bytes_slice);
		txn.ringbuffer_row_post_insert_interceptors().execute(ctx)
	}

	pub fn pre_update(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		ringbuffer: &RingBuffer,
		ids: &[RowNumber],
		rows: &mut [EncodedRingBufferRowBuilder],
	) -> Result<(), ValueError> {
		let ctx = RingBufferRowPreUpdateContext::new(namespace, ringbuffer, ids, rows);
		txn.ringbuffer_row_pre_update_interceptors().execute(ctx)
	}

	pub fn post_update(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		ringbuffer: &RingBuffer,
		ids: &[RowNumber],
		posts: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let ctx = RingBufferRowPostUpdateContext::new(namespace, ringbuffer, ids, posts, pres);
		txn.ringbuffer_row_post_update_interceptors().execute(ctx)
	}

	pub fn pre_delete(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		ringbuffer: &RingBuffer,
		ids: &[RowNumber],
	) -> Result<(), ValueError> {
		let ctx = RingBufferRowPreDeleteContext::new(namespace, ringbuffer, ids);
		txn.ringbuffer_row_pre_delete_interceptors().execute(ctx)
	}

	pub fn post_delete(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		ringbuffer: &RingBuffer,
		ids: &[RowNumber],
		deleted: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let ctx = RingBufferRowPostDeleteContext::new(namespace, ringbuffer, ids, deleted);
		txn.ringbuffer_row_post_delete_interceptors().execute(ctx)
	}
}
