// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackRingBufferChangeOperations,
	id::{buffer::RingBufferId, object::NamespaceId},
	ringbuffer::RingBuffer,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalRingBufferChanges,
		entry::{Change, OperationType},
		history::History,
	},
	interceptor::ringbuffer::{RingBufferPostCreateContext, RingBufferPreDeleteContext},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackRingBufferChangeOperations for AdminTransaction {
	fn track_ringbuffer_created(&mut self, namespace: &str, ringbuffer: RingBuffer) -> Result<(), ValueError> {
		self.interceptors
			.ringbuffer_post_create
			.execute(RingBufferPostCreateContext::new(namespace, &ringbuffer))?;
		let change = Change {
			pre: None,
			post: Some(ringbuffer),
			op: OperationType::Create,
		};
		self.changes.add_ringbuffer_change(change);
		Ok(())
	}

	fn track_ringbuffer_deleted(&mut self, namespace: &str, ringbuffer: RingBuffer) -> Result<(), ValueError> {
		self.interceptors
			.ringbuffer_pre_delete
			.execute(RingBufferPreDeleteContext::new(namespace, &ringbuffer))?;
		let change = Change {
			pre: Some(ringbuffer),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_ringbuffer_change(change);
		Ok(())
	}
}

impl TransactionalRingBufferChanges for AdminTransaction {
	fn find_ringbuffer(&self, id: RingBufferId) -> Option<&RingBuffer> {
		self.changes.ringbuffer.find_latest(|ringbuffer| ringbuffer.id, id)
	}

	fn find_ringbuffer_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&RingBuffer> {
		self.changes
			.ringbuffer
			.find_latest(|ringbuffer| (ringbuffer.namespace, ringbuffer.name.as_str()), (namespace, name))
	}

	fn is_ringbuffer_deleted(&self, id: RingBufferId) -> bool {
		self.changes.ringbuffer.is_gone(|ringbuffer| ringbuffer.id, id)
	}

	fn is_ringbuffer_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes
			.ringbuffer
			.is_gone(|ringbuffer| (ringbuffer.namespace, ringbuffer.name.as_str()), (namespace, name))
	}
}
