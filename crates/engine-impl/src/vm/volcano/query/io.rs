// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "column")]
use std::{collections::HashMap, sync::Arc};

#[cfg(feature = "column")]
use reifydb_runtime::{io::fs::File, sync::mutex::Mutex};
#[cfg(feature = "column")]
use reifydb_store_column::{
	device::BlockFileKey,
	persist::{BlockHandle, ChunkRead},
};
#[cfg(feature = "column")]
use reifydb_value::error::ValueError;
#[cfg(feature = "column")]
use vortex_buffer::ByteBuffer;

#[cfg(feature = "column")]
use super::WaitId;

#[derive(Clone, Default)]
pub struct IoSlot {
	#[cfg(feature = "column")]
	waits: Arc<Mutex<Waits>>,
}

#[cfg(feature = "column")]
#[derive(Default)]
struct Waits {
	issued: u64,
	open: Vec<(WaitId, IoRequest)>,
	done: HashMap<WaitId, Result<ByteBuffer, ValueError>>,
}

#[cfg(feature = "column")]
#[derive(Clone)]
pub struct IoRequest {
	pub block: BlockFileKey,
	pub read: ChunkRead,
	handle: Arc<BlockHandle<File>>,
}

#[cfg(feature = "column")]
impl IoRequest {
	pub(crate) fn new(block: BlockFileKey, read: ChunkRead, handle: Arc<BlockHandle<File>>) -> Self {
		Self {
			block,
			read,
			handle,
		}
	}

	pub fn read(&self) -> Result<ByteBuffer, ValueError> {
		self.handle.fetch(&self.read)
	}
}

#[cfg(feature = "column")]
impl IoSlot {
	pub(crate) fn request(&self, requests: Vec<IoRequest>) -> Vec<WaitId> {
		let mut waits = self.waits.lock();
		let mut ids = Vec::with_capacity(requests.len());
		for request in requests {
			waits.issued += 1;
			let id = WaitId(waits.issued);
			waits.open.push((id, request));
			ids.push(id);
		}
		ids
	}

	pub(crate) fn take(&self, ids: &[WaitId]) -> Option<Vec<Result<ByteBuffer, ValueError>>> {
		let mut waits = self.waits.lock();
		if !ids.iter().all(|id| waits.done.contains_key(id)) {
			return None;
		}
		ids.iter().map(|id| waits.done.remove(id)).collect()
	}

	pub(crate) fn requests(&self) -> Vec<(WaitId, IoRequest)> {
		self.waits.lock().open.clone()
	}

	pub(crate) fn complete(&self, id: WaitId, result: Result<ByteBuffer, ValueError>) {
		let mut waits = self.waits.lock();
		let Some(position) = waits.open.iter().position(|(open, _)| *open == id) else {
			panic!("a query run was completed for wait {id:?}, which is not an open I/O request");
		};
		let (_, request) = waits.open.remove(position);
		waits.done.insert(id, result.map(|bytes| request.handle.aligned(bytes)));
	}
}
