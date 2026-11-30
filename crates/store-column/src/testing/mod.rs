// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc as StdArc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_runtime::{
	io::fs::{Create, Filesystem, Mkdir, Open, OpenMut, ReadDir, SyncDir, Unlink, testing::Continue},
	sync::Arc,
};
use reifydb_value::error::ValueError;
use vortex_session::VortexSession;

use crate::{
	block::BlockData,
	device::{BlockFileKey, Device, ListBlocks, OpenBlock, RemoveBlock, WriteBlock},
	persist::BlockHandle,
	store::FsColumnStore,
};

#[derive(Debug, PartialEq)]
pub enum WriteOutcome {
	Land,
	LandThenErr(ValueError),
	Err(ValueError),
}

#[derive(Debug, PartialEq)]
pub enum OpenOutcome {
	Honest,
	Err(ValueError),
}

#[derive(Debug, PartialEq)]
pub enum RemoveOutcome {
	Land,
	Err(ValueError),
}

pub trait ColumnHooks: Send + Sync {
	fn on_write(&self, _key: &BlockFileKey) -> WriteOutcome {
		WriteOutcome::Land
	}

	fn on_open(&self, _key: &BlockFileKey) -> OpenOutcome {
		OpenOutcome::Honest
	}

	fn on_remove(&self, _key: &BlockFileKey) -> RemoveOutcome {
		RemoveOutcome::Land
	}

	fn on_call(&self, _call: u64) -> Continue {
		Continue::Yes
	}
}

pub struct NoFaults;

impl ColumnHooks for NoFaults {}

struct Inner<F: Filesystem> {
	store: FsColumnStore<F>,
	hooks: StdArc<dyn ColumnHooks>,
	calls: AtomicU64,
}

pub struct TestingColumnStore<F: Filesystem>(Arc<Inner<F>>);

impl<F: Filesystem> Clone for TestingColumnStore<F> {
	fn clone(&self) -> Self {
		Self(Arc::clone(&self.0))
	}
}

impl<F: Filesystem> TestingColumnStore<F> {
	pub fn over(store: FsColumnStore<F>, hooks: StdArc<dyn ColumnHooks>) -> Self {
		Self(Arc::new(Inner {
			store,
			hooks,
			calls: AtomicU64::new(0),
		}))
	}

	pub fn session(&self) -> &VortexSession {
		self.0.store.session()
	}

	fn call(&self) {
		let call = self.0.calls.fetch_add(1, Ordering::SeqCst) + 1;
		if self.0.hooks.on_call(call) == Continue::Crash {
			panic!("simulated crash at column call {call}");
		}
	}
}

impl<F: Filesystem + Send + Sync + 'static> Device for TestingColumnStore<F> {}

impl<F> WriteBlock for TestingColumnStore<F>
where
	F: Filesystem + Create + Mkdir + OpenMut + SyncDir + Send + Sync + 'static,
{
	fn write(&self, key: &BlockFileKey, data: &BlockData) -> Result<(), ValueError> {
		self.call();
		match self.0.hooks.on_write(key) {
			WriteOutcome::Land => self.0.store.write(key, data),
			WriteOutcome::LandThenErr(error) => {
				self.0.store.write(key, data)?;
				Err(error)
			}
			WriteOutcome::Err(error) => Err(error),
		}
	}
}

impl<F: Filesystem + Open + Send + Sync + 'static> OpenBlock for TestingColumnStore<F> {
	type File = F::File;

	fn open(&self, key: &BlockFileKey) -> Result<Option<BlockHandle<F::File>>, ValueError> {
		self.call();
		match self.0.hooks.on_open(key) {
			OpenOutcome::Honest => self.0.store.open(key),
			OpenOutcome::Err(error) => Err(error),
		}
	}
}

impl<F: Filesystem + Unlink + Send + Sync + 'static> RemoveBlock for TestingColumnStore<F> {
	fn remove(&self, key: &BlockFileKey) -> Result<(), ValueError> {
		self.call();
		match self.0.hooks.on_remove(key) {
			RemoveOutcome::Land => self.0.store.remove(key),
			RemoveOutcome::Err(error) => Err(error),
		}
	}
}

impl<F: Filesystem + ReadDir + Send + Sync + 'static> ListBlocks for TestingColumnStore<F> {
	fn list(&self) -> Result<Vec<BlockFileKey>, ValueError> {
		self.call();
		self.0.store.list()
	}
}

#[cfg(test)]
mod tests;
