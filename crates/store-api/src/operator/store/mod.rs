// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod merge;
pub mod pin;

use std::{any::Any, ops::Deref, sync::Arc};

use reifydb_runtime::shutdown::Shutdown;
use reifydb_value::error::ValueError;

use crate::operator::api::{Checkpoints, Flush, Metrics, StateRead, StateWrite};

pub trait OperatorStoreApi:
	StateRead + StateWrite + Checkpoints + Flush + Metrics + Shutdown + Any + Send + Sync + 'static
{
}

impl<T> OperatorStoreApi for T where
	T: StateRead + StateWrite + Checkpoints + Flush + Metrics + Shutdown + Any + Send + Sync + 'static
{
}

#[derive(Clone)]
pub struct OperatorStore(Arc<dyn OperatorStoreApi>);

impl OperatorStore {
	pub fn new(api: Arc<dyn OperatorStoreApi>) -> Self {
		Self(api)
	}

	pub fn api(&self) -> &Arc<dyn OperatorStoreApi> {
		&self.0
	}
}

impl Deref for OperatorStore {
	type Target = dyn OperatorStoreApi;

	fn deref(&self) -> &Self::Target {
		&*self.0
	}
}

impl Shutdown for OperatorStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		self.0.shutdown()
	}
}
