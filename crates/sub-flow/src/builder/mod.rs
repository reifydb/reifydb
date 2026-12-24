// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::PathBuf;
#[cfg(reifydb_target = "host")]
use std::{any::type_name, sync::Arc};

#[cfg(reifydb_target = "host")]
use reifydb_flow_host::operator::PortOperator;
#[cfg(reifydb_target = "host")]
use reifydb_sdk::flow::{
	operator::{
		MountedOperator, OperatorMetadata,
		kind::{Mounted, OperatorKind},
	},
	port::{
		GuestPort,
		shim::{Shim, in_process::InProcess},
	},
};

use crate::operator::registry::CustomOperators;
#[cfg(reifydb_target = "host")]
use crate::operator::registry::{CustomOperatorEntry, OperatorFactory, OperatorSource};

pub struct FlowConfigurator {
	operators_dir: Option<PathBuf>,
	custom_operators: CustomOperators,
}

impl Default for FlowConfigurator {
	fn default() -> Self {
		Self::new()
	}
}

impl FlowConfigurator {
	pub fn new() -> Self {
		Self {
			operators_dir: None,
			custom_operators: CustomOperators::default(),
		}
	}

	pub fn operators_dir(mut self, path: PathBuf) -> Self {
		self.operators_dir = Some(path);
		self
	}

	#[cfg(reifydb_target = "host")]
	pub fn register_operator<T>(mut self) -> Self
	where
		T: OperatorKind,
	{
		self.register_native::<Mounted<T>>(Arc::new(|operator, params, with| {
			let guest = InProcess.guest::<Mounted<T>>();
			Ok(Box::new(PortOperator::create(guest, operator, params, with)?))
		}));
		self
	}

	#[cfg(reifydb_target = "host")]
	fn register_native<M>(&mut self, factory: OperatorFactory)
	where
		M: MountedOperator + OperatorMetadata + 'static,
	{
		let descriptor = InProcess.guest::<M>().describe().unwrap_or_else(|error| {
			panic!("native operator {} cannot describe itself: {error}", type_name::<M>())
		});
		self.custom_operators.register(CustomOperatorEntry {
			descriptor,
			source: OperatorSource::Native(type_name::<M>()),
			factory,
		});
	}

	pub(crate) fn configure(self) -> FlowConfig {
		FlowConfig {
			operators_dir: self.operators_dir,
			custom_operators: self.custom_operators,
		}
	}
}

pub struct FlowConfig {
	pub operators_dir: Option<PathBuf>,

	pub custom_operators: CustomOperators,
}

#[cfg(test)]
mod tests;
