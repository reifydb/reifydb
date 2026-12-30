// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use super::{factory::InterceptorFactory, interceptors::Interceptors, target::HookTarget};

pub struct InterceptorBuilder {
	factory: InterceptorFactory,
	rejected: Option<ValueError>,
	targets: Vec<HookTarget>,
}

impl Default for InterceptorBuilder {
	fn default() -> Self {
		Self::new()
	}
}

impl InterceptorBuilder {
	pub fn new() -> Self {
		Self {
			factory: InterceptorFactory::default(),
			rejected: None,
			targets: Vec::new(),
		}
	}
	pub fn add_factory<F>(mut self, factory: F) -> Self
	where
		F: Fn(&mut Interceptors) + Send + Sync + 'static,
	{
		self.factory.add(Box::new(factory));
		self
	}

	pub fn expect(&mut self, target: HookTarget) {
		self.targets.push(target);
	}

	pub fn targets(&self) -> &[HookTarget] {
		&self.targets
	}

	pub fn reject(&mut self, error: ValueError) {
		self.rejected.get_or_insert(error);
	}

	pub fn build(self) -> Result<InterceptorFactory, ValueError> {
		match self.rejected {
			Some(error) => Err(error),
			None => Ok(self.factory),
		}
	}
}
