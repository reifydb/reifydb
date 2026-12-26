// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use super::{factory::InterceptorFactory, interceptors::Interceptors};

pub struct InterceptorBuilder {
	factory: InterceptorFactory,
	rejected: Option<ValueError>,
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
		}
	}
	pub fn add_factory<F>(mut self, factory: F) -> Self
	where
		F: Fn(&mut Interceptors) + Send + Sync + 'static,
	{
		self.factory.add(Box::new(factory));
		self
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
