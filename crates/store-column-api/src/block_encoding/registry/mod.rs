// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Deref, sync::Arc};

use super::BlockEncoding;

#[derive(Clone)]
pub struct BlockEncodings(Arc<BlockEncodingsInner>);

impl BlockEncodings {
	pub fn empty() -> BlockEncodings {
		BlockEncodings::builder().configure()
	}

	pub fn builder() -> BlockEncodingsConfigurator {
		BlockEncodingsConfigurator(BlockEncodingsInner {
			encodings: HashMap::new(),
		})
	}
}

impl Deref for BlockEncodings {
	type Target = BlockEncodingsInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

#[derive(Clone)]
pub struct BlockEncodingsInner {
	encodings: HashMap<String, Arc<dyn Fn() -> Box<dyn BlockEncoding> + Send + Sync>>,
}

impl BlockEncodingsInner {
	pub fn get(&self, name: &str) -> Option<Box<dyn BlockEncoding>> {
		self.encodings.get(name).map(|init| init())
	}
}

pub struct BlockEncodingsConfigurator(BlockEncodingsInner);

impl BlockEncodingsConfigurator {
	pub fn register<F, E>(mut self, name: &str, init: F) -> Self
	where
		F: Fn() -> E + Send + Sync + 'static,
		E: BlockEncoding + 'static,
	{
		if self.0.encodings.contains_key(name) {
			panic!("block encoding '{name}' registered twice");
		}
		self.0.encodings.insert(name.to_string(), Arc::new(move || Box::new(init()) as Box<dyn BlockEncoding>));
		self
	}

	pub fn configure(self) -> BlockEncodings {
		BlockEncodings(Arc::new(self.0))
	}
}

#[cfg(test)]
mod tests;
