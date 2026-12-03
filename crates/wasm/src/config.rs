// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{call_depth::CallDepth, instructions::Instructions, memory_pages::MemoryPages, stack_size::StackSize};

#[derive(Debug, Clone)]
pub struct WasmConfig {
	pub memory_pages_max: MemoryPages,

	pub stack_size_max: StackSize,

	pub instructions_max: Instructions,

	pub call_depth_max: CallDepth,
}

impl Default for WasmConfig {
	fn default() -> Self {
		Self {
			memory_pages_max: MemoryPages::new(256),
			stack_size_max: StackSize::new(32768),
			instructions_max: Instructions::new(10_000_000),
			call_depth_max: CallDepth::new(256),
		}
	}
}
