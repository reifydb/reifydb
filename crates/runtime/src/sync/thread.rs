// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_loom))]
pub use std::{
	hint::spin_loop,
	thread::{Builder, JoinHandle, Thread, current, park},
};

#[cfg(reifydb_loom)]
pub use loom::{
	hint::spin_loop,
	thread::{Builder, JoinHandle, Thread, current, park},
};
