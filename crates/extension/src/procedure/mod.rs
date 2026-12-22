// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod callbacks;
#[cfg(reifydb_target = "host")]
pub mod extern_c;
#[cfg(feature = "wasm")]
pub mod extern_wasm;
