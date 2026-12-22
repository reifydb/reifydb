// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_target = "host")]
pub mod extern_c;
#[cfg(reifydb_target = "host")]
pub mod extern_load;
#[cfg(feature = "wasm")]
pub mod extern_wasm;
