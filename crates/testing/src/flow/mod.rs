// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow_async::operator::apply::ApplyOperator;

pub mod generator;
#[cfg(reifydb_target = "host")]
pub mod guest;
pub mod harness;
pub mod state;

pub use reifydb_testing_base::rows;

pub type GuestHarness = harness::Harness<ApplyOperator>;
