// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

use reifydb_flow_async::operator::apply::ApplyOperator;

pub mod generator;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
pub mod guest;
pub mod harness;
pub mod rows;
pub mod state;

pub type GuestHarness = harness::Harness<ApplyOperator>;
