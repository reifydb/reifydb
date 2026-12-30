// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod close;
mod connect;
mod delivery;
mod embedded;
mod flow_lifecycle;
mod inspect;
mod lease;
mod restart;
mod settle;
mod support;
