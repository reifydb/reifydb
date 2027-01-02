// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

#[path = "sub-flow/backlog_commit.rs"]
mod backlog_commit;
#[path = "sub-flow/collapse.rs"]
mod collapse;
#[path = "sub-flow/gate.rs"]
mod gate;
#[path = "../../../../../crates/sub-flow/tests/suite/layers.rs"]
mod layers;
#[path = "sub-flow/lookup.rs"]
mod lookup;
#[path = "sub-flow/stop_while_a_flow_works.rs"]
mod stop_while_a_flow_works;
#[path = "sub-flow/window_behind_a_backlog.rs"]
mod window_behind_a_backlog;
