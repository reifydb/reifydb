// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod grpc;
mod http;
mod ws;

pub const QUEUE: &str = "CREATE QUEUE app::jobs { id: int32 } WITH { fifo: {} }";

pub fn row_count(result_sets: &[reifydb_client::ResultSet]) -> usize {
	result_sets.iter().map(|result_set| result_set.row_count()).sum()
}
