// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod catalog_publish;
mod column_encodings;
mod column_faults;
mod materialization_failure;
mod materialize_off;
mod persist_reload;
mod query_column;
mod roundtrip_series;
mod sealed_chunks;
mod sealed_dml;
mod sealed_reads;
mod sealed_time;
mod sealed_version_and_system_columns;
mod series_soundness;
mod time_column;
