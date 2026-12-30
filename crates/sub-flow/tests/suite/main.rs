// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod aggregate_event_time;
mod aggregate_expression_input;
mod apply_row_numbers;
mod apply_unknown_operator_view;
mod apply_unknown_operator_view_create;
mod call_argument_named_like_a_type;
mod custom_operator_timer;
mod deferred_backfill;
mod deferred_over_transactional;
mod digest_view;
mod digest_view_cycle;
mod digest_view_sink_write;
mod digest_view_sort_key;
mod durable_subscription_queue_guard;
mod enum_name_in_view;
mod fd_cycle;
mod flow_caught_up;
mod flow_materialization;
mod flow_offline;
mod flow_routing;
mod fused_chain;
mod fused_restart;
mod layers;
mod lifecycle_coverage;
mod lower_aggregate;
mod lower_join_key;
mod managed_forget_pass;
mod migration_flow;
mod operator;
mod operator_input_optional_mismatch;
mod operator_with_requirements;
mod os_threads;
mod output_watermark_propagation;
mod output_watermark_shutdown;
mod partitioned_view;
mod percentile_rolling_view;
mod percentile_view;
mod percentile_window_kinds;
mod regression;
mod replay_determinism;
mod ringbuffer_eviction_propagation;
mod ringbuffer_row_ttl;
mod row_ttl_refresh;
mod state;
mod state_keys;
mod time_propagation;
mod transactional_twin;
mod view_calling_a_script_routine;
mod view_calling_a_udf;
mod view_kind_chains;
mod window_epoch;
mod window_metadata;
#[cfg(reifydb_target = "host")]
mod window_replay_determinism;
mod window_rolling;
mod window_seal;
mod window_sliding;
