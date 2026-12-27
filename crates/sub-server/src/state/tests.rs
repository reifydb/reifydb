// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{ephemeral_subscription::rows_max::RowsMax, server::connections::Connections};

use super::*;

#[test]
fn test_query_defaults() {
	let config = StateConfig::default();
	assert_eq!(config.query_timeout, Duration::from_seconds(30).unwrap());
	assert_eq!(config.request_timeout, Duration::from_seconds(60).unwrap());
	assert_eq!(config.connections_max, Connections::new(10_000));
	assert_eq!(config.ephemeral_subscribe_rows_max, RowsMax::new(1_024));
	assert_eq!(config.ephemeral_subscribe_rows_default, RowsMax::new(25));
	assert_eq!(config.ephemeral_subscribe_min_throttle, Duration::from_milliseconds(50).unwrap());
	assert_eq!(config.ephemeral_subscribe_min_linger, Duration::zero());
}

#[test]
fn test_query_config_builder() {
	let config = StateConfig::new()
		.query_timeout(Duration::from_seconds(60).unwrap())
		.request_timeout(Duration::from_seconds(120).unwrap())
		.connections_max(Connections::new(5_000))
		.ephemeral_subscribe_rows_max(RowsMax::new(50_000))
		.ephemeral_subscribe_rows_default(RowsMax::new(100))
		.ephemeral_subscribe_min_throttle(Duration::from_milliseconds(200).unwrap())
		.ephemeral_subscribe_min_linger(Duration::from_milliseconds(20).unwrap());

	assert_eq!(config.query_timeout, Duration::from_seconds(60).unwrap());
	assert_eq!(config.request_timeout, Duration::from_seconds(120).unwrap());
	assert_eq!(config.connections_max, Connections::new(5_000));
	assert_eq!(config.ephemeral_subscribe_rows_max, RowsMax::new(50_000));
	assert_eq!(config.ephemeral_subscribe_rows_default, RowsMax::new(100));
	assert_eq!(config.ephemeral_subscribe_min_throttle, Duration::from_milliseconds(200).unwrap());
	assert_eq!(config.ephemeral_subscribe_min_linger, Duration::from_milliseconds(20).unwrap());
}
