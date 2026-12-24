// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	actors::metrics::MetricsMessage,
	event::metric::{Request, RequestExecutedEvent},
};
use reifydb_model::{
	fingerprint::{RequestFingerprint, StatementFingerprint},
	metrics::execution::StatementMetrics,
};
use reifydb_value::value::{datetime::DateTime, duration::Duration};

#[test]
fn test_metric_message_construction() {
	let event = RequestExecutedEvent::new(
		Request::Query {
			fingerprint: RequestFingerprint::default(),
			statements: vec![StatementMetrics {
				fingerprint: StatementFingerprint::new(1),
				normalized_rql: "From x".to_string(),
				compile_duration: Duration::zero(),
				execute_duration: Duration::zero(),
				rows_affected: 1,
			}],
		},
		Duration::from_microseconds(100).unwrap(),
		Duration::from_microseconds(50).unwrap(),
		true,
		DateTime::from_epoch_millis(1000).unwrap(),
	);

	let _tick = MetricsMessage::Tick(DateTime::from_nanos(0));
	let _req = MetricsMessage::RequestExecuted(event);
}
