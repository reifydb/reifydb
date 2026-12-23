// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::bootstrap::metric::REQUEST_HISTORY_CAPACITY;
use reifydb_core::event::metric::{Request, RequestExecutedEvent};
use reifydb_model::{
	fingerprint::{RequestFingerprint, StatementFingerprint},
	metrics::execution::StatementMetrics,
};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, datetime::DateTime, identity::IdentityId},
};

use crate::{actor::MetricsFlushActor, statement::StatementMetricsAggregate};

impl MetricsFlushActor {
	pub(crate) fn drain_request_history(&self, pending: Vec<RequestExecutedEvent>) -> Result<(), ValueError> {
		let Some((engine, _)) = &self.drain else {
			return Ok(());
		};
		if pending.is_empty() {
			return Ok(());
		}
		for chunk in pending.chunks(REQUEST_HISTORY_CAPACITY as usize) {
			let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
			builder.ringbuffer("system::metric::request_history").rows(request_history_rows(chunk)).done();
			builder.execute()?;
		}
		Ok(())
	}

	pub(crate) fn drain_statement_metrics(&self) -> Result<(), ValueError> {
		let Some((engine, clock)) = &self.drain else {
			return Ok(());
		};
		let snapshot = self.accumulator.snapshot();
		if snapshot.is_empty() {
			return Ok(());
		}
		let now = clock.now();
		let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
		builder.ringbuffer("system::metric::statement_stats")
			.rows(statement_metrics_rows(now, &snapshot))
			.done();
		builder.execute()?;
		Ok(())
	}
}

fn request_parts(request: &Request) -> (&'static str, &RequestFingerprint, &[StatementMetrics]) {
	match request {
		Request::Query {
			fingerprint,
			statements,
		} => ("query", fingerprint, statements),
		Request::Command {
			fingerprint,
			statements,
		} => ("command", fingerprint, statements),
		Request::Admin {
			fingerprint,
			statements,
		} => ("admin", fingerprint, statements),
	}
}

fn request_history_rows(pending: &[RequestExecutedEvent]) -> Vec<Params> {
	pending.iter()
		.map(|event| {
			let (operation, fingerprint, statements) = request_parts(event.request());
			named([
				("ts", Value::DateTime(*event.timestamp())),
				("operation", Value::Utf8(operation.to_string())),
				("fingerprint", Value::Utf8(fingerprint.to_hex())),
				("total", Value::Duration(*event.total())),
				("compute", Value::Duration(*event.compute())),
				("success", Value::Bool(*event.success())),
				("statement_count", Value::Uint64(statements.len() as u64)),
				(
					"normalized_rql",
					Value::Utf8(
						statements
							.iter()
							.map(|s| s.normalized_rql.as_ref())
							.collect::<Vec<&str>>()
							.join("; "),
					),
				),
			])
		})
		.collect()
}

fn statement_metrics_rows(
	now: DateTime,
	snapshot: &[(StatementFingerprint, Arc<StatementMetricsAggregate>)],
) -> Vec<Params> {
	snapshot.iter()
		.map(|(fingerprint, aggregate)| {
			named([
				("ts", Value::DateTime(now)),
				("fingerprint", Value::Utf8(fingerprint.to_hex())),
				("normalized_rql", Value::Utf8(aggregate.normalized_rql().to_string())),
				("calls", Value::Uint64(aggregate.calls())),
				("total", Value::Duration(aggregate.total_duration())),
				("mean", Value::Duration(aggregate.mean_duration())),
				("max", Value::Duration(aggregate.duration_max())),
				("total_rows", Value::Uint64(aggregate.total_rows())),
				("errors", Value::Uint64(aggregate.errors())),
			])
		})
		.collect()
}

fn named<const N: usize>(entries: [(&str, Value); N]) -> Params {
	Params::Named(Arc::new(entries.into_iter().map(|(name, value)| (name.to_string(), value)).collect()))
}
