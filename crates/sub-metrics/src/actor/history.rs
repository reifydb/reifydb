// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_catalog::bootstrap::metric::REQUEST_HISTORY_CAPACITY;
use reifydb_core::{
	event::metric::{Request, RequestExecutedEvent},
	fingerprint::{RequestFingerprint, StatementFingerprint},
	metrics::execution::StatementMetrics,
	value::{batch::batch, column::factory},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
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
			builder.ringbuffer("system::metric::request_history")
				.batch(request_history_batch(chunk)?)
				.done();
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
			.batch(statement_metrics_batch(now, &snapshot)?)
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

fn request_history_batch(pending: &[RequestExecutedEvent]) -> Result<RecordBatch, ValueError> {
	let parts: Vec<_> = pending.iter().map(|event| request_parts(event.request())).collect();
	batch(vec![
		factory::datetime("ts", pending.iter().map(|event| *event.timestamp())),
		factory::utf8("operation", parts.iter().map(|(operation, _, _)| *operation)),
		factory::utf8("fingerprint", parts.iter().map(|(_, fingerprint, _)| fingerprint.to_hex())),
		factory::duration("total", pending.iter().map(|event| *event.total())),
		factory::duration("compute", pending.iter().map(|event| *event.compute())),
		factory::bool("success", pending.iter().map(|event| *event.success())),
		factory::uint64("statement_count", parts.iter().map(|(_, _, statements)| statements.len() as u64)),
		factory::utf8(
			"normalized_rql",
			parts.iter().map(|(_, _, statements)| {
				statements.iter().map(|s| s.normalized_rql.as_str()).collect::<Vec<&str>>().join("; ")
			}),
		),
	])
}

fn statement_metrics_batch(
	now: DateTime,
	snapshot: &[(StatementFingerprint, Arc<StatementMetricsAggregate>)],
) -> Result<RecordBatch, ValueError> {
	batch(vec![
		factory::datetime("ts", snapshot.iter().map(|_| now)),
		factory::utf8("fingerprint", snapshot.iter().map(|(fingerprint, _)| fingerprint.to_hex())),
		factory::utf8(
			"normalized_rql",
			snapshot.iter().map(|(_, aggregate)| aggregate.normalized_rql().to_string()),
		),
		factory::uint64("calls", snapshot.iter().map(|(_, aggregate)| aggregate.calls())),
		factory::duration("total", snapshot.iter().map(|(_, aggregate)| aggregate.total_duration())),
		factory::duration("mean", snapshot.iter().map(|(_, aggregate)| aggregate.mean_duration())),
		factory::duration("max", snapshot.iter().map(|(_, aggregate)| aggregate.duration_max())),
		factory::uint64("total_rows", snapshot.iter().map(|(_, aggregate)| aggregate.total_rows())),
		factory::uint64("errors", snapshot.iter().map(|(_, aggregate)| aggregate.errors())),
	])
}
