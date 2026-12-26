// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::event::metric::{Request, RequestExecutedEvent};
use reifydb_model::{
	fingerprint::{RequestFingerprint, StatementFingerprint},
	metrics::execution::{NORMALIZED_RQL_BYTES_MAX, StatementMetrics, cut_normalized_rql},
};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, datetime::DateTime, identity::IdentityId},
};

use crate::{actor::MetricsFlushActor, framework::split_for_commit, statement::StatementMetricsAggregate};

impl MetricsFlushActor {
	pub(crate) fn drain_request_history(&self, rows: Vec<Params>) -> Result<(), ValueError> {
		let Some((engine, _)) = &self.drain else {
			return Ok(());
		};
		for batch in split_for_commit(engine, rows) {
			let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
			builder.ringbuffer("system::metric::request_history").rows(batch).done();
			builder.execute()?;
		}
		Ok(())
	}

	pub(crate) fn drain_statement_metrics(&self) -> Result<(), ValueError> {
		let Some((engine, clock)) = &self.drain else {
			return Ok(());
		};
		let snapshot = self.accumulator.snapshot();
		for batch in split_for_commit(engine, statement_metrics_rows(clock.now(), &snapshot)) {
			let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
			builder.ringbuffer("system::metric::statement_stats").rows(batch).done();
			builder.execute()?;
		}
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

pub(crate) fn request_history_row(event: &RequestExecutedEvent) -> Params {
	let (operation, fingerprint, statements) = request_parts(event.request());
	named([
		("ts", Value::DateTime(*event.timestamp())),
		("operation", Value::Utf8(operation.to_string())),
		("fingerprint", Value::Utf8(fingerprint.to_hex())),
		("total", Value::Duration(*event.total())),
		("compute", Value::Duration(*event.compute())),
		("success", Value::Bool(*event.success())),
		("statement_count", Value::Uint64(statements.len() as u64)),
		("normalized_rql", Value::Utf8(joined_text(statements))),
	])
}

fn joined_text(statements: &[StatementMetrics]) -> String {
	let mut text = String::new();
	for (index, statement) in statements.iter().enumerate() {
		if text.len() >= NORMALIZED_RQL_BYTES_MAX {
			break;
		}
		if index > 0 {
			text.push_str("; ");
		}
		text.push_str(&statement.normalized_rql);
	}
	cut_normalized_rql(&text).to_string()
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
