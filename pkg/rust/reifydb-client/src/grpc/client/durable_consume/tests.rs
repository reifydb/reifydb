// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions};
use reifydb_testing_core::rows::{layout_of, rows_of};
use reifydb_value::{
	fragment::sources::WithSources,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use serde_json::to_string;

use super::*;

fn reader() -> (DurableStreamReader, Arc<OnceLock<Diagnostic>>) {
	let (sender, _records_rx) = mpsc::channel(1);
	let close_reason = Arc::new(OnceLock::new());
	let reader = DurableStreamReader {
		connection_id: "connection-7".to_string(),
		sender,
		close_reason: close_reason.clone(),
	};
	(reader, close_reason)
}

fn closed(reason: Option<&str>) -> DurableSubscriptionClosedEvent {
	DurableSubscriptionClosedEvent {
		consumer_id: "d-1".to_string(),
		reason: reason.map(str::to_string),
	}
}

#[test]
fn records_carry_the_connection_of_their_stream() {
	// Consumer ids repeat across streams, so without the connection an acknowledge names no consumer.
	let (reader, _) = reader();
	let layout = layout_of(&[("token", TypeSpec::bare(ValueType::Utf8))]);
	let rows = rows_of(&layout, vec![vec![("token", Value::Utf8("t1".to_string()))]]);
	let result_set = ResultSet::new(&layout, rows).expect("a utf8 column forms a result set");

	let records = reader.records(DurableSubscriptionRecordsEvent {
		consumer_id: "d-1".to_string(),
		rbcf: encode_result_sets(&[result_set], &EncodeOptions::default()).unwrap(),
	});

	assert_eq!(records.decode_error, None);
	assert_eq!(records.connection_id(), Some("connection-7"));
	assert_eq!(records.durable_consumer_id, "d-1");
	assert_eq!(records.tokens(), ["t1"]);
}

#[test]
fn corrupt_rbcf_reaches_the_consumer_as_a_decode_error() {
	// A swallowed decode failure would look like an empty batch and stall the consumer silently.
	let (reader, _) = reader();

	let records = reader.records(DurableSubscriptionRecordsEvent {
		consumer_id: "d-1".to_string(),
		rbcf: vec![0xff, 0x00, 0x01],
	});

	assert!(records.decode_error.is_some());
	assert!(records.is_empty());
}

#[test]
fn a_close_reason_is_kept_and_a_close_without_one_keeps_none() {
	// The reason tells a server close from a cancel, so it must be exactly what the server sent.
	let (with_reason, kept) = reader();
	let sent = Diagnostic {
		code: "DSUBS_005".to_string(),
		message: "dropped".to_string(),
		..Default::default()
	};
	with_reason.close(closed(Some(&to_string(&WithSources {
		value: sent.clone(),
	})
	.unwrap())));
	assert_eq!(kept.get(), Some(&sent));

	let (without_reason, kept) = reader();
	without_reason.close(closed(None));
	assert!(kept.get().is_none());
}

#[test]
fn an_undecodable_close_reason_is_reported_and_never_dropped() {
	// Dropping it would turn a server close into a silent end that looks like a cancel.
	let (reader, kept) = reader();

	reader.close(closed(Some("not json")));

	assert_eq!(kept.get().map(|reason| reason.code.as_str()), Some("DECODE"));
}
