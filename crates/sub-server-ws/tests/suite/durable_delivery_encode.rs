// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_sub_server::format::WireFormat;
use reifydb_sub_server_ws::{
	durable_subscription::delivery::WsDurableDelivery, ephemeral_subscription::registry::PushMessage,
};
use reifydb_subscription::delivery::{DurableConsumerId, DurableDelivery, DurableSubscriptionDelivery};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};
use serde_json::json;
use tokio::sync::mpsc::unbounded_channel;

const CONSUMER: DurableConsumerId = DurableConsumerId(7);

fn records() -> (Arc<RowLayout>, Vec<Row>) {
	// Two claimed rows in the shape the loop hands over: token, item, then a declared column.
	let layout = RowLayout::overlay([
		("token".to_string(), FieldType::from(ValueType::Utf8)),
		("item".to_string(), FieldType::from(ValueType::Uint64)),
		("id".to_string(), FieldType::from(ValueType::Int32)),
	])
	.unwrap();
	let rows = [("qt1:9:0:1:1:c1", 1, 10), ("qt1:9:0:2:1:c1", 2, 20)]
		.into_iter()
		.map(|(token, item, id)| {
			let values = [Value::Utf8(token.to_string()), Value::Uint64(item), Value::Int32(id)];
			Row::new(Default::default(), values.into_iter().collect())
		})
		.collect();
	(Arc::new(layout), rows)
}

fn pushed(format: WireFormat) -> PushMessage {
	let (push_tx, mut push_rx) = unbounded_channel();
	let delivery = WsDurableDelivery::new(push_tx, format);

	let (layout, rows) = records();
	assert_eq!(delivery.deliver_records(CONSUMER, layout, rows), DurableDelivery::Delivered);

	push_rx.try_recv().expect("delivered records must reach the socket channel")
}

#[test]
fn results_records_go_out_as_a_text_push_with_the_results_content_type() {
	// The default format: the client reads the consumer id to route the batch, the content type to decode it.
	let PushMessage::DurableRecordsJson {
		payload,
	} = pushed(WireFormat::Results)
	else {
		panic!("results records must be a json push");
	};

	assert_eq!(payload.consumer_id, "d-7");
	assert_eq!(payload.content_type, "application/vnd.reifydb.results");
	let result_sets = payload.body["results"].as_array().expect("the body holds a results array");
	assert_eq!(result_sets.len(), 1, "one batch is one result set");
	let names: Vec<&str> = result_sets[0]["columns"]
		.as_array()
		.unwrap()
		.iter()
		.map(|column| column["name"].as_str().unwrap())
		.collect();
	assert_eq!(names, ["token", "item", "id"]);
}

#[test]
fn json_records_go_out_as_row_objects() {
	// The json format must be the body a queue claim answers with, otherwise a client needs two decoders.
	let PushMessage::DurableRecordsJson {
		payload,
	} = pushed(WireFormat::Json)
	else {
		panic!("json records must be a json push");
	};

	assert_eq!(payload.consumer_id, "d-7");
	assert_eq!(payload.content_type, "application/vnd.reifydb.json");
	assert_eq!(
		payload.body,
		json!([{
			"types": {"token": {"id": "Utf8"}, "item": {"id": "Uint64"}, "id": {"id": "Int32"}},
			"rows": [
				{"token": "qt1:9:0:1:1:c1", "item": "1", "id": "10"},
				{"token": "qt1:9:0:2:1:c1", "item": "2", "id": "20"}
			]
		}])
	);
}

#[test]
fn rbcf_records_go_out_in_a_records_envelope_that_names_the_consumer() {
	// The kind byte is how the client tells records from a query response or an ephemeral change.
	let PushMessage::DurableRecordsRbcf {
		envelope,
	} = pushed(WireFormat::Rbcf)
	else {
		panic!("rbcf records must be a binary push");
	};

	assert_eq!(envelope[0], 0x02, "the envelope kind must be Records");
	let id_len = u32::from_le_bytes(envelope[1..5].try_into().unwrap()) as usize;
	assert_eq!(&envelope[5..5 + id_len], b"d-7", "the id slot carries the consumer id");
	let meta_len = u32::from_le_bytes(envelope[5 + id_len..9 + id_len].try_into().unwrap()) as usize;
	assert_eq!(meta_len, 0, "records carry no meta");
	assert!(envelope.len() > 9 + id_len, "the rbcf body follows the header");
}

#[test]
fn a_closed_channel_reports_a_disconnect() {
	// The loop stops on this answer; "delivered" into a dead socket would keep it leasing batches.
	for format in [WireFormat::Results, WireFormat::Json, WireFormat::Rbcf] {
		let (push_tx, push_rx) = unbounded_channel();
		drop(push_rx);
		let delivery = WsDurableDelivery::new(push_tx, format);

		let (layout, rows) = records();
		assert_eq!(
			delivery.deliver_records(CONSUMER, layout, rows),
			DurableDelivery::Disconnected,
			"{format:?}"
		);
		assert_eq!(delivery.deliver_closed(CONSUMER, None), DurableDelivery::Disconnected, "{format:?}");
	}
}

#[test]
fn a_close_goes_out_as_a_text_push_for_every_format() {
	// A binary consumer still gets its close as text, as an ephemeral subscription does.
	for format in [WireFormat::Results, WireFormat::Json, WireFormat::Rbcf] {
		let (push_tx, mut push_rx) = unbounded_channel();
		let delivery = WsDurableDelivery::new(push_tx, format);

		assert_eq!(delivery.deliver_closed(CONSUMER, None), DurableDelivery::Delivered);

		let PushMessage::DurableSubscriptionClosed {
			consumer_id,
			reason,
		} = push_rx.try_recv().unwrap()
		else {
			panic!("{format:?}: a close must be the closed push");
		};
		assert_eq!(consumer_id, "d-7");
		assert!(reason.is_none());
	}
}
