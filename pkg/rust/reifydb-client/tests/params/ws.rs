// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use std::sync::Arc;

use reifydb_client::{Value, ValueType, WireFormat, WsClient};
use tokio::runtime::Runtime;

use super::{assert_echoed, list_of_records, named, named_as, option, ordinal};
use crate::common::{cleanup_server, create_server_instance, start_server_and_get_ws_port};

fn run<F, Fut>(test_fn: F)
where
	F: FnOnce(WsClient) -> Fut,
	Fut: std::future::Future<Output = ()>,
{
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Frames).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();
		test_fn(client).await;
	});

	cleanup_server(Some(server));
}

#[test]
fn a_present_int32_param_echoes_as_int32() {
	run(|client| async move {
		let frames = client.query("MAP { v: $1 }", Some(ordinal(Value::Int32(5)))).await.unwrap();
		assert_echoed(&frames, ValueType::Int32, Value::Int32(5));

		let frames = client.query("MAP { v: $v }", Some(named(Value::Int32(5)))).await.unwrap();
		assert_echoed(&frames, ValueType::Int32, Value::Int32(5));
		client.close().await.unwrap();
	});
}

#[test]
fn a_none_of_int32_param_echoes_as_a_none_of_int32() {
	run(|client| async move {
		let none = Value::none_of(ValueType::Int32);
		let frames = client.query("MAP { v: $1 }", Some(ordinal(none.clone()))).await.unwrap();
		assert_echoed(&frames, option(ValueType::Int32), none.clone());

		let frames = client.query("MAP { v: $v }", Some(named(none.clone()))).await.unwrap();
		assert_echoed(&frames, option(ValueType::Int32), none);
		client.close().await.unwrap();
	});
}

#[test]
fn a_none_of_option_int32_param_echoes_as_a_none_of_int32() {
	// The wire carries the two-layer type Option(Option(Int32)), and the server decodes it into
	// a none of Option(Int32); the engine then folds the outer none into the column, so the
	// echoed column is a single-layer Option(Int32) holding a none of Int32.
	run(|client| async move {
		let none = Value::none_of(option(ValueType::Int32));
		let frames = client.query("MAP { v: $1 }", Some(ordinal(none.clone()))).await.unwrap();
		assert_echoed(&frames, option(ValueType::Int32), Value::none_of(ValueType::Int32));

		let frames = client.query("MAP { v: $v }", Some(named(none))).await.unwrap();
		assert_echoed(&frames, option(ValueType::Int32), Value::none_of(ValueType::Int32));
		client.close().await.unwrap();
	});
}

fn regions() -> Value {
	list_of_records(vec![
		vec![("id", Value::Utf8("us".to_string())), ("label", Value::Utf8("US".to_string()))],
		vec![("id", Value::Utf8("eu".to_string())), ("label", Value::Utf8("EU".to_string()))],
	])
}

fn regions_type() -> ValueType {
	ValueType::List(Box::new(ValueType::Record(vec![
		("id".to_string(), ValueType::Utf8),
		("label".to_string(), ValueType::Utf8),
	])))
}

#[test]
fn a_list_of_records_param_echoes_as_list_of_records() {
	run(|client| async move {
		let frames = client.query("MAP { v: $v }", Some(named_as("v", regions()))).await.unwrap();
		assert_echoed(&frames, regions_type(), regions());
		client.close().await.unwrap();
	});
}

#[test]
fn an_ordinal_list_of_records_param_echoes_as_list_of_records() {
	run(|client| async move {
		let frames = client.query("MAP { v: $1 }", Some(ordinal(regions()))).await.unwrap();
		assert_echoed(&frames, regions_type(), regions());
		client.close().await.unwrap();
	});
}

#[test]
fn a_list_of_records_param_inserts_one_row_per_element() {
	run(|client| async move {
		client.admin(
			"CREATE NAMESPACE test; CREATE TABLE test::monitor_regions { id: utf8, label: utf8 }",
			None,
		)
		.await
		.unwrap();

		client.command("INSERT test::monitor_regions $regions", Some(named_as("regions", regions())))
			.await
			.unwrap();

		let frames = client.query("FROM test::monitor_regions", None).await.unwrap();
		assert_eq!(frames.len(), 1, "expected one frame, got {}", frames.len());
		let id_col = frame_column(&frames[0], "id").expect("the id column reads").unwrap();
		let label_col = frame_column(&frames[0], "label").expect("the label column reads").unwrap();
		assert_eq!(id_col.len(), 2, "expected one row per list element");

		let mut rows: Vec<(Value, Value)> =
			(0..id_col.len()).map(|i| (id_col.get_value(i), label_col.get_value(i))).collect();
		rows.sort_by_key(|(id, _)| id.to_string());
		assert_eq!(
			rows,
			vec![
				(Value::Utf8("eu".to_string()), Value::Utf8("EU".to_string())),
				(Value::Utf8("us".to_string()), Value::Utf8("US".to_string())),
			]
		);
		client.close().await.unwrap();
	});
}

#[test]
fn an_ordinal_list_of_records_param_inserts_one_row_per_element() {
	run(|client| async move {
		client.admin(
			"CREATE NAMESPACE test; CREATE TABLE test::monitor_regions { id: utf8, label: utf8 }",
			None,
		)
		.await
		.unwrap();

		client.command("INSERT test::monitor_regions $1", Some(ordinal(regions()))).await.unwrap();

		let frames = client.query("FROM test::monitor_regions", None).await.unwrap();
		assert_eq!(frames.len(), 1, "expected one frame, got {}", frames.len());
		let id_col = frame_column(&frames[0], "id").expect("the id column reads").unwrap();
		let label_col = frame_column(&frames[0], "label").expect("the label column reads").unwrap();
		assert_eq!(id_col.len(), 2, "expected one row per list element");

		let mut rows: Vec<(Value, Value)> =
			(0..id_col.len()).map(|i| (id_col.get_value(i), label_col.get_value(i))).collect();
		rows.sort_by_key(|(id, _)| id.to_string());
		assert_eq!(
			rows,
			vec![
				(Value::Utf8("eu".to_string()), Value::Utf8("EU".to_string())),
				(Value::Utf8("us".to_string()), Value::Utf8("US".to_string())),
			]
		);
		client.close().await.unwrap();
	});
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
