// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fs, path::Path};

use reifydb_codec::row::shape::{RowShape, RowShapeField};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use crate::store::{
	authentication::shape::authentication::SHAPE as AUTHENTICATION_SHAPE,
	authentication_method::shape::authentication_method::SHAPE as AUTHENTICATION_METHOD_SHAPE,
	binding::shape::{binding::SHAPE as BINDING_SHAPE, binding_namespace::SHAPE as BINDING_NAMESPACE_SHAPE},
	column::shape::{column::SHAPE as COLUMN_SHAPE, object_column::SHAPE as OBJECT_COLUMN_SHAPE},
	column_block::shape::column_block::SHAPE as COLUMN_BLOCK_SHAPE,
	column_property::shape::column_property::SHAPE as COLUMN_PROPERTY_SHAPE,
	config::shape::config::SHAPE as CONFIG_SHAPE,
	dictionary::shape::{
		dictionary::SHAPE as DICTIONARY_SHAPE, dictionary_namespace::SHAPE as DICTIONARY_NAMESPACE_SHAPE,
	},
	durable_subscription::shape::{
		durable_subscription::SHAPE as DURABLE_SUBSCRIPTION_SHAPE,
		durable_subscription_namespace::SHAPE as DURABLE_SUBSCRIPTION_NAMESPACE_SHAPE,
	},
	flow::shape::{flow::SHAPE as FLOW_SHAPE, flow_namespace::SHAPE as FLOW_NAMESPACE_SHAPE},
	flow_edge::shape::{flow_edge::SHAPE as FLOW_EDGE_SHAPE, flow_edge_by_flow::SHAPE as FLOW_EDGE_BY_FLOW_SHAPE},
	granted_role::shape::granted_role::SHAPE as GRANTED_ROLE_SHAPE,
	handler::shape::{handler::SHAPE as HANDLER_SHAPE, handler_namespace::SHAPE as HANDLER_NAMESPACE_SHAPE},
	identity::shape::identity::SHAPE as IDENTITY_SHAPE,
	identity_attribute::shape::identity_attribute::SHAPE as IDENTITY_ATTRIBUTE_SHAPE,
	identity_attribute_value::shape::identity_attribute_value::SHAPE as IDENTITY_ATTRIBUTE_VALUE_SHAPE,
	migration::shape::{migration::SHAPE as MIGRATION_SHAPE, migration_event::SHAPE as MIGRATION_EVENT_SHAPE},
	namespace::shape::namespace::SHAPE as NAMESPACE_SHAPE,
	operator::shape::{operator::SHAPE as OPERATOR_SHAPE, operator_by_flow::SHAPE as OPERATOR_BY_FLOW_SHAPE},
	policy::shape::{policy::SHAPE as POLICY_SHAPE, policy_op::SHAPE as POLICY_OP_SHAPE},
	primary_key::shape::primary_key::SHAPE as PRIMARY_KEY_SHAPE,
	procedure::shape::{
		namespace_procedure::SHAPE as NAMESPACE_PROCEDURE_SHAPE, procedure::SHAPE as PROCEDURE_SHAPE,
		procedure_param::SHAPE as PROCEDURE_PARAM_SHAPE,
	},
	queue::shape::{queue::SHAPE as QUEUE_SHAPE, queue_namespace::SHAPE as QUEUE_NAMESPACE_SHAPE},
	relationship::shape::relationship::SHAPE as RELATIONSHIP_SHAPE,
	ringbuffer::shape::{
		ringbuffer::SHAPE as RINGBUFFER_SHAPE, ringbuffer_namespace::SHAPE as RINGBUFFER_NAMESPACE_SHAPE,
	},
	role::shape::role::SHAPE as ROLE_SHAPE,
	row_settings::shape::row_settings::SHAPE as ROW_SETTINGS_SHAPE,
	row_shape::shape::shape_field::SHAPE as SHAPE_FIELD_SHAPE,
	series::shape::{series::SHAPE as SERIES_SHAPE, series_namespace::SHAPE as SERIES_NAMESPACE_SHAPE},
	sink::shape::{sink::SHAPE as SINK_SHAPE, sink_namespace::SHAPE as SINK_NAMESPACE_SHAPE},
	source::shape::{source::SHAPE as SOURCE_SHAPE, source_namespace::SHAPE as SOURCE_NAMESPACE_SHAPE},
	sumtype::shape::{sumtype::SHAPE as SUMTYPE_SHAPE, sumtype_namespace::SHAPE as SUMTYPE_NAMESPACE_SHAPE},
	table::shape::{table::SHAPE as TABLE_SHAPE, table_namespace::SHAPE as TABLE_NAMESPACE_SHAPE},
	test::shape::{test::SHAPE as TEST_SHAPE, test_namespace::SHAPE as TEST_NAMESPACE_SHAPE},
	token::shape::{token::SHAPE as TOKEN_SHAPE, token_by_value::SHAPE as TOKEN_BY_VALUE_SHAPE},
	view::shape::{
		view::SHAPE as VIEW_SHAPE, view_namespace::SHAPE as VIEW_NAMESPACE_SHAPE,
		view_queue::SHAPE as VIEW_QUEUE_SHAPE, view_ringbuffer::SHAPE as VIEW_RINGBUFFER_SHAPE,
	},
	windowed_view_group::shape::{
		windowed_view_group::SHAPE as WINDOWED_VIEW_GROUP_SHAPE,
		windowed_view_group_namespace::SHAPE as WINDOWED_VIEW_GROUP_NAMESPACE_SHAPE,
	},
};

type Pin = (&'static str, &'static RowShape, Vec<RowShapeField>);

fn field(name: &str, value_type: ValueType, offset: u32, size: u32) -> RowShapeField {
	RowShapeField {
		name: name.to_string(),
		constraint: TypeConstraint::of(value_type),
		offset,
		size,
	}
}

fn shapes_declared_on_disk() -> usize {
	let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/store");
	let mod_rs = fs::read_to_string(root.join("mod.rs")).unwrap();
	mod_rs.lines()
		.filter_map(|line| {
			let line = line.trim();
			line.strip_prefix("pub mod ").or_else(|| line.strip_prefix("pub(crate) mod "))
		})
		.filter_map(|line| line.strip_suffix(';'))
		.filter_map(|module| {
			let folder = root.join(module);
			fs::read_to_string(folder.join("shape.rs"))
				.or_else(|_| fs::read_to_string(folder.join("shape/mod.rs")))
				.ok()
		})
		.map(|source| source.matches("static SHAPE").count() + macro_authored_shapes(&source))
		.sum()
}

fn macro_authored_shapes(source: &str) -> usize {
	source.lines()
		.filter_map(|line| {
			let line = line.trim();
			line.strip_prefix("pub ").or_else(|| line.strip_prefix("pub(crate) "))
		})
		.filter(|rest| {
			let mut parts = rest.split_whitespace();
			let (Some(name), Some("{"), None) = (parts.next(), parts.next(), parts.next()) else {
				return false;
			};
			name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
		})
		.count()
}

fn pinned() -> Vec<Pin> {
	vec![
		(
			"authentication::authentication",
			&*AUTHENTICATION_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("identity", ValueType::IdentityId, 9, 16),
				field("method", ValueType::Utf8, 25, 8),
				field("properties", ValueType::Utf8, 33, 8),
			],
		),
		(
			"authentication_method::authentication_method",
			&*AUTHENTICATION_METHOD_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("name", ValueType::Utf8, 9, 8),
				field("ttl", ValueType::Duration, 17, 16),
				field("promote_guest", ValueType::Bool, 33, 1),
				field("properties", ValueType::Utf8, 34, 8),
			],
		),
		(
			"binding::binding",
			&*BINDING_SHAPE,
			vec![
				field("id", ValueType::Uint64, 2, 8),
				field("namespace", ValueType::Uint64, 10, 8),
				field("name", ValueType::Utf8, 18, 8),
				field("procedure_id", ValueType::Uint64, 26, 8),
				field("protocol", ValueType::Utf8, 34, 8),
				field("http_method", ValueType::Utf8, 42, 8),
				field("http_path", ValueType::Utf8, 50, 8),
				field("rpc_name", ValueType::Utf8, 58, 8),
				field("format", ValueType::Utf8, 66, 8),
			],
		),
		(
			"binding::binding_namespace",
			&*BINDING_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"column_property::column_property",
			&*COLUMN_PROPERTY_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("column", ValueType::Uint64, 9, 8),
				field("policy", ValueType::Uint8, 17, 1),
				field("value", ValueType::Uint8, 18, 1),
			],
		),
		(
			"column::column",
			&*COLUMN_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("object", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("value_type", ValueType::Blob, 25, 8),
				field("index", ValueType::Uint8, 33, 1),
				field("auto_increment", ValueType::Bool, 34, 1),
				field("constraint", ValueType::Blob, 35, 8),
				field("dictionary_id", ValueType::Uint64, 43, 8),
			],
		),
		(
			"column::object_column",
			&*OBJECT_COLUMN_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("name", ValueType::Utf8, 9, 8),
				field("index", ValueType::Uint8, 17, 1),
			],
		),
		(
			"column_block::column_block",
			&*COLUMN_BLOCK_SHAPE,
			vec![
				field("id", ValueType::Uint64, 2, 8),
				field("namespace", ValueType::Uint64, 10, 8),
				field("kind", ValueType::Uint8, 18, 1),
				field("source_id", ValueType::Uint64, 19, 8),
				field("source_durability", ValueType::Uint8, 27, 1),
				field("start", ValueType::Uint64, 28, 8),
				field("end", ValueType::Uint64, 36, 8),
				field("partition", ValueType::Blob, 44, 8),
				field("row_count", ValueType::Uint64, 52, 8),
				field("partition_values", ValueType::Blob, 60, 8),
				field("newest_time", ValueType::DateTime, 68, 8),
				field("stats", ValueType::Blob, 76, 8),
			],
		),
		("config::config", &*CONFIG_SHAPE, vec![field("value", ValueType::Any, 1, 8)]),
		(
			"dictionary::dictionary",
			&*DICTIONARY_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("value_type", ValueType::Blob, 25, 8),
				field("id_type", ValueType::Blob, 33, 8),
			],
		),
		(
			"dictionary::dictionary_namespace",
			&*DICTIONARY_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"flow_edge::flow_edge",
			&*FLOW_EDGE_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("flow", ValueType::Uint64, 9, 8),
				field("source", ValueType::Uint64, 17, 8),
				field("target", ValueType::Uint64, 25, 8),
			],
		),
		(
			"flow_edge::flow_edge_by_flow",
			&*FLOW_EDGE_BY_FLOW_SHAPE,
			vec![field("flow", ValueType::Uint64, 1, 8), field("id", ValueType::Uint64, 9, 8)],
		),
		(
			"flow::flow",
			&*FLOW_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("status", ValueType::Uint8, 25, 1),
				field("reason", ValueType::Utf8, 26, 8),
			],
		),
		(
			"flow::flow_namespace",
			&*FLOW_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"granted_role::granted_role",
			&*GRANTED_ROLE_SHAPE,
			vec![
				field("identity", ValueType::IdentityId, 1, 16),
				field("role_id", ValueType::Uint64, 17, 8),
			],
		),
		(
			"handler::handler",
			&*HANDLER_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("on_sumtype_id", ValueType::Uint64, 25, 8),
				field("on_variant_tag", ValueType::Uint8, 33, 1),
				field("body_source", ValueType::Utf8, 34, 8),
			],
		),
		(
			"handler::handler_namespace",
			&*HANDLER_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"identity_attribute::identity_attribute",
			&*IDENTITY_ATTRIBUTE_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("name", ValueType::Utf8, 9, 8),
				field("value_type", ValueType::Blob, 17, 8),
			],
		),
		(
			"identity_attribute_value::identity_attribute_value",
			&*IDENTITY_ATTRIBUTE_VALUE_SHAPE,
			vec![
				field("identity", ValueType::IdentityId, 1, 16),
				field("attribute", ValueType::Uint64, 17, 8),
				field("value", ValueType::Blob, 25, 8),
			],
		),
		(
			"identity::identity",
			&*IDENTITY_SHAPE,
			vec![
				field("identity", ValueType::IdentityId, 1, 16),
				field("name", ValueType::Utf8, 17, 8),
				field("enabled", ValueType::Bool, 25, 1),
				field("kind", ValueType::Uint8, 26, 1),
			],
		),
		(
			"migration::migration",
			&*MIGRATION_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("name", ValueType::Utf8, 9, 8),
				field("body", ValueType::Utf8, 17, 8),
				field("rollback_body", ValueType::Utf8, 25, 8),
				field("hash", ValueType::Uint128, 33, 16),
			],
		),
		(
			"migration::migration_event",
			&*MIGRATION_EVENT_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("migration_id", ValueType::Uint64, 9, 8),
				field("action", ValueType::Uint8, 17, 1),
			],
		),
		(
			"namespace::namespace",
			&*NAMESPACE_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("name", ValueType::Utf8, 9, 8),
				field("parent_id", ValueType::Uint64, 17, 8),
				field("grpc", ValueType::Utf8, 25, 8),
				field("local_name", ValueType::Utf8, 33, 8),
				field("token", ValueType::Utf8, 41, 8),
			],
		),
		(
			"operator::operator",
			&*OPERATOR_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("flow", ValueType::Uint64, 9, 8),
				field("type", ValueType::Uint8, 17, 1),
				field("data", ValueType::Blob, 18, 8),
			],
		),
		(
			"operator::operator_by_flow",
			&*OPERATOR_BY_FLOW_SHAPE,
			vec![field("flow", ValueType::Uint64, 1, 8), field("id", ValueType::Uint64, 9, 8)],
		),
		(
			"policy::policy",
			&*POLICY_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("name", ValueType::Utf8, 9, 8),
				field("target_type", ValueType::Utf8, 17, 8),
				field("target_namespace", ValueType::Utf8, 25, 8),
				field("target_object", ValueType::Utf8, 33, 8),
				field("enabled", ValueType::Bool, 41, 1),
			],
		),
		(
			"policy::policy_op",
			&*POLICY_OP_SHAPE,
			vec![
				field("policy_id", ValueType::Uint64, 1, 8),
				field("operation", ValueType::Utf8, 9, 8),
				field("body_source", ValueType::Utf8, 17, 8),
			],
		),
		(
			"primary_key::primary_key",
			&*PRIMARY_KEY_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("source", ValueType::Uint64, 9, 8),
				field("column_ids", ValueType::Blob, 17, 8),
			],
		),
		(
			"procedure::procedure",
			&*PROCEDURE_SHAPE,
			vec![
				field("id", ValueType::Uint64, 2, 8),
				field("namespace", ValueType::Uint64, 10, 8),
				field("name", ValueType::Utf8, 18, 8),
				field("variant", ValueType::Uint8, 26, 1),
				field("body", ValueType::Utf8, 27, 8),
				field("trigger_kind", ValueType::Uint8, 35, 1),
				field("trigger_variant_sumtype", ValueType::Uint64, 36, 8),
				field("trigger_variant_index", ValueType::Uint16, 44, 2),
				field("return_type", ValueType::Utf8, 46, 8),
				field("run_as", ValueType::Uint8, 54, 1),
			],
		),
		(
			"procedure::namespace_procedure",
			&*NAMESPACE_PROCEDURE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"procedure::procedure_param",
			&*PROCEDURE_PARAM_SHAPE,
			vec![
				field("procedure_id", ValueType::Uint64, 1, 8),
				field("index", ValueType::Uint16, 9, 2),
				field("name", ValueType::Utf8, 11, 8),
				field("type_constraint", ValueType::Utf8, 19, 8),
			],
		),
		(
			"queue::queue",
			&*QUEUE_SHAPE,
			vec![
				field("id", ValueType::Uint64, 2, 8),
				field("namespace", ValueType::Uint64, 10, 8),
				field("name", ValueType::Utf8, 18, 8),
				field("partition_by", ValueType::Utf8, 26, 8),
				field("ordered_by", ValueType::Utf8, 34, 8),
				field("done_ttl", ValueType::Duration, 42, 16),
				field("retry_attempts", ValueType::Uint32, 58, 4),
				field("retry_backoff", ValueType::Duration, 62, 16),
				field("deduplicate_by", ValueType::Utf8, 78, 8),
				field("deduplicate_ttl", ValueType::Duration, 86, 16),
				field("dispatch", ValueType::Uint8, 102, 1),
				field("ts", ValueType::Utf8, 103, 8),
				field("time_domain", ValueType::Uint8, 111, 1),
				field("row_shape", ValueType::Uint32, 112, 4),
			],
		),
		(
			"queue::queue_namespace",
			&*QUEUE_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"relationship::relationship",
			&*RELATIONSHIP_SHAPE,
			vec![
				field("id", ValueType::Uint64, 2, 8),
				field("namespace_id", ValueType::Uint64, 10, 8),
				field("name", ValueType::Utf8, 18, 8),
				field("source_table_id", ValueType::Uint64, 26, 8),
				field("source_table_durability", ValueType::Uint8, 34, 1),
				field("source_column_id", ValueType::Uint64, 35, 8),
				field("target_table_id", ValueType::Uint64, 43, 8),
				field("target_table_durability", ValueType::Uint8, 51, 1),
				field("target_column_id", ValueType::Uint64, 52, 8),
				field("junction_table_id", ValueType::Uint64, 60, 8),
				field("junction_table_durability", ValueType::Uint8, 68, 1),
				field("junction_source_column_id", ValueType::Uint64, 69, 8),
				field("junction_target_column_id", ValueType::Uint64, 77, 8),
				field("cardinality", ValueType::Uint8, 85, 1),
			],
		),
		(
			"ringbuffer::ringbuffer",
			&*RINGBUFFER_SHAPE,
			vec![
				field("id", ValueType::Uint64, 2, 8),
				field("namespace", ValueType::Uint64, 10, 8),
				field("name", ValueType::Utf8, 18, 8),
				field("capacity", ValueType::Uint64, 26, 8),
				field("primary_key", ValueType::Uint64, 34, 8),
				field("partition_by", ValueType::Utf8, 42, 8),
				field("ts", ValueType::Utf8, 50, 8),
				field("time_domain", ValueType::Uint8, 58, 1),
				field("row_shape", ValueType::Uint32, 59, 4),
			],
		),
		(
			"ringbuffer::ringbuffer_namespace",
			&*RINGBUFFER_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"role::role",
			&*ROLE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"row_settings::row_settings",
			&*ROW_SETTINGS_SHAPE,
			vec![field("duration", ValueType::Duration, 1, 16)],
		),
		(
			"row_shape::shape_field",
			&*SHAPE_FIELD_SHAPE,
			vec![
				field("name", ValueType::Utf8, 1, 8),
				field("type_constraint", ValueType::Blob, 9, 8),
				field("offset", ValueType::Uint32, 17, 4),
				field("size", ValueType::Uint32, 21, 4),
			],
		),
		(
			"series::series",
			&*SERIES_SHAPE,
			vec![
				field("id", ValueType::Uint64, 2, 8),
				field("namespace", ValueType::Uint64, 10, 8),
				field("name", ValueType::Utf8, 18, 8),
				field("tag", ValueType::Uint64, 26, 8),
				field("key_column", ValueType::Utf8, 34, 8),
				field("key_kind", ValueType::Uint8, 42, 1),
				field("precision", ValueType::Uint8, 43, 1),
				field("primary_key", ValueType::Uint64, 44, 8),
				field("partition_by", ValueType::Utf8, 52, 8),
				field("ts", ValueType::Utf8, 60, 8),
				field("time_domain", ValueType::Uint8, 68, 1),
				field("encoding_name", ValueType::Utf8, 69, 8),
				field("encoding_config", ValueType::Blob, 77, 8),
				field("row_shape", ValueType::Uint32, 85, 4),
			],
		),
		(
			"series::series_namespace",
			&*SERIES_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"sink::sink",
			&*SINK_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("source_namespace", ValueType::Uint64, 25, 8),
				field("source_name", ValueType::Utf8, 33, 8),
				field("connector", ValueType::Utf8, 41, 8),
				field("config", ValueType::Utf8, 49, 8),
			],
		),
		(
			"sink::sink_namespace",
			&*SINK_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"source::source",
			&*SOURCE_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("connector", ValueType::Utf8, 25, 8),
				field("config", ValueType::Utf8, 33, 8),
				field("target_namespace", ValueType::Uint64, 41, 8),
				field("target_name", ValueType::Utf8, 49, 8),
			],
		),
		(
			"source::source_namespace",
			&*SOURCE_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"sumtype::sumtype",
			&*SUMTYPE_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("variants_json", ValueType::Utf8, 25, 8),
				field("kind", ValueType::Uint8, 33, 1),
			],
		),
		(
			"sumtype::sumtype_namespace",
			&*SUMTYPE_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"table::table",
			&*TABLE_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("primary_key", ValueType::Uint64, 25, 8),
				field("partition_by", ValueType::Utf8, 33, 8),
				field("ts", ValueType::Utf8, 41, 8),
				field("time_domain", ValueType::Uint8, 49, 1),
				field("row_shape", ValueType::Uint32, 50, 4),
			],
		),
		(
			"table::table_namespace",
			&*TABLE_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"test::test",
			&*TEST_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("cases", ValueType::Utf8, 25, 8),
				field("body", ValueType::Utf8, 33, 8),
			],
		),
		(
			"test::test_namespace",
			&*TEST_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"token::token",
			&*TOKEN_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("token", ValueType::Utf8, 9, 8),
				field("identity", ValueType::IdentityId, 17, 16),
				field("expires_at", ValueType::DateTime, 33, 8),
				field("created_at", ValueType::DateTime, 41, 8),
				field("kind", ValueType::Uint8, 49, 1),
			],
		),
		("token::token_by_value", &*TOKEN_BY_VALUE_SHAPE, vec![field("id", ValueType::Uint64, 1, 8)]),
		(
			"view::view",
			&*VIEW_SHAPE,
			vec![
				field("id", ValueType::Uint64, 2, 8),
				field("namespace", ValueType::Uint64, 10, 8),
				field("name", ValueType::Utf8, 18, 8),
				field("kind", ValueType::Uint8, 26, 1),
				field("primary_key", ValueType::Uint64, 27, 8),
				field("storage_kind", ValueType::Uint8, 35, 1),
				field("key_column", ValueType::Utf8, 36, 8),
				field("key_kind", ValueType::Uint8, 44, 1),
				field("precision", ValueType::Uint8, 45, 1),
				field("tag_id", ValueType::Uint64, 46, 8),
				field("partition_by", ValueType::Utf8, 54, 8),
				field("sort", ValueType::Utf8, 62, 8),
				field("row_shape", ValueType::Uint32, 70, 4),
			],
		),
		(
			"view::view_namespace",
			&*VIEW_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		("view::view_ringbuffer", &*VIEW_RINGBUFFER_SHAPE, vec![field("capacity", ValueType::Uint64, 1, 8)]),
		("view::view_queue", &*VIEW_QUEUE_SHAPE, vec![field("queue", ValueType::Uint64, 1, 8)]),
		(
			"windowed_view_group::windowed_view_group",
			&*WINDOWED_VIEW_GROUP_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("flow", ValueType::Uint64, 25, 8),
				field("members", ValueType::Blob, 33, 8),
			],
		),
		(
			"windowed_view_group::windowed_view_group_namespace",
			&*WINDOWED_VIEW_GROUP_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
		(
			"durable_subscription::durable_subscription",
			&*DURABLE_SUBSCRIPTION_SHAPE,
			vec![
				field("id", ValueType::Uint64, 1, 8),
				field("namespace", ValueType::Uint64, 9, 8),
				field("name", ValueType::Utf8, 17, 8),
				field("owner", ValueType::IdentityId, 25, 16),
				field("view", ValueType::Uint64, 41, 8),
			],
		),
		(
			"durable_subscription::durable_subscription_namespace",
			&*DURABLE_SUBSCRIPTION_NAMESPACE_SHAPE,
			vec![field("id", ValueType::Uint64, 1, 8), field("name", ValueType::Utf8, 9, 8)],
		),
	]
}

#[test]
fn every_catalog_shape_matches_its_pinned_layout() {
	// a catalog row is read back by offset, so any drift in name, constraint, offset or size misreads every stored
	// row
	for (name, shape, fields) in pinned() {
		assert_eq!(
			shape.fields(),
			fields.as_slice(),
			"layout drifted for {name}: a shape rewrite must reproduce names, types, constraints, offsets and sizes exactly"
		);
	}
}

#[test]
fn the_pin_table_covers_every_catalog_shape() {
	assert_eq!(
		pinned().len(),
		shapes_declared_on_disk(),
		"a catalog shape was added or removed without updating the pin table, so the rewrite guard no longer covers it"
	);
}

#[test]
fn structurally_identical_shapes_share_one_layout() {
	// a smaller group means one index shape drifted away from its identical siblings
	let id_name: Vec<&str> =
		pinned().iter().filter(|(_, shape, _)| **shape == *BINDING_NAMESPACE_SHAPE).map(|(n, ..)| *n).collect();
	assert_eq!(id_name.len(), 17, "the id/name index shapes must stay interchangeable by layout");

	let flow_id: Vec<&str> =
		pinned().iter().filter(|(_, shape, _)| **shape == *FLOW_EDGE_BY_FLOW_SHAPE).map(|(n, ..)| *n).collect();
	assert_eq!(flow_id.len(), 2, "the flow/id index shapes must stay interchangeable by layout");
}
