// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::index::SequenceId;

pub const NAMESPACE: SequenceId = SequenceId(1);
pub const SOURCE: SequenceId = SequenceId(2);
pub const COLUMN: SequenceId = SequenceId(3);
pub const COLUMN_PROPERTY: SequenceId = SequenceId(4);
pub const FLOW: SequenceId = SequenceId(5);
pub const OPERATOR: SequenceId = SequenceId(6);
pub const FLOW_EDGE: SequenceId = SequenceId(7);
pub const PRIMARY_KEY: SequenceId = SequenceId(8);
pub const PROCEDURE: SequenceId = SequenceId(9);
pub const HANDLER: SequenceId = SequenceId(10);
pub const USER: SequenceId = SequenceId(11);
pub const ROLE: SequenceId = SequenceId(12);
pub const POLICY: SequenceId = SequenceId(13);
pub const MIGRATION: SequenceId = SequenceId(14);
pub const MIGRATION_EVENT: SequenceId = SequenceId(15);
pub const AUTHENTICATION: SequenceId = SequenceId(16);
pub const TEST: SequenceId = SequenceId(17);
pub const TOKEN: SequenceId = SequenceId(18);
pub const SOURCE_CONNECTOR: SequenceId = SequenceId(19);
pub const SINK_CONNECTOR: SequenceId = SequenceId(20);
pub const BINDING: SequenceId = SequenceId(21);
pub const COLUMN_BLOCK: SequenceId = SequenceId(22);
pub const IDENTITY_ATTRIBUTE: SequenceId = SequenceId(23);
pub const RELATIONSHIP: SequenceId = SequenceId(24);
pub const AUTHENTICATION_METHOD: SequenceId = SequenceId(25);
pub const WINDOWED_VIEW_GROUP: SequenceId = SequenceId(26);
pub const DURABLE_SUBSCRIPTION: SequenceId = SequenceId(27);
pub const ROW_SHAPE: SequenceId = SequenceId(28);

pub const ALL: [(SequenceId, &str); 28] = [
	(NAMESPACE, "namespace"),
	(SOURCE, "source"),
	(COLUMN, "column"),
	(COLUMN_PROPERTY, "column_property"),
	(FLOW, "flow"),
	(OPERATOR, "operator"),
	(FLOW_EDGE, "flow_edge"),
	(PRIMARY_KEY, "primary_key"),
	(PROCEDURE, "procedure"),
	(HANDLER, "handler"),
	(USER, "user"),
	(ROLE, "role"),
	(POLICY, "policy"),
	(MIGRATION, "migration"),
	(MIGRATION_EVENT, "migration_event"),
	(AUTHENTICATION, "authentication"),
	(TEST, "test"),
	(TOKEN, "token"),
	(SOURCE_CONNECTOR, "source_connector"),
	(SINK_CONNECTOR, "sink_connector"),
	(BINDING, "binding"),
	(COLUMN_BLOCK, "column_block"),
	(IDENTITY_ATTRIBUTE, "identity_attribute"),
	(RELATIONSHIP, "relationship"),
	(AUTHENTICATION_METHOD, "authentication_method"),
	(WINDOWED_VIEW_GROUP, "windowed_view_group"),
	(DURABLE_SUBSCRIPTION, "durable_subscription"),
	(ROW_SHAPE, "row_shape"),
];
