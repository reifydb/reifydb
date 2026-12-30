// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod sequences {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const VALUE: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 4] = [ID, NAMESPACE_ID, NAME, VALUE];
}

pub mod namespaces {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAME: ColumnId = ColumnId(2);
	pub const PARENT_ID: ColumnId = ColumnId(3);
	pub const LOCAL_NAME: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [ID, NAME, LOCAL_NAME, PARENT_ID];
}

pub mod tables;

pub mod views {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const KIND: ColumnId = ColumnId(4);
	pub const PRIMARY_KEY_ID: ColumnId = ColumnId(5);
	pub const STORAGE_KIND: ColumnId = ColumnId(6);

	pub const ALL: [ColumnId; 6] = [ID, NAMESPACE_ID, NAME, KIND, STORAGE_KIND, PRIMARY_KEY_ID];
}

pub mod flows {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const STATUS: ColumnId = ColumnId(4);
	pub const REASON: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [ID, NAMESPACE_ID, NAME, STATUS, REASON];
}

pub mod operators {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const FLOW_ID: ColumnId = ColumnId(2);
	pub const KIND: ColumnId = ColumnId(3);

	pub const ALL: [ColumnId; 3] = [ID, FLOW_ID, KIND];
}

pub mod flow_edges {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const FLOW_ID: ColumnId = ColumnId(2);
	pub const SOURCE_ID: ColumnId = ColumnId(3);
	pub const TARGET_ID: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [ID, FLOW_ID, SOURCE_ID, TARGET_ID];
}

#[allow(clippy::module_inception)]
pub mod columns {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const OBJECT_ID: ColumnId = ColumnId(2);
	pub const OBJECT_KIND: ColumnId = ColumnId(3);
	pub const NAME: ColumnId = ColumnId(4);
	pub const TYPE: ColumnId = ColumnId(5);
	pub const ORDINAL: ColumnId = ColumnId(6);
	pub const AUTO_INCREMENT: ColumnId = ColumnId(7);
	pub const DICTIONARY_ID: ColumnId = ColumnId(8);

	pub const ALL: [ColumnId; 8] = [ID, OBJECT_ID, OBJECT_KIND, NAME, TYPE, ORDINAL, AUTO_INCREMENT, DICTIONARY_ID];
}

pub mod enum_variants;

pub mod enums {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);

	pub const ALL: [ColumnId; 3] = [ID, NAMESPACE_ID, NAME];
}

pub mod event_variants;

pub mod events {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);

	pub const ALL: [ColumnId; 3] = [ID, NAMESPACE_ID, NAME];
}

pub mod procedures;

pub mod bindings;

pub mod functions;

pub mod generators;

pub mod series;

pub mod handlers {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const SUMTYPE_ID: ColumnId = ColumnId(4);
	pub const VARIANT_TAG: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [ID, NAMESPACE_ID, NAME, SUMTYPE_ID, VARIANT_TAG];
}

pub mod migrations {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const NAME: ColumnId = ColumnId(1);
	pub const ACTION: ColumnId = ColumnId(2);
	pub const BODY: ColumnId = ColumnId(3);
	pub const ROLLBACK_BODY: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [NAME, ACTION, BODY, ROLLBACK_BODY];
}

pub mod dictionaries {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const VALUE_TYPE: ColumnId = ColumnId(4);
	pub const ID_TYPE: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [ID, NAMESPACE_ID, NAME, VALUE_TYPE, ID_TYPE];
}

pub mod primary_keys {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const OBJECT_ID: ColumnId = ColumnId(2);

	pub const ALL: [ColumnId; 2] = [ID, OBJECT_ID];
}

pub mod queues;

pub mod windowed_view_groups {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const FLOW_ID: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [ID, NAMESPACE_ID, NAME, FLOW_ID];
}

pub mod windowed_view_group_members {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const GROUP_ID: ColumnId = ColumnId(1);
	pub const VIEW_ID: ColumnId = ColumnId(2);

	pub const ALL: [ColumnId; 2] = [GROUP_ID, VIEW_ID];
}

pub mod relationships;

pub mod queue_partitions;

pub mod row_sequences;

pub mod ringbuffers;

pub mod primary_key_columns {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const PRIMARY_KEY_ID: ColumnId = ColumnId(1);
	pub const COLUMN_ID: ColumnId = ColumnId(2);
	pub const ORDINAL: ColumnId = ColumnId(3);

	pub const ALL: [ColumnId; 3] = [PRIMARY_KEY_ID, COLUMN_ID, ORDINAL];
}

pub mod column_properties {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const COLUMN_ID: ColumnId = ColumnId(2);
	pub const KIND: ColumnId = ColumnId(3);
	pub const VALUE: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [ID, COLUMN_ID, KIND, VALUE];
}

pub mod versions {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const NAME: ColumnId = ColumnId(1);
	pub const VERSION: ColumnId = ColumnId(2);
	pub const DESCRIPTION: ColumnId = ColumnId(3);
	pub const KIND: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [NAME, VERSION, DESCRIPTION, KIND];
}

pub mod configs {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const KEY: ColumnId = ColumnId(1);
	pub const VALUE: ColumnId = ColumnId(2);
	pub const VALUE_DEFAULT: ColumnId = ColumnId(3);
	pub const DESCRIPTION: ColumnId = ColumnId(4);
	pub const REQUIRES_RESTART: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [KEY, VALUE, VALUE_DEFAULT, DESCRIPTION, REQUIRES_RESTART];
}

pub mod operator_libraries;

pub mod operator_library_inputs {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const OPERATOR_NAME: ColumnId = ColumnId(1);
	pub const ORDINAL: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const TYPE: ColumnId = ColumnId(4);
	pub const DESCRIPTION: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [OPERATOR_NAME, ORDINAL, NAME, TYPE, DESCRIPTION];
}

pub mod operator_library_parameters {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const OPERATOR_NAME: ColumnId = ColumnId(1);
	pub const ORDINAL: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const KIND: ColumnId = ColumnId(4);
	pub const REQUIRED: ColumnId = ColumnId(5);
	pub const DESCRIPTION: ColumnId = ColumnId(6);

	pub const ALL: [ColumnId; 6] = [OPERATOR_NAME, ORDINAL, NAME, KIND, REQUIRED, DESCRIPTION];
}

pub mod operator_library_outputs {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const OPERATOR_NAME: ColumnId = ColumnId(1);
	pub const ORDINAL: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const TYPE: ColumnId = ColumnId(4);
	pub const DESCRIPTION: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [OPERATOR_NAME, ORDINAL, NAME, TYPE, DESCRIPTION];
}

pub mod virtual_tables {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const KIND: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [ID, NAMESPACE_ID, NAME, KIND];
}

pub mod flow_units {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const FLOW_ID: ColumnId = ColumnId(1);
	pub const UNIT: ColumnId = ColumnId(2);

	pub const ALL: [ColumnId; 2] = [FLOW_ID, UNIT];
}

pub mod flow_positions {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const FLOW_ID: ColumnId = ColumnId(1);
	pub const OBJECT_ID: ColumnId = ColumnId(2);
	pub const LAG: ColumnId = ColumnId(3);
	pub const OUTSTANDING: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [FLOW_ID, OBJECT_ID, LAG, OUTSTANDING];
}

pub mod ephemeral_subscription_positions {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const EPHEMERAL_SUBSCRIPTION_ID: ColumnId = ColumnId(1);
	pub const OBJECT_ID: ColumnId = ColumnId(2);
	pub const LAG: ColumnId = ColumnId(3);

	pub const ALL: [ColumnId; 3] = [EPHEMERAL_SUBSCRIPTION_ID, OBJECT_ID, LAG];
}

pub mod subscriptions;

pub mod shapes {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const FIELD_COUNT: ColumnId = ColumnId(2);
	pub const ID: ColumnId = ColumnId(3);

	pub const ALL: [ColumnId; 2] = [ID, FIELD_COUNT];
}

pub mod shape_fields {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const SHAPE_ID: ColumnId = ColumnId(10);
	pub const FIELD_INDEX: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const TYPE: ColumnId = ColumnId(4);
	pub const OFFSET: ColumnId = ColumnId(8);
	pub const SIZE: ColumnId = ColumnId(9);

	pub const ALL: [ColumnId; 6] = [SHAPE_ID, FIELD_INDEX, NAME, TYPE, OFFSET, SIZE];
}

pub mod users {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAME: ColumnId = ColumnId(2);
	pub const ENABLED: ColumnId = ColumnId(3);
	pub const KIND: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [ID, NAME, ENABLED, KIND];
}

pub mod roles {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAME: ColumnId = ColumnId(2);

	pub const ALL: [ColumnId; 2] = [ID, NAME];
}

pub mod granted_roles {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const IDENTITY_ID: ColumnId = ColumnId(1);
	pub const ROLE_ID: ColumnId = ColumnId(2);

	pub const ALL: [ColumnId; 2] = [IDENTITY_ID, ROLE_ID];
}

pub mod identity_attributes {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAME: ColumnId = ColumnId(2);
	pub const VALUE_TYPE: ColumnId = ColumnId(3);

	pub const ALL: [ColumnId; 3] = [ID, NAME, VALUE_TYPE];
}

pub mod identity_attribute_values {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const IDENTITY_ID: ColumnId = ColumnId(1);
	pub const ATTRIBUTE_ID: ColumnId = ColumnId(2);
	pub const ATTRIBUTE: ColumnId = ColumnId(3);
	pub const VALUE: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [IDENTITY_ID, ATTRIBUTE_ID, ATTRIBUTE, VALUE];
}

pub mod policies;

pub mod authentication_credentials {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const IDENTITY_ID: ColumnId = ColumnId(2);
	pub const METHOD: ColumnId = ColumnId(3);

	pub const ALL: [ColumnId; 3] = [ID, IDENTITY_ID, METHOD];
}

pub mod authentication_methods {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAME: ColumnId = ColumnId(2);
	pub const TTL: ColumnId = ColumnId(3);
	pub const PROMOTE_GUEST: ColumnId = ColumnId(4);
	pub const PROPERTIES: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [ID, NAME, TTL, PROMOTE_GUEST, PROPERTIES];
}

pub mod policy_operations {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const POLICY_ID: ColumnId = ColumnId(1);
	pub const OPERATION: ColumnId = ColumnId(2);
	pub const BODY_SOURCE: ColumnId = ColumnId(3);

	pub const ALL: [ColumnId; 3] = [POLICY_ID, OPERATION, BODY_SOURCE];
}

pub mod virtual_table_columns {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const VTABLE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const TYPE: ColumnId = ColumnId(4);
	pub const ORDINAL: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [ID, VTABLE_ID, NAME, TYPE, ORDINAL];
}
