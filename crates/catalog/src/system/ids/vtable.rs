// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::vtable::VTableId;

pub const SEQUENCES: VTableId = VTableId(1);
pub const NAMESPACES: VTableId = VTableId(2);
pub const TABLES: VTableId = VTableId(3);
pub const VIEWS: VTableId = VTableId(4);
pub const FLOWS: VTableId = VTableId(11);
pub const COLUMNS: VTableId = VTableId(5);
pub const COLUMN_PROPERTIES: VTableId = VTableId(6);
pub const PRIMARY_KEYS: VTableId = VTableId(7);
pub const PRIMARY_KEY_COLUMNS: VTableId = VTableId(8);
pub const VERSIONS: VTableId = VTableId(9);
pub const OPERATOR_LIBRARIES: VTableId = VTableId(12);
pub const OPERATORS: VTableId = VTableId(13);
pub const FLOW_EDGES: VTableId = VTableId(14);
pub const DICTIONARIES: VTableId = VTableId(15);
pub const VIRTUAL_TABLES: VTableId = VTableId(16);
pub const TYPES: VTableId = VTableId(17);
pub const OPERATOR_TYPES: VTableId = VTableId(18);
pub const OPERATOR_LIBRARY_INPUTS: VTableId = VTableId(19);
pub const OPERATOR_LIBRARY_OUTPUTS: VTableId = VTableId(20);
pub const RINGBUFFERS: VTableId = VTableId(21);
pub const FLOW_POSITIONS: VTableId = VTableId(29);
pub const SHAPES: VTableId = VTableId(30);
pub const SHAPE_FIELDS: VTableId = VTableId(31);
pub const ENUMS: VTableId = VTableId(32);
pub const EVENTS: VTableId = VTableId(33);
pub const HANDLERS: VTableId = VTableId(35);
pub const SERIES: VTableId = VTableId(37);
pub const IDENTITIES: VTableId = VTableId(38);
pub const ROLES: VTableId = VTableId(39);
pub const GRANTED_ROLES: VTableId = VTableId(40);
pub const POLICIES: VTableId = VTableId(41);
pub const POLICY_OPERATIONS: VTableId = VTableId(42);
pub const MIGRATIONS: VTableId = VTableId(43);
pub const AUTHENTICATION_CREDENTIALS: VTableId = VTableId(44);
pub const CONFIGS: VTableId = VTableId(45);
pub const VIRTUAL_TABLE_COLUMNS: VTableId = VTableId(46);
pub const ENUM_VARIANTS: VTableId = VTableId(47);
pub const EVENT_VARIANTS: VTableId = VTableId(48);
pub const SUBSCRIPTIONS: VTableId = VTableId(50);
pub const SUBSCRIPTIONS_EPHEMERAL: VTableId = VTableId(10);
pub const SUBSCRIPTIONS_DURABLE: VTableId = VTableId(22);
pub const EPHEMERAL_SUBSCRIPTION_POSITIONS: VTableId = VTableId(59);
pub const IDENTITY_ATTRIBUTES: VTableId = VTableId(60);
pub const IDENTITY_ATTRIBUTE_VALUES: VTableId = VTableId(61);
pub const QUEUES: VTableId = VTableId(62);
pub const QUEUE_PARTITIONS: VTableId = VTableId(63);

pub const PROCEDURES_RQL: VTableId = VTableId(51);
pub const PROCEDURES_TEST: VTableId = VTableId(52);
pub const PROCEDURES_IN_PROCESS: VTableId = VTableId(53);
pub const PROCEDURES_EXTERN_C: VTableId = VTableId(54);
pub const PROCEDURES_EXTERN_WASM: VTableId = VTableId(55);

pub const BINDINGS_HTTP: VTableId = VTableId(56);
pub const BINDINGS_GRPC: VTableId = VTableId(57);
pub const BINDINGS_WS: VTableId = VTableId(58);

pub const RELATIONSHIPS: VTableId = VTableId(64);
pub const FLOW_UNITS: VTableId = VTableId(65);
pub const AUTHENTICATION_METHODS: VTableId = VTableId(66);
pub const WINDOWED_VIEW_GROUPS: VTableId = VTableId(67);
pub const WINDOWED_VIEW_GROUP_MEMBERS: VTableId = VTableId(68);
pub const PROCEDURES: VTableId = VTableId(69);
pub const BINDINGS: VTableId = VTableId(70);
pub const FUNCTIONS: VTableId = VTableId(71);
pub const GENERATORS: VTableId = VTableId(72);
pub const ROW_SEQUENCES: VTableId = VTableId(73);

pub const METRICS_STORAGE_TABLE: VTableId = VTableId(1024);
pub const METRICS_STORAGE_VIEW: VTableId = VTableId(1025);
pub const METRICS_STORAGE_TABLE_VIRTUAL: VTableId = VTableId(1026);
pub const METRICS_STORAGE_RINGBUFFER: VTableId = VTableId(1027);
pub const METRICS_STORAGE_DICTIONARY: VTableId = VTableId(1028);
pub const METRICS_STORAGE_SERIES: VTableId = VTableId(1029);
pub const METRICS_STORAGE_FLOW: VTableId = VTableId(1030);
pub const METRICS_STORAGE_OPERATOR: VTableId = VTableId(1031);
pub const METRICS_STORAGE_SYSTEM: VTableId = VTableId(1032);

pub const ALL: [VTableId; 69] = [
	SEQUENCES,
	ROW_SEQUENCES,
	EPHEMERAL_SUBSCRIPTION_POSITIONS,
	NAMESPACES,
	TABLES,
	VIEWS,
	FLOWS,
	COLUMNS,
	COLUMN_PROPERTIES,
	PRIMARY_KEYS,
	PRIMARY_KEY_COLUMNS,
	VERSIONS,
	OPERATOR_LIBRARIES,
	OPERATORS,
	FLOW_EDGES,
	DICTIONARIES,
	VIRTUAL_TABLES,
	TYPES,
	OPERATOR_TYPES,
	OPERATOR_LIBRARY_INPUTS,
	OPERATOR_LIBRARY_OUTPUTS,
	RINGBUFFERS,
	QUEUES,
	QUEUE_PARTITIONS,
	FLOW_POSITIONS,
	FLOW_UNITS,
	SHAPES,
	SHAPE_FIELDS,
	ENUMS,
	EVENTS,
	PROCEDURES_RQL,
	PROCEDURES_TEST,
	PROCEDURES_IN_PROCESS,
	PROCEDURES_EXTERN_C,
	PROCEDURES_EXTERN_WASM,
	BINDINGS_HTTP,
	BINDINGS_GRPC,
	BINDINGS_WS,
	RELATIONSHIPS,
	WINDOWED_VIEW_GROUPS,
	WINDOWED_VIEW_GROUP_MEMBERS,
	HANDLERS,
	SERIES,
	IDENTITIES,
	ROLES,
	GRANTED_ROLES,
	IDENTITY_ATTRIBUTES,
	IDENTITY_ATTRIBUTE_VALUES,
	POLICIES,
	POLICY_OPERATIONS,
	MIGRATIONS,
	AUTHENTICATION_CREDENTIALS,
	AUTHENTICATION_METHODS,
	CONFIGS,
	VIRTUAL_TABLE_COLUMNS,
	ENUM_VARIANTS,
	EVENT_VARIANTS,
	SUBSCRIPTIONS,
	SUBSCRIPTIONS_EPHEMERAL,
	SUBSCRIPTIONS_DURABLE,
	METRICS_STORAGE_TABLE,
	METRICS_STORAGE_VIEW,
	METRICS_STORAGE_TABLE_VIRTUAL,
	METRICS_STORAGE_RINGBUFFER,
	METRICS_STORAGE_DICTIONARY,
	METRICS_STORAGE_SERIES,
	METRICS_STORAGE_FLOW,
	METRICS_STORAGE_OPERATOR,
	METRICS_STORAGE_SYSTEM,
];
