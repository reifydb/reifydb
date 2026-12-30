// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	interface::catalog::vtable::{VTable, VTableId},
	internal_error,
	sort::SortKey,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	reifydb_assertions,
	value::{Value, constraint::Constraint, value_type::field::FieldType},
};

use crate::system::{SystemCatalog, ids::vtable::*};

#[derive(Debug)]
pub struct Batch {
	pub layout: Arc<RowLayout>,
	pub rows: Vec<Row>,
}

impl Batch {
	pub fn new(vtable: &VTable, names: &[&str], rows: Vec<Vec<Value>>) -> Result<Self, ValueError> {
		let columns = names
			.iter()
			.map(|name| {
				let column =
					vtable.columns.iter().find(|column| column.name == *name).ok_or_else(|| {
						internal_error!("virtual table {} has no column {}", vtable.name, name)
					})?;
				let sumtype = match column.constraint.constraint() {
					Some(Constraint::SumType(id)) => Some(*id),
					_ => None,
				};
				Ok((
					column.name.clone(),
					FieldType {
						value_type: column.constraint.get_type(),
						optional: column.constraint.is_optional(),
						bytes_max: None,
						dictionary_id: None,
						sumtype,
						none_only: false,
					},
				))
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let rows = rows
			.into_iter()
			.map(|values| {
				Ok(Row::new(
					Default::default(),
					values.into_iter()
						.enumerate()
						.map(|(index, value)| match columns.get(index) {
							Some((_, field_type)) => value.adopt(&field_type.value_type),
							None => Ok(value),
						})
						.collect::<Result<_, ValueError>>()?,
				))
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let layout = RowLayout::overlay(columns)?;
		reifydb_assertions! {
			layout.assert_rows(&rows);
		}
		Ok(Self {
			layout: Arc::new(layout),
			rows,
		})
	}

	pub fn from_parts(layout: RowLayout, rows: Vec<Row>) -> Self {
		Self {
			layout: Arc::new(layout),
			rows,
		}
	}
}

pub mod system;
pub mod tables;
pub mod user;

pub enum VTableContext {
	Basic {
		params: Params,
	},

	PushDown {
		order_by: Vec<SortKey>,

		limit: Option<usize>,

		params: Params,
	},
}

pub trait BaseVTable: Send + Sync {
	fn initialize(&mut self, txn: &mut Transaction<'_>, ctx: VTableContext) -> Result<(), ValueError>;

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError>;

	fn vtable(&self) -> &VTable;
}

pub struct VTableRegistry;

impl VTableRegistry {
	pub fn find_vtable(_rx: &mut Transaction<'_>, id: VTableId) -> Result<Option<Arc<VTable>>, ValueError> {
		Ok(match id {
			SEQUENCES => Some(SystemCatalog::get_system_sequences_table()),
			ROW_SEQUENCES => Some(SystemCatalog::get_system_row_sequences_table()),
			NAMESPACES => Some(SystemCatalog::get_system_namespaces_table()),
			TABLES => Some(SystemCatalog::get_system_tables_table()),
			VIEWS => Some(SystemCatalog::get_system_views_table()),
			COLUMNS => Some(SystemCatalog::get_system_columns_table()),
			COLUMN_PROPERTIES => Some(SystemCatalog::get_system_column_properties_table()),
			PRIMARY_KEYS => Some(SystemCatalog::get_system_primary_keys_table()),
			PRIMARY_KEY_COLUMNS => Some(SystemCatalog::get_system_primary_key_columns_table()),
			RELATIONSHIPS => Some(SystemCatalog::get_system_relationships_table()),
			WINDOWED_VIEW_GROUPS => Some(SystemCatalog::get_system_windowed_view_groups_table()),
			WINDOWED_VIEW_GROUP_MEMBERS => {
				Some(SystemCatalog::get_system_windowed_view_group_members_table())
			}
			VERSIONS => Some(SystemCatalog::get_system_versions_table()),
			FLOWS => Some(SystemCatalog::get_system_flows_table()),
			OPERATOR_LIBRARIES => Some(SystemCatalog::get_system_operator_libraries_table()),
			OPERATORS => Some(SystemCatalog::get_system_operators_table()),
			FLOW_EDGES => Some(SystemCatalog::get_system_flow_edges_table()),
			OPERATOR_TYPES => Some(SystemCatalog::get_system_operator_types_table()),
			OPERATOR_LIBRARY_INPUTS => Some(SystemCatalog::get_system_operator_library_inputs_table()),
			OPERATOR_LIBRARY_OUTPUTS => Some(SystemCatalog::get_system_operator_library_outputs_table()),
			OPERATOR_LIBRARY_PARAMETERS => {
				Some(SystemCatalog::get_system_operator_library_parameters_table())
			}
			DICTIONARIES => Some(SystemCatalog::get_system_dictionaries_table()),
			RINGBUFFERS => Some(SystemCatalog::get_system_ringbuffers_table()),
			QUEUES => Some(SystemCatalog::get_system_queues_table()),
			QUEUE_PARTITIONS => Some(SystemCatalog::get_system_queue_partitions_table()),
			SHAPES => Some(SystemCatalog::get_system_row_shapes_table()),
			SHAPE_FIELDS => Some(SystemCatalog::get_system_row_shape_fields_table()),
			ENUMS => Some(SystemCatalog::get_system_enums_table()),
			ENUM_VARIANTS => Some(SystemCatalog::get_system_enum_variants_table()),
			EVENTS => Some(SystemCatalog::get_system_events_table()),
			EVENT_VARIANTS => Some(SystemCatalog::get_system_event_variants_table()),
			HANDLERS => Some(SystemCatalog::get_system_handlers_table()),
			SERIES => Some(SystemCatalog::get_system_series_table()),
			IDENTITIES => Some(SystemCatalog::get_system_identities_table()),
			IDENTITY_ATTRIBUTES => Some(SystemCatalog::get_system_identity_attributes_table()),
			IDENTITY_ATTRIBUTE_VALUES => Some(SystemCatalog::get_system_identity_attribute_values_table()),
			ROLES => Some(SystemCatalog::get_system_roles_table()),
			GRANTED_ROLES => Some(SystemCatalog::get_system_granted_roles_table()),
			POLICIES => Some(SystemCatalog::get_system_policies_table()),
			POLICY_OPERATIONS => Some(SystemCatalog::get_system_policy_operations_table()),
			VIRTUAL_TABLES => Some(SystemCatalog::get_system_virtual_tables_table()),
			VIRTUAL_TABLE_COLUMNS => Some(SystemCatalog::get_system_virtual_table_columns_table()),
			TYPES => Some(SystemCatalog::get_system_types_table()),
			MIGRATIONS => Some(SystemCatalog::get_system_migrations_table()),
			AUTHENTICATION_CREDENTIALS => {
				Some(SystemCatalog::get_system_authentication_credentials_table())
			}
			AUTHENTICATION_METHODS => Some(SystemCatalog::get_system_authentication_methods_table()),
			CONFIGS => Some(SystemCatalog::get_configs_table()),
			SUBSCRIPTIONS_EPHEMERAL => Some(SystemCatalog::get_system_subscriptions_ephemeral_table()),
			SUBSCRIPTIONS_DURABLE => Some(SystemCatalog::get_system_subscriptions_durable_table()),
			_ => None,
		})
	}

	pub fn list_vtables(_rx: &mut Transaction<'_>) -> Result<Vec<Arc<VTable>>, ValueError> {
		Ok(vec![
			SystemCatalog::get_system_sequences_table(),
			SystemCatalog::get_system_row_sequences_table(),
			SystemCatalog::get_system_namespaces_table(),
			SystemCatalog::get_system_tables_table(),
			SystemCatalog::get_system_views_table(),
			SystemCatalog::get_system_columns_table(),
			SystemCatalog::get_system_column_properties_table(),
			SystemCatalog::get_system_primary_keys_table(),
			SystemCatalog::get_system_primary_key_columns_table(),
			SystemCatalog::get_system_relationships_table(),
			SystemCatalog::get_system_windowed_view_groups_table(),
			SystemCatalog::get_system_windowed_view_group_members_table(),
			SystemCatalog::get_system_versions_table(),
			SystemCatalog::get_system_flows_table(),
			SystemCatalog::get_system_operator_libraries_table(),
			SystemCatalog::get_system_operators_table(),
			SystemCatalog::get_system_flow_edges_table(),
			SystemCatalog::get_system_operator_types_table(),
			SystemCatalog::get_system_operator_library_inputs_table(),
			SystemCatalog::get_system_operator_library_outputs_table(),
			SystemCatalog::get_system_operator_library_parameters_table(),
			SystemCatalog::get_system_dictionaries_table(),
			SystemCatalog::get_system_ringbuffers_table(),
			SystemCatalog::get_system_queues_table(),
			SystemCatalog::get_system_queue_partitions_table(),
			SystemCatalog::get_system_row_shapes_table(),
			SystemCatalog::get_system_row_shape_fields_table(),
			SystemCatalog::get_system_enums_table(),
			SystemCatalog::get_system_enum_variants_table(),
			SystemCatalog::get_system_events_table(),
			SystemCatalog::get_system_event_variants_table(),
			SystemCatalog::get_system_handlers_table(),
			SystemCatalog::get_system_series_table(),
			SystemCatalog::get_system_identities_table(),
			SystemCatalog::get_system_identity_attributes_table(),
			SystemCatalog::get_system_identity_attribute_values_table(),
			SystemCatalog::get_system_roles_table(),
			SystemCatalog::get_system_granted_roles_table(),
			SystemCatalog::get_system_policies_table(),
			SystemCatalog::get_system_policy_operations_table(),
			SystemCatalog::get_system_virtual_tables_table(),
			SystemCatalog::get_system_virtual_table_columns_table(),
			SystemCatalog::get_system_types_table(),
			SystemCatalog::get_system_migrations_table(),
			SystemCatalog::get_system_authentication_credentials_table(),
			SystemCatalog::get_system_authentication_methods_table(),
			SystemCatalog::get_configs_table(),
			SystemCatalog::get_system_procedures_table(),
			SystemCatalog::get_system_bindings_table(),
			SystemCatalog::get_system_functions_table(),
			SystemCatalog::get_system_generators_table(),
			SystemCatalog::get_system_procedures_rql_table(),
			SystemCatalog::get_system_procedures_test_table(),
			SystemCatalog::get_system_procedures_in_process_table(),
			SystemCatalog::get_system_procedures_extern_c_table(),
			SystemCatalog::get_system_procedures_extern_wasm_table(),
			SystemCatalog::get_system_bindings_http_table(),
			SystemCatalog::get_system_bindings_grpc_table(),
			SystemCatalog::get_system_bindings_ws_table(),
			SystemCatalog::get_system_flow_units_table(),
			SystemCatalog::get_system_flow_positions_table(),
			SystemCatalog::get_system_subscriptions_table(),
			SystemCatalog::get_system_ephemeral_subscription_positions_table(),
			SystemCatalog::get_system_subscriptions_ephemeral_table(),
			SystemCatalog::get_system_subscriptions_durable_table(),
		])
	}
}
