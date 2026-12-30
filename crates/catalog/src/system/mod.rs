// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::{catalog::vtable::VTable, version::SystemVersion};

pub mod authentication;
pub mod bindings;
pub mod column_properties;
pub mod columns;
pub mod configs;
pub mod dictionaries;
pub mod enum_variants;
pub mod enums;
pub mod ephemeral_subscription_positions;
pub mod event_variants;
pub mod events;
pub mod flow_edges;
pub mod flow_positions;
pub mod flow_units;
pub mod flows;
pub mod functions;
pub mod generators;
pub mod granted_roles;
pub mod handlers;
pub mod identities;
pub mod identity_attribute_values;
pub mod identity_attributes;
pub mod ids;
pub mod migrations;
pub mod namespaces;
pub mod operator_libraries;
pub mod operator_library_inputs;
pub mod operator_library_outputs;
pub mod operator_library_parameters;
pub mod operator_types;
pub mod operators;
pub mod policies;
pub mod policy_operations;
pub mod primary_key_columns;
pub mod primary_keys;
pub mod procedures;
pub mod queue_partitions;
pub mod queues;
pub mod relationships;
pub mod ringbuffers;
pub mod roles;
pub mod row_sequences;
pub mod row_shape_fields;
pub mod row_shapes;
pub mod sequence;
pub mod series;
pub mod subscriptions;
pub mod tables;
pub mod tables_virtual;
pub mod types;
pub mod versions;
pub mod views;
pub mod virtual_table_columns;
pub mod windowed_view_group_members;
pub mod windowed_view_groups;

use authentication::{credentials::authentication_credentials, methods::authentication_methods};
use bindings::{grpc::bindings_grpc, http::bindings_http, list::bindings, ws::bindings_ws};
use column_properties::column_properties;
use columns::columns;
use configs::configs;
use dictionaries::dictionaries;
use enum_variants::enum_variants;
use enums::enums;
use ephemeral_subscription_positions::ephemeral_subscription_positions;
use event_variants::event_variants;
use events::events;
use flow_edges::flow_edges;
use flow_positions::flow_positions;
use flow_units::flow_units;
use flows::flows;
use functions::functions;
use generators::generators;
use granted_roles::granted_roles;
use handlers::handlers;
use identities::identities;
use identity_attribute_values::identity_attribute_values;
use identity_attributes::identity_attributes;
use migrations::migrations;
use namespaces::namespaces;
use operator_libraries::operator_libraries;
use operator_library_inputs::operator_library_inputs;
use operator_library_outputs::operator_library_outputs;
use operator_library_parameters::operator_library_parameters;
use operator_types::operator_types;
use operators::operators;
use policies::policies;
use policy_operations::policy_operations;
use primary_key_columns::primary_key_columns;
use primary_keys::primary_keys;
use procedures::{
	extern_c::procedures_extern_c, extern_wasm::procedures_extern_wasm, in_process::procedures_in_process,
	list::procedures, rql::procedures_rql, test::procedures_test,
};
use relationships::relationships;
use roles::roles;
use row_sequences::row_sequences;
use row_shape_fields::row_shape_fields;
use row_shapes::row_shapes;
use sequence::sequences;
use series::series;
use subscriptions::{durable::subscriptions_durable, ephemeral::subscriptions_ephemeral, list::subscriptions};
use tables::tables;
use tables_virtual::virtual_tables;
use types::types;
use versions::versions;
use views::views;
use virtual_table_columns::virtual_table_columns;
use windowed_view_group_members::windowed_view_group_members;
use windowed_view_groups::windowed_view_groups;

use crate::system::{queue_partitions::queue_partitions, queues::queues, ringbuffers::ringbuffers};

#[derive(Clone, Debug)]
pub struct SystemCatalog(Arc<SystemCatalogInner>);

#[derive(Debug)]
struct SystemCatalogInner {
	versions: Vec<SystemVersion>,
}

impl SystemCatalog {
	pub fn new(versions: Vec<SystemVersion>) -> Self {
		Self(Arc::new(SystemCatalogInner {
			versions,
		}))
	}

	pub fn get_system_versions(&self) -> &[SystemVersion] {
		&self.0.versions
	}

	pub fn get_system_sequences_table() -> Arc<VTable> {
		sequences()
	}

	pub fn get_system_namespaces_table() -> Arc<VTable> {
		namespaces()
	}

	pub fn get_system_tables_table() -> Arc<VTable> {
		tables()
	}

	pub fn get_system_views_table() -> Arc<VTable> {
		views()
	}

	pub fn get_system_flows_table() -> Arc<VTable> {
		flows()
	}

	pub fn get_system_flow_positions_table() -> Arc<VTable> {
		flow_positions()
	}

	pub fn get_system_flow_units_table() -> Arc<VTable> {
		flow_units()
	}

	pub fn get_system_ephemeral_subscription_positions_table() -> Arc<VTable> {
		ephemeral_subscription_positions()
	}

	pub fn get_system_subscriptions_table() -> Arc<VTable> {
		subscriptions()
	}

	pub fn get_system_subscriptions_ephemeral_table() -> Arc<VTable> {
		subscriptions_ephemeral()
	}

	pub fn get_system_subscriptions_durable_table() -> Arc<VTable> {
		subscriptions_durable()
	}

	pub fn get_system_columns_table() -> Arc<VTable> {
		columns()
	}

	pub fn get_system_primary_keys_table() -> Arc<VTable> {
		primary_keys()
	}

	pub fn get_system_relationships_table() -> Arc<VTable> {
		relationships()
	}

	pub fn get_system_windowed_view_groups_table() -> Arc<VTable> {
		windowed_view_groups()
	}

	pub fn get_system_windowed_view_group_members_table() -> Arc<VTable> {
		windowed_view_group_members()
	}

	pub fn get_system_primary_key_columns_table() -> Arc<VTable> {
		primary_key_columns()
	}

	pub fn get_system_column_properties_table() -> Arc<VTable> {
		column_properties()
	}

	pub fn get_system_versions_table() -> Arc<VTable> {
		versions()
	}

	pub fn get_system_operator_libraries_table() -> Arc<VTable> {
		operator_libraries()
	}

	pub fn get_system_operators_table() -> Arc<VTable> {
		operators()
	}

	pub fn get_system_flow_edges_table() -> Arc<VTable> {
		flow_edges()
	}

	pub fn get_system_dictionaries_table() -> Arc<VTable> {
		dictionaries()
	}

	pub fn get_system_virtual_tables_table() -> Arc<VTable> {
		virtual_tables()
	}

	pub fn get_system_types_table() -> Arc<VTable> {
		types()
	}

	pub fn get_system_operator_types_table() -> Arc<VTable> {
		operator_types()
	}

	pub fn get_system_operator_library_inputs_table() -> Arc<VTable> {
		operator_library_inputs()
	}

	pub fn get_system_operator_library_outputs_table() -> Arc<VTable> {
		operator_library_outputs()
	}

	pub fn get_system_operator_library_parameters_table() -> Arc<VTable> {
		operator_library_parameters()
	}

	pub fn get_system_ringbuffers_table() -> Arc<VTable> {
		ringbuffers()
	}

	pub fn get_system_queues_table() -> Arc<VTable> {
		queues()
	}

	pub fn get_system_queue_partitions_table() -> Arc<VTable> {
		queue_partitions()
	}

	pub fn get_system_row_sequences_table() -> Arc<VTable> {
		row_sequences()
	}

	pub fn get_system_row_shapes_table() -> Arc<VTable> {
		row_shapes()
	}

	pub fn get_system_row_shape_fields_table() -> Arc<VTable> {
		row_shape_fields()
	}

	pub fn get_system_enums_table() -> Arc<VTable> {
		enums()
	}

	pub fn get_system_enum_variants_table() -> Arc<VTable> {
		enum_variants()
	}

	pub fn get_system_events_table() -> Arc<VTable> {
		events()
	}

	pub fn get_system_event_variants_table() -> Arc<VTable> {
		event_variants()
	}

	pub fn get_system_procedures_table() -> Arc<VTable> {
		procedures()
	}

	pub fn get_system_bindings_table() -> Arc<VTable> {
		bindings()
	}

	pub fn get_system_functions_table() -> Arc<VTable> {
		functions()
	}

	pub fn get_system_generators_table() -> Arc<VTable> {
		generators()
	}

	pub fn get_system_procedures_rql_table() -> Arc<VTable> {
		procedures_rql()
	}

	pub fn get_system_procedures_test_table() -> Arc<VTable> {
		procedures_test()
	}

	pub fn get_system_procedures_in_process_table() -> Arc<VTable> {
		procedures_in_process()
	}

	pub fn get_system_procedures_extern_c_table() -> Arc<VTable> {
		procedures_extern_c()
	}

	pub fn get_system_procedures_extern_wasm_table() -> Arc<VTable> {
		procedures_extern_wasm()
	}

	pub fn get_system_bindings_http_table() -> Arc<VTable> {
		bindings_http()
	}

	pub fn get_system_bindings_grpc_table() -> Arc<VTable> {
		bindings_grpc()
	}

	pub fn get_system_bindings_ws_table() -> Arc<VTable> {
		bindings_ws()
	}

	pub fn get_system_handlers_table() -> Arc<VTable> {
		handlers()
	}

	pub fn get_system_series_table() -> Arc<VTable> {
		series()
	}

	pub fn get_system_identities_table() -> Arc<VTable> {
		identities()
	}

	pub fn get_system_roles_table() -> Arc<VTable> {
		roles()
	}

	pub fn get_system_granted_roles_table() -> Arc<VTable> {
		granted_roles()
	}

	pub fn get_system_identity_attributes_table() -> Arc<VTable> {
		identity_attributes()
	}

	pub fn get_system_identity_attribute_values_table() -> Arc<VTable> {
		identity_attribute_values()
	}

	pub fn get_system_policies_table() -> Arc<VTable> {
		policies()
	}

	pub fn get_system_policy_operations_table() -> Arc<VTable> {
		policy_operations()
	}

	pub fn get_system_migrations_table() -> Arc<VTable> {
		migrations()
	}

	pub fn get_system_authentication_credentials_table() -> Arc<VTable> {
		authentication_credentials()
	}

	pub fn get_system_authentication_methods_table() -> Arc<VTable> {
		authentication_methods()
	}

	pub fn get_configs_table() -> Arc<VTable> {
		configs()
	}

	pub fn get_system_virtual_table_columns_table() -> Arc<VTable> {
		virtual_table_columns()
	}
}
