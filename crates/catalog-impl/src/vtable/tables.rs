// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::vtable::{BaseVTable, SystemVTableContext, SystemVTableFactory};
use reifydb_model::interface::catalog::id::object::NamespaceId;

use super::system::{
	authentication::{credentials::SystemAuthenticationCredentials, methods::SystemAuthenticationMethods},
	bindings::{grpc::SystemBindingGrpc, http::SystemBindingHttp, list::SystemBindings, ws::SystemBindingWs},
	column_properties::SystemColumnProperties,
	columns::SystemColumnsTable,
	configs::SystemConfigs,
	dictionaries::SystemDictionaries,
	enum_variants::SystemEnumVariants,
	enums::SystemEnums,
	ephemeral_subscription_positions::SystemEphemeralSubscriptionPositions,
	event_variants::SystemEventVariants,
	events::SystemEvents,
	flow_edges::SystemFlowEdges,
	flow_positions::SystemFlowPositions,
	flow_units::SystemFlowUnits,
	flows::SystemFlowFlows,
	functions::SystemFunctions,
	generators::SystemGenerators,
	granted_roles::SystemGrantedRoles,
	handlers::SystemHandlers,
	identities::SystemIdentities,
	identity_attribute_values::SystemIdentityAttributeValues,
	identity_attributes::SystemIdentityAttributes,
	migrations::SystemMigrations,
	namespaces::SystemNamespaces,
	operator_libraries::SystemOperatorLibraries,
	operator_library_inputs::SystemOperatorLibraryInputs,
	operator_library_outputs::SystemOperatorLibraryOutputs,
	operator_library_parameters::SystemOperatorLibraryParameters,
	operator_types::SystemOperatorTypes,
	operators::SystemOperators,
	policies::SystemPolicies,
	policy_operations::SystemPolicyOperations,
	primary_key_columns::SystemPrimaryKeyColumns,
	primary_keys::SystemPrimaryKeys,
	procedures::{
		extern_c::SystemProcedureExternC, extern_wasm::SystemProcedureExternWasm,
		in_process::SystemProcedureInProcess, list::SystemProcedures, rql::SystemProcedureRql,
		test::SystemProcedureTest,
	},
	queue_partitions::SystemQueuePartitions,
	queues::SystemQueueQueues,
	relationships::SystemRelationships,
	ringbuffers::SystemRingBuffers,
	roles::SystemRoles,
	row_sequences::SystemRowSequences,
	row_shape_fields::SystemRowShapeFields,
	row_shapes::SystemRowShapes,
	sequences::SystemSequences,
	series::SystemSeries,
	subscriptions::{
		durable::SystemSubscriptionDurable, ephemeral::SystemSubscriptionEphemeral, list::SystemSubscriptions,
	},
	tables::SystemTables,
	tables_virtual::SystemTablesVirtual,
	types::SystemTypes,
	versions::SystemVersions,
	views::SystemViews,
	virtual_table_columns::SystemVirtualTableColumns,
	windowed_view_group_members::SystemWindowedViewGroupMembers,
	windowed_view_groups::SystemWindowedViewGroups,
};
use crate::catalog::CatalogImpl;

impl SystemVTableFactory for CatalogImpl {
	fn create_system_vtable(
		&self,
		namespace: NamespaceId,
		name: &str,
		context: &SystemVTableContext<'_>,
	) -> Option<Box<dyn BaseVTable>> {
		create_builtin_vtable(namespace, name, self, context)
	}
}

fn boxed(table: impl BaseVTable + 'static) -> Box<dyn BaseVTable> {
	Box::new(table)
}

fn create_builtin_vtable(
	namespace: NamespaceId,
	name: &str,
	catalog: &CatalogImpl,
	context: &SystemVTableContext<'_>,
) -> Option<Box<dyn BaseVTable>> {
	match namespace {
		NamespaceId::SYSTEM => create_system_vtable(name, catalog, context),
		NamespaceId::SYSTEM_FLOW => create_flow_vtable(name, context),
		NamespaceId::SYSTEM_FLOW_OPERATOR => create_flow_operator_vtable(name, context),
		NamespaceId::SYSTEM_FLOW_OPERATOR_LIBRARY => create_flow_operator_library_vtable(name, context),
		NamespaceId::SYSTEM_PROCEDURE => create_procedures_vtable(name, catalog),
		NamespaceId::SYSTEM_BINDING => create_bindings_vtable(name),
		NamespaceId::SYSTEM_QUEUE => create_queue_vtable(name),
		NamespaceId::SYSTEM_AUTHENTICATION => create_authentication_vtable(name),
		NamespaceId::SYSTEM_ENUM => create_enum_vtable(name),
		NamespaceId::SYSTEM_EVENT => create_event_vtable(name),
		NamespaceId::SYSTEM_VIRTUAL_TABLE => create_virtual_table_vtable(name, catalog),
		NamespaceId::SYSTEM_ROW_SHAPE => create_row_shape_vtable(name, catalog),
		NamespaceId::SYSTEM_POLICY => create_policy_vtable(name),
		NamespaceId::SYSTEM_SUBSCRIPTION => create_subscription_vtable(name, context),
		NamespaceId::SYSTEM_PRIMARY_KEY => create_primary_key_vtable(name),
		NamespaceId::SYSTEM_COLUMN => create_column_vtable(name),
		NamespaceId::SYSTEM_IDENTITY => create_identity_vtable(name),
		NamespaceId::SYSTEM_WINDOWED_VIEW_GROUP => create_windowed_view_group_vtable(name),
		_ => None,
	}
}

fn create_system_vtable(
	name: &str,
	catalog: &CatalogImpl,
	context: &SystemVTableContext<'_>,
) -> Option<Box<dyn BaseVTable>> {
	match name {
		"functions" => Some(boxed(SystemFunctions::new((context.functions)()))),
		"generators" => Some(boxed(SystemGenerators::new((context.generators)()))),
		_ => create_catalog_vtable(name, catalog, context),
	}
}

fn create_catalog_vtable(
	name: &str,
	catalog: &CatalogImpl,
	context: &SystemVTableContext<'_>,
) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"sequences" => boxed(SystemSequences::new()),
		"namespaces" => boxed(SystemNamespaces::new()),
		"tables" => boxed(SystemTables::new()),
		"views" => boxed(SystemViews::new()),
		"flows" => boxed(SystemFlowFlows::new()),
		"queues" => boxed(SystemQueueQueues::new()),
		"procedures" => boxed(SystemProcedures::new(catalog.clone())),
		"bindings" => boxed(SystemBindings::new()),
		"columns" => boxed(SystemColumnsTable::new()),
		"primary_keys" => boxed(SystemPrimaryKeys::new()),
		"relationships" => boxed(SystemRelationships::new()),
		"windowed_view_groups" => boxed(SystemWindowedViewGroups::new()),
		"versions" => boxed(SystemVersions::new(context.ioc.clone())),
		"dictionaries" => boxed(SystemDictionaries::new()),
		"virtual_tables" => boxed(SystemTablesVirtual::new(catalog.clone())),
		"types" => boxed(SystemTypes::new()),
		"ringbuffers" => boxed(SystemRingBuffers::new()),
		"row_sequences" => boxed(SystemRowSequences::new(catalog.clone())),
		"row_shapes" => boxed(SystemRowShapes::new(catalog.clone())),
		"enums" => boxed(SystemEnums::new()),
		"events" => boxed(SystemEvents::new()),
		"handlers" => boxed(SystemHandlers::new(catalog.clone())),
		"series" => boxed(SystemSeries::new()),
		"identities" => boxed(SystemIdentities::new()),
		"roles" => boxed(SystemRoles::new()),
		"policies" => boxed(SystemPolicies::new()),
		"migrations" => boxed(SystemMigrations::new()),
		"configs" => boxed(SystemConfigs::new(context.ioc.clone())),
		"subscriptions" => boxed(SystemSubscriptions::new(context.ioc.clone())),
		_ => return None,
	})
}

fn create_flow_vtable(name: &str, context: &SystemVTableContext<'_>) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"operators" => boxed(SystemOperators::new()),
		"edges" => boxed(SystemFlowEdges::new()),
		"units" => boxed(SystemFlowUnits::new(context.ioc.clone())),
		"positions" => boxed(SystemFlowPositions::new(context.ioc.clone())),
		_ => return None,
	})
}

fn create_flow_operator_vtable(name: &str, context: &SystemVTableContext<'_>) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"types" => boxed(SystemOperatorTypes::new()),
		"libraries" => boxed(SystemOperatorLibraries::new(context.operators.clone())),
		_ => return None,
	})
}

fn create_flow_operator_library_vtable(name: &str, context: &SystemVTableContext<'_>) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"inputs" => boxed(SystemOperatorLibraryInputs::new(context.operators.clone())),
		"outputs" => boxed(SystemOperatorLibraryOutputs::new(context.operators.clone())),
		"parameters" => boxed(SystemOperatorLibraryParameters::new(context.operators.clone())),
		_ => return None,
	})
}

fn create_procedures_vtable(name: &str, catalog: &CatalogImpl) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"rql" => boxed(SystemProcedureRql::new()),
		"test" => boxed(SystemProcedureTest::new()),
		"in_process" => boxed(SystemProcedureInProcess::new(catalog.clone())),
		"extern_c" => boxed(SystemProcedureExternC::new(catalog.clone())),
		"extern_wasm" => boxed(SystemProcedureExternWasm::new(catalog.clone())),
		_ => return None,
	})
}

fn create_bindings_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"http" => boxed(SystemBindingHttp::new()),
		"grpc" => boxed(SystemBindingGrpc::new()),
		"ws" => boxed(SystemBindingWs::new()),
		_ => return None,
	})
}

fn create_queue_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"partitions" => boxed(SystemQueuePartitions::new()),
		_ => return None,
	})
}

fn create_authentication_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"methods" => boxed(SystemAuthenticationMethods::new()),
		_ => return None,
	})
}

fn create_enum_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"variants" => boxed(SystemEnumVariants::new()),
		_ => return None,
	})
}

fn create_event_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"variants" => boxed(SystemEventVariants::new()),
		_ => return None,
	})
}

fn create_virtual_table_vtable(name: &str, catalog: &CatalogImpl) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"columns" => boxed(SystemVirtualTableColumns::new(catalog.clone())),
		_ => return None,
	})
}

fn create_row_shape_vtable(name: &str, catalog: &CatalogImpl) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"fields" => boxed(SystemRowShapeFields::new(catalog.clone())),
		_ => return None,
	})
}

fn create_policy_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"operations" => boxed(SystemPolicyOperations::new()),
		_ => return None,
	})
}

fn create_subscription_vtable(name: &str, context: &SystemVTableContext<'_>) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"ephemeral_positions" => boxed(SystemEphemeralSubscriptionPositions::new(context.ioc.clone())),
		"ephemeral" => boxed(SystemSubscriptionEphemeral::new(context.ioc.clone())),
		"durable" => boxed(SystemSubscriptionDurable::new(context.ioc.clone())),
		_ => return None,
	})
}

fn create_primary_key_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"columns" => boxed(SystemPrimaryKeyColumns::new()),
		_ => return None,
	})
}

fn create_column_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"properties" => boxed(SystemColumnProperties::new()),
		_ => return None,
	})
}

fn create_identity_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"attributes" => boxed(SystemIdentityAttributes::new()),
		"attribute_values" => boxed(SystemIdentityAttributeValues::new()),
		"roles" => boxed(SystemGrantedRoles::new()),
		"credentials" => boxed(SystemAuthenticationCredentials::new()),
		_ => return None,
	})
}

fn create_windowed_view_group_vtable(name: &str) -> Option<Box<dyn BaseVTable>> {
	Some(match name {
		"members" => boxed(SystemWindowedViewGroupMembers::new()),
		_ => return None,
	})
}
