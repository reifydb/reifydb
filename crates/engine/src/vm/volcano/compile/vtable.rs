// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::vtable::{
	VTableContext,
	system::{
		authentication::{credentials::SystemAuthenticationCredentials, methods::SystemAuthenticationMethods},
		bindings::{
			grpc::SystemBindingGrpc, http::SystemBindingHttp, list::SystemBindings, ws::SystemBindingWs,
		},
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
		functions::{FunctionRow, SystemFunctions},
		generators::{GeneratorRow, SystemGenerators},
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
			durable::SystemSubscriptionDurable, ephemeral::SystemSubscriptionEphemeral,
			list::SystemSubscriptions,
		},
		tables::SystemTables,
		tables_virtual::SystemTablesVirtual,
		types::SystemTypes,
		versions::SystemVersions,
		views::SystemViews,
		virtual_table_columns::SystemVirtualTableColumns,
		windowed_view_group_members::SystemWindowedViewGroupMembers,
		windowed_view_groups::SystemWindowedViewGroups,
	},
	tables::VTables,
};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	error::diagnostic::catalog::virtual_table_not_found,
	interface::{catalog::id::object::NamespaceId, resolved::table::ResolvedTableVirtual},
};
use reifydb_routine_abi::{
	Arity, FunctionKind, Generator,
	registry::{FunctionEntry, Routines},
};
use reifydb_rql::nodes::{TableVirtualPushdownContext, TableVirtualScanNode};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	return_error,
	value::{constraint::arg_count::ArgCount, value_type::field::FieldType},
};

use super::Mode;
use crate::vm::volcano::{
	generator::GeneratorNode,
	layout::NO_COLUMNS,
	query::{QueryContext, QueryNode},
	scan::vtable::VirtualScanNode,
};

pub(crate) fn compile_virtual_scan(
	node: TableVirtualScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let Some(virtual_table) = resolve_virtual_table(&node.source, &context) else {
		return compile_unknown(&node.source, mode);
	};
	if let Mode::Type(_) = mode {
		return compile_layout(&virtual_table);
	}
	let virtual_context = build_virtual_context(node.pushdown_context, &context);
	let scan = VirtualScanNode::new(virtual_table, context, virtual_context, rx)?;
	let scan = Box::new(scan);
	Ok(scan)
}

fn resolve_virtual_table(source: &ResolvedTableVirtual, context: &QueryContext) -> Option<VTables> {
	let namespace = namespace_of(source);
	let table = source.def();
	let user_table = context.services.virtual_table_registry.find_by_name(namespace, &table.name);
	match user_table {
		Some(user_table) => Some(user_table),
		None => compile_builtin_vtable(namespace, &table.name, context),
	}
}

fn namespace_of(source: &ResolvedTableVirtual) -> NamespaceId {
	source.namespace().def().id()
}

fn compile_builtin_vtable(namespace: NamespaceId, name: &str, context: &QueryContext) -> Option<VTables> {
	match namespace {
		NamespaceId::SYSTEM => compile_system_vtable(name, context),
		NamespaceId::SYSTEM_FLOW => compile_flow_vtable(name, context),
		NamespaceId::SYSTEM_FLOW_OPERATOR => compile_flow_operator_vtable(name, context),
		NamespaceId::SYSTEM_FLOW_OPERATOR_LIBRARY => compile_flow_operator_library_vtable(name, context),
		NamespaceId::SYSTEM_PROCEDURE => compile_procedures_vtable(name, context),
		NamespaceId::SYSTEM_BINDING => compile_bindings_vtable(name),
		NamespaceId::SYSTEM_QUEUE => compile_queue_vtable(name),
		NamespaceId::SYSTEM_AUTHENTICATION => compile_authentication_vtable(name),
		NamespaceId::SYSTEM_ENUM => compile_enum_vtable(name),
		NamespaceId::SYSTEM_EVENT => compile_event_vtable(name),
		NamespaceId::SYSTEM_VIRTUAL_TABLE => compile_virtual_table_vtable(name, context),
		NamespaceId::SYSTEM_ROW_SHAPE => compile_row_shape_vtable(name, context),
		NamespaceId::SYSTEM_POLICY => compile_policy_vtable(name),
		NamespaceId::SYSTEM_SUBSCRIPTION => compile_subscription_vtable(name, context),
		NamespaceId::SYSTEM_PRIMARY_KEY => compile_primary_key_vtable(name),
		NamespaceId::SYSTEM_COLUMN => compile_column_vtable(name),
		NamespaceId::SYSTEM_IDENTITY => compile_identity_vtable(name),
		NamespaceId::SYSTEM_WINDOWED_VIEW_GROUP => compile_windowed_view_group_vtable(name),
		_ => None,
	}
}

fn compile_unknown(source: &ResolvedTableVirtual, mode: Mode<'_>) -> Result<Box<dyn QueryNode>, ValueError> {
	let namespace = source.namespace().def();
	let table = source.def();
	if !mode.runs() {
		return_error!(virtual_table_not_found(namespace.name(), &table.name));
	}
	Ok(Box::new(UnknownVirtualScanNode {
		namespace: namespace.name().to_string(),
		name: table.name.clone(),
	}))
}

fn compile_layout(virtual_table: &VTables) -> Result<Box<dyn QueryNode>, ValueError> {
	let layout = RowLayout::overlay(virtual_table.vtable().columns.iter().map(|column| {
		(
			column.name.clone(),
			FieldType {
				optional: column.constraint.is_optional(),
				..FieldType::from(column.constraint.get_type())
			},
		)
	}))?;
	Ok(Box::new(GeneratorNode::layout_only(layout)))
}

fn build_virtual_context(pushdown: Option<TableVirtualPushdownContext>, context: &QueryContext) -> VTableContext {
	match pushdown {
		Some(pushdown) => VTableContext::PushDown {
			order_by: pushdown.order_by,
			limit: pushdown.limit,
			params: context.params.clone(),
		},
		None => VTableContext::Basic {
			params: context.params.clone(),
		},
	}
}

fn compile_system_vtable(name: &str, context: &QueryContext) -> Option<VTables> {
	match name {
		"functions" => compile_functions_vtable(&context.services.routines),
		"generators" => compile_generators_vtable(&context.services.routines),
		_ => compile_catalog_vtable(name, context),
	}
}

fn compile_functions_vtable(routines: &Routines) -> Option<VTables> {
	let rows = function_rows(routines);
	let functions = SystemFunctions::new(rows);
	let virtual_table = VTables::Functions(functions);
	Some(virtual_table)
}

fn compile_generators_vtable(routines: &Routines) -> Option<VTables> {
	let rows = generator_rows(routines);
	let generators = SystemGenerators::new(rows);
	let virtual_table = VTables::Generators(generators);
	Some(virtual_table)
}

fn compile_catalog_vtable(name: &str, context: &QueryContext) -> Option<VTables> {
	Some(match name {
		"sequences" => VTables::Sequences(SystemSequences::new()),
		"namespaces" => VTables::Namespaces(SystemNamespaces::new()),
		"tables" => VTables::Tables(SystemTables::new()),
		"views" => VTables::Views(SystemViews::new()),
		"flows" => VTables::FlowFlows(SystemFlowFlows::new()),
		"queues" => VTables::QueueQueues(SystemQueueQueues::new()),
		"procedures" => VTables::Procedures(SystemProcedures::new(context.services.catalog.clone())),
		"bindings" => VTables::Bindings(SystemBindings::new()),
		"columns" => VTables::Columns(SystemColumnsTable::new()),
		"primary_keys" => VTables::PrimaryKeys(SystemPrimaryKeys::new()),
		"relationships" => VTables::Relationships(SystemRelationships::new()),
		"windowed_view_groups" => VTables::WindowedViewGroups(SystemWindowedViewGroups::new()),
		"versions" => VTables::Versions(SystemVersions::new(context.services.ioc.clone())),
		"dictionaries" => VTables::Dictionaries(SystemDictionaries::new()),
		"virtual_tables" => VTables::TablesVirtual(SystemTablesVirtual::new(context.services.catalog.clone())),
		"types" => VTables::Types(SystemTypes::new()),
		"ringbuffers" => VTables::RingBuffers(SystemRingBuffers::new()),
		"row_sequences" => VTables::RowSequences(SystemRowSequences::new(context.services.catalog.clone())),
		"row_shapes" => VTables::RowShapes(SystemRowShapes::new(context.services.catalog.clone())),
		"enums" => VTables::Enums(SystemEnums::new()),
		"events" => VTables::Events(SystemEvents::new()),
		"handlers" => VTables::Handlers(SystemHandlers::new(context.services.catalog.clone())),
		"series" => VTables::Series(SystemSeries::new()),
		"identities" => VTables::Identities(SystemIdentities::new()),
		"roles" => VTables::Roles(SystemRoles::new()),
		"policies" => VTables::Policies(SystemPolicies::new()),
		"migrations" => VTables::Migrations(SystemMigrations::new()),
		"configs" => VTables::Configs(SystemConfigs::new(context.services.ioc.clone())),
		"subscriptions" => VTables::Subscriptions(SystemSubscriptions::new(context.services.ioc.clone())),
		_ => return None,
	})
}

fn compile_flow_vtable(name: &str, context: &QueryContext) -> Option<VTables> {
	Some(match name {
		"operators" => VTables::Operators(SystemOperators::new()),
		"edges" => VTables::FlowEdges(SystemFlowEdges::new()),
		"units" => VTables::FlowUnits(SystemFlowUnits::new(context.services.ioc.clone())),
		"positions" => VTables::FlowPositions(SystemFlowPositions::new(context.services.ioc.clone())),
		_ => return None,
	})
}

fn compile_flow_operator_vtable(name: &str, context: &QueryContext) -> Option<VTables> {
	Some(match name {
		"types" => VTables::OperatorTypes(SystemOperatorTypes::new()),
		"libraries" => {
			VTables::OperatorLibraries(SystemOperatorLibraries::new(context.services.operators.clone()))
		}
		_ => return None,
	})
}

fn compile_flow_operator_library_vtable(name: &str, context: &QueryContext) -> Option<VTables> {
	Some(match name {
		"inputs" => VTables::OperatorLibraryInputs(SystemOperatorLibraryInputs::new(
			context.services.operators.clone(),
		)),
		"outputs" => VTables::OperatorLibraryOutputs(SystemOperatorLibraryOutputs::new(
			context.services.operators.clone(),
		)),
		_ => return None,
	})
}

fn compile_procedures_vtable(name: &str, context: &QueryContext) -> Option<VTables> {
	let catalog = context.services.catalog.clone();
	Some(match name {
		"rql" => VTables::ProcedureRql(SystemProcedureRql::new()),
		"test" => VTables::ProcedureTest(SystemProcedureTest::new()),
		"in_process" => VTables::ProcedureInProcess(SystemProcedureInProcess::new(catalog)),
		"extern_c" => VTables::ProcedureExternC(SystemProcedureExternC::new(catalog)),
		"extern_wasm" => VTables::ProcedureExternWasm(SystemProcedureExternWasm::new(catalog)),
		_ => return None,
	})
}

fn compile_bindings_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"http" => VTables::BindingHttp(SystemBindingHttp::new()),
		"grpc" => VTables::BindingGrpc(SystemBindingGrpc::new()),
		"ws" => VTables::BindingWs(SystemBindingWs::new()),
		_ => return None,
	})
}

fn compile_queue_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"partitions" => VTables::QueuePartitions(SystemQueuePartitions::new()),
		_ => return None,
	})
}

fn compile_authentication_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"methods" => VTables::AuthenticationMethods(SystemAuthenticationMethods::new()),
		_ => return None,
	})
}

fn compile_enum_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"variants" => VTables::EnumVariants(SystemEnumVariants::new()),
		_ => return None,
	})
}

fn compile_event_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"variants" => VTables::EventVariants(SystemEventVariants::new()),
		_ => return None,
	})
}

fn compile_virtual_table_vtable(name: &str, context: &QueryContext) -> Option<VTables> {
	Some(match name {
		"columns" => {
			VTables::VirtualTableColumns(SystemVirtualTableColumns::new(context.services.catalog.clone()))
		}
		_ => return None,
	})
}

fn compile_row_shape_vtable(name: &str, context: &QueryContext) -> Option<VTables> {
	Some(match name {
		"fields" => VTables::RowShapeFields(SystemRowShapeFields::new(context.services.catalog.clone())),
		_ => return None,
	})
}

fn compile_policy_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"operations" => VTables::PolicyOperations(SystemPolicyOperations::new()),
		_ => return None,
	})
}

fn compile_subscription_vtable(name: &str, context: &QueryContext) -> Option<VTables> {
	Some(match name {
		"ephemeral_positions" => VTables::EphemeralSubscriptionPositions(
			SystemEphemeralSubscriptionPositions::new(context.services.ioc.clone()),
		),
		"ephemeral" => {
			VTables::SubscriptionEphemeral(SystemSubscriptionEphemeral::new(context.services.ioc.clone()))
		}
		"durable" => VTables::SubscriptionDurable(SystemSubscriptionDurable::new(context.services.ioc.clone())),
		_ => return None,
	})
}

fn compile_primary_key_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"columns" => VTables::PrimaryKeyColumns(SystemPrimaryKeyColumns::new()),
		_ => return None,
	})
}

fn compile_column_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"properties" => VTables::ColumnProperties(SystemColumnProperties::new()),
		_ => return None,
	})
}

fn compile_identity_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"attributes" => VTables::IdentityAttributes(SystemIdentityAttributes::new()),
		"attribute_values" => VTables::IdentityAttributeValues(SystemIdentityAttributeValues::new()),
		"roles" => VTables::GrantedRoles(SystemGrantedRoles::new()),
		"credentials" => VTables::AuthenticationCredentials(SystemAuthenticationCredentials::new()),
		_ => return None,
	})
}

fn compile_windowed_view_group_vtable(name: &str) -> Option<VTables> {
	Some(match name {
		"members" => VTables::WindowedViewGroupMembers(SystemWindowedViewGroupMembers::new()),
		_ => return None,
	})
}

type ArgCounts = (ArgCount, Option<ArgCount>);

fn arg_counts(arity: Arity) -> ArgCounts {
	match arity {
		Arity::Exact(count) => (ArgCount::new(count), Some(ArgCount::new(count))),
		Arity::Range(min, max) => (ArgCount::new(min), Some(ArgCount::new(max))),
		Arity::AtLeast(count) => (ArgCount::new(count), None),
		Arity::Any => (ArgCount::new(0), None),
	}
}

fn function_rows(routines: &Routines) -> Vec<FunctionRow> {
	let mut rows = Vec::new();
	for entry in routines.list_functions() {
		add_function(&mut rows, &entry);
	}
	sort_functions(&mut rows);
	rows
}

fn add_function(rows: &mut Vec<FunctionRow>, entry: &FunctionEntry) {
	let arity = entry.function.arity();
	let counts = arg_counts(arity);
	push_function_kinds(rows, entry, counts);
}

fn push_function_kinds(rows: &mut Vec<FunctionRow>, entry: &FunctionEntry, (args_min, args_max): ArgCounts) {
	let namespace = entry.name.rsplit_once("::").map(|(ns, _)| ns.to_string());
	let description = entry.function.info().description.clone();
	for kind in entry.function.kinds() {
		rows.push(FunctionRow {
			name: entry.name.clone(),
			namespace: namespace.clone(),
			kind: match kind {
				FunctionKind::Scalar => "scalar",
				FunctionKind::Aggregate => "aggregate",
			},
			args_min,
			args_max,
			description: description.clone(),
			alias_of: entry.alias_of.clone(),
		});
	}
}

fn sort_functions(rows: &mut [FunctionRow]) {
	rows.sort_by(|a, b| a.name.cmp(&b.name).then(a.kind.cmp(b.kind)));
}

fn generator_rows(routines: &Routines) -> Vec<GeneratorRow> {
	let mut rows = Vec::new();
	for (name, generator) in routines.list_generators() {
		add_generator(&mut rows, name, &*generator);
	}
	sort_generators(&mut rows);
	rows
}

fn add_generator(rows: &mut Vec<GeneratorRow>, name: String, generator: &dyn Generator) {
	let arity = generator.arity();
	let counts = arg_counts(arity);
	let row = build_generator_row(name, generator, counts);
	rows.push(row);
}

fn build_generator_row(name: String, generator: &dyn Generator, (args_min, args_max): ArgCounts) -> GeneratorRow {
	GeneratorRow {
		namespace: name.rsplit_once("::").map(|(ns, _)| ns.to_string()),
		description: generator.info().description.clone(),
		name,
		args_min,
		args_max,
	}
}

fn sort_generators(rows: &mut [GeneratorRow]) {
	rows.sort_by(|a, b| a.name.cmp(&b.name));
}

struct UnknownVirtualScanNode {
	namespace: String,
	name: String,
}

impl QueryNode for UnknownVirtualScanNode {
	fn layout(&self) -> &RowLayout {
		&NO_COLUMNS
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		return_error!(virtual_table_not_found(&self.namespace, &self.name));
	}

	fn describe(&self) -> (&'static str, String) {
		("UnknownVirtualScanNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
