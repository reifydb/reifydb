// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	constraint::{Constraint, TypeConstraint},
	value_type::type_spec::TypeSpec,
};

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
pub mod migrations;
pub mod namespaces;
pub mod operator_libary;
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
pub mod queue_stats;
pub mod queues;
pub mod relationships;
pub mod ringbuffers;
pub mod roles;
pub mod row_sequences;
pub mod row_shape_fields;
pub mod row_shapes;
pub mod sequences;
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

pub(crate) fn type_constraint_text(type_constraint: &TypeConstraint) -> String {
	let ty = TypeSpec {
		value_type: type_constraint.get_type(),
		optional: type_constraint.is_optional(),
	};
	match type_constraint.constraint() {
		None => ty.to_string(),
		Some(Constraint::BytesMax(max)) => format!("{ty}({})", max.bytes()),
		Some(Constraint::Dictionary(id, id_type)) => format!("{ty} dictionary {} {id_type}", id.to_u64()),
		Some(Constraint::SumType(id)) => format!("{ty} sumtype {}", id.to_u64()),
	}
}

#[cfg(test)]
mod tests;
