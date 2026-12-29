// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod column;
mod config;
mod exists;
mod identity;
mod not_found;
mod object;
mod procedure;
mod view;

use reifydb_value::error::{Diagnostic, IntoDiagnostic};

use crate::error::{
	CatalogError,
	diagnostic::{
		column::{
			auto_increment_invalid_type, column_already_exists, column_not_found,
			column_property_already_exists, dictionary_column_unsupported, dictionary_id_type_optional,
			dictionary_id_type_unsupported, dictionary_type_mismatch, dictionary_type_unsupported,
			dictionary_value_type_optional, enum_column_on_existing_table, enum_column_unsupported,
			partition_column_type_unsupported, partition_columns_mismatch, primary_key_already_exists,
			primary_key_column_not_found, primary_key_empty, primary_key_not_found, required_column_on_rows,
			table_alter_in_use, table_not_partitioned,
		},
		config::{
			config_invalid_value, config_storage_key_not_found, config_type_mismatch, config_value_invalid,
			invalid_binding_config, series_encoding_config_corrupt, sink_config_corrupt,
			sink_config_encode, source_config_corrupt, source_config_encode, sum_type_corrupt,
		},
		exists::{already_exists, hook_kind_mismatch, name_taken, queue_owned_by_view},
		identity::{
			authentication_method_host_secret_missing, authentication_method_in_use,
			authentication_method_not_declared, authentication_method_properties,
			authentication_properties, identity_attribute_name_invalid, identity_attribute_optional,
			identity_attribute_type_unsupported, identity_attribute_value_invalid,
			identity_attribute_value_none, identity_kind_invalid, missing_method_setting,
			policy_invalid_operation, promote_guest_not_allowed, unknown_authentication_provider,
			unknown_method_setting, unknown_policy_target_type,
		},
		not_found::not_found,
		object::{in_use, invalid_definition, invalid_relationship, relationship_junction_mismatch},
		procedure::{
			cannot_drop_ephemeral_procedure, cannot_register_persistent_as_ephemeral,
			ephemeral_procedure_id_collision, migration_hash_mismatch, migration_no_rollback_body,
		},
		view::{
			durable_subscription_queue_view, namespace_has_windowed_view_group_member,
			system_namespace_reserved, windowed_view_group_member, windowed_view_group_namespace_not_empty,
		},
	},
};

impl IntoDiagnostic for CatalogError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			CatalogError::AlreadyExists {
				kind,
				namespace,
				name,
				fragment,
			} => already_exists(kind, namespace, name, fragment),
			CatalogError::NotFound {
				kind,
				namespace,
				name,
				fragment,
			} => not_found(kind, namespace, name, fragment),
			CatalogError::IdentityAttributeTypeUnsupported {
				name,
				value_type,
				fragment,
			} => identity_attribute_type_unsupported(name, value_type, fragment),
			CatalogError::IdentityAttributeValueInvalid {
				name,
				expected,
				actual,
				fragment,
			} => identity_attribute_value_invalid(name, expected, actual, fragment),
			CatalogError::IdentityAttributeValueNone {
				name,
				expected,
				fragment,
			} => identity_attribute_value_none(name, expected, fragment),
			CatalogError::IdentityAttributeOptional {
				name,
				fragment,
			} => identity_attribute_optional(name, fragment),
			CatalogError::IdentityAttributeNameInvalid {
				name,
				reason,
				fragment,
			} => identity_attribute_name_invalid(name, reason, fragment),
			CatalogError::IdentityKindInvalid {
				name,
				reason,
				fragment,
			} => identity_kind_invalid(name, reason, fragment),
			CatalogError::MigrationNoRollbackBody {
				name,
				fragment,
			} => migration_no_rollback_body(name, fragment),
			CatalogError::MigrationHashMismatch {
				name,
				expected: _,
				actual: _,
				expected_hex,
				actual_hex,
				fragment,
			} => migration_hash_mismatch(name, expected_hex, actual_hex, fragment),
			CatalogError::ColumnAlreadyExists {
				kind,
				namespace,
				name,
				column,
				fragment,
			} => column_already_exists(kind, namespace, name, column, fragment),
			CatalogError::DictionaryTypeMismatch {
				column,
				column_type,
				dictionary,
				dictionary_value_type,
				fragment,
			} => dictionary_type_mismatch(column, column_type, dictionary, dictionary_value_type, fragment),
			CatalogError::EnumColumnUnsupported {
				owner,
				column,
				sumtype,
				optional,
				fragment,
			} => enum_column_unsupported(owner, column, sumtype, optional, fragment),
			CatalogError::EnumColumnOnExistingTable {
				column,
				sumtype,
				fragment,
			} => enum_column_on_existing_table(column, sumtype, fragment),
			CatalogError::DictionaryTypeUnsupported {
				dictionary,
				ty,
				fragment,
			} => dictionary_type_unsupported(dictionary, ty, fragment),
			CatalogError::DictionaryValueTypeOptional {
				dictionary,
				fragment,
			} => dictionary_value_type_optional(dictionary, fragment),
			CatalogError::DictionaryIdTypeOptional {
				dictionary,
				fragment,
			} => dictionary_id_type_optional(dictionary, fragment),
			CatalogError::DictionaryIdTypeUnsupported {
				dictionary,
				ty,
				fragment,
			} => dictionary_id_type_unsupported(dictionary, ty, fragment),
			CatalogError::RequiredColumnOnRows {
				namespace,
				table,
				column,
				ty,
				fragment,
			} => required_column_on_rows(namespace, table, column, ty, fragment),
			CatalogError::TableNotPartitioned {
				namespace,
				table,
				fragment,
			} => table_not_partitioned(namespace, table, fragment),
			CatalogError::PartitionColumnsMismatch {
				namespace,
				table,
				columns,
				fragment,
			} => partition_columns_mismatch(namespace, table, columns, fragment),
			CatalogError::PartitionColumnTypeUnsupported {
				column,
				ty,
				fragment,
			} => partition_column_type_unsupported(column, ty, fragment),
			CatalogError::DictionaryColumnUnsupported {
				column,
				ty,
				fragment,
			} => dictionary_column_unsupported(column, ty, fragment),
			CatalogError::AutoIncrementInvalidType {
				column,
				ty,
				fragment,
			} => auto_increment_invalid_type(column, ty, fragment),
			CatalogError::ColumnPropertyAlreadyExists {
				policy,
				column,
			} => column_property_already_exists(policy, column),
			CatalogError::EphemeralProcedureIdCollision {
				first,
				second,
				id,
			} => ephemeral_procedure_id_collision(first, second, id),
			CatalogError::PrimaryKeyEmpty {
				fragment,
			} => primary_key_empty(fragment),
			CatalogError::PrimaryKeyAlreadyExists {
				namespace,
				table,
				columns,
				fragment,
			} => primary_key_already_exists(namespace, table, columns, fragment),
			CatalogError::PrimaryKeyNotFound {
				namespace,
				table,
				fragment,
			} => primary_key_not_found(namespace, table, fragment),
			CatalogError::PrimaryKeyColumnNotFound {
				fragment,
				column_id,
			} => primary_key_column_not_found(fragment, column_id),
			CatalogError::RelationshipJunctionMismatch {
				fragment,
				cardinality,
				has_junction,
			} => relationship_junction_mismatch(fragment, cardinality, has_junction),
			CatalogError::ColumnNotFound {
				kind,
				namespace,
				name,
				column,
				fragment,
			} => column_not_found(kind, namespace, name, column, fragment),
			CatalogError::ConfigStorageKeyNotFound(key) => config_storage_key_not_found(key),
			CatalogError::ConfigValueInvalid(key) => config_value_invalid(key),
			CatalogError::ConfigTypeMismatch {
				key,
				expected,
				actual,
			} => config_type_mismatch(key, expected, actual),
			CatalogError::ConfigInvalidValue {
				key,
				reason,
			} => config_invalid_value(key, reason),
			CatalogError::WindowedViewGroupMember {
				view,
				group,
				fragment,
			} => windowed_view_group_member(view, group, fragment),
			CatalogError::DurableSubscriptionQueueView {
				view,
				subscription,
				fragment,
			} => durable_subscription_queue_view(view, subscription, fragment),
			CatalogError::SystemNamespaceReserved {
				namespace,
				fragment,
			} => system_namespace_reserved(namespace, fragment),
			CatalogError::NamespaceHasWindowedViewGroupMember {
				namespace,
				group,
				fragment,
			} => namespace_has_windowed_view_group_member(namespace, group, fragment),
			CatalogError::InUse {
				kind,
				namespace,
				name,
				dependents,
				fragment,
			} => in_use(kind, namespace, name, dependents, fragment),
			CatalogError::TableAlterInUse {
				namespace,
				table,
				dependents,
				fragment,
			} => table_alter_in_use(namespace, table, dependents, fragment),
			CatalogError::CannotDropEphemeralProcedure {
				kind,
				name,
				fragment,
			} => cannot_drop_ephemeral_procedure(kind, name, fragment),
			CatalogError::CannotRegisterPersistentAsEphemeral {
				kind,
			} => cannot_register_persistent_as_ephemeral(kind),
			CatalogError::PolicyInvalidOperation {
				target_type,
				operation,
				valid,
				policy_name,
			} => policy_invalid_operation(target_type, operation, valid, policy_name),
			CatalogError::InvalidBindingConfig {
				reason,
				fragment,
			} => invalid_binding_config(reason, fragment),
			CatalogError::InvalidRelationship {
				reason,
				fragment,
			} => invalid_relationship(reason, fragment),
			CatalogError::SeriesEncodingConfigCorrupt {
				name,
				reason,
			} => series_encoding_config_corrupt(name, reason),
			CatalogError::AuthenticationMethodProperties {
				method,
				reason,
			} => authentication_method_properties(method, reason),
			CatalogError::AuthenticationProperties {
				id,
				reason,
			} => authentication_properties(id, reason),
			CatalogError::SourceConfigCorrupt {
				name,
				reason,
			} => source_config_corrupt(name, reason),
			CatalogError::SinkConfigCorrupt {
				name,
				reason,
			} => sink_config_corrupt(name, reason),
			CatalogError::SumTypeCorrupt {
				id,
				reason,
			} => sum_type_corrupt(id, reason),
			CatalogError::SourceConfigEncode {
				name,
				reason,
			} => source_config_encode(name, reason),
			CatalogError::QueueOwnedByView {
				name,
				operation,
				help,
				fragment,
			} => queue_owned_by_view(name, operation, help, fragment),
			CatalogError::HookKindMismatch {
				hook,
				path,
				actual,
				fragment,
			} => hook_kind_mismatch(hook, path, actual, fragment),
			CatalogError::NameTaken {
				existing,
				namespace,
				name,
				fragment,
			} => name_taken(existing, namespace, name, fragment),
			CatalogError::WindowedViewGroupNamespaceNotEmpty {
				group,
				namespace,
				holds,
				name,
				fragment,
			} => windowed_view_group_namespace_not_empty(group, namespace, holds, name, fragment),
			CatalogError::InvalidDefinition {
				kind,
				name,
				field,
				reason,
				fragment,
			} => invalid_definition(kind, name, field, reason, fragment),
			CatalogError::SinkConfigEncode {
				name,
				reason,
			} => sink_config_encode(name, reason),
			CatalogError::AuthenticationMethodNotDeclared {
				method,
			} => authentication_method_not_declared(method),
			CatalogError::AuthenticationMethodInUse {
				method,
				credentials,
			} => authentication_method_in_use(method, credentials),
			CatalogError::PromoteGuestNotAllowed {
				method,
			} => promote_guest_not_allowed(method),
			CatalogError::UnknownMethodSetting {
				method,
				key,
			} => unknown_method_setting(method, key),
			CatalogError::UnknownAuthenticationProvider {
				name,
				registered,
			} => unknown_authentication_provider(name, registered),
			CatalogError::AuthenticationMethodHostSecretMissing {
				method,
				key,
			} => authentication_method_host_secret_missing(method, key),
			CatalogError::MissingMethodSetting {
				method,
				key,
			} => missing_method_setting(method, key),
			CatalogError::UnknownPolicyTargetType {
				text,
			} => unknown_policy_target_type(text),
		}
	}
}
