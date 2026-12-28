// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	authentication::AuthenticationId,
	config::{AcceptError, ConfigKey},
};
use reifydb_value::{
	error::{IntoDiagnostic, ValueError},
	fragment::Fragment,
	util::hash::Hash128,
	value::{sumtype::SumTypeId, value_type::ValueType},
};

use crate::error::kind::{CatalogObjectKind, NameKind};

mod diagnostic;
pub mod kind;

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
	#[error("{kind} `{namespace}::{name}` already exists")]
	AlreadyExists {
		kind: CatalogObjectKind,
		namespace: String,
		name: String,
		fragment: Fragment,
	},

	#[error("{kind} `{namespace}::{name}` not found")]
	NotFound {
		kind: CatalogObjectKind,
		namespace: String,
		name: String,
		fragment: Fragment,
	},

	#[error("migration `{name}` has no rollback body")]
	MigrationNoRollbackBody {
		name: String,
		fragment: Fragment,
	},

	#[error("user attribute `{name}` has unsupported type `{value_type}`")]
	IdentityAttributeTypeUnsupported {
		name: String,
		value_type: ValueType,
		fragment: Fragment,
	},

	#[error("user attribute `{name}` expects `{expected}`, got `{actual}`")]
	IdentityAttributeValueInvalid {
		name: String,
		expected: ValueType,
		actual: ValueType,
		fragment: Fragment,
	},

	#[error("user attribute `{name}` expects `{expected}`, found none")]
	IdentityAttributeValueNone {
		name: String,
		expected: ValueType,
		fragment: Fragment,
	},

	#[error("user attribute `{name}` cannot be optional")]
	IdentityAttributeOptional {
		name: String,
		fragment: Fragment,
	},

	#[error("user attribute name `{name}` is not allowed: {reason}")]
	IdentityAttributeNameInvalid {
		name: String,
		reason: String,
		fragment: Fragment,
	},

	#[error("operation on `{name}` is not allowed: {reason}")]
	IdentityKindInvalid {
		name: String,
		reason: String,
		fragment: Fragment,
	},

	#[error("migration `{name}` content has changed since registration: was {expected_hex}, now {actual_hex}")]
	MigrationHashMismatch {
		name: String,
		expected: Hash128,
		actual: Hash128,
		expected_hex: String,
		actual_hex: String,
		fragment: Fragment,
	},

	#[error("column `{column}` already exists in {kind} `{namespace}::{name}`")]
	ColumnAlreadyExists {
		kind: CatalogObjectKind,
		namespace: String,
		name: String,
		column: String,
		fragment: Fragment,
	},

	#[error(
		"column `{column}` type `{column_type}` does not match dictionary `{dictionary}` value type `{dictionary_value_type}`"
	)]
	DictionaryTypeMismatch {
		column: String,
		column_type: ValueType,
		dictionary: String,
		dictionary_value_type: ValueType,
		fragment: Fragment,
	},

	#[error("dictionary `{dictionary}` does not support type `{ty}`")]
	DictionaryTypeUnsupported {
		dictionary: String,
		ty: ValueType,
		fragment: Fragment,
	},

	#[error("dictionary `{dictionary}` value type cannot be optional")]
	DictionaryValueTypeOptional {
		dictionary: String,
		fragment: Fragment,
	},

	#[error("dictionary `{dictionary}` id type cannot be optional")]
	DictionaryIdTypeOptional {
		dictionary: String,
		fragment: Fragment,
	},

	#[error("dictionary `{dictionary}` id type must be an unsigned integer, got `{ty}`")]
	DictionaryIdTypeUnsupported {
		dictionary: String,
		ty: ValueType,
		fragment: Fragment,
	},

	#[error("column `{column}` is required, but table `{namespace}::{table}` already holds rows")]
	RequiredColumnOnRows {
		namespace: String,
		table: String,
		column: String,
		ty: ValueType,
		fragment: Fragment,
	},

	#[error("table `{namespace}::{table}` is not partitioned")]
	TableNotPartitioned {
		namespace: String,
		table: String,
		fragment: Fragment,
	},

	#[error("table `{namespace}::{table}` is partitioned by other columns")]
	PartitionColumnsMismatch {
		namespace: String,
		table: String,
		columns: Vec<String>,
		fragment: Fragment,
	},

	#[error("a partition of column `{column}` of type `{ty}` cannot be named")]
	PartitionColumnTypeUnsupported {
		column: String,
		ty: ValueType,
		fragment: Fragment,
	},

	#[error("column `{column}` of type `{ty}` cannot use a dictionary")]
	DictionaryColumnUnsupported {
		column: String,
		ty: ValueType,
		fragment: Fragment,
	},

	#[error("auto increment is not supported for type `{ty}`")]
	AutoIncrementInvalidType {
		column: String,
		ty: ValueType,
		fragment: Fragment,
	},

	#[error("policy `{policy}` already exists for column `{column}`")]
	ColumnPropertyAlreadyExists {
		policy: String,
		column: String,
	},

	#[error("ephemeral procedure id collision: `{first}` and `{second}` both hash to {id}")]
	EphemeralProcedureIdCollision {
		first: String,
		second: String,
		id: u64,
	},

	#[error("primary key must contain at least one column")]
	PrimaryKeyEmpty {
		fragment: Fragment,
	},

	#[error("table `{namespace}::{table}` already has a primary key")]
	PrimaryKeyAlreadyExists {
		namespace: String,
		table: String,
		columns: Vec<String>,
		fragment: Fragment,
	},

	#[error("table `{namespace}::{table}` has no primary key")]
	PrimaryKeyNotFound {
		namespace: String,
		table: String,
		fragment: Fragment,
	},

	#[error("column with ID {column_id} not found for primary key")]
	PrimaryKeyColumnNotFound {
		fragment: Fragment,
		column_id: u64,
	},

	#[error(
		"relationship cardinality `{cardinality}` is inconsistent with the THROUGH clause (has_junction={has_junction})"
	)]
	RelationshipJunctionMismatch {
		fragment: Fragment,
		cardinality: String,
		has_junction: bool,
	},

	#[error("column `{column}` not found in {kind} `{namespace}`.`{name}`")]
	ColumnNotFound {
		kind: CatalogObjectKind,
		namespace: String,
		name: String,
		column: String,
		fragment: Fragment,
	},

	#[error("view `{view}` is a member of windowed view group `{group}`")]
	WindowedViewGroupMember {
		view: String,
		group: String,
		fragment: Fragment,
	},

	#[error("view `{view}` is the queue of durable subscription `{subscription}`")]
	DurableSubscriptionQueueView {
		view: String,
		subscription: String,
		fragment: Fragment,
	},

	#[error("namespace `{namespace}` is reserved for the engine")]
	SystemNamespaceReserved {
		namespace: String,
		fragment: Fragment,
	},

	#[error("namespace `{namespace}` holds members of windowed view group `{group}`")]
	NamespaceHasWindowedViewGroupMember {
		namespace: String,
		group: String,
		fragment: Fragment,
	},

	#[error("cannot drop {kind} because it is in use")]
	InUse {
		kind: CatalogObjectKind,
		namespace: String,
		name: Option<String>,
		dependents: String,
		fragment: Fragment,
	},

	#[error("cannot alter the columns of table `{namespace}::{table}` because it is read by {dependents}")]
	TableAlterInUse {
		namespace: String,
		table: String,
		dependents: String,
		fragment: Fragment,
	},

	#[error(
		"cannot drop {kind} procedure `{name}`: in-process/extern-C/extern-wasm procedures are managed by the runtime registry, not DDL"
	)]
	CannotDropEphemeralProcedure {
		kind: String,
		name: String,
		fragment: Fragment,
	},

	#[error(
		"cannot register {kind} procedure as ephemeral: only InProcess/ExternC/ExternWasm variants are accepted"
	)]
	CannotRegisterPersistentAsEphemeral {
		kind: String,
	},

	#[error("unknown config key `{0}`")]
	ConfigStorageKeyNotFound(String),

	#[error("config value for key `{0}` cannot be none")]
	ConfigValueInvalid(String),

	#[error("config value for key `{key}` must be of type `{expected:?}`, got `{actual}`")]
	ConfigTypeMismatch {
		key: String,
		expected: Vec<ValueType>,
		actual: ValueType,
	},

	#[error("config value for key `{key}` is invalid: {reason}")]
	ConfigInvalidValue {
		key: String,
		reason: String,
	},

	#[error("unknown operation `{operation}` for {target_type} policy")]
	PolicyInvalidOperation {
		target_type: &'static str,
		operation: String,
		valid: &'static [&'static str],
		policy_name: Option<String>,
	},

	#[error("invalid binding config: {reason}")]
	InvalidBindingConfig {
		reason: String,
		fragment: Fragment,
	},

	#[error("invalid {kind} `{name}`: {field} {reason}")]
	InvalidDefinition {
		kind: CatalogObjectKind,
		name: String,
		field: &'static str,
		reason: String,
		fragment: Fragment,
	},

	#[error("queue `{name}` belongs to its queue view: {operation} is not allowed")]
	QueueOwnedByView {
		name: String,
		operation: &'static str,
		help: &'static str,
		fragment: Fragment,
	},

	#[error("name `{namespace}::{name}` is already taken by a {existing}")]
	NameTaken {
		existing: NameKind,
		namespace: String,
		name: String,
		fragment: Fragment,
	},

	#[error("hook for {hook} `{path}` can never run: it is a {actual}")]
	HookKindMismatch {
		hook: NameKind,
		path: String,
		actual: NameKind,
		fragment: Fragment,
	},

	#[error("cannot drop windowed view group `{group}`: its namespace `{namespace}` still holds {holds} `{name}`")]
	WindowedViewGroupNamespaceNotEmpty {
		group: String,
		namespace: String,
		holds: NameKind,
		name: String,
		fragment: Fragment,
	},

	#[error("invalid relationship: {reason}")]
	InvalidRelationship {
		reason: String,
		fragment: Fragment,
	},

	#[error("stored config of block encoding '{name}' does not decode: {reason}")]
	SeriesEncodingConfigCorrupt {
		name: String,
		reason: String,
	},

	#[error("properties of authentication method '{method}' are not valid JSON: {reason}")]
	AuthenticationMethodProperties {
		method: String,
		reason: String,
	},

	#[error("properties of authentication `{id}` are not valid JSON: {reason}")]
	AuthenticationProperties {
		id: AuthenticationId,
		reason: String,
	},

	#[error("stored config of source '{name}' does not decode: {reason}")]
	SourceConfigCorrupt {
		name: String,
		reason: String,
	},

	#[error("stored config of sink '{name}' does not decode: {reason}")]
	SinkConfigCorrupt {
		name: String,
		reason: String,
	},

	#[error("stored sumtype {id} does not decode: {reason}")]
	SumTypeCorrupt {
		id: SumTypeId,
		reason: String,
	},

	#[error("config of source '{name}' does not encode: {reason}")]
	SourceConfigEncode {
		name: String,
		reason: String,
	},

	#[error("config of sink '{name}' does not encode: {reason}")]
	SinkConfigEncode {
		name: String,
		reason: String,
	},

	#[error("credential uses authentication method `{method}`, which is not declared")]
	AuthenticationMethodNotDeclared {
		method: String,
	},

	#[error("authentication method `{method}` is used by {credentials} credentials")]
	AuthenticationMethodInUse {
		method: String,
		credentials: usize,
	},

	#[error("authentication method `{method}` cannot promote guests")]
	PromoteGuestNotAllowed {
		method: String,
	},

	#[error("authentication method `{method}` has no setting `{key}`")]
	UnknownMethodSetting {
		method: String,
		key: String,
	},

	#[error("unknown authentication provider `{name}`")]
	UnknownAuthenticationProvider {
		name: String,
		registered: Vec<String>,
	},

	#[error("authentication method `{method}` requires setting `{key}`")]
	MissingMethodSetting {
		method: String,
		key: String,
	},

	#[error("authentication method `{method}` needs a host secret `{key}`")]
	AuthenticationMethodHostSecretMissing {
		method: String,
		key: String,
	},

	#[error("unknown policy target type `{text}`")]
	UnknownPolicyTargetType {
		text: String,
	},
}

impl From<(ConfigKey, AcceptError)> for CatalogError {
	fn from((key, err): (ConfigKey, AcceptError)) -> Self {
		match err {
			AcceptError::TypeMismatch {
				expected,
				actual,
			} => CatalogError::ConfigTypeMismatch {
				key: key.to_string(),
				expected,
				actual,
			},
			AcceptError::InvalidValue(reason) => CatalogError::ConfigInvalidValue {
				key: key.to_string(),
				reason,
			},
		}
	}
}

impl From<CatalogError> for ValueError {
	fn from(err: CatalogError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
