// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::shape::{id::RowShapeId, registered::RegisteredRowShape};
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		authentication_method::AuthenticationMethod,
		binding::Binding,
		config::ConfigKey,
		dictionary::Dictionary,
		flow::{Flow, FlowId},
		id::{
			object::{NamespaceId, ViewId},
			routine::ProcedureId,
		},
		identity::{GrantedRole, Identity, IdentityAttributeId, IdentityAttributeValue, Role},
		namespace::Namespace,
		policy::{Policy, PolicyId, PolicyOperation},
		procedure::Procedure,
		ringbuffer::RingBuffer,
		series::Series,
		storage::StorageId,
		table::Table,
		view::View,
	},
	row::RowSettings,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, dictionary::DictionaryId, identity::IdentityId},
};

pub trait CatalogCacheApi: Send + Sync {
	fn set_namespace(&self, id: NamespaceId, version: CommitVersion, namespace: Option<Namespace>);

	fn find_view_by_name_at(&self, namespace: NamespaceId, name: &str, version: CommitVersion) -> Option<View>;

	fn find_view(&self, view: ViewId) -> Option<View>;

	fn find_flow(&self, flow: FlowId) -> Option<Flow>;

	fn find_dictionary(&self, dictionary: DictionaryId) -> Option<Dictionary>;

	fn find_row_shape(&self, id: RowShapeId) -> Option<RegisteredRowShape>;

	fn find_namespace(&self, namespace: NamespaceId) -> Option<Namespace>;

	fn find_procedure(&self, procedure: ProcedureId) -> Option<Procedure>;

	fn find_ws_binding_by_name(&self, name: &str) -> Option<Binding>;

	fn find_grpc_binding_by_name(&self, name: &str) -> Option<Binding>;

	fn list_http_bindings(&self) -> Vec<Binding>;

	fn set_dictionary(&self, id: DictionaryId, version: CommitVersion, dictionary: Option<Dictionary>);

	fn set_config(&self, key: ConfigKey, version: CommitVersion, value: Value) -> Result<(), ValueError>;

	fn get_config(&self, key: ConfigKey) -> Value;

	fn find_dictionary_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Dictionary>;

	fn find_table_by_name_at(&self, namespace: NamespaceId, name: &str, version: CommitVersion) -> Option<Table>;

	fn find_namespace_by_name_at(&self, namespace: &str, version: CommitVersion) -> Option<Namespace>;

	fn find_ringbuffer_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<RingBuffer>;

	fn find_series_by_name_at(&self, namespace: NamespaceId, name: &str, version: CommitVersion) -> Option<Series>;

	fn find_role_by_name_at(&self, name: &str, version: CommitVersion) -> Option<Role>;

	fn find_identity_by_name_at(&self, name: &str, version: CommitVersion) -> Option<Identity>;

	fn find_authentication_method_by_name_at(
		&self,
		name: &str,
		version: CommitVersion,
	) -> Option<AuthenticationMethod>;

	fn list_all_policies_at(&self, version: CommitVersion) -> Vec<Policy>;

	fn list_all_flows_at(&self, version: CommitVersion) -> Vec<Flow>;

	fn list_policy_operations(&self, policy_id: PolicyId) -> Option<Vec<PolicyOperation>>;

	fn find_row_settings(&self, storage: StorageId) -> Option<RowSettings>;

	fn find_granted_roles_at(&self, identity: IdentityId, version: CommitVersion) -> Vec<GrantedRole>;

	fn find_identity_attribute_values_at(
		&self,
		identity: IdentityId,
		version: CommitVersion,
	) -> Vec<IdentityAttributeValue>;

	fn set_granted_role(
		&self,
		identity: IdentityId,
		role: u64,
		version: CommitVersion,
		granted_role: Option<GrantedRole>,
	);

	fn set_identity_attribute_value(
		&self,
		identity: IdentityId,
		attribute: IdentityAttributeId,
		version: CommitVersion,
		value: Option<IdentityAttributeValue>,
	);

	fn trim(&self, cutoff: CommitVersion) -> usize;

	fn row_shapes_by_owner(&self) -> BTreeMap<StorageId, Vec<RowShapeId>>;

	fn remove_row_shape(&self, id: RowShapeId);
}
