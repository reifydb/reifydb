// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_catalog_api::catalog::cache::CatalogCacheApi;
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

use crate::cache::CatalogCache;

impl CatalogCacheApi for CatalogCache {
	fn set_namespace(&self, id: NamespaceId, version: CommitVersion, namespace: Option<Namespace>) {
		CatalogCache::set_namespace(self, id, version, namespace)
	}

	fn find_view_by_name_at(&self, namespace: NamespaceId, name: &str, version: CommitVersion) -> Option<View> {
		CatalogCache::find_view_by_name_at(self, namespace, name, version)
	}

	fn find_view(&self, view: ViewId) -> Option<View> {
		CatalogCache::find_view(self, view)
	}

	fn find_flow(&self, flow: FlowId) -> Option<Flow> {
		CatalogCache::find_flow(self, flow)
	}

	fn find_dictionary(&self, dictionary: DictionaryId) -> Option<Dictionary> {
		CatalogCache::find_dictionary(self, dictionary)
	}

	fn find_row_shape(&self, id: RowShapeId) -> Option<RegisteredRowShape> {
		CatalogCache::find_row_shape(self, id)
	}

	fn find_namespace(&self, namespace: NamespaceId) -> Option<Namespace> {
		CatalogCache::find_namespace(self, namespace)
	}

	fn find_procedure(&self, procedure: ProcedureId) -> Option<Procedure> {
		CatalogCache::find_procedure(self, procedure)
	}

	fn find_ws_binding_by_name(&self, name: &str) -> Option<Binding> {
		CatalogCache::find_ws_binding_by_name(self, name)
	}

	fn find_grpc_binding_by_name(&self, name: &str) -> Option<Binding> {
		CatalogCache::find_grpc_binding_by_name(self, name)
	}

	fn list_http_bindings(&self) -> Vec<Binding> {
		CatalogCache::list_http_bindings(self)
	}

	fn set_dictionary(&self, id: DictionaryId, version: CommitVersion, dictionary: Option<Dictionary>) {
		CatalogCache::set_dictionary(self, id, version, dictionary)
	}

	fn set_config(&self, key: ConfigKey, version: CommitVersion, value: Value) -> Result<(), ValueError> {
		CatalogCache::set_config(self, key, version, value)
	}

	fn get_config(&self, key: ConfigKey) -> Value {
		CatalogCache::get_config(self, key)
	}

	fn find_dictionary_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Dictionary> {
		CatalogCache::find_dictionary_by_name_at(self, namespace, name, version)
	}

	fn find_table_by_name_at(&self, namespace: NamespaceId, name: &str, version: CommitVersion) -> Option<Table> {
		CatalogCache::find_table_by_name_at(self, namespace, name, version)
	}

	fn find_namespace_by_name_at(&self, namespace: &str, version: CommitVersion) -> Option<Namespace> {
		CatalogCache::find_namespace_by_name_at(self, namespace, version)
	}

	fn find_ringbuffer_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<RingBuffer> {
		CatalogCache::find_ringbuffer_by_name_at(self, namespace, name, version)
	}

	fn find_series_by_name_at(&self, namespace: NamespaceId, name: &str, version: CommitVersion) -> Option<Series> {
		CatalogCache::find_series_by_name_at(self, namespace, name, version)
	}

	fn find_role_by_name_at(&self, name: &str, version: CommitVersion) -> Option<Role> {
		CatalogCache::find_role_by_name_at(self, name, version)
	}

	fn find_identity_by_name_at(&self, name: &str, version: CommitVersion) -> Option<Identity> {
		CatalogCache::find_identity_by_name_at(self, name, version)
	}

	fn find_authentication_method_by_name_at(
		&self,
		name: &str,
		version: CommitVersion,
	) -> Option<AuthenticationMethod> {
		CatalogCache::find_authentication_method_by_name_at(self, name, version)
	}

	fn list_all_policies_at(&self, version: CommitVersion) -> Vec<Policy> {
		CatalogCache::list_all_policies_at(self, version)
	}

	fn list_all_flows_at(&self, version: CommitVersion) -> Vec<Flow> {
		CatalogCache::list_all_flows_at(self, version)
	}

	fn list_policy_operations(&self, policy_id: PolicyId) -> Option<Vec<PolicyOperation>> {
		CatalogCache::list_policy_operations(self, policy_id)
	}

	fn find_row_settings(&self, storage: StorageId) -> Option<RowSettings> {
		CatalogCache::find_row_settings(self, storage)
	}

	fn find_granted_roles_at(&self, identity: IdentityId, version: CommitVersion) -> Vec<GrantedRole> {
		CatalogCache::find_granted_roles_at(self, identity, version)
	}

	fn find_identity_attribute_values_at(
		&self,
		identity: IdentityId,
		version: CommitVersion,
	) -> Vec<IdentityAttributeValue> {
		CatalogCache::find_identity_attribute_values_at(self, identity, version)
	}

	fn set_granted_role(
		&self,
		identity: IdentityId,
		role: u64,
		version: CommitVersion,
		granted_role: Option<GrantedRole>,
	) {
		CatalogCache::set_granted_role(self, identity, role, version, granted_role)
	}

	fn set_identity_attribute_value(
		&self,
		identity: IdentityId,
		attribute: IdentityAttributeId,
		version: CommitVersion,
		value: Option<IdentityAttributeValue>,
	) {
		CatalogCache::set_identity_attribute_value(self, identity, attribute, version, value)
	}

	fn trim(&self, cutoff: CommitVersion) -> usize {
		CatalogCache::trim(self, cutoff)
	}

	fn row_shapes_by_owner(&self) -> BTreeMap<StorageId, Vec<RowShapeId>> {
		CatalogCache::row_shapes_by_owner(self)
	}

	fn remove_row_shape(&self, id: RowShapeId) {
		CatalogCache::remove_row_shape(self, id)
	}
}
