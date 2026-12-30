// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod authentication;
pub mod authentication_method;
pub mod binding;
pub mod column_block;
pub mod config;
pub mod dictionary;
pub mod durable_subscription;
pub mod flow;
pub mod granted_role;
pub mod handler;
pub mod identity;
pub mod identity_attribute;
pub mod identity_attribute_value;
pub mod load;
pub mod migration;
pub mod namespace;
pub mod policy;
pub mod primary_key;
pub mod procedure;
pub mod queue;
pub mod relationship;
pub mod ringbuffer;
pub mod role;
pub mod row_settings;
pub mod row_shape;
pub mod series;
pub mod sink;
pub mod source;
pub mod sumtype;
pub mod table;
pub mod test;
mod trim;
pub mod view;
mod vtable_user;
pub mod windowed_view_group;

#[cfg(reifydb_assertions)]
use std::collections::BTreeSet;
use std::{
	ops,
	sync::{Arc, OnceLock},
};

use crossbeam_skiplist::SkipMap;
use reifydb_catalog_api::error::CatalogError;
use reifydb_codec::row::shape::{id::RowShapeId, registered::RegisteredRowShape};
use reifydb_core::util::multi::MultiVersionContainer;
use reifydb_model::{
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::catalog::{
		authentication::{Authentication, AuthenticationId},
		authentication_method::{AuthenticationMethod, AuthenticationMethodId},
		binding::Binding,
		column_block::ColumnBlock,
		config::{Config, ConfigKey, GetConfig},
		dictionary::Dictionary,
		durable_subscription::DurableSubscription,
		flow::{FlowEntry, FlowId},
		handler::Handler,
		id::{
			buffer::{QueueId, RingBufferId, SeriesId},
			column::ColumnBlockId,
			connector::{BindingId, SinkId, SourceId},
			index::PrimaryKeyId,
			object::{
				DurableSubscriptionId, NamespaceId, RelationshipId, TableId, ViewId,
				WindowedViewGroupId,
			},
			routine::{HandlerId, MigrationEventId, MigrationId, ProcedureId, TestId},
		},
		identity::{
			GrantedRole, Identity, IdentityAttribute, IdentityAttributeId, IdentityAttributeValue, Role,
			RoleId,
		},
		key::PrimaryKey,
		migration::{Migration, MigrationEvent},
		namespace::Namespace,
		object::ObjectId,
		policy::{Policy, PolicyId, PolicyOperation},
		procedure::Procedure,
		queue::Queue,
		relationship::{Relationship, RelationshipObject},
		ringbuffer::RingBuffer,
		series::Series,
		sink::Sink,
		source::Source,
		storage::StorageId,
		sumtype::SumType,
		table::Table,
		test::Test,
		view::View,
		vtable::{VTable, VTableId},
		windowed_view_group::WindowedViewGroup,
	},
	row::RowSettings,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_transaction_api::interceptor::target::HookTarget;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::DictionaryId,
		identity::IdentityId,
		sumtype::{SumTypeId, VariantRef},
	},
};

use crate::{
	cache::{binding::ProcedureBindings, column_block::SeriesBlocks},
	row_sequence::RowSequenceBlocks,
};

pub type MultiVersionBinding = MultiVersionContainer<Binding>;
pub type MultiVersionNamespace = MultiVersionContainer<Namespace>;
pub type MultiVersionTable = MultiVersionContainer<Table>;
pub type MultiVersionView = MultiVersionContainer<View>;
pub type MultiVersionFlow = MultiVersionContainer<FlowEntry>;
pub type MultiVersionPrimaryKey = MultiVersionContainer<PrimaryKey>;
pub type MultiVersionRelationship = MultiVersionContainer<Relationship>;
pub type MultiVersionDictionary = MultiVersionContainer<Dictionary>;
pub type MultiVersionColumnBlock = MultiVersionContainer<ColumnBlock>;
pub type MultiVersionHandler = MultiVersionContainer<Handler>;
pub type MultiVersionMigration = MultiVersionContainer<Migration>;
pub type MultiVersionMigrationEvent = MultiVersionContainer<MigrationEvent>;
pub type MultiVersionProcedure = MultiVersionContainer<Procedure>;
pub type MultiVersionQueue = MultiVersionContainer<Queue>;
pub type MultiVersionRingBuffer = MultiVersionContainer<RingBuffer>;
pub type MultiVersionSeries = MultiVersionContainer<Series>;
pub type MultiVersionSumType = MultiVersionContainer<SumType>;
pub type MultiVersionIdentity = MultiVersionContainer<Identity>;
pub type MultiVersionRole = MultiVersionContainer<Role>;
pub type MultiVersionGrantedRole = MultiVersionContainer<GrantedRole>;
pub type MultiVersionIdentityAttribute = MultiVersionContainer<IdentityAttribute>;
pub type MultiVersionIdentityAttributeValue = MultiVersionContainer<IdentityAttributeValue>;
pub type MultiVersionPolicy = MultiVersionContainer<Policy>;
pub type MultiVersionAuthenticationMethod = MultiVersionContainer<AuthenticationMethod>;
pub type MultiVersionSource = MultiVersionContainer<Source>;
pub type MultiVersionSink = MultiVersionContainer<Sink>;
pub type MultiVersionWindowedViewGroup = MultiVersionContainer<WindowedViewGroup>;
pub type MultiVersionDurableSubscription = MultiVersionContainer<DurableSubscription>;
pub type MultiVersionRowSettings = MultiVersionContainer<RowSettings>;
pub type MultiVersionConfig = MultiVersionContainer<Value>;
pub type MultiVersionAuthentication = MultiVersionContainer<Authentication>;

#[derive(Debug, Clone)]
pub struct CatalogCache(Arc<CatalogCacheInner>);

#[derive(Debug)]
pub struct CatalogCacheInner {
	pub(crate) hook_targets: OnceLock<Vec<HookTarget>>,

	pub(crate) bindings: SkipMap<BindingId, MultiVersionBinding>,

	pub(crate) bindings_by_procedure: SkipMap<ProcedureId, ProcedureBindings>,

	pub(crate) bindings_by_name: SkipMap<(NamespaceId, String), BindingId>,

	pub(crate) bindings_by_grpc_name: SkipMap<String, BindingId>,

	pub(crate) bindings_by_ws_name: SkipMap<String, BindingId>,

	pub(crate) bindings_http: SkipMap<BindingId, ()>,

	pub(crate) configs: SkipMap<ConfigKey, MultiVersionConfig>,

	#[cfg(reifydb_assertions)]
	pub(crate) pending_config_overrides: Mutex<BTreeSet<ConfigKey>>,

	pub(crate) namespaces: SkipMap<NamespaceId, MultiVersionNamespace>,

	pub(crate) namespaces_by_name: SkipMap<String, NamespaceId>,

	pub(crate) tables: SkipMap<TableId, MultiVersionTable>,

	pub(crate) tables_by_name: SkipMap<(NamespaceId, String), TableId>,

	pub(crate) views: SkipMap<ViewId, MultiVersionView>,

	pub(crate) views_by_name: SkipMap<(NamespaceId, String), ViewId>,

	pub(crate) flows: SkipMap<FlowId, MultiVersionFlow>,

	pub(crate) flows_by_name: SkipMap<(NamespaceId, String), FlowId>,

	pub(crate) transactional_flows: MultiVersionContainer<Arc<[FlowDag]>>,

	pub(crate) procedures: SkipMap<ProcedureId, MultiVersionProcedure>,

	pub(crate) procedures_by_name: SkipMap<(NamespaceId, String), MultiVersionContainer<ProcedureId>>,

	pub(crate) procedures_by_variant: SkipMap<VariantRef, MultiVersionContainer<Vec<ProcedureId>>>,

	pub(crate) tests: SkipMap<TestId, Test>,

	pub(crate) tests_by_name: SkipMap<(NamespaceId, String), TestId>,

	pub(crate) primary_keys: SkipMap<PrimaryKeyId, MultiVersionPrimaryKey>,

	pub(crate) primary_keys_by_object: SkipMap<ObjectId, PrimaryKeyId>,

	pub(crate) row_settings: SkipMap<StorageId, MultiVersionRowSettings>,

	pub(crate) relationships: SkipMap<RelationshipId, MultiVersionRelationship>,

	pub(crate) relationships_by_name: SkipMap<(NamespaceId, RelationshipObject, String), RelationshipId>,

	pub(crate) dictionaries: SkipMap<DictionaryId, MultiVersionDictionary>,

	pub(crate) dictionaries_by_name: SkipMap<(NamespaceId, String), DictionaryId>,

	pub(crate) sumtypes: SkipMap<SumTypeId, MultiVersionSumType>,

	pub(crate) sumtypes_by_name: SkipMap<(NamespaceId, String), SumTypeId>,

	pub(crate) queues: SkipMap<QueueId, MultiVersionQueue>,

	pub(crate) queues_by_name: SkipMap<(NamespaceId, String), QueueId>,

	pub(crate) ringbuffers: SkipMap<RingBufferId, MultiVersionRingBuffer>,

	pub(crate) ringbuffers_by_name: SkipMap<(NamespaceId, String), RingBufferId>,

	pub(crate) series: SkipMap<SeriesId, MultiVersionSeries>,

	pub(crate) series_by_name: SkipMap<(NamespaceId, String), SeriesId>,

	pub(crate) handlers: SkipMap<HandlerId, MultiVersionHandler>,

	pub(crate) handlers_by_name: SkipMap<(NamespaceId, String), MultiVersionContainer<HandlerId>>,

	pub(crate) identities: SkipMap<IdentityId, MultiVersionIdentity>,

	pub(crate) identities_by_name: SkipMap<String, IdentityId>,

	pub(crate) roles: SkipMap<RoleId, MultiVersionRole>,

	pub(crate) roles_by_name: SkipMap<String, RoleId>,

	pub(crate) granted_roles: SkipMap<(IdentityId, RoleId), MultiVersionGrantedRole>,

	pub(crate) identity_attributes: SkipMap<IdentityAttributeId, MultiVersionIdentityAttribute>,

	pub(crate) identity_attributes_by_name: SkipMap<String, IdentityAttributeId>,

	pub(crate) identity_attribute_values:
		SkipMap<(IdentityId, IdentityAttributeId), MultiVersionIdentityAttributeValue>,

	pub(crate) authentications: SkipMap<AuthenticationId, MultiVersionAuthentication>,

	pub(crate) authentications_by_identity_method: SkipMap<(IdentityId, String), AuthenticationId>,

	pub(crate) authentication_methods: SkipMap<AuthenticationMethodId, MultiVersionAuthenticationMethod>,

	pub(crate) authentication_methods_by_name: SkipMap<String, AuthenticationMethodId>,

	pub(crate) policies: SkipMap<PolicyId, MultiVersionPolicy>,

	pub(crate) policies_by_name: SkipMap<String, PolicyId>,

	pub(crate) policy_operations: SkipMap<PolicyId, Vec<PolicyOperation>>,

	pub(crate) migrations: SkipMap<MigrationId, MultiVersionMigration>,

	pub(crate) migrations_by_name: SkipMap<String, MigrationId>,

	pub(crate) migration_events: SkipMap<MigrationEventId, MultiVersionMigrationEvent>,

	pub(crate) sources: SkipMap<SourceId, MultiVersionSource>,

	pub(crate) sources_by_name: SkipMap<(NamespaceId, String), SourceId>,

	pub(crate) sinks: SkipMap<SinkId, MultiVersionSink>,

	pub(crate) sinks_by_name: SkipMap<(NamespaceId, String), SinkId>,

	pub(crate) windowed_view_groups: SkipMap<WindowedViewGroupId, MultiVersionWindowedViewGroup>,

	pub(crate) windowed_view_groups_by_name: SkipMap<(NamespaceId, String), WindowedViewGroupId>,

	pub(crate) durable_subscriptions: SkipMap<DurableSubscriptionId, MultiVersionDurableSubscription>,

	pub(crate) durable_subscriptions_by_name: SkipMap<(NamespaceId, String), DurableSubscriptionId>,

	pub(crate) vtable_user: SkipMap<VTableId, Arc<VTable>>,

	pub(crate) vtable_user_by_name: SkipMap<(NamespaceId, String), VTableId>,

	pub(crate) row_shapes: SkipMap<RowShapeId, RegisteredRowShape>,
	pub(crate) column_blocks: SkipMap<ColumnBlockId, MultiVersionColumnBlock>,
	pub(crate) column_blocks_for_series: SkipMap<SeriesId, SeriesBlocks>,

	pub(crate) row_sequences: RowSequenceBlocks,

	pub(crate) write_lock: Mutex<()>,
}

impl ops::Deref for CatalogCache {
	type Target = CatalogCacheInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl Default for CatalogCache {
	fn default() -> Self {
		Self::new()
	}
}

impl CatalogCache {
	pub fn set_hook_targets(&self, targets: Vec<HookTarget>) {
		self.hook_targets.set(targets).expect("the hook targets are set once, when the database opens");
	}

	pub fn new() -> Self {
		Self::with_row_sequences(RowSequenceBlocks::new())
	}

	fn with_row_sequences(row_sequences: RowSequenceBlocks) -> Self {
		let namespaces = SkipMap::new();
		let namespaces_by_name = SkipMap::new();

		let inner = CatalogCacheInner {
			hook_targets: OnceLock::new(),
			bindings: SkipMap::new(),
			bindings_by_procedure: SkipMap::new(),
			bindings_by_name: SkipMap::new(),
			bindings_by_grpc_name: SkipMap::new(),
			bindings_by_ws_name: SkipMap::new(),
			bindings_http: SkipMap::new(),
			configs: SkipMap::new(),
			#[cfg(reifydb_assertions)]
			pending_config_overrides: Mutex::new(BTreeSet::new()),
			namespaces,
			namespaces_by_name,
			procedures: SkipMap::new(),
			procedures_by_name: SkipMap::new(),
			procedures_by_variant: SkipMap::new(),
			tests: SkipMap::new(),
			tests_by_name: SkipMap::new(),
			tables: SkipMap::new(),
			tables_by_name: SkipMap::new(),
			views: SkipMap::new(),
			views_by_name: SkipMap::new(),
			flows: SkipMap::new(),
			flows_by_name: SkipMap::new(),
			transactional_flows: MultiVersionContainer::new(),
			primary_keys: SkipMap::new(),
			primary_keys_by_object: SkipMap::new(),
			relationships: SkipMap::new(),
			relationships_by_name: SkipMap::new(),
			row_settings: SkipMap::new(),
			dictionaries: SkipMap::new(),
			dictionaries_by_name: SkipMap::new(),
			sumtypes: SkipMap::new(),
			sumtypes_by_name: SkipMap::new(),
			queues: SkipMap::new(),
			queues_by_name: SkipMap::new(),
			ringbuffers: SkipMap::new(),
			ringbuffers_by_name: SkipMap::new(),
			series: SkipMap::new(),
			series_by_name: SkipMap::new(),
			handlers: SkipMap::new(),
			handlers_by_name: SkipMap::new(),
			identities: SkipMap::new(),
			identities_by_name: SkipMap::new(),
			roles: SkipMap::new(),
			roles_by_name: SkipMap::new(),
			granted_roles: SkipMap::new(),
			identity_attributes: SkipMap::new(),
			identity_attributes_by_name: SkipMap::new(),
			identity_attribute_values: SkipMap::new(),
			authentications: SkipMap::new(),
			authentications_by_identity_method: SkipMap::new(),
			authentication_methods: SkipMap::new(),
			authentication_methods_by_name: SkipMap::new(),
			policies: SkipMap::new(),
			policies_by_name: SkipMap::new(),
			policy_operations: SkipMap::new(),
			migrations: SkipMap::new(),
			migrations_by_name: SkipMap::new(),
			migration_events: SkipMap::new(),
			sources: SkipMap::new(),
			sources_by_name: SkipMap::new(),
			sinks: SkipMap::new(),
			sinks_by_name: SkipMap::new(),
			windowed_view_groups: SkipMap::new(),
			windowed_view_groups_by_name: SkipMap::new(),
			durable_subscriptions: SkipMap::new(),
			durable_subscriptions_by_name: SkipMap::new(),
			vtable_user: SkipMap::new(),
			vtable_user_by_name: SkipMap::new(),
			row_shapes: SkipMap::new(),
			column_blocks: SkipMap::new(),
			column_blocks_for_series: SkipMap::new(),
			row_sequences,
			write_lock: Mutex::new(()),
		};

		Self(Arc::new(inner))
	}

	pub fn without_threads() -> Self {
		Self::with_row_sequences(RowSequenceBlocks::without_threads())
	}

	pub fn row_sequences(&self) -> &RowSequenceBlocks {
		&self.0.row_sequences
	}

	pub fn get_config_at(&self, key: ConfigKey, version: CommitVersion) -> Value {
		#[cfg(reifydb_assertions)]
		{
			assert!(
				!self.0.pending_config_overrides.lock().contains(&key),
				"config {key} was read while its bootstrap override is still pending; the value observed \
				 now ignores the builder override, so the consumer must be constructed after \
				 seed_bootstrap_configs or reconfigured after apply_bootstrap_configs"
			);
		}
		self.0.configs
			.get(&key)
			.and_then(|entry| entry.value().get(version))
			.unwrap_or_else(|| key.value_default())
	}

	pub fn get_config(&self, key: ConfigKey) -> Value {
		#[cfg(reifydb_assertions)]
		{
			assert!(
				!self.0.pending_config_overrides.lock().contains(&key),
				"config {key} was read while its bootstrap override is still pending; the value observed \
				 now ignores the builder override, so the consumer must be constructed after \
				 seed_bootstrap_configs or reconfigured after apply_bootstrap_configs"
			);
		}
		self.0.configs
			.get(&key)
			.and_then(|entry| entry.value().get_latest())
			.unwrap_or_else(|| key.value_default())
	}

	#[cfg(reifydb_assertions)]
	pub fn mark_pending_config_overrides(&self, keys: impl IntoIterator<Item = ConfigKey>) {
		self.0.pending_config_overrides.lock().extend(keys);
	}

	#[cfg(reifydb_assertions)]
	pub fn clear_pending_config_overrides(&self) {
		self.0.pending_config_overrides.lock().clear();
	}

	pub fn list_configs_at(&self, version: CommitVersion) -> Vec<Config> {
		ConfigKey::all()
			.iter()
			.map(|&key| Config {
				key,
				value: self.get_config_at(key, version),
				value_default: key.value_default(),
				description: key.description(),
				requires_restart: key.requires_restart(),
			})
			.collect()
	}

	pub fn set_config(&self, key: ConfigKey, version: CommitVersion, value: Value) -> Result<(), ValueError> {
		let _guard = self.write_lock.lock();
		let value = key.accept(value).map_err(|e| CatalogError::from((key, e)))?;

		let entry = self.0.configs.get_or_insert_with(key, MultiVersionContainer::new);
		entry.value().insert(version, value);
		Ok(())
	}
}

impl GetConfig for CatalogCache {
	fn get_config(&self, key: ConfigKey) -> Value {
		self.get_config(key)
	}

	fn get_config_at(&self, key: ConfigKey, version: CommitVersion) -> Value {
		self.get_config_at(key, version)
	}
}

#[cfg(test)]
mod tests;
