// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod authentication;
pub mod authentication_method;
pub mod binding;
pub mod cache;
pub mod column;
pub mod column_block;
pub mod config;
pub mod dictionary;
pub mod durable_subscription;
pub mod encoding;
pub mod eviction;
pub mod flow;
pub mod handler;
pub mod identity;
pub mod identity_attribute;
pub mod metric;
pub mod migration;
pub mod name;
pub mod namespace;
pub mod policy;
pub mod primary_key;
pub mod procedure;
pub mod queue;
pub mod relationship;
pub mod resolve;
pub mod ringbuffer;
pub mod row_settings;
pub mod row_shape;
pub mod sequence;
pub mod series;
pub mod sink;
pub mod source;
pub mod sumtype;
pub mod table;
pub mod test;
pub mod token;
pub mod view;
pub mod vtable;
pub mod windowed_view_group;

use std::{any::Any, fmt, ops::Deref, sync::Arc};

use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		column::Column,
		config::{ConfigKey, GetConfig},
		id::{buffer::SeriesId, column::ColumnId, object::NamespaceId},
		key::PrimaryKey,
		namespace::Namespace,
		object::ObjectId,
		relationship::{Relationship, RelationshipObject},
		series::SeriesPartitionMetadata,
		table::Table,
	},
};
use reifydb_transaction_api::{
	interceptor::transaction::PrePublishContext,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, partition::Partition},
};

use crate::{
	catalog::{
		authentication::AuthenticationCatalog, authentication_method::AuthenticationMethodCatalog,
		binding::BindingCatalog, cache::CatalogCacheApi, column::ColumnCatalog,
		column_block::ColumnBlockCatalog, config::ConfigCatalog, dictionary::DictionaryCatalog,
		durable_subscription::DurableSubscriptionCatalog, eviction::EvictionCatalog, flow::FlowCatalog,
		handler::HandlerCatalog, identity::IdentityCatalog, identity_attribute::IdentityAttributeCatalog,
		migration::MigrationCatalog, name::NameCatalog, namespace::NamespaceCatalog, policy::PolicyCatalog,
		primary_key::PrimaryKeyCatalog, procedure::ProcedureCatalog, queue::QueueCatalog,
		relationship::RelationshipCatalog, resolve::ResolveCatalog, ringbuffer::RingbufferCatalog,
		row_settings::RowSettingsCatalog, row_shape::RowShapeCatalog, sequence::SequenceCatalog,
		series::SeriesCatalog, sink::SinkCatalog, source::SourceCatalog, sumtype::SumtypeCatalog,
		table::TableCatalog, test::TestCatalog, token::TokenCatalog, view::ViewCatalog, vtable::VtableCatalog,
		windowed_view_group::WindowedViewGroupCatalog,
	},
	vtable::SystemVTableFactory,
};

pub trait CatalogApi:
	Any
	+ GetConfig
	+ SystemVTableFactory
	+ fmt::Debug
	+ Send
	+ Sync
	+ FlowCatalog
	+ MigrationCatalog
	+ TestCatalog
	+ VtableCatalog
	+ ColumnBlockCatalog
	+ BindingCatalog
	+ SequenceCatalog
	+ AuthenticationCatalog
	+ RowSettingsCatalog
	+ HandlerCatalog
	+ RowShapeCatalog
	+ ViewCatalog
	+ ConfigCatalog
	+ SumtypeCatalog
	+ EvictionCatalog
	+ ColumnCatalog
	+ PrimaryKeyCatalog
	+ ProcedureCatalog
	+ DurableSubscriptionCatalog
	+ IdentityAttributeCatalog
	+ SeriesCatalog
	+ SinkCatalog
	+ AuthenticationMethodCatalog
	+ QueueCatalog
	+ RelationshipCatalog
	+ SourceCatalog
	+ PolicyCatalog
	+ NamespaceCatalog
	+ WindowedViewGroupCatalog
	+ ResolveCatalog
	+ RingbufferCatalog
	+ DictionaryCatalog
	+ TableCatalog
	+ NameCatalog
	+ IdentityCatalog
	+ TokenCatalog
{
	fn cache(&self) -> &dyn CatalogCacheApi;

	fn cache_published_changes(&self, ctx: &mut PrePublishContext<'_>) -> Result<(), ValueError>;
}

#[derive(Clone)]
pub struct Catalog(Arc<dyn CatalogApi>);

impl Catalog {
	pub fn new(catalog: Arc<dyn CatalogApi>) -> Self {
		Self(catalog)
	}

	pub fn split_qualified_name(qualified_name: &str) -> Option<(String, &str)> {
		qualified_name.rsplit_once("::").map(|(ns_part, entity_name)| (ns_part.to_string(), entity_name))
	}

	pub fn column_sequence_next_values(
		&self,
		txn: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
		column: ColumnId,
		count: u64,
	) -> Result<Vec<Value>, ValueError> {
		self.0.column_sequence_next_values(txn, object.into(), column, count)
	}

	pub fn column_sequence_set_value(
		&self,
		txn: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
		column: ColumnId,
		value: Value,
	) -> Result<(), ValueError> {
		self.0.column_sequence_set_value(txn, object.into(), column, value)
	}

	pub fn find_column_by_name(
		&self,
		txn: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
		name: &str,
	) -> Result<Option<Column>, ValueError> {
		self.0.find_column_by_name(txn, object.into(), name)
	}

	pub fn find_primary_key(
		&self,
		txn: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
	) -> Result<Option<PrimaryKey>, ValueError> {
		self.0.find_primary_key(txn, object.into())
	}

	pub fn merge_series_metadata<F>(
		&self,
		txn: &mut Transaction<'_>,
		series_id: SeriesId,
		changes: Vec<(Partition, F)>,
	) -> Result<(), ValueError>
	where
		F: Fn(Option<SeriesPartitionMetadata>) -> Option<SeriesPartitionMetadata> + Send + Sync + 'static,
	{
		self.0.merge_series_metadata(
			txn,
			series_id,
			changes.into_iter()
				.map(|(partition, change)| {
					(
						partition,
						Box::new(change)
							as Box<
								dyn Fn(
										Option<SeriesPartitionMetadata>,
									) -> Option<SeriesPartitionMetadata>
									+ Send
									+ Sync,
							>,
					)
				})
				.collect(),
		)
	}

	pub fn drop_relationship(
		&self,
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		source: impl Into<RelationshipObject>,
		name: &str,
	) -> Result<(), ValueError> {
		self.0.drop_relationship(txn, namespace, source.into(), name)
	}

	pub fn find_relationship_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		source: impl Into<RelationshipObject>,
		name: &str,
	) -> Result<Option<Relationship>, ValueError> {
		self.0.find_relationship_by_name(txn, namespace, source.into(), name)
	}

	pub fn get_namespace_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: impl Into<Fragment> + Send,
	) -> Result<Namespace, ValueError> {
		self.0.get_namespace_by_name(txn, name.into())
	}

	pub fn get_table_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl Into<Fragment> + Send,
	) -> Result<Table, ValueError> {
		self.0.get_table_by_name(txn, namespace, name.into())
	}
}

impl Deref for Catalog {
	type Target = dyn CatalogApi;

	fn deref(&self) -> &Self::Target {
		self.0.as_ref()
	}
}

impl fmt::Debug for Catalog {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.0.fmt(f)
	}
}

impl GetConfig for Catalog {
	fn get_config(&self, key: ConfigKey) -> Value {
		self.0.get_config(key)
	}

	fn get_config_at(&self, key: ConfigKey, version: CommitVersion) -> Value {
		self.0.get_config_at(key, version)
	}
}
