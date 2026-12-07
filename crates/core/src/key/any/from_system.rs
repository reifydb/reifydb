// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::key::{
	any::{MetricKey, TaggedKey},
	catalog::{
		handler::BindingKey,
		object::{RelationshipKey, SinkKey, SourceKey, WindowedViewGroupKey},
	},
	column::{ColumnBlockKey, SeriesColumnBlockKey, TableColumnBlockKey},
	config::ConfigStorageKey,
	identity::{
		AuthenticationKey, AuthenticationMethodKey, GrantedRoleKey, IdentityAttributeKey,
		IdentityAttributeValueKey, IdentityKey, PolicyKey, PolicyOpKey, RoleKey, TokenByValueKey, TokenKey,
	},
	metric::MetricStorageKey,
	namespace::{
		NamespaceBindingKey, NamespaceProcedureKey, NamespaceQueueKey, NamespaceSinkKey, NamespaceSourceKey,
		NamespaceWindowedViewGroupKey,
	},
	partition::PartitionKey,
	procedure::{ProcedureKey, ProcedureParamKey},
	queue::{
		QueueAttemptKey, QueueDeduplicationKey, QueueDueKey, QueueItemStateKey, QueueKey, QueueKeyActiveKey,
		QueuePartitionKey,
	},
	row::{
		meta::RowSettingsKey,
		partitioned::PartitionedRowKey,
		sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
	},
	series::{SeriesRowKey, partitioned::PartitionedSeriesRowKey},
	system::{MigrationEventKey, MigrationKey, VersionEpochKey},
};
impl From<IdentityKey> for TaggedKey {
	fn from(key: IdentityKey) -> Self {
		TaggedKey::Identity(key)
	}
}

impl From<RoleKey> for TaggedKey {
	fn from(key: RoleKey) -> Self {
		TaggedKey::Role(key)
	}
}

impl From<GrantedRoleKey> for TaggedKey {
	fn from(key: GrantedRoleKey) -> Self {
		TaggedKey::GrantedRole(key)
	}
}

impl From<PolicyKey> for TaggedKey {
	fn from(key: PolicyKey) -> Self {
		TaggedKey::Policy(key)
	}
}

impl From<PolicyOpKey> for TaggedKey {
	fn from(key: PolicyOpKey) -> Self {
		TaggedKey::PolicyOp(key)
	}
}

impl From<MigrationKey> for TaggedKey {
	fn from(key: MigrationKey) -> Self {
		TaggedKey::Migration(key)
	}
}

impl From<MigrationEventKey> for TaggedKey {
	fn from(key: MigrationEventKey) -> Self {
		TaggedKey::MigrationEvent(key)
	}
}

impl From<AuthenticationKey> for TaggedKey {
	fn from(key: AuthenticationKey) -> Self {
		TaggedKey::Authentication(key)
	}
}

impl From<AuthenticationMethodKey> for TaggedKey {
	fn from(key: AuthenticationMethodKey) -> Self {
		TaggedKey::AuthenticationMethod(key)
	}
}

impl From<ConfigStorageKey> for TaggedKey {
	fn from(key: ConfigStorageKey) -> Self {
		TaggedKey::ConfigStorage(key)
	}
}

impl From<TokenKey> for TaggedKey {
	fn from(key: TokenKey) -> Self {
		TaggedKey::Token(key)
	}
}

impl From<TokenByValueKey> for TaggedKey {
	fn from(key: TokenByValueKey) -> Self {
		TaggedKey::TokenByValue(key)
	}
}

impl From<SourceKey> for TaggedKey {
	fn from(key: SourceKey) -> Self {
		TaggedKey::Source(key)
	}
}

impl From<NamespaceSourceKey> for TaggedKey {
	fn from(key: NamespaceSourceKey) -> Self {
		TaggedKey::NamespaceSource(key)
	}
}

impl From<SinkKey> for TaggedKey {
	fn from(key: SinkKey) -> Self {
		TaggedKey::Sink(key)
	}
}

impl From<NamespaceSinkKey> for TaggedKey {
	fn from(key: NamespaceSinkKey) -> Self {
		TaggedKey::NamespaceSink(key)
	}
}

impl From<WindowedViewGroupKey> for TaggedKey {
	fn from(key: WindowedViewGroupKey) -> Self {
		TaggedKey::WindowedViewGroup(key)
	}
}

impl From<NamespaceWindowedViewGroupKey> for TaggedKey {
	fn from(key: NamespaceWindowedViewGroupKey) -> Self {
		TaggedKey::NamespaceWindowedViewGroup(key)
	}
}

impl From<RowSettingsKey> for TaggedKey {
	fn from(key: RowSettingsKey) -> Self {
		TaggedKey::RowSettings(key)
	}
}

impl From<ProcedureKey> for TaggedKey {
	fn from(key: ProcedureKey) -> Self {
		TaggedKey::Procedure(key)
	}
}

impl From<NamespaceProcedureKey> for TaggedKey {
	fn from(key: NamespaceProcedureKey) -> Self {
		TaggedKey::NamespaceProcedure(key)
	}
}

impl From<ProcedureParamKey> for TaggedKey {
	fn from(key: ProcedureParamKey) -> Self {
		TaggedKey::ProcedureParam(key)
	}
}

impl From<BindingKey> for TaggedKey {
	fn from(key: BindingKey) -> Self {
		TaggedKey::Binding(key)
	}
}

impl From<NamespaceBindingKey> for TaggedKey {
	fn from(key: NamespaceBindingKey) -> Self {
		TaggedKey::NamespaceBinding(key)
	}
}

impl From<ColumnBlockKey> for TaggedKey {
	fn from(key: ColumnBlockKey) -> Self {
		TaggedKey::ColumnBlock(key)
	}
}

impl From<SeriesColumnBlockKey> for TaggedKey {
	fn from(key: SeriesColumnBlockKey) -> Self {
		TaggedKey::SeriesColumnBlock(key)
	}
}

impl From<TableColumnBlockKey> for TaggedKey {
	fn from(key: TableColumnBlockKey) -> Self {
		TaggedKey::TableColumnBlock(key)
	}
}

impl From<VersionEpochKey> for TaggedKey {
	fn from(key: VersionEpochKey) -> Self {
		TaggedKey::VersionEpoch(key)
	}
}

impl From<IdentityAttributeKey> for TaggedKey {
	fn from(key: IdentityAttributeKey) -> Self {
		TaggedKey::IdentityAttribute(key)
	}
}

impl From<IdentityAttributeValueKey> for TaggedKey {
	fn from(key: IdentityAttributeValueKey) -> Self {
		TaggedKey::IdentityAttributeValue(key)
	}
}

impl From<PartitionedRowKey> for TaggedKey {
	fn from(key: PartitionedRowKey) -> Self {
		TaggedKey::PartitionedRow(key)
	}
}

impl From<PartitionKey> for TaggedKey {
	fn from(key: PartitionKey) -> Self {
		TaggedKey::Partition(key)
	}
}

impl From<QueueKey> for TaggedKey {
	fn from(key: QueueKey) -> Self {
		TaggedKey::Queue(key)
	}
}

impl From<NamespaceQueueKey> for TaggedKey {
	fn from(key: NamespaceQueueKey) -> Self {
		TaggedKey::NamespaceQueue(key)
	}
}

impl From<QueueDeduplicationKey> for TaggedKey {
	fn from(key: QueueDeduplicationKey) -> Self {
		TaggedKey::QueueDeduplication(key)
	}
}

impl From<RelationshipKey> for TaggedKey {
	fn from(key: RelationshipKey) -> Self {
		TaggedKey::Relationship(key)
	}
}

impl From<SeriesRowKey> for TaggedKey {
	fn from(key: SeriesRowKey) -> Self {
		TaggedKey::SeriesRow(key)
	}
}

impl From<PartitionedSeriesRowKey> for TaggedKey {
	fn from(key: PartitionedSeriesRowKey) -> Self {
		TaggedKey::PartitionedSeriesRow(key)
	}
}

impl From<QueuePartitionKey> for TaggedKey {
	fn from(key: QueuePartitionKey) -> Self {
		TaggedKey::QueuePartition(key)
	}
}

impl From<QueueItemStateKey> for TaggedKey {
	fn from(key: QueueItemStateKey) -> Self {
		TaggedKey::QueueItemState(key)
	}
}

impl From<QueueDueKey> for TaggedKey {
	fn from(key: QueueDueKey) -> Self {
		TaggedKey::QueueDue(key)
	}
}

impl From<QueueAttemptKey> for TaggedKey {
	fn from(key: QueueAttemptKey) -> Self {
		TaggedKey::QueueAttempt(key)
	}
}

impl From<QueueKeyActiveKey> for TaggedKey {
	fn from(key: QueueKeyActiveKey) -> Self {
		TaggedKey::QueueKeyActive(key)
	}
}

impl From<SortedViewRowKey> for TaggedKey {
	fn from(key: SortedViewRowKey) -> Self {
		TaggedKey::SortedViewRow(key)
	}
}

impl From<PartitionedSortedViewRowKey> for TaggedKey {
	fn from(key: PartitionedSortedViewRowKey) -> Self {
		TaggedKey::PartitionedSortedViewRow(key)
	}
}

impl From<MetricKey> for TaggedKey {
	fn from(key: MetricKey) -> Self {
		TaggedKey::Metric(key)
	}
}

impl From<MetricStorageKey> for TaggedKey {
	fn from(key: MetricStorageKey) -> Self {
		TaggedKey::Metric(MetricKey::Storage(key))
	}
}
