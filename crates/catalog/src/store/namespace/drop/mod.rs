// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::id::object::NamespaceId,
	key::{
		any::TaggedKey,
		namespace::{
			NamespaceDictionaryKey, NamespaceFlowKey, NamespaceKey, NamespaceQueueKey,
			NamespaceRingBufferKey, NamespaceSumTypeKey, NamespaceTableKey, NamespaceViewKey,
			NamespaceWindowedViewGroupKey,
		},
	},
};
use reifydb_transaction::{multi::RangeScope, transaction::admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_namespace(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		Self::drop_namespace_windowed_view_groups(txn, namespace)?;
		Self::drop_namespace_tables(txn, namespace)?;
		Self::drop_namespace_views(txn, namespace)?;
		Self::drop_namespace_ringbuffers(txn, namespace)?;
		Self::drop_namespace_queues(txn, namespace)?;
		Self::drop_namespace_flows(txn, namespace)?;
		Self::drop_namespace_dictionaries(txn, namespace)?;
		Self::drop_namespace_sumtypes(txn, namespace)?;
		txn.remove(vec![(NamespaceKey::new(namespace).into(), None)])?;
		Ok(())
	}

	#[inline]
	fn drop_namespace_windowed_view_groups(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
	) -> Result<(), ValueError> {
		let range = NamespaceWindowedViewGroupKey::full_scan(namespace);
		let mut stream = txn.range(range, RangeScope::All, 1024)?;
		let mut group_ids = Vec::new();
		for entry in stream.by_ref() {
			let entry = entry?;
			if let TaggedKey::NamespaceWindowedViewGroup(key) = &entry.key {
				group_ids.push(key.windowed_view_group);
			}
		}
		drop(stream);
		for group_id in group_ids {
			Self::drop_windowed_view_group(txn, group_id)?;
		}
		Ok(())
	}

	#[inline]
	fn drop_namespace_tables(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let range = NamespaceTableKey::full_scan(namespace);
		let mut stream = txn.range(range, RangeScope::All, 1024)?;
		let mut table_ids = Vec::new();
		for entry in stream.by_ref() {
			let entry = entry?;
			if let TaggedKey::NamespaceTable(key) = &entry.key {
				table_ids.push(key.table);
			}
		}
		drop(stream);
		for table_id in table_ids {
			Self::drop_table(txn, table_id)?;
		}
		Ok(())
	}

	#[inline]
	fn drop_namespace_views(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let range = NamespaceViewKey::full_scan(namespace);
		let mut stream = txn.range(range, RangeScope::All, 1024)?;
		let mut view_ids = Vec::new();
		for entry in stream.by_ref() {
			let entry = entry?;
			if let TaggedKey::NamespaceView(key) = &entry.key {
				view_ids.push(key.view);
			}
		}
		drop(stream);
		for view_id in view_ids {
			Self::drop_view(txn, view_id)?;
		}
		Ok(())
	}

	#[inline]
	fn drop_namespace_ringbuffers(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let range = NamespaceRingBufferKey::full_scan(namespace);
		let mut stream = txn.range(range, RangeScope::All, 1024)?;
		let mut rb_ids = Vec::new();
		for entry in stream.by_ref() {
			let entry = entry?;
			if let TaggedKey::NamespaceRingBuffer(key) = &entry.key {
				rb_ids.push(key.ringbuffer);
			}
		}
		drop(stream);
		for rb_id in rb_ids {
			Self::drop_ringbuffer(txn, rb_id)?;
		}
		Ok(())
	}

	#[inline]
	fn drop_namespace_queues(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let range = NamespaceQueueKey::full_scan(namespace);
		let mut stream = txn.range(range, RangeScope::All, 1024)?;
		let mut queue_ids = Vec::new();
		for entry in stream.by_ref() {
			let entry = entry?;
			if let TaggedKey::NamespaceQueue(key) = &entry.key {
				queue_ids.push(key.queue);
			}
		}
		drop(stream);
		for queue_id in queue_ids {
			Self::drop_queue(txn, queue_id)?;
		}
		Ok(())
	}

	#[inline]
	fn drop_namespace_flows(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let range = NamespaceFlowKey::full_scan(namespace);
		let mut stream = txn.range(range, RangeScope::All, 1024)?;
		let mut flow_ids = Vec::new();
		for entry in stream.by_ref() {
			let entry = entry?;
			if let TaggedKey::NamespaceFlow(key) = &entry.key {
				flow_ids.push(key.flow);
			}
		}
		drop(stream);
		for flow_id in flow_ids {
			Self::drop_flow(txn, flow_id)?;
		}
		Ok(())
	}

	#[inline]
	fn drop_namespace_dictionaries(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let range = NamespaceDictionaryKey::full_scan(namespace);
		let mut stream = txn.range(range, RangeScope::All, 1024)?;
		let mut dict_ids = Vec::new();
		for entry in stream.by_ref() {
			let entry = entry?;
			if let TaggedKey::NamespaceDictionary(key) = &entry.key {
				dict_ids.push(key.dictionary);
			}
		}
		drop(stream);
		for dict_id in dict_ids {
			Self::drop_dictionary(txn, dict_id)?;
		}
		Ok(())
	}

	#[inline]
	fn drop_namespace_sumtypes(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let range = NamespaceSumTypeKey::full_scan(namespace);
		let mut stream = txn.range(range, RangeScope::All, 1024)?;
		let mut st_ids = Vec::new();
		for entry in stream.by_ref() {
			let entry = entry?;
			if let TaggedKey::NamespaceSumType(key) = &entry.key {
				st_ids.push(key.sumtype);
			}
		}
		drop(stream);
		for st_id in st_ids {
			Self::drop_sumtype(txn, st_id)?;
		}
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
