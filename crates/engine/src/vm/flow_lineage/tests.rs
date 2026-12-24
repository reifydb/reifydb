// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::object::TableId;

use super::*;

#[test]
fn test_publish_replaces_and_upstream_of_looks_up() {
	let lineage = ViewLineage::default();
	assert!(lineage.upstream_of(ViewId(1)).is_none());

	lineage.publish(BTreeMap::from([(ViewId(1), BTreeSet::from([ObjectId::Table(TableId::persistent(9))]))]));
	assert_eq!(*lineage.upstream_of(ViewId(1)).unwrap(), BTreeSet::from([ObjectId::Table(TableId::persistent(9))]));

	lineage.publish(BTreeMap::new());
	assert!(lineage.upstream_of(ViewId(1)).is_none(), "publish must replace, not merge");
}
