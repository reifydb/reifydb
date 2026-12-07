// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, RecordBatch};
use reifydb_codec::row::shape::{RowFamily, RowShape};
use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::RingBufferId, object::NamespaceId},
		namespace::Namespace,
		ringbuffer::RingBuffer,
	},
	value::column::headers::ColumnHeaders,
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::{nodes::InlineDataNode, query::QueryPlan};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{identity::IdentityId, value_type::ValueType},
};

use super::{InputFragments, Ring, RingBufferTarget, build_insert_ringbuffer_query_context, drive_ringbuffer_insert};
use crate::vm::{
	services::Services,
	volcano::query::{QueryContext, QueryNode},
};

struct NegativeZeroNode;

impl QueryNode for NegativeZeroNode {
	fn initialize<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &QueryContext) -> Result<(), ValueError> {
		Ok(())
	}

	fn next<'a>(
		&mut self,
		_rx: &mut Transaction<'a>,
		_ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		let column: ArrayRef = Arc::new(Float64Array::from(vec![-0.0f64]));
		Ok(Some(RecordBatch::try_from_iter([("c", column)]).unwrap()))
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		None
	}
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "is not canonical")]
fn test_drive_with_negative_zero_panics() {
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let namespace = Namespace::Local {
		id: NamespaceId(1),
		name: "app".to_string(),
		local_name: "app".to_string(),
		parent_id: NamespaceId(0),
	};
	let ringbuffer = RingBuffer {
		id: RingBufferId(1),
		namespace: NamespaceId(1),
		name: "rb".to_string(),
		columns: vec![],
		capacity: 1,
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::None,
	};
	let target = RingBufferTarget {
		namespace: &namespace,
		ringbuffer: &ringbuffer,
	};
	let shape = RowShape::testing(RowFamily::RingBuffer, &[ValueType::Float64]);
	let symbols = SymbolTable::new();
	let context = build_insert_ringbuffer_query_context(
		&services,
		&target,
		&Params::default(),
		&symbols,
		IdentityId::system(),
		txn.context().statement,
	);
	let fragments = InputFragments::of(&QueryPlan::InlineData(InlineDataNode {
		rows: vec![],
	}));
	let _ = drive_ringbuffer_insert(
		&services,
		&mut Transaction::Admin(&mut txn),
		&symbols,
		&target,
		&shape,
		&context,
		&mut NegativeZeroNode,
		&fragments,
		false,
		&mut Ring::new(1),
	);
}
