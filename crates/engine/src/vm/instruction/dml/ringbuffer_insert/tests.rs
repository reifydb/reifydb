// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::RowBuilder,
	layout::{LayoutColumn, RowLayout},
	shape::{RowFamily, RowShape, id::RowShapeId, registered::RegisteredRowShape},
	view::{Row, RowBase, RowSlot},
};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::RingBufferId, object::NamespaceId},
		namespace::Namespace,
		ringbuffer::RingBuffer,
	},
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_rql_plan::{
	nodes::{InlineDataNode, inline::InlineRows},
	query::QueryPlan,
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		identity::IdentityId,
		row_number::RowNumber,
		value_type::{ValueType, field::FieldType},
	},
};
use smallvec::{SmallVec, smallvec};

use super::{
	DmlInput, InputFragments, Ring, RingBufferTarget, build_insert_ringbuffer_query_context,
	drive_ringbuffer_insert,
};
use crate::vm::{
	services::Services,
	volcano::query::{Next, QueryContext, QueryNode},
};

struct NegativeZeroNode {
	layout: RowLayout,
}

impl NegativeZeroNode {
	fn new() -> Self {
		Self {
			layout: RowLayout::new(vec![LayoutColumn {
				name: "c".to_string(),
				field_type: FieldType::from(ValueType::Float64),
				slot: RowSlot::Base {
					base: 0,
					index: 0,
				},
			}]),
		}
	}
}

impl QueryNode for NegativeZeroNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Float64]);
		let mut builder = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
		shape.set::<f64>(&mut builder, 0, -0.0);
		let base = RowBase::new(builder.freeze_bytes(), shape, RowNumber(1));
		Ok(Next::Row(Row::new(smallvec![base], SmallVec::new())))
	}

	fn describe(&self) -> (&'static str, String) {
		("NegativeZeroNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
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
		id: RingBufferId::persistent(1),
		namespace: NamespaceId(1),
		name: "rb".to_string(),
		columns: vec![],
		row_shape: RowShapeId(1),
		capacity: 1,
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	};
	let target = RingBufferTarget {
		namespace: &namespace,
		ringbuffer: &ringbuffer,
	};
	let shape =
		RegisteredRowShape::new(RowShape::testing(RowFamily::RingBuffer, &[ValueType::Float64]), RowShapeId(1));
	let symbols = SymbolTable::new();
	let context = build_insert_ringbuffer_query_context(
		&services,
		&target,
		&Params::default(),
		&symbols,
		IdentityId::system(),
		txn.context().statement,
		None,
	);
	let fragments = InputFragments::of(&QueryPlan::InlineData(InlineDataNode {
		rows: InlineRows::Rows(vec![]),
	}));
	let mut txn = Transaction::Admin(&mut txn);
	let mut input = DmlInput::new(Box::new(NegativeZeroNode::new()), (*context).clone());
	assert!(input.fill(&mut txn).expect("the input drains").is_none(), "the input never pauses");
	let (input_node, rows) = input.finish();
	let _ = drive_ringbuffer_insert(
		&services,
		&mut txn,
		&symbols,
		&target,
		&shape,
		&context,
		input_node.layout(),
		&rows,
		&fragments,
		false,
		&mut Ring::new(1),
	);
}
