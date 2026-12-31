// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_rql_syntax::token::{token::Literal, tokenize};
use reifydb_value::value::value_type::ValueType;

use crate::{
	describe::{expression::Expression, name::ObjectPath},
	document::position::Pos,
};

#[derive(Debug)]
pub(crate) struct Project {
	pub objects: Vec<Object>,
	pub policies: Vec<Policy>,
}

#[derive(Debug)]
pub(crate) struct Object {
	pub type_name: String,
	pub path: ObjectPath,
	pub pos: Pos,
	pub storage: Storage,
	pub content: Content,
}

#[derive(Debug)]
pub(crate) struct Storage {
	pub kind: StorageKind,
	pub partition: Vec<String>,
	pub ttl: Option<SpanText>,
}

#[derive(Debug)]
pub(crate) enum StorageKind {
	Table,
	Series {
		key: String,
	},
	RingBuffer {
		capacity: u64,
	},
}

#[derive(Debug)]
pub(crate) enum Content {
	Written(Written),
	Computed(Computed),
}

#[derive(Debug)]
pub(crate) struct Written {
	pub time: Option<String>,
	pub durability: WrittenDurability,
	pub columns: Vec<Column>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WrittenDurability {
	Unset,
	Volatile,
}

#[derive(Debug)]
pub(crate) struct Column {
	pub name: String,
	pub ty: ValueType,
	pub required: bool,
}

#[derive(Debug)]
pub(crate) struct Computed {
	pub source_type: String,
	pub steps: Vec<Step>,
	pub columns: Vec<ComputedColumn>,
}

#[derive(Debug)]
pub(crate) enum Step {
	Window(Window),
	Aggregate {
		by: Vec<String>,
	},
}

impl Step {
	pub(crate) fn by(&self) -> &[String] {
		match self {
			Step::Window(window) => &window.by,
			Step::Aggregate {
				by,
			} => by,
		}
	}
}

#[derive(Debug)]
pub(crate) struct ComputedColumn {
	pub column: Column,
	pub value: ColumnValue,
}

#[derive(Debug)]
pub(crate) enum ColumnValue {
	SameName,
	Expression(Expression),
}

#[derive(Debug)]
pub(crate) struct Window {
	pub by: Vec<String>,
	pub kind: WindowKind,
	pub drop: Option<SpanText>,
	pub immutable: Option<Immutable>,
}

#[derive(Debug)]
pub(crate) enum WindowKind {
	Tumbling {
		duration: SpanText,
	},
	Sliding {
		duration: SpanText,
		slide: SpanText,
	},
	Rolling {
		duration: SpanText,
		pane: Option<SpanText>,
		lag: Option<SpanText>,
	},
	Session {
		gap: SpanText,
	},
}

#[derive(Debug)]
pub(crate) enum Immutable {
	Always,
	Never,
	After(SpanText),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SpanText(String);

impl SpanText {
	pub(crate) fn parse(text: &str) -> Option<Self> {
		let tokens = tokenize(Arc::from(text)).ok()?;
		let [token] = tokens.as_slice() else {
			return None;
		};
		token.is_literal(Literal::Duration).then(|| Self(tokens.text(token).to_string()))
	}

	pub(crate) fn as_str(&self) -> &str {
		&self.0
	}
}

#[derive(Debug)]
pub(crate) struct Policy {
	pub name: String,
	pub pos: Pos,
	pub on_types: Vec<String>,
	pub operations: Vec<PolicyOperation>,
}

#[derive(Debug)]
pub(crate) struct PolicyOperation {
	pub kind: OperationKind,
	pub condition: Expression,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OperationKind {
	From,
	Insert,
	Update,
	Delete,
}
