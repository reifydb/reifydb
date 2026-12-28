// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::names::NameLookup;
use reifydb_value::fragment::Fragment;

use crate::interface::{
	catalog::column::Column,
	resolved::{
		ResolvedNamespace,
		buffer::{ResolvedDictionary, ResolvedQueue, ResolvedRingBuffer, ResolvedSeries},
		table::{ResolvedTable, ResolvedTableVirtual},
		view::{ResolvedDeferredView, ResolvedTransactionalView, ResolvedView},
	},
};
#[derive(Debug, Clone, PartialEq)]
pub enum ResolvedObject {
	Table(ResolvedTable),
	TableVirtual(ResolvedTableVirtual),
	View(ResolvedView),
	DeferredView(ResolvedDeferredView),
	TransactionalView(ResolvedTransactionalView),
	RingBuffer(ResolvedRingBuffer),
	Dictionary(ResolvedDictionary),
	Series(ResolvedSeries),
	Queue(ResolvedQueue),
}

impl ResolvedObject {
	pub fn identifier(&self) -> &Fragment {
		match self {
			ResolvedObject::Table(t) => t.identifier(),
			ResolvedObject::TableVirtual(t) => t.identifier(),
			ResolvedObject::View(v) => v.identifier(),
			ResolvedObject::DeferredView(v) => v.identifier(),
			ResolvedObject::TransactionalView(v) => v.identifier(),
			ResolvedObject::RingBuffer(r) => r.identifier(),
			ResolvedObject::Dictionary(d) => d.identifier(),
			ResolvedObject::Series(s) => s.identifier(),
			ResolvedObject::Queue(q) => q.identifier(),
		}
	}

	pub fn name(&self) -> &str {
		match self {
			ResolvedObject::Table(t) => t.name(),
			ResolvedObject::TableVirtual(t) => t.name(),
			ResolvedObject::View(v) => v.name(),
			ResolvedObject::DeferredView(v) => v.name(),
			ResolvedObject::TransactionalView(v) => v.name(),
			ResolvedObject::RingBuffer(r) => r.name(),
			ResolvedObject::Dictionary(d) => d.name(),
			ResolvedObject::Series(s) => s.name(),
			ResolvedObject::Queue(q) => q.name(),
		}
	}

	pub fn namespace(&self) -> Option<&ResolvedNamespace> {
		match self {
			ResolvedObject::Table(t) => Some(t.namespace()),
			ResolvedObject::TableVirtual(t) => Some(t.namespace()),
			ResolvedObject::View(v) => Some(v.namespace()),
			ResolvedObject::DeferredView(v) => Some(v.namespace()),
			ResolvedObject::TransactionalView(v) => Some(v.namespace()),
			ResolvedObject::RingBuffer(r) => Some(r.namespace()),
			ResolvedObject::Dictionary(d) => Some(d.namespace()),
			ResolvedObject::Series(s) => Some(s.namespace()),
			ResolvedObject::Queue(q) => Some(q.namespace()),
		}
	}

	pub fn supports_indexes(&self) -> bool {
		matches!(self, Self::Table(_))
	}

	pub fn supports_mutations(&self) -> bool {
		matches!(self, Self::Table(_) | Self::RingBuffer(_) | Self::Series(_))
	}

	pub fn columns(&self) -> &[Column] {
		match self {
			ResolvedObject::Table(t) => t.columns(),
			ResolvedObject::TableVirtual(t) => t.columns(),
			ResolvedObject::View(v) => v.columns(),
			ResolvedObject::DeferredView(v) => v.columns(),
			ResolvedObject::TransactionalView(v) => v.columns(),
			ResolvedObject::RingBuffer(r) => r.columns(),
			ResolvedObject::Dictionary(_) => &[],
			ResolvedObject::Series(s) => s.columns(),
			ResolvedObject::Queue(q) => q.columns(),
		}
	}

	pub fn find_column(&self, name: &str) -> Option<&Column> {
		self.columns().iter().find(|c| c.name == name)
	}

	pub fn lookup(&self) -> ObjectColumns<'_> {
		ObjectColumns {
			object: self,
			names: NameLookup::new(self.columns().iter().map(|column| column.name.as_str())),
		}
	}

	pub fn kind_name(&self) -> &'static str {
		match self {
			ResolvedObject::Table(_) => "table",
			ResolvedObject::TableVirtual(_) => "virtual table",
			ResolvedObject::View(_) => "view",
			ResolvedObject::DeferredView(_) => "deferred view",
			ResolvedObject::TransactionalView(_) => "transactional view",
			ResolvedObject::RingBuffer(_) => "ring buffer",
			ResolvedObject::Dictionary(_) => "dictionary",
			ResolvedObject::Series(_) => "series",
			ResolvedObject::Queue(_) => "queue",
		}
	}

	pub fn fully_qualified_name(&self) -> Option<String> {
		match self {
			ResolvedObject::Table(t) => Some(t.fully_qualified_name()),
			ResolvedObject::View(v) => Some(v.fully_qualified_name()),
			ResolvedObject::DeferredView(v) => Some(format!("{}::{}", v.namespace().name(), v.name())),
			ResolvedObject::TransactionalView(v) => Some(format!("{}::{}", v.namespace().name(), v.name())),
			ResolvedObject::TableVirtual(t) => Some(format!("{}::{}", t.namespace().name(), t.name())),
			ResolvedObject::RingBuffer(r) => Some(r.fully_qualified_name()),
			ResolvedObject::Dictionary(d) => Some(d.fully_qualified_name()),
			ResolvedObject::Series(s) => Some(s.fully_qualified_name()),
			ResolvedObject::Queue(q) => Some(q.fully_qualified_name()),
		}
	}

	pub fn as_table(&self) -> Option<&ResolvedTable> {
		match self {
			ResolvedObject::Table(t) => Some(t),
			_ => None,
		}
	}

	pub fn as_view(&self) -> Option<&ResolvedView> {
		match self {
			ResolvedObject::View(v) => Some(v),
			_ => None,
		}
	}

	pub fn as_ringbuffer(&self) -> Option<&ResolvedRingBuffer> {
		match self {
			ResolvedObject::RingBuffer(r) => Some(r),
			_ => None,
		}
	}

	pub fn as_dictionary(&self) -> Option<&ResolvedDictionary> {
		match self {
			ResolvedObject::Dictionary(d) => Some(d),
			_ => None,
		}
	}

	pub fn as_series(&self) -> Option<&ResolvedSeries> {
		match self {
			ResolvedObject::Series(s) => Some(s),
			_ => None,
		}
	}

	pub fn as_queue(&self) -> Option<&ResolvedQueue> {
		match self {
			ResolvedObject::Queue(q) => Some(q),
			_ => None,
		}
	}
}

pub struct ObjectColumns<'a> {
	object: &'a ResolvedObject,
	names: NameLookup<'a>,
}

impl<'a> ObjectColumns<'a> {
	pub fn object(&self) -> &'a ResolvedObject {
		self.object
	}

	pub fn find(&self, name: &str) -> Option<&'a Column> {
		self.names.first(name).map(|index| &self.object.columns()[index])
	}
}
