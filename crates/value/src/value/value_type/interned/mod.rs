// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Ordering,
	collections::HashMap,
	fmt,
	hash::{DefaultHasher, Hash, Hasher},
	mem::forget,
	ptr,
	sync::{Arc, LazyLock, Mutex, Weak},
};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::value::value_type::{ValueType, type_spec::TypeSpec};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TypeEntry {
	Spec(TypeSpec),
	Fields(Vec<(String, TypeSpec)>),
	Elements(Vec<TypeSpec>),
	Name(String),
}

#[derive(Clone)]
pub struct TypeRef(Repr);

#[derive(Clone)]
enum Repr {
	Fixed(&'static TypeEntry),
	Shared(Arc<Shared>),
}

struct Shared {
	entry: TypeEntry,
}

impl Drop for Shared {
	fn drop(&mut self) {
		let key = content_hash(&self.entry);
		let mut live = LIVE.live.lock().expect("the live type index lock is not poisoned");
		if let Some(notes) = live.get_mut(&key) {
			notes.retain(|note| !ptr::eq(note.as_ptr(), self));
			if notes.is_empty() {
				live.remove(&key);
			}
		}
	}
}

fn content_hash(entry: &TypeEntry) -> u64 {
	let mut hasher = DefaultHasher::new();
	entry.hash(&mut hasher);
	hasher.finish()
}

fn is_fixed(entry: &TypeEntry) -> bool {
	match entry {
		TypeEntry::Spec(spec) => {
			!spec.optional
				&& !matches!(
					spec.value_type,
					ValueType::Decimal { .. }
						| ValueType::DictionaryId(_) | ValueType::List(_)
						| ValueType::Record(_) | ValueType::Tuple(_)
						| ValueType::Digest { .. } | ValueType::Enum(_)
				)
		}
		_ => false,
	}
}

struct TypeIndex {
	live: Mutex<HashMap<u64, Vec<Weak<Shared>>>>,
}

static LIVE: LazyLock<TypeIndex> = LazyLock::new(|| TypeIndex {
	live: Mutex::new(HashMap::new()),
});

impl TypeRef {
	pub const BOOL: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Bool))));
	pub const FLOAT32: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Float32))));
	pub const FLOAT64: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Float64))));
	pub const INT8: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Int8))));
	pub const INT16: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Int16))));
	pub const INT32: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Int32))));
	pub const INT64: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Int64))));
	pub const INT128: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Int128))));
	pub const UINT8: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Uint8))));
	pub const UINT16: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Uint16))));
	pub const UINT32: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Uint32))));
	pub const UINT64: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Uint64))));
	pub const UINT128: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Uint128))));
	pub const UTF8: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Utf8))));
	pub const DATE: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Date))));
	pub const DATETIME: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::DateTime))));
	pub const TIME: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Time))));
	pub const DURATION: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Duration))));
	pub const IDENTITY_ID: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::IdentityId))));
	pub const UUID4: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Uuid4))));
	pub const UUID7: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Uuid7))));
	pub const BLOB: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Blob))));
	pub const ANY: TypeRef = TypeRef(Repr::Fixed(&TypeEntry::Spec(TypeSpec::bare(ValueType::Any))));

	pub const fn bare(ty: ValueType) -> TypeRef {
		let fixed = match &ty {
			ValueType::Bool => TypeRef::BOOL,
			ValueType::Float32 => TypeRef::FLOAT32,
			ValueType::Float64 => TypeRef::FLOAT64,
			ValueType::Int8 => TypeRef::INT8,
			ValueType::Int16 => TypeRef::INT16,
			ValueType::Int32 => TypeRef::INT32,
			ValueType::Int64 => TypeRef::INT64,
			ValueType::Int128 => TypeRef::INT128,
			ValueType::Uint8 => TypeRef::UINT8,
			ValueType::Uint16 => TypeRef::UINT16,
			ValueType::Uint32 => TypeRef::UINT32,
			ValueType::Uint64 => TypeRef::UINT64,
			ValueType::Uint128 => TypeRef::UINT128,
			ValueType::Utf8 => TypeRef::UTF8,
			ValueType::Date => TypeRef::DATE,
			ValueType::DateTime => TypeRef::DATETIME,
			ValueType::Time => TypeRef::TIME,
			ValueType::Duration => TypeRef::DURATION,
			ValueType::IdentityId => TypeRef::IDENTITY_ID,
			ValueType::Uuid4 => TypeRef::UUID4,
			ValueType::Uuid7 => TypeRef::UUID7,
			ValueType::Blob => TypeRef::BLOB,
			ValueType::Any => TypeRef::ANY,
			_ => panic!("only a bare scalar type has a fixed type entry"),
		};
		forget(ty);
		fixed
	}

	pub fn of(entry: TypeEntry) -> Self {
		if is_fixed(&entry) {
			return match entry {
				TypeEntry::Spec(spec) => TypeRef::bare(spec.value_type),
				_ => unreachable!("only a spec entry is fixed"),
			};
		}
		let key = content_hash(&entry);
		let mut passed: Vec<Arc<Shared>> = Vec::new();
		let mut live = LIVE.live.lock().expect("the live type index lock is not poisoned");
		let notes = live.entry(key).or_default();
		let mut found = None;
		for note in notes.iter() {
			match note.upgrade() {
				Some(shared) if found.is_none() && shared.entry == entry => found = Some(shared),
				Some(shared) => passed.push(shared),
				None => {}
			}
		}
		let shared = match found {
			Some(shared) => {
				drop(live);
				drop(entry);
				shared
			}
			None => {
				let shared = Arc::new(Shared {
					entry,
				});
				notes.push(Arc::downgrade(&shared));
				drop(live);
				shared
			}
		};
		drop(passed);
		TypeRef(Repr::Shared(shared))
	}

	pub fn get(&self) -> &TypeEntry {
		match &self.0 {
			Repr::Fixed(entry) => entry,
			Repr::Shared(shared) => &shared.entry,
		}
	}

	pub fn spec(&self) -> &TypeSpec {
		match self.get() {
			TypeEntry::Spec(spec) => spec,
			other => panic!("type entry {other:?} is not a type spec"),
		}
	}

	pub fn fields(&self) -> &[(String, TypeSpec)] {
		match self.get() {
			TypeEntry::Fields(fields) => fields,
			other => panic!("type entry {other:?} is not a field list"),
		}
	}

	pub fn elements(&self) -> &[TypeSpec] {
		match self.get() {
			TypeEntry::Elements(elements) => elements,
			other => panic!("type entry {other:?} is not an element list"),
		}
	}

	pub fn name(&self) -> &str {
		match self.get() {
			TypeEntry::Name(name) => name,
			other => panic!("type entry {other:?} is not a name"),
		}
	}
}

impl PartialEq for TypeRef {
	fn eq(&self, other: &Self) -> bool {
		ptr::eq(self.get(), other.get()) || self.get() == other.get()
	}
}

impl Eq for TypeRef {}

impl Hash for TypeRef {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.get().hash(state);
	}
}

impl PartialOrd for TypeRef {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for TypeRef {
	fn cmp(&self, other: &Self) -> Ordering {
		if ptr::eq(self.get(), other.get()) {
			return Ordering::Equal;
		}
		self.get().cmp(other.get())
	}
}

impl fmt::Debug for TypeRef {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self.get() {
			TypeEntry::Spec(spec) => spec.fmt(f),
			TypeEntry::Fields(fields) => fields.fmt(f),
			TypeEntry::Elements(elements) => elements.fmt(f),
			TypeEntry::Name(name) => name.fmt(f),
		}
	}
}

pub(crate) mod spec_wire {
	use super::*;

	pub fn serialize<S: Serializer>(ty: &TypeRef, serializer: S) -> Result<S::Ok, S::Error> {
		ty.spec().serialize(serializer)
	}

	pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<TypeRef, D::Error> {
		TypeSpec::deserialize(deserializer).map(|spec| TypeRef::of(TypeEntry::Spec(spec)))
	}
}

pub(crate) mod bare_wire {
	use serde::ser::Error;

	use super::*;

	pub fn serialize<S: Serializer>(ty: &TypeRef, serializer: S) -> Result<S::Ok, S::Error> {
		let spec = ty.spec();
		if spec.optional {
			return Err(S::Error::custom(format!("type {spec} is not a bare type")));
		}
		spec.value_type.serialize(serializer)
	}

	pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<TypeRef, D::Error> {
		ValueType::deserialize(deserializer).map(|ty| TypeRef::of(TypeEntry::Spec(TypeSpec::bare(ty))))
	}
}

pub(crate) mod fields_wire {
	use super::*;

	pub fn serialize<S: Serializer>(ty: &TypeRef, serializer: S) -> Result<S::Ok, S::Error> {
		ty.fields().serialize(serializer)
	}

	pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<TypeRef, D::Error> {
		Vec::<(String, TypeSpec)>::deserialize(deserializer)
			.map(|fields| TypeRef::of(TypeEntry::Fields(fields)))
	}
}

pub(crate) mod elements_wire {
	use super::*;

	pub fn serialize<S: Serializer>(ty: &TypeRef, serializer: S) -> Result<S::Ok, S::Error> {
		ty.elements().serialize(serializer)
	}

	pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<TypeRef, D::Error> {
		Vec::<TypeSpec>::deserialize(deserializer).map(|elements| TypeRef::of(TypeEntry::Elements(elements)))
	}
}

pub(crate) mod name_wire {
	use super::*;

	pub fn serialize<S: Serializer>(ty: &TypeRef, serializer: S) -> Result<S::Ok, S::Error> {
		ty.name().serialize(serializer)
	}

	pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<TypeRef, D::Error> {
		String::deserialize(deserializer).map(|name| TypeRef::of(TypeEntry::Name(name)))
	}
}

#[cfg(test)]
mod tests;
