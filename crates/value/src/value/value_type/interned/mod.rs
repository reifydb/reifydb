// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Ordering,
	collections::HashMap,
	fmt,
	hash::{Hash, Hasher},
	mem::MaybeUninit,
	ptr::null_mut,
	slice,
	sync::{
		Mutex,
		atomic::{AtomicPtr, AtomicU32, Ordering as AtomicOrdering},
	},
};

use postcard::{from_bytes, to_allocvec};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::value::value_type::{ValueType, type_spec::TypeSpec};

const SEEDED: [ValueType; 23] = [
	ValueType::Bool,
	ValueType::Float32,
	ValueType::Float64,
	ValueType::Int8,
	ValueType::Int16,
	ValueType::Int32,
	ValueType::Int64,
	ValueType::Int128,
	ValueType::Uint8,
	ValueType::Uint16,
	ValueType::Uint32,
	ValueType::Uint64,
	ValueType::Uint128,
	ValueType::Utf8,
	ValueType::Date,
	ValueType::DateTime,
	ValueType::Time,
	ValueType::Duration,
	ValueType::IdentityId,
	ValueType::Uuid4,
	ValueType::Uuid7,
	ValueType::Blob,
	ValueType::Any,
];

const BASE_BITS: u32 = 6;
const CHUNKS: usize = 27;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TypeEntry {
	Spec(TypeSpec),
	Fields(Vec<(String, TypeSpec)>),
	Elements(Vec<TypeSpec>),
	Name(String),
}

#[derive(Clone, Copy)]
pub struct TypeRef(u32);

impl TypeRef {
	pub const BOOL: TypeRef = TypeRef(0);
	pub const FLOAT32: TypeRef = TypeRef(1);
	pub const FLOAT64: TypeRef = TypeRef(2);
	pub const INT8: TypeRef = TypeRef(3);
	pub const INT16: TypeRef = TypeRef(4);
	pub const INT32: TypeRef = TypeRef(5);
	pub const INT64: TypeRef = TypeRef(6);
	pub const INT128: TypeRef = TypeRef(7);
	pub const UINT8: TypeRef = TypeRef(8);
	pub const UINT16: TypeRef = TypeRef(9);
	pub const UINT32: TypeRef = TypeRef(10);
	pub const UINT64: TypeRef = TypeRef(11);
	pub const UINT128: TypeRef = TypeRef(12);
	pub const UTF8: TypeRef = TypeRef(13);
	pub const DATE: TypeRef = TypeRef(14);
	pub const DATETIME: TypeRef = TypeRef(15);
	pub const TIME: TypeRef = TypeRef(16);
	pub const DURATION: TypeRef = TypeRef(17);
	pub const IDENTITY_ID: TypeRef = TypeRef(18);
	pub const UUID4: TypeRef = TypeRef(19);
	pub const UUID7: TypeRef = TypeRef(20);
	pub const BLOB: TypeRef = TypeRef(21);
	pub const ANY: TypeRef = TypeRef(22);

	pub const fn bare(ty: ValueType) -> TypeRef {
		match ty {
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
			_ => panic!("only a bare scalar type has a seeded type id"),
		}
	}

	pub fn of(entry: TypeEntry) -> Self {
		TypeRef(intern(entry))
	}

	pub fn get(self) -> &'static TypeEntry {
		resolve(self.0)
	}

	pub fn spec(self) -> TypeSpec {
		match self.get() {
			TypeEntry::Spec(spec) => *spec,
			other => panic!("type entry {other:?} is not a type spec"),
		}
	}

	pub fn fields(self) -> &'static [(String, TypeSpec)] {
		match self.get() {
			TypeEntry::Fields(fields) => fields,
			other => panic!("type entry {other:?} is not a field list"),
		}
	}

	pub fn elements(self) -> &'static [TypeSpec] {
		match self.get() {
			TypeEntry::Elements(elements) => elements,
			other => panic!("type entry {other:?} is not an element list"),
		}
	}

	pub fn name(self) -> &'static str {
		match self.get() {
			TypeEntry::Name(name) => name,
			other => panic!("type entry {other:?} is not a name"),
		}
	}
}

impl PartialEq for TypeRef {
	fn eq(&self, other: &Self) -> bool {
		self.0 == other.0
	}
}

impl Eq for TypeRef {}

impl Hash for TypeRef {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.0.hash(state);
	}
}

impl PartialOrd for TypeRef {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for TypeRef {
	fn cmp(&self, other: &Self) -> Ordering {
		if self.0 == other.0 {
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

#[repr(C)]
pub struct TypeTableHooks {
	pub intern: extern "C" fn(*const u8, usize) -> u32,
	pub get: extern "C" fn(u32) -> *const TypeEntry,
}

static HOST_TABLE: TypeTable = TypeTable::new();

static HOST_HOOKS: TypeTableHooks = TypeTableHooks {
	intern: host_intern,
	get: host_get,
};

static INSTALLED: AtomicPtr<TypeTableHooks> = AtomicPtr::new(null_mut());

pub fn install_type_table(hooks: &'static TypeTableHooks) {
	INSTALLED.store(hooks as *const TypeTableHooks as *mut TypeTableHooks, AtomicOrdering::Release);
}

pub fn type_table_installed() -> bool {
	!INSTALLED.load(AtomicOrdering::Acquire).is_null()
}

pub fn host_type_table_hooks() -> &'static TypeTableHooks {
	&HOST_HOOKS
}

fn installed() -> Option<&'static TypeTableHooks> {
	let hooks = INSTALLED.load(AtomicOrdering::Acquire);
	// SAFETY: INSTALLED only ever holds null or a pointer taken from a `&'static TypeTableHooks`.
	unsafe { hooks.as_ref() }
}

fn intern(entry: TypeEntry) -> u32 {
	match installed() {
		None => HOST_TABLE.add(entry),
		Some(hooks) => {
			let bytes = to_allocvec(&entry).expect("a type entry encodes for the host type table");
			(hooks.intern)(bytes.as_ptr(), bytes.len())
		}
	}
}

fn resolve(id: u32) -> &'static TypeEntry {
	match installed() {
		None => HOST_TABLE.get(id),
		Some(hooks) => {
			let entry = (hooks.get)(id);
			// SAFETY: the host hook points into the host table, whose entries never move or get freed.
			unsafe { entry.as_ref() }.expect("the host type table resolves every id it handed out")
		}
	}
}

extern "C" fn host_intern(bytes: *const u8, len: usize) -> u32 {
	// SAFETY: the caller passes a pointer to `len` initialized bytes that stay alive for this call.
	let bytes = unsafe { slice::from_raw_parts(bytes, len) };
	let entry: TypeEntry = from_bytes(bytes).expect("a library sends a decodable type entry");
	HOST_TABLE.add(entry)
}

extern "C" fn host_get(id: u32) -> *const TypeEntry {
	HOST_TABLE.get(id)
}

struct TypeTable {
	chunks: [AtomicPtr<MaybeUninit<TypeEntry>>; CHUNKS],
	len: AtomicU32,
	index: Mutex<Option<HashMap<&'static TypeEntry, u32>>>,
}

fn locate(id: u32) -> (usize, usize, usize) {
	let shifted = u64::from(id) + (1 << BASE_BITS);
	let bit = 63 - shifted.leading_zeros();
	let chunk = (bit - BASE_BITS) as usize;
	let offset = (shifted - (1 << bit)) as usize;
	(chunk, offset, 1usize << bit)
}

impl TypeTable {
	const fn new() -> Self {
		Self {
			chunks: [const { AtomicPtr::new(null_mut()) }; CHUNKS],
			len: AtomicU32::new(0),
			index: Mutex::new(None),
		}
	}

	fn add(&self, entry: TypeEntry) -> u32 {
		let mut guard = self.index.lock().expect("the type table lock is not poisoned");
		let index = guard.get_or_insert_with(|| self.seed());
		self.insert(index, entry)
	}

	fn seed(&self) -> HashMap<&'static TypeEntry, u32> {
		let mut index = HashMap::new();
		for (expected, ty) in SEEDED.into_iter().enumerate() {
			let id = self.insert(&mut index, TypeEntry::Spec(TypeSpec::bare(ty)));
			assert_eq!(id as usize, expected, "seeded type {ty:?} must land at its fixed id");
		}
		index
	}

	fn insert(&self, index: &mut HashMap<&'static TypeEntry, u32>, entry: TypeEntry) -> u32 {
		if let Some(id) = index.get(&entry) {
			return *id;
		}
		let id = self.len.load(AtomicOrdering::Relaxed);
		assert!(id < u32::MAX, "the type table is full");
		let (chunk, offset, size) = locate(id);
		let mut base = self.chunks[chunk].load(AtomicOrdering::Acquire);
		if base.is_null() {
			let fresh: Box<[MaybeUninit<TypeEntry>]> = (0..size).map(|_| MaybeUninit::uninit()).collect();
			base = Box::leak(fresh).as_mut_ptr();
			self.chunks[chunk].store(base, AtomicOrdering::Release);
		}
		// SAFETY: offset is inside the leaked chunk and the slot is unwritten; ids are issued once under lock.
		let slot: &'static TypeEntry = unsafe { (*base.add(offset)).write(entry) };
		index.insert(slot, id);
		self.len.store(id + 1, AtomicOrdering::Release);
		id
	}

	fn get(&self, id: u32) -> &'static TypeEntry {
		let mut len = self.len.load(AtomicOrdering::Acquire);
		if id >= len && (id as usize) < SEEDED.len() {
			let mut guard = self.index.lock().expect("the type table lock is not poisoned");
			guard.get_or_insert_with(|| self.seed());
			len = self.len.load(AtomicOrdering::Acquire);
		}
		assert!(id < len, "type id {id} is not in the type table of {len} entries");
		let (chunk, offset, _) = locate(id);
		let base = self.chunks[chunk].load(AtomicOrdering::Acquire);
		// SAFETY: id < len, and len is released only after the slot is written into its leaked chunk.
		unsafe { (*base.add(offset)).assume_init_ref() }
	}
}

#[cfg(test)]
mod tests;
