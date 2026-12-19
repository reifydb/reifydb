// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::RefCell,
	collections::HashMap,
	error, fmt,
	fmt::{Display, Formatter},
	marker::PhantomData,
	sync::Arc,
};

use serde::{
	Deserialize, Deserializer, Serialize, Serializer,
	de::{self, MapAccess, SeqAccess, Visitor},
	ser::{self, SerializeStruct},
};

const FIELDS: &[&str] = &["sources", "value"];

#[derive(Debug, Clone, PartialEq)]
pub struct WithSources<T> {
	pub value: T,
}

#[derive(Clone, Copy)]
enum Mode {
	Collect,
	Write,
	Read,
}

struct Table {
	mode: Mode,
	ids: HashMap<usize, u32>,
	list: Vec<Arc<str>>,
}

thread_local! {
	static TABLE: RefCell<Option<Table>> = const { RefCell::new(None) };
}

struct Scope {
	previous: Option<Option<Table>>,
}

impl Scope {
	fn enter(table: Table) -> Self {
		Scope {
			previous: Some(TABLE.with(|cell| cell.replace(Some(table)))),
		}
	}

	fn leave(mut self) -> Option<Table> {
		let previous = self.previous.take().flatten();
		TABLE.with(|cell| cell.replace(previous))
	}
}

impl Drop for Scope {
	fn drop(&mut self) {
		if let Some(previous) = self.previous.take() {
			TABLE.with(|cell| cell.replace(previous));
		}
	}
}

fn key(source: &Arc<str>) -> usize {
	Arc::as_ptr(source) as *const u8 as usize
}

pub(crate) fn source_id(source: &Arc<str>) -> Option<u32> {
	TABLE.with(|cell| {
		let mut guard = cell.borrow_mut();
		let table = guard.as_mut()?;
		match table.mode {
			Mode::Collect => {
				let next = table.list.len() as u32;
				let id = *table.ids.entry(key(source)).or_insert(next);
				if id == next {
					table.list.push(source.clone());
				}
				Some(id)
			}
			Mode::Write => table.ids.get(&key(source)).copied(),
			Mode::Read => None,
		}
	})
}

pub(crate) fn source(id: u32) -> Result<Arc<str>, &'static str> {
	TABLE.with(|cell| match &*cell.borrow() {
		Some(Table {
			mode: Mode::Read,
			list,
			..
		}) => list.get(id as usize).cloned().ok_or("unknown fragment source id"),
		_ => Err("fragment deserialized outside WithSources"),
	})
}

impl<T: Serialize> Serialize for WithSources<T> {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		let scope = Scope::enter(Table {
			mode: Mode::Collect,
			ids: HashMap::new(),
			list: Vec::new(),
		});
		self.value.serialize(Collect).map_err(|error| ser::Error::custom(error.0))?;
		let Some(Table {
			ids,
			list,
			..
		}) = scope.leave()
		else {
			return Err(ser::Error::custom("fragment source table lost during collection"));
		};

		let sources: Vec<&str> = list.iter().map(|source| &**source).collect();
		let mut state = serializer.serialize_struct("WithSources", 2)?;
		state.serialize_field("sources", &sources)?;
		let scope = Scope::enter(Table {
			mode: Mode::Write,
			ids,
			list: Vec::new(),
		});
		state.serialize_field("value", &self.value)?;
		drop(scope);
		state.end()
	}
}

#[derive(Deserialize)]
#[serde(field_identifier, rename_all = "lowercase")]
enum Field {
	Sources,
	Value,
}

struct WithSourcesVisitor<T>(PhantomData<T>);

fn read_table(sources: Vec<String>) -> Table {
	Table {
		mode: Mode::Read,
		ids: HashMap::new(),
		list: sources.into_iter().map(Arc::from).collect(),
	}
}

impl<'de, T: Deserialize<'de>> Visitor<'de> for WithSourcesVisitor<T> {
	type Value = WithSources<T>;

	fn expecting(&self, f: &mut Formatter) -> fmt::Result {
		f.write_str("struct WithSources")
	}

	fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
	where
		A: SeqAccess<'de>,
	{
		let sources: Vec<String> = seq.next_element()?.ok_or_else(|| de::Error::invalid_length(0, &self))?;
		let scope = Scope::enter(read_table(sources));
		let value: T = seq.next_element()?.ok_or_else(|| de::Error::invalid_length(1, &self))?;
		drop(scope);
		Ok(WithSources {
			value,
		})
	}

	fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
	where
		A: MapAccess<'de>,
	{
		let mut scope: Option<Scope> = None;
		let mut value: Option<T> = None;
		while let Some(field) = map.next_key::<Field>()? {
			match field {
				Field::Sources => {
					if scope.is_some() {
						return Err(de::Error::duplicate_field("sources"));
					}
					let sources: Vec<String> = map.next_value()?;
					scope = Some(Scope::enter(read_table(sources)));
				}
				Field::Value => {
					if scope.is_none() {
						return Err(de::Error::custom(
							"WithSources value read before its sources",
						));
					}
					if value.is_some() {
						return Err(de::Error::duplicate_field("value"));
					}
					value = Some(map.next_value()?);
				}
			}
		}
		drop(scope);
		Ok(WithSources {
			value: value.ok_or_else(|| de::Error::missing_field("value"))?,
		})
	}
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for WithSources<T> {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: Deserializer<'de>,
	{
		deserializer.deserialize_struct("WithSources", FIELDS, WithSourcesVisitor(PhantomData))
	}
}

#[derive(Debug)]
struct CollectError(String);

impl Display for CollectError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_str(&self.0)
	}
}

impl error::Error for CollectError {}

impl ser::Error for CollectError {
	fn custom<M: Display>(message: M) -> Self {
		CollectError(message.to_string())
	}
}

struct Collect;

impl Serializer for Collect {
	type Ok = ();
	type Error = CollectError;
	type SerializeSeq = Self;
	type SerializeTuple = Self;
	type SerializeTupleStruct = Self;
	type SerializeTupleVariant = Self;
	type SerializeMap = Self;
	type SerializeStruct = Self;
	type SerializeStructVariant = Self;

	fn serialize_bool(self, _: bool) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_i8(self, _: i8) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_i16(self, _: i16) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_i32(self, _: i32) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_i64(self, _: i64) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_i128(self, _: i128) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_u8(self, _: u8) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_u16(self, _: u16) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_u32(self, _: u32) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_u64(self, _: u64) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_u128(self, _: u128) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_f32(self, _: f32) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_f64(self, _: f64) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_char(self, _: char) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_str(self, _: &str) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_bytes(self, _: &[u8]) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_none(self) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<(), CollectError> {
		value.serialize(self)
	}

	fn serialize_unit(self) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_unit_struct(self, _: &'static str) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_unit_variant(self, _: &'static str, _: u32, _: &'static str) -> Result<(), CollectError> {
		Ok(())
	}

	fn serialize_newtype_struct<T: ?Sized + Serialize>(
		self,
		_: &'static str,
		value: &T,
	) -> Result<(), CollectError> {
		value.serialize(self)
	}

	fn serialize_newtype_variant<T: ?Sized + Serialize>(
		self,
		_: &'static str,
		_: u32,
		_: &'static str,
		value: &T,
	) -> Result<(), CollectError> {
		value.serialize(self)
	}

	fn serialize_seq(self, _: Option<usize>) -> Result<Self, CollectError> {
		Ok(self)
	}

	fn serialize_tuple(self, _: usize) -> Result<Self, CollectError> {
		Ok(self)
	}

	fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, CollectError> {
		Ok(self)
	}

	fn serialize_tuple_variant(
		self,
		_: &'static str,
		_: u32,
		_: &'static str,
		_: usize,
	) -> Result<Self, CollectError> {
		Ok(self)
	}

	fn serialize_map(self, _: Option<usize>) -> Result<Self, CollectError> {
		Ok(self)
	}

	fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self, CollectError> {
		Ok(self)
	}

	fn serialize_struct_variant(
		self,
		_: &'static str,
		_: u32,
		_: &'static str,
		_: usize,
	) -> Result<Self, CollectError> {
		Ok(self)
	}
}

impl ser::SerializeSeq for Collect {
	type Ok = ();
	type Error = CollectError;

	fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), CollectError> {
		value.serialize(Collect)
	}

	fn end(self) -> Result<(), CollectError> {
		Ok(())
	}
}

impl ser::SerializeTuple for Collect {
	type Ok = ();
	type Error = CollectError;

	fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), CollectError> {
		value.serialize(Collect)
	}

	fn end(self) -> Result<(), CollectError> {
		Ok(())
	}
}

impl ser::SerializeTupleStruct for Collect {
	type Ok = ();
	type Error = CollectError;

	fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), CollectError> {
		value.serialize(Collect)
	}

	fn end(self) -> Result<(), CollectError> {
		Ok(())
	}
}

impl ser::SerializeTupleVariant for Collect {
	type Ok = ();
	type Error = CollectError;

	fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), CollectError> {
		value.serialize(Collect)
	}

	fn end(self) -> Result<(), CollectError> {
		Ok(())
	}
}

impl ser::SerializeMap for Collect {
	type Ok = ();
	type Error = CollectError;

	fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), CollectError> {
		key.serialize(Collect)
	}

	fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), CollectError> {
		value.serialize(Collect)
	}

	fn end(self) -> Result<(), CollectError> {
		Ok(())
	}
}

impl ser::SerializeStruct for Collect {
	type Ok = ();
	type Error = CollectError;

	fn serialize_field<T: ?Sized + Serialize>(&mut self, _: &'static str, value: &T) -> Result<(), CollectError> {
		value.serialize(Collect)
	}

	fn end(self) -> Result<(), CollectError> {
		Ok(())
	}
}

impl ser::SerializeStructVariant for Collect {
	type Ok = ();
	type Error = CollectError;

	fn serialize_field<T: ?Sized + Serialize>(&mut self, _: &'static str, value: &T) -> Result<(), CollectError> {
		value.serialize(Collect)
	}

	fn end(self) -> Result<(), CollectError> {
		Ok(())
	}
}
