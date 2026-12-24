// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{num::NonZeroUsize, ops::Bound, str::from_utf8};

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	writer::Writer,
};

use crate::flow::port::{
	codec::{PortDecode, PortEncode, PortLayout, read_count, read_items, unknown_tag, write_count},
	hash::{fnv, mix},
};

const NONE: u8 = 0;
const SOME: u8 = 1;
const UNBOUNDED: u8 = 0;
const INCLUDED: u8 = 1;
const EXCLUDED: u8 = 2;

impl<T: PortLayout + ?Sized> PortLayout for &T {
	const LAYOUT: u64 = T::LAYOUT;
}

impl<T: PortEncode + ?Sized> PortEncode for &T {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		(**self).encode(writer)
	}
}

impl PortLayout for () {
	const LAYOUT: u64 = fnv("Unit");
}

impl PortEncode for () {
	fn encode(&self, _writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		Ok(())
	}
}

impl PortDecode<'_> for () {
	const BYTES_MIN: usize = 0;

	fn decode(_reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(())
	}
}

impl PortLayout for bool {
	const LAYOUT: u64 = fnv("Bool");
}

impl PortEncode for bool {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		writer.u8(u8::from(*self));
		Ok(())
	}
}

impl PortDecode<'_> for bool {
	const BYTES_MIN: usize = 1;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		match reader.u8()? {
			0 => Ok(false),
			1 => Ok(true),
			tag => Err(unknown_tag("bool", tag, offset)),
		}
	}
}

impl PortLayout for u32 {
	const LAYOUT: u64 = fnv("Uint32");
}

impl PortEncode for u32 {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		writer.bytes(&self.to_le_bytes());
		Ok(())
	}
}

impl PortDecode<'_> for u32 {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		reader.u32()
	}
}

impl PortLayout for u64 {
	const LAYOUT: u64 = fnv("Uint64");
}

impl PortEncode for u64 {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		writer.bytes(&self.to_le_bytes());
		Ok(())
	}
}

impl PortDecode<'_> for u64 {
	const BYTES_MIN: usize = 8;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		reader.u64()
	}
}

impl PortLayout for usize {
	const LAYOUT: u64 = fnv("Size");
}

impl PortEncode for usize {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let Ok(size) = u64::try_from(*self) else {
			return Err(EncodeError::Serialization(format!("size {self} does not fit 64 bits")));
		};
		size.encode(writer)
	}
}

impl PortDecode<'_> for usize {
	const BYTES_MIN: usize = 8;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let size = reader.u64()?;
		usize::try_from(size)
			.map_err(|_| DecodeError::InvalidData(format!("size {size} does not fit this platform")))
	}
}

impl PortLayout for NonZeroUsize {
	const LAYOUT: u64 = fnv("NonZeroSize");
}

impl PortEncode for NonZeroUsize {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.get().encode(writer)
	}
}

impl PortDecode<'_> for NonZeroUsize {
	const BYTES_MIN: usize = 8;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		NonZeroUsize::new(usize::decode(reader)?)
			.ok_or_else(|| DecodeError::InvalidData("size 0 where at least 1 is needed".to_string()))
	}
}

impl PortLayout for str {
	const LAYOUT: u64 = fnv("Utf8");
}

impl PortEncode for str {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.as_bytes().encode(writer)
	}
}

impl<'wire> PortDecode<'wire> for &'wire str {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'wire>) -> Result<Self, DecodeError> {
		from_utf8(<&[u8]>::decode(reader)?)
			.map_err(|error| DecodeError::InvalidData(format!("text is not utf8: {error}")))
	}
}

impl PortLayout for String {
	const LAYOUT: u64 = str::LAYOUT;
}

impl PortEncode for String {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.as_str().encode(writer)
	}
}

impl PortDecode<'_> for String {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		<&str>::decode(reader).map(str::to_string)
	}
}

impl PortLayout for [u8] {
	const LAYOUT: u64 = fnv("Bytes");
}

impl PortEncode for [u8] {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		write_count(self.len(), writer)?;
		writer.bytes(self);
		Ok(())
	}
}

impl<'wire> PortDecode<'wire> for &'wire [u8] {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'wire>) -> Result<Self, DecodeError> {
		let count = read_count(reader, 1)?;
		reader.take(count)
	}
}

impl PortDecode<'_> for Vec<u8> {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		<&[u8]>::decode(reader).map(<[u8]>::to_vec)
	}
}

impl<T: PortLayout> PortLayout for [T] {
	const LAYOUT: u64 = mix(fnv("List"), T::LAYOUT);
}

impl<T: PortEncode> PortEncode for [T] {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		write_count(self.len(), writer)?;
		self.iter().try_for_each(|item| item.encode(writer))
	}
}

impl<T> PortLayout for Vec<T>
where
	[T]: PortLayout,
{
	const LAYOUT: u64 = <[T]>::LAYOUT;
}

impl<T> PortEncode for Vec<T>
where
	[T]: PortEncode,
{
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.as_slice().encode(writer)
	}
}

impl<'wire, T: PortDecode<'wire>> PortDecode<'wire> for Vec<T> {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'wire>) -> Result<Self, DecodeError> {
		read_items(reader)
	}
}

impl<T: PortLayout> PortLayout for Option<T> {
	const LAYOUT: u64 = mix(fnv("Option"), T::LAYOUT);
}

impl<T: PortEncode> PortEncode for Option<T> {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		match self {
			None => {
				writer.u8(NONE);
				Ok(())
			}
			Some(value) => {
				writer.u8(SOME);
				value.encode(writer)
			}
		}
	}
}

impl<'wire, T: PortDecode<'wire>> PortDecode<'wire> for Option<T> {
	const BYTES_MIN: usize = 1;

	fn decode(reader: &mut Reader<'wire>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		match reader.u8()? {
			NONE => Ok(None),
			SOME => T::decode(reader).map(Some),
			tag => Err(unknown_tag("option", tag, offset)),
		}
	}
}

impl<T: PortLayout> PortLayout for Bound<T> {
	const LAYOUT: u64 = mix(fnv("Bound"), T::LAYOUT);
}

impl<T: PortEncode> PortEncode for Bound<T> {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		match self {
			Bound::Unbounded => {
				writer.u8(UNBOUNDED);
				Ok(())
			}
			Bound::Included(value) => {
				writer.u8(INCLUDED);
				value.encode(writer)
			}
			Bound::Excluded(value) => {
				writer.u8(EXCLUDED);
				value.encode(writer)
			}
		}
	}
}

impl<'wire, T: PortDecode<'wire>> PortDecode<'wire> for Bound<T> {
	const BYTES_MIN: usize = 1;

	fn decode(reader: &mut Reader<'wire>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		match reader.u8()? {
			UNBOUNDED => Ok(Bound::Unbounded),
			INCLUDED => T::decode(reader).map(Bound::Included),
			EXCLUDED => T::decode(reader).map(Bound::Excluded),
			tag => Err(unknown_tag("bound", tag, offset)),
		}
	}
}

impl<A: PortLayout, B: PortLayout> PortLayout for (A, B) {
	const LAYOUT: u64 = mix(mix(fnv("Pair"), A::LAYOUT), B::LAYOUT);
}

impl<A: PortEncode, B: PortEncode> PortEncode for (A, B) {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.0.encode(writer)?;
		self.1.encode(writer)
	}
}

impl<'wire, A: PortDecode<'wire>, B: PortDecode<'wire>> PortDecode<'wire> for (A, B) {
	const BYTES_MIN: usize = A::BYTES_MIN + B::BYTES_MIN;

	fn decode(reader: &mut Reader<'wire>) -> Result<Self, DecodeError> {
		Ok((A::decode(reader)?, B::decode(reader)?))
	}
}
