// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::{ArrowError, DataType, Field, FieldRef, IntervalUnit, TimeUnit, extension::ExtensionType};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{from_str, json};

use crate::{
	error::{Diagnostic, ValueError},
	value::{
		constraint::{bytes::FieldBytes, precision::Precision, scale::Scale},
		container::{
			decimal_array,
			dictionary_array::DICTIONARY_ENTRY_WIDTH,
			temporal_array::{DATETIME_TIMEZONE, datetime_data_type},
		},
		dictionary::DictionaryId,
		sumtype::SumTypeId,
		value_type::ValueType,
	},
};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldType {
	pub value_type: Option<ValueType>,
	pub bytes_max: Option<FieldBytes>,
	pub dictionary_id: Option<DictionaryId>,
	pub declared_type: Option<ValueType>,
	pub sumtype: Option<SumTypeId>,
}

impl FieldType {
	fn bytes_max_fits(&self, bare: Option<&ValueType>) -> bool {
		self.bytes_max.is_none() || matches!(bare, Some(ValueType::Utf8 | ValueType::Blob))
	}
}

impl From<ValueType> for FieldType {
	fn from(value_type: ValueType) -> Self {
		let declared_type = match value_type.inner_type() {
			compound @ (ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)) => {
				Some(compound.clone())
			}
			_ => None,
		};
		FieldType {
			value_type: Some(value_type),
			declared_type,
			..FieldType::default()
		}
	}
}

pub fn to_field(name: &str, field_type: &FieldType) -> Field {
	let nullable = matches!(field_type.value_type, None | Some(ValueType::Option(_)));
	let bare = field_type.value_type.as_ref().map(|value_type| match value_type {
		ValueType::Option(inner) => inner.as_ref(),
		other => other,
	});
	assert!(details_fit(bare, field_type), "field {name}: the details do not fit the value type in {field_type:?}");
	let Some(bare) = bare else {
		return Field::new(name, DataType::Null, true);
	};
	let field = |data_type: DataType| Field::new(name, data_type, nullable);
	let wide = DataType::FixedSizeBinary(16);
	match bare {
		ValueType::Bool => field(DataType::Boolean),
		ValueType::Int8 => field(DataType::Int8),
		ValueType::Int16 => field(DataType::Int16),
		ValueType::Int32 => field(DataType::Int32),
		ValueType::Int64 => field(DataType::Int64),
		ValueType::Uint8 => match field_type.sumtype {
			Some(id) => field(DataType::UInt8).with_extension_type(SumTypeTag(id)),
			None => field(DataType::UInt8),
		},
		ValueType::Uint16 => field(DataType::UInt16),
		ValueType::Uint32 => field(DataType::UInt32),
		ValueType::Uint64 => field(DataType::UInt64),
		ValueType::Float32 => field(DataType::Float32),
		ValueType::Float64 => field(DataType::Float64),
		ValueType::Decimal {
			precision,
			scale,
		} => field(decimal_array::data_type(*precision, *scale)),
		ValueType::Date => field(DataType::Date32),
		ValueType::DateTime => field(datetime_data_type()),
		ValueType::Time => field(DataType::Time64(TimeUnit::Nanosecond)),
		ValueType::Duration => field(DataType::Interval(IntervalUnit::MonthDayNano)),
		ValueType::Int128 => field(wide).with_extension_type(Int128Tag(())),
		ValueType::Uint128 => field(wide).with_extension_type(Uint128Tag(())),
		ValueType::Uuid4 => field(wide).with_extension_type(Uuid4Tag(())),
		ValueType::Uuid7 => field(wide).with_extension_type(Uuid7Tag(())),
		ValueType::IdentityId => field(wide).with_extension_type(IdentityIdTag(())),
		ValueType::DictionaryId => field(DataType::FixedSizeBinary(DICTIONARY_ENTRY_WIDTH as i32))
			.with_extension_type(DictionaryIdTag(field_type.dictionary_id)),
		ValueType::Utf8 => match field_type.bytes_max {
			Some(bytes_max) => field(DataType::LargeUtf8).with_extension_type(Utf8Tag(bytes_max)),
			None => field(DataType::LargeUtf8),
		},
		ValueType::Enum(name) => field(DataType::LargeUtf8).with_extension_type(EnumTag(name.clone())),
		ValueType::Blob => field(DataType::LargeBinary).with_extension_type(BlobTag(field_type.bytes_max)),
		ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_) => {
			field(DataType::LargeBinary).with_extension_type(AnyTag(field_type.declared_type.clone()))
		}
		ValueType::Digest {
			inner,
			accuracy,
		} => field(DataType::LargeBinary).with_extension_type(DigestTag(DigestMetadata {
			inner: inner.as_ref().clone(),
			accuracy: *accuracy,
		})),
		ValueType::Option(_) => {
			panic!("field {name}: a nested Option has no arrow field, found {field_type:?}")
		}
	}
}

pub fn named(name: &str, field_type: FieldType, array: ArrayRef) -> (FieldRef, ArrayRef) {
	(Arc::new(to_field(name, &field_type)), array)
}

pub fn from_field(field: &Field) -> Result<FieldType, ValueError> {
	let mut field_type = FieldType::default();
	let bare = match field.extension_type_name() {
		None if *field.data_type() == DataType::Null => return Ok(field_type),
		None => untagged(field)?,
		Some(Int128Tag::NAME) => tagged::<Int128Tag>(field).map(|_| ValueType::Int128)?,
		Some(Uint128Tag::NAME) => tagged::<Uint128Tag>(field).map(|_| ValueType::Uint128)?,
		Some(Uuid4Tag::NAME) => tagged::<Uuid4Tag>(field).map(|_| ValueType::Uuid4)?,
		Some(Uuid7Tag::NAME) => tagged::<Uuid7Tag>(field).map(|_| ValueType::Uuid7)?,
		Some(IdentityIdTag::NAME) => tagged::<IdentityIdTag>(field).map(|_| ValueType::IdentityId)?,
		Some(DictionaryIdTag::NAME) => {
			field_type.dictionary_id = tagged::<DictionaryIdTag>(field)?.0;
			ValueType::DictionaryId
		}
		Some(Utf8Tag::NAME) => {
			field_type.bytes_max = Some(tagged::<Utf8Tag>(field)?.0);
			ValueType::Utf8
		}
		Some(BlobTag::NAME) => {
			field_type.bytes_max = tagged::<BlobTag>(field)?.0;
			ValueType::Blob
		}
		Some(AnyTag::NAME) => {
			field_type.declared_type = tagged::<AnyTag>(field)?.0;
			field_type.declared_type.clone().unwrap_or(ValueType::Any)
		}
		Some(DigestTag::NAME) => {
			let DigestTag(metadata) = tagged(field)?;
			ValueType::Digest {
				inner: Box::new(metadata.inner),
				accuracy: metadata.accuracy,
			}
		}
		Some(EnumTag::NAME) => ValueType::Enum(tagged::<EnumTag>(field)?.0),
		Some(SumTypeTag::NAME) => {
			field_type.sumtype = Some(tagged::<SumTypeTag>(field)?.0);
			ValueType::Uint8
		}
		Some(name) => {
			return Err(field_error(format!("field {} has unknown extension type {name}", field.name())));
		}
	};
	field_type.value_type = Some(if field.is_nullable() {
		ValueType::Option(Box::new(bare))
	} else {
		bare
	});
	Ok(field_type)
}

fn details_fit(bare: Option<&ValueType>, field_type: &FieldType) -> bool {
	let dictionary_fit = field_type.dictionary_id.is_none() || matches!(bare, Some(ValueType::DictionaryId));
	let sumtype_fit = field_type.sumtype.is_none() || matches!(bare, Some(ValueType::Uint8));
	let declared_fit = match bare {
		Some(any @ (ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_))) => {
			field_type.declared_type.as_ref().unwrap_or(&ValueType::Any) == any
		}
		_ => field_type.declared_type.is_none(),
	};
	field_type.bytes_max_fits(bare) && dictionary_fit && sumtype_fit && declared_fit
}

fn untagged(field: &Field) -> Result<ValueType, ValueError> {
	Ok(match field.data_type() {
		DataType::Boolean => ValueType::Bool,
		DataType::Int8 => ValueType::Int8,
		DataType::Int16 => ValueType::Int16,
		DataType::Int32 => ValueType::Int32,
		DataType::Int64 => ValueType::Int64,
		DataType::UInt8 => ValueType::Uint8,
		DataType::UInt16 => ValueType::Uint16,
		DataType::UInt32 => ValueType::Uint32,
		DataType::UInt64 => ValueType::Uint64,
		DataType::Float32 => ValueType::Float32,
		DataType::Float64 => ValueType::Float64,
		DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
			decimal(*precision, *scale)?
		}
		DataType::Date32 => ValueType::Date,
		DataType::Timestamp(TimeUnit::Nanosecond, Some(zone)) if zone.as_ref() == DATETIME_TIMEZONE => {
			ValueType::DateTime
		}
		DataType::Time64(TimeUnit::Nanosecond) => ValueType::Time,
		DataType::Interval(IntervalUnit::MonthDayNano) => ValueType::Duration,
		DataType::LargeUtf8 => ValueType::Utf8,
		other => {
			return Err(field_error(format!(
				"field {} has untagged arrow type {other}, which maps to no value type",
				field.name()
			)));
		}
	})
}

fn decimal(precision: u8, scale: i8) -> Result<ValueType, ValueError> {
	let precision = Precision::try_new(precision)?;
	let scale = u8::try_from(scale).map_err(|_| field_error(format!("decimal scale {scale} is negative")))?;
	Ok(ValueType::Decimal {
		precision,
		scale: Scale::try_new_with_precision(scale, precision)?,
	})
}

fn tagged<E: ExtensionType>(field: &Field) -> Result<E, ValueError> {
	field.try_extension_type::<E>().map_err(|error| field_error(format!("field {}: {error}", field.name())))
}

pub fn enum_name(field: &Field) -> Result<Option<String>, ValueError> {
	match field.extension_type_name() == Some(EnumTag::NAME) {
		true => Ok(Some(tagged::<EnumTag>(field)?.0)),
		false => Ok(None),
	}
}

pub fn is_sumtype_tag(field: &Field) -> bool {
	field.extension_type_name() == Some(SumTypeTag::NAME)
}

pub fn is_sumtype_tag_type(field_type: &FieldType) -> bool {
	field_type.sumtype.is_some()
		&& matches!(field_type.value_type.as_ref().map(ValueType::inner_type), Some(ValueType::Uint8))
}

pub(crate) fn field_error(message: String) -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: "INTERNAL_ERROR".to_string(),
		message,
		..Diagnostic::default()
	}))
}

macro_rules! tag {
	($tag:ident, $name:literal, $metadata:ty, $data_type:expr, $write:ident, $read:ident) => {
		struct $tag($metadata);

		impl ExtensionType for $tag {
			const NAME: &'static str = $name;

			type Metadata = $metadata;

			fn metadata(&self) -> &Self::Metadata {
				&self.0
			}

			fn serialize_metadata(&self) -> Option<String> {
				$write(&self.0)
			}

			fn deserialize_metadata(metadata: Option<&str>) -> Result<Self::Metadata, ArrowError> {
				$read(Self::NAME, metadata)
			}

			fn supports_data_type(&self, data_type: &DataType) -> Result<(), ArrowError> {
				let expected = $data_type;
				if *data_type == expected {
					Ok(())
				} else {
					Err(ArrowError::InvalidArgumentError(format!(
						"{} needs arrow type {expected}, found {data_type}",
						Self::NAME
					)))
				}
			}

			fn try_new(data_type: &DataType, metadata: Self::Metadata) -> Result<Self, ArrowError> {
				let tag = Self(metadata);
				tag.supports_data_type(data_type)?;
				Ok(tag)
			}
		}
	};
}

tag!(Int128Tag, "reifydb.int128", (), DataType::FixedSizeBinary(16), write_nothing, read_nothing);
tag!(Uint128Tag, "reifydb.uint128", (), DataType::FixedSizeBinary(16), write_nothing, read_nothing);
tag!(Uuid4Tag, "reifydb.uuid4", (), DataType::FixedSizeBinary(16), write_nothing, read_nothing);
tag!(Uuid7Tag, "reifydb.uuid7", (), DataType::FixedSizeBinary(16), write_nothing, read_nothing);
tag!(IdentityIdTag, "reifydb.identityid", (), DataType::FixedSizeBinary(16), write_nothing, read_nothing);
tag!(
	DictionaryIdTag,
	"reifydb.dictionary_id",
	Option<DictionaryId>,
	DataType::FixedSizeBinary(DICTIONARY_ENTRY_WIDTH as i32),
	write_dictionary_id,
	read_dictionary_id
);
tag!(Utf8Tag, "reifydb.utf8", FieldBytes, DataType::LargeUtf8, write_bytes_max, read_bytes_max);
tag!(
	BlobTag,
	"reifydb.blob",
	Option<FieldBytes>,
	DataType::LargeBinary,
	write_optional_bytes_max,
	read_optional_bytes_max
);
tag!(AnyTag, "reifydb.any", Option<ValueType>, DataType::LargeBinary, write_declared_type, read_declared_type);
tag!(DigestTag, "reifydb.digest", DigestMetadata, DataType::LargeBinary, write_digest, read_digest);
tag!(EnumTag, "reifydb.enum", String, DataType::LargeUtf8, write_enum, read_enum);
tag!(SumTypeTag, "reifydb.sumtype_tag", SumTypeId, DataType::UInt8, write_sumtype, read_sumtype);

#[derive(Deserialize)]
struct FieldBytesMetadata {
	bytes_max: FieldBytes,
}

#[derive(Deserialize)]
struct DictionaryMetadata {
	dictionary_id: u64,
}

#[derive(Deserialize)]
struct DeclaredTypeMetadata {
	declared_type: ValueType,
}

#[derive(Deserialize)]
struct SumTypeMetadata {
	sumtype_id: u64,
}

#[derive(Deserialize)]
struct EnumMetadata {
	name: String,
}

#[derive(Deserialize)]
struct DigestMetadata {
	inner: ValueType,
	accuracy: u32,
}

fn write_nothing(_: &()) -> Option<String> {
	None
}

fn read_nothing(name: &str, metadata: Option<&str>) -> Result<(), ArrowError> {
	match metadata {
		None => Ok(()),
		Some(text) => Err(ArrowError::InvalidArgumentError(format!("{name} takes no metadata, found {text}"))),
	}
}

fn write_dictionary_id(dictionary_id: &Option<DictionaryId>) -> Option<String> {
	dictionary_id.map(|id| json!({ "dictionary_id": id.0 }).to_string())
}

fn read_dictionary_id(name: &str, metadata: Option<&str>) -> Result<Option<DictionaryId>, ArrowError> {
	metadata.map(|text| parse::<DictionaryMetadata>(name, text).map(|parsed| DictionaryId(parsed.dictionary_id)))
		.transpose()
}

fn write_bytes_max(bytes_max: &FieldBytes) -> Option<String> {
	Some(json!({ "bytes_max": bytes_max.bytes() }).to_string())
}

fn read_bytes_max(name: &str, metadata: Option<&str>) -> Result<FieldBytes, ArrowError> {
	let text = metadata
		.ok_or_else(|| ArrowError::InvalidArgumentError(format!("{name} needs its bytes_max metadata")))?;
	parse::<FieldBytesMetadata>(name, text).map(|parsed| parsed.bytes_max)
}

fn write_optional_bytes_max(bytes_max: &Option<FieldBytes>) -> Option<String> {
	bytes_max.as_ref().and_then(write_bytes_max)
}

fn read_optional_bytes_max(name: &str, metadata: Option<&str>) -> Result<Option<FieldBytes>, ArrowError> {
	metadata.map(|text| read_bytes_max(name, Some(text))).transpose()
}

fn write_declared_type(declared_type: &Option<ValueType>) -> Option<String> {
	declared_type.as_ref().map(|declared_type| json!({ "declared_type": declared_type }).to_string())
}

fn read_declared_type(name: &str, metadata: Option<&str>) -> Result<Option<ValueType>, ArrowError> {
	metadata.map(|text| parse::<DeclaredTypeMetadata>(name, text).map(|parsed| parsed.declared_type)).transpose()
}

fn write_digest(digest: &DigestMetadata) -> Option<String> {
	Some(json!({ "inner": digest.inner, "accuracy": digest.accuracy }).to_string())
}

fn write_sumtype(id: &SumTypeId) -> Option<String> {
	Some(json!({ "sumtype_id": id.0 }).to_string())
}

fn read_sumtype(name: &str, metadata: Option<&str>) -> Result<SumTypeId, ArrowError> {
	let text = metadata
		.ok_or_else(|| ArrowError::InvalidArgumentError(format!("{name} needs its sumtype_id metadata")))?;
	parse::<SumTypeMetadata>(name, text).map(|parsed| SumTypeId(parsed.sumtype_id))
}

fn write_enum(enum_name: &String) -> Option<String> {
	Some(json!({ "name": enum_name }).to_string())
}

fn read_enum(name: &str, metadata: Option<&str>) -> Result<String, ArrowError> {
	let text =
		metadata.ok_or_else(|| ArrowError::InvalidArgumentError(format!("{name} needs its name metadata")))?;
	parse::<EnumMetadata>(name, text).map(|parsed| parsed.name)
}

fn read_digest(name: &str, metadata: Option<&str>) -> Result<DigestMetadata, ArrowError> {
	let text = metadata.ok_or_else(|| {
		ArrowError::InvalidArgumentError(format!("{name} needs its inner and accuracy metadata"))
	})?;
	parse::<DigestMetadata>(name, text)
}

fn parse<T: DeserializeOwned>(name: &str, text: &str) -> Result<T, ArrowError> {
	from_str(text).map_err(|error| ArrowError::InvalidArgumentError(format!("{name} metadata {text}: {error}")))
}

#[cfg(test)]
mod tests;
