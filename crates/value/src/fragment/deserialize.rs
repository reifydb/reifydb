// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt, fmt::Formatter, sync::Arc};

use serde::{
	Deserialize,
	de::{self, EnumAccess, MapAccess, VariantAccess, Visitor},
};

use crate::fragment::{Fragment, StatementColumn, StatementLine, intern};

enum FragmentVariant {
	None,
	Statement,
	Internal,
}

impl<'de> Deserialize<'de> for FragmentVariant {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: de::Deserializer<'de>,
	{
		struct VariantVisitor;

		impl<'de> Visitor<'de> for VariantVisitor {
			type Value = FragmentVariant;

			fn expecting(&self, f: &mut Formatter) -> fmt::Result {
				f.write_str("variant identifier")
			}

			fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				match value {
					0 => Ok(FragmentVariant::None),
					1 => Ok(FragmentVariant::Statement),
					2 => Ok(FragmentVariant::Internal),
					_ => Err(de::Error::invalid_value(
						de::Unexpected::Unsigned(value),
						&"variant index 0 <= i < 3",
					)),
				}
			}

			fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				match value {
					"None" => Ok(FragmentVariant::None),
					"Statement" => Ok(FragmentVariant::Statement),
					"Internal" => Ok(FragmentVariant::Internal),
					_ => Err(de::Error::unknown_variant(value, VARIANTS)),
				}
			}

			fn visit_bytes<E>(self, value: &[u8]) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				match value {
					b"None" => Ok(FragmentVariant::None),
					b"Statement" => Ok(FragmentVariant::Statement),
					b"Internal" => Ok(FragmentVariant::Internal),
					_ => Err(de::Error::unknown_variant(&String::from_utf8_lossy(value), VARIANTS)),
				}
			}
		}

		deserializer.deserialize_identifier(VariantVisitor)
	}
}

enum StatementField {
	Text,
	Line,
	Column,
}

impl<'de> Deserialize<'de> for StatementField {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: de::Deserializer<'de>,
	{
		struct FieldVisitor;

		impl<'de> Visitor<'de> for FieldVisitor {
			type Value = StatementField;

			fn expecting(&self, f: &mut Formatter) -> fmt::Result {
				f.write_str("field identifier")
			}

			fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				match value {
					0 => Ok(StatementField::Text),
					1 => Ok(StatementField::Line),
					2 => Ok(StatementField::Column),
					_ => Err(de::Error::invalid_value(
						de::Unexpected::Unsigned(value),
						&"field index 0 <= i < 3",
					)),
				}
			}

			fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				match value {
					"text" => Ok(StatementField::Text),
					"line" => Ok(StatementField::Line),
					"column" => Ok(StatementField::Column),
					_ => Err(de::Error::unknown_field(value, STATEMENT_FIELDS)),
				}
			}
		}

		deserializer.deserialize_identifier(FieldVisitor)
	}
}

enum InternalField {
	Text,
}

impl<'de> Deserialize<'de> for InternalField {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: de::Deserializer<'de>,
	{
		struct FieldVisitor;

		impl<'de> Visitor<'de> for FieldVisitor {
			type Value = InternalField;

			fn expecting(&self, f: &mut Formatter) -> fmt::Result {
				f.write_str("field identifier")
			}

			fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				match value {
					0 => Ok(InternalField::Text),
					_ => Err(de::Error::invalid_value(
						de::Unexpected::Unsigned(value),
						&"field index 0 <= i < 1",
					)),
				}
			}

			fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				match value {
					"text" => Ok(InternalField::Text),
					_ => Err(de::Error::unknown_field(value, INTERNAL_FIELDS)),
				}
			}
		}

		deserializer.deserialize_identifier(FieldVisitor)
	}
}

struct InternedText(Arc<str>);

impl<'de> Deserialize<'de> for InternedText {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: de::Deserializer<'de>,
	{
		struct InternedVisitor;

		impl<'de> Visitor<'de> for InternedVisitor {
			type Value = InternedText;

			fn expecting(&self, f: &mut Formatter) -> fmt::Result {
				f.write_str("a string")
			}

			fn visit_borrowed_str<E>(self, value: &'de str) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				Ok(InternedText(intern(value)))
			}

			fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				Ok(InternedText(intern(value)))
			}

			fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				Ok(InternedText(intern(&value)))
			}
		}

		deserializer.deserialize_str(InternedVisitor)
	}
}

const VARIANTS: &[&str] = &["None", "Statement", "Internal"];
const STATEMENT_FIELDS: &[&str] = &["text", "line", "column"];
const INTERNAL_FIELDS: &[&str] = &["text"];

impl<'de> Deserialize<'de> for Fragment {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: de::Deserializer<'de>,
	{
		struct FragmentVisitor;

		impl<'de> Visitor<'de> for FragmentVisitor {
			type Value = Fragment;

			fn expecting(&self, f: &mut Formatter) -> fmt::Result {
				f.write_str("enum Fragment")
			}

			fn visit_enum<A>(self, data: A) -> Result<Self::Value, A::Error>
			where
				A: EnumAccess<'de>,
			{
				let (variant, access) = data.variant::<FragmentVariant>()?;
				match variant {
					FragmentVariant::None => {
						access.unit_variant()?;
						Ok(Fragment::None)
					}
					FragmentVariant::Statement => {
						access.struct_variant(STATEMENT_FIELDS, StatementVisitor)
					}
					FragmentVariant::Internal => {
						access.struct_variant(INTERNAL_FIELDS, InternalVisitor)
					}
				}
			}
		}

		struct StatementVisitor;

		impl<'de> Visitor<'de> for StatementVisitor {
			type Value = Fragment;

			fn expecting(&self, f: &mut Formatter) -> fmt::Result {
				f.write_str("struct variant Fragment::Statement")
			}

			fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
			where
				A: de::SeqAccess<'de>,
			{
				let text: Arc<str> =
					seq.next_element()?.ok_or_else(|| de::Error::invalid_length(0, &self))?;
				let line: StatementLine =
					seq.next_element()?.ok_or_else(|| de::Error::invalid_length(1, &self))?;
				let column: StatementColumn =
					seq.next_element()?.ok_or_else(|| de::Error::invalid_length(2, &self))?;
				Ok(Fragment::Statement {
					text,
					line,
					column,
				})
			}

			fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
			where
				A: MapAccess<'de>,
			{
				let mut text: Option<Arc<str>> = None;
				let mut line: Option<StatementLine> = None;
				let mut column: Option<StatementColumn> = None;
				while let Some(key) = map.next_key::<StatementField>()? {
					match key {
						StatementField::Text => {
							if text.is_some() {
								return Err(de::Error::duplicate_field("text"));
							}
							text = Some(map.next_value()?);
						}
						StatementField::Line => {
							if line.is_some() {
								return Err(de::Error::duplicate_field("line"));
							}
							line = Some(map.next_value()?);
						}
						StatementField::Column => {
							if column.is_some() {
								return Err(de::Error::duplicate_field("column"));
							}
							column = Some(map.next_value()?);
						}
					}
				}
				Ok(Fragment::Statement {
					text: text.ok_or_else(|| de::Error::missing_field("text"))?,
					line: line.ok_or_else(|| de::Error::missing_field("line"))?,
					column: column.ok_or_else(|| de::Error::missing_field("column"))?,
				})
			}
		}

		struct InternalVisitor;

		impl<'de> Visitor<'de> for InternalVisitor {
			type Value = Fragment;

			fn expecting(&self, f: &mut Formatter) -> fmt::Result {
				f.write_str("struct variant Fragment::Internal")
			}

			fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
			where
				A: de::SeqAccess<'de>,
			{
				let text: InternedText =
					seq.next_element()?.ok_or_else(|| de::Error::invalid_length(0, &self))?;
				Ok(Fragment::Internal {
					text: text.0,
				})
			}

			fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
			where
				A: MapAccess<'de>,
			{
				let mut text: Option<Arc<str>> = None;
				while let Some(key) = map.next_key::<InternalField>()? {
					match key {
						InternalField::Text => {
							if text.is_some() {
								return Err(de::Error::duplicate_field("text"));
							}
							let value: InternedText = map.next_value()?;
							text = Some(value.0);
						}
					}
				}
				Ok(Fragment::Internal {
					text: text.ok_or_else(|| de::Error::missing_field("text"))?,
				})
			}
		}

		deserializer.deserialize_enum("Fragment", VARIANTS, FragmentVisitor)
	}
}
