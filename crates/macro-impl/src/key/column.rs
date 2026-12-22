// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::key::KeyColumn;

fn typed_object_id(variant: &str) -> String {
	format!(
		"match de.read_object_id().ok()? {{ crate::interface::catalog::object::ObjectId::{variant}(id) => id, _ => return None }}"
	)
}

impl KeyColumn {
	pub(crate) fn width(self) -> usize {
		match self {
			KeyColumn::U8 | KeyColumn::ReprU8 | KeyColumn::KeyspaceId => 1,
			KeyColumn::Str
			| KeyColumn::DisplayStr
			| KeyColumn::EscapedBytes
			| KeyColumn::RawTail
			| KeyColumn::SortRun => 16,
			KeyColumn::TaggedIndexId => 9,
			KeyColumn::VarintU128 => 17,
			KeyColumn::AscRowNumber | KeyColumn::AscU64 => 8,
			KeyColumn::U16 => 2,
			KeyColumn::U32 | KeyColumn::RowShapeId => 4,
			KeyColumn::U64
			| KeyColumn::RowNumber
			| KeyColumn::ColumnId
			| KeyColumn::FlowId
			| KeyColumn::FlowEdgeId
			| KeyColumn::OperatorId
			| KeyColumn::HandlerId
			| KeyColumn::TestId
			| KeyColumn::NamespaceId
			| KeyColumn::SumTypeId
			| KeyColumn::SequenceId
			| KeyColumn::EpochSeconds
			| KeyColumn::ViewId
			| KeyColumn::SinkId
			| KeyColumn::WindowedViewGroupId
			| KeyColumn::DurableSubscriptionId
			| KeyColumn::SourceId
			| KeyColumn::QueueId
			| KeyColumn::BindingId
			| KeyColumn::DictionaryId
			| KeyColumn::ProcedureId
			| KeyColumn::DateTime
			| KeyColumn::ColumnPropertyId
			| KeyColumn::RelationshipId
			| KeyColumn::MigrationId
			| KeyColumn::MigrationEventId
			| KeyColumn::ColumnBlockId
			| KeyColumn::PrimaryKeyId
			| KeyColumn::IndexId => 8,
			KeyColumn::ObjectId
			| KeyColumn::StorageId
			| KeyColumn::TableId
			| KeyColumn::SeriesId
			| KeyColumn::RingBufferId => 9,
			KeyColumn::OptionU8 => 2,
			KeyColumn::Blob16 | KeyColumn::Partition | KeyColumn::IdentityId => 16,
			KeyColumn::GroupId => 24,
		}
	}

	pub(crate) fn field_exprs(self, field: &str) -> Vec<String> {
		let u = |width: &str, expr: String| vec![format!("Field::UDesc(Width::{width}, {expr} as u128)")];
		let cow = |expr: String| format!("::std::borrow::Cow::Borrowed({expr})");
		match self {
			KeyColumn::Str => vec![format!(
				"Field::BytesDesc(ByteEncoding::Escaped, {})",
				cow(format!("self.{field}.as_ref().as_bytes()"))
			)],
			KeyColumn::DisplayStr => vec![format!(
				"Field::BytesDesc(ByteEncoding::Escaped, ::std::borrow::Cow::Owned(self.{field}.to_string().into_bytes()))"
			)],
			KeyColumn::EscapedBytes => vec![format!(
				"Field::BytesDesc(ByteEncoding::Escaped, {})",
				cow(format!("self.{field}.as_slice()"))
			)],
			KeyColumn::KeyspaceId => u("U8", format!("self.{field}.0")),
			KeyColumn::RawTail => {
				vec![format!(
					"Field::RawAsc(RawEncoding::Verbatim, {})",
					cow(format!("self.{field}.as_slice()"))
				)]
			}
			KeyColumn::TaggedIndexId => vec![
				format!("Field::UAsc(Width::U8, index_tag(&self.{field}) as u128)"),
				format!("Field::UDesc(Width::U64, self.{field}.as_u64() as u128)"),
			],
			KeyColumn::VarintU128 => u("Varint", format!("self.{field}")),
			KeyColumn::SortRun => {
				vec![format!(
					"Field::RawAsc(RawEncoding::SortRun, {})",
					cow(format!("self.{field}.as_slice()"))
				)]
			}
			KeyColumn::AscRowNumber => vec![format!("Field::UAsc(Width::U64, self.{field}.0.0 as u128)")],
			KeyColumn::AscU64 => vec![format!("Field::UAsc(Width::U64, self.{field}.0 as u128)")],
			KeyColumn::U8 => u("U8", format!("self.{field}")),
			KeyColumn::U16 => u("U16", format!("self.{field}")),
			KeyColumn::U32 => u("U32", format!("self.{field}")),
			KeyColumn::RowShapeId => u("U32", format!("self.{field}.0")),
			KeyColumn::U64 => u("U64", format!("self.{field}")),
			KeyColumn::ReprU8 => u("U8", format!("self.{field} as u8")),
			KeyColumn::RowNumber => u("U64", format!("self.{field}.0")),
			KeyColumn::Partition => {
				vec![format!(
					"Field::RawAsc(crate::key::any::field::RawEncoding::SortRun, {})",
					cow(format!("self.{field}.as_bytes()"))
				)]
			}
			KeyColumn::ProcedureId => u("U64", format!("*self.{field}")),
			KeyColumn::EpochSeconds => u("U64", format!("self.{field}.seconds()")),
			KeyColumn::DateTime => u("U64", format!("self.{field}.to_order()")),
			KeyColumn::IndexId => u("U64", format!("self.{field}.as_u64()")),
			KeyColumn::GroupId => vec![format!(
				"Field::BytesDesc(ByteEncoding::Fixed, ::std::borrow::Cow::Borrowed(self.{field}.as_bytes()))"
			)],
			KeyColumn::IdentityId => vec![format!(
				"Field::BytesDesc(ByteEncoding::Escaped, ::std::borrow::Cow::Borrowed(self.{field}.as_bytes()))"
			)],
			KeyColumn::Blob16 => vec![format!(
				"Field::RawAsc(RawEncoding::Verbatim, ::std::borrow::Cow::Borrowed(&self.{field}))"
			)],
			KeyColumn::ObjectId | KeyColumn::StorageId => vec![
				format!("Field::UAsc(Width::U8, self.{field}.type_tag() as u128)"),
				format!("Field::UDesc(Width::U64, self.{field}.as_u64() as u128)"),
			],
			KeyColumn::TableId | KeyColumn::SeriesId | KeyColumn::RingBufferId => vec![
				format!(
					"Field::UAsc(Width::U8, crate::interface::catalog::object::ObjectId::from(self.{field}).type_tag() as u128)"
				),
				format!("Field::UDesc(Width::U64, self.{field}.number() as u128)"),
			],
			KeyColumn::OptionU8 => vec![
				format!("Field::UDesc(Width::U8, self.{field}.is_some() as u128)"),
				format!("Field::UDesc(Width::U8, self.{field}.unwrap_or(0u8) as u128)"),
			],
			KeyColumn::ColumnId
			| KeyColumn::FlowId
			| KeyColumn::FlowEdgeId
			| KeyColumn::OperatorId
			| KeyColumn::HandlerId
			| KeyColumn::TestId
			| KeyColumn::NamespaceId
			| KeyColumn::SumTypeId
			| KeyColumn::SequenceId
			| KeyColumn::ViewId
			| KeyColumn::SinkId
			| KeyColumn::WindowedViewGroupId
			| KeyColumn::DurableSubscriptionId
			| KeyColumn::SourceId
			| KeyColumn::QueueId
			| KeyColumn::BindingId
			| KeyColumn::DictionaryId
			| KeyColumn::ColumnPropertyId
			| KeyColumn::RelationshipId
			| KeyColumn::MigrationId
			| KeyColumn::MigrationEventId
			| KeyColumn::ColumnBlockId
			| KeyColumn::PrimaryKeyId => u("U64", format!("self.{field}.0")),
		}
	}

	pub(crate) fn encode_stmt(self, field: &str) -> String {
		match self {
			KeyColumn::Str => format!("serializer.extend_str(&self.{field});"),
			KeyColumn::DisplayStr => format!("serializer.extend_str(self.{field}.to_string());"),
			KeyColumn::EscapedBytes => format!("serializer.extend_bytes(&self.{field});"),
			KeyColumn::KeyspaceId => format!("serializer.extend_u8(self.{field}.0);"),
			KeyColumn::RawTail => format!("serializer.extend_raw(self.{field}.as_slice());"),
			KeyColumn::TaggedIndexId => format!("serializer.extend_index_id(self.{field});"),
			KeyColumn::VarintU128 => format!("serializer.extend_u128_varint(self.{field});"),
			KeyColumn::SortRun => format!("extend_sort_run(&mut serializer, &self.{field});"),
			KeyColumn::AscRowNumber => format!("serializer.extend_raw(&self.{field}.0.0.to_be_bytes());"),
			KeyColumn::AscU64 => format!("serializer.extend_raw(&self.{field}.0.to_be_bytes());"),
			KeyColumn::U8 => format!("serializer.extend_u8(self.{field});"),
			KeyColumn::ReprU8 => format!("serializer.extend_u8(self.{field} as u8);"),
			KeyColumn::U16 => format!("serializer.extend_u16(self.{field});"),
			KeyColumn::U32 => format!("serializer.extend_u32(self.{field});"),
			KeyColumn::RowShapeId => format!("serializer.extend_u32(self.{field}.0);"),
			KeyColumn::U64 => format!("serializer.extend_u64(self.{field});"),
			KeyColumn::RowNumber => format!("serializer.extend_u64(self.{field}.0);"),
			KeyColumn::GroupId => format!("serializer.extend_fixed(*self.{field}.as_bytes());"),
			KeyColumn::Blob16 => format!("serializer.extend_raw(&self.{field});"),
			KeyColumn::IdentityId => format!("serializer.extend_identity_id(&self.{field});"),
			KeyColumn::ColumnId
			| KeyColumn::FlowId
			| KeyColumn::FlowEdgeId
			| KeyColumn::OperatorId
			| KeyColumn::HandlerId
			| KeyColumn::TestId
			| KeyColumn::NamespaceId
			| KeyColumn::SumTypeId
			| KeyColumn::SequenceId
			| KeyColumn::ViewId
			| KeyColumn::SinkId
			| KeyColumn::WindowedViewGroupId
			| KeyColumn::DurableSubscriptionId
			| KeyColumn::SourceId
			| KeyColumn::QueueId
			| KeyColumn::BindingId
			| KeyColumn::DictionaryId
			| KeyColumn::ColumnPropertyId
			| KeyColumn::RelationshipId
			| KeyColumn::MigrationId
			| KeyColumn::MigrationEventId
			| KeyColumn::ColumnBlockId
			| KeyColumn::PrimaryKeyId => format!("serializer.extend_u64(self.{field}.0);"),
			KeyColumn::ProcedureId => format!("serializer.extend_u64(*self.{field});"),
			KeyColumn::EpochSeconds => format!("serializer.extend_u64(self.{field}.seconds());"),
			KeyColumn::DateTime => format!("serializer.extend_datetime(&self.{field});"),
			KeyColumn::Partition => {
				format!("crate::key::partition::extend_partition(&mut serializer, &self.{field});")
			}
			KeyColumn::IndexId => format!("serializer.extend_u64(self.{field}.as_u64());"),
			KeyColumn::ObjectId
			| KeyColumn::StorageId
			| KeyColumn::TableId
			| KeyColumn::SeriesId
			| KeyColumn::RingBufferId => {
				format!("serializer.extend_object_id(self.{field});")
			}
			KeyColumn::OptionU8 => format!(
				"match self.{field} {{ Some(v) => {{ serializer.extend_u8(1u8).extend_u8(v); }} \
				 None => {{ serializer.extend_u8(0u8).extend_u8(0u8); }} }}"
			),
		}
	}

	pub(crate) fn decode_expr(self, field_type: &str) -> String {
		match self {
			KeyColumn::Str => format!("{field_type}(de.read_str().ok()?)"),
			KeyColumn::DisplayStr => {
				format!("<{field_type} as ::core::str::FromStr>::from_str(&de.read_str().ok()?).ok()?")
			}
			KeyColumn::EscapedBytes => format!("{field_type}::new(de.read_bytes().ok()?)"),
			KeyColumn::KeyspaceId => "KeyspaceId(de.read_u8().ok()?)".to_string(),
			KeyColumn::RawTail if field_type == "Vec<u8>" => {
				"de.read_raw(de.remaining()).ok()?.to_vec()".to_string()
			}
			KeyColumn::RawTail => format!("{field_type}::new(de.read_raw(de.remaining()).ok()?)"),
			KeyColumn::TaggedIndexId => "de.read_index_id().ok()?".to_string(),
			KeyColumn::VarintU128 => "de.read_u128_varint().ok()?".to_string(),
			KeyColumn::SortRun => "read_sort_run(&mut de)?".to_string(),
			KeyColumn::AscRowNumber => "read_row_tail(&mut de)?".to_string(),
			KeyColumn::AscU64 => {
				"Asc(u64::from_be_bytes(de.read_raw(8).ok()?.try_into().ok()?))".to_string()
			}
			KeyColumn::U8 => "de.read_u8().ok()?".to_string(),
			KeyColumn::ReprU8 => format!("{field_type}::try_from(de.read_u8().ok()?).ok()?"),
			KeyColumn::U16 => "de.read_u16().ok()?".to_string(),
			KeyColumn::U32 => "de.read_u32().ok()?".to_string(),
			KeyColumn::RowShapeId => "RowShapeId(de.read_u32().ok()?)".to_string(),
			KeyColumn::U64 => "de.read_u64().ok()?".to_string(),
			KeyColumn::RowNumber => "RowNumber(de.read_u64().ok()?)".to_string(),
			KeyColumn::GroupId => "GroupId::from_bytes(de.read_fixed().ok()?)".to_string(),
			KeyColumn::Blob16 => "{ let bytes = de.read_raw(16).ok()?; let mut buf = [0u8; 16]; \
				 buf.copy_from_slice(bytes); buf }"
				.to_string(),
			KeyColumn::IdentityId => "de.read_identity_id().ok()?".to_string(),
			KeyColumn::ColumnId
			| KeyColumn::FlowId
			| KeyColumn::FlowEdgeId
			| KeyColumn::OperatorId
			| KeyColumn::HandlerId
			| KeyColumn::TestId
			| KeyColumn::NamespaceId
			| KeyColumn::SumTypeId
			| KeyColumn::SequenceId
			| KeyColumn::ViewId
			| KeyColumn::SinkId
			| KeyColumn::WindowedViewGroupId
			| KeyColumn::DurableSubscriptionId
			| KeyColumn::SourceId
			| KeyColumn::QueueId
			| KeyColumn::BindingId
			| KeyColumn::DictionaryId
			| KeyColumn::ColumnPropertyId
			| KeyColumn::RelationshipId
			| KeyColumn::MigrationId
			| KeyColumn::MigrationEventId
			| KeyColumn::ColumnBlockId
			| KeyColumn::PrimaryKeyId => format!("{field_type}(de.read_u64().ok()?)"),
			KeyColumn::ProcedureId => "ProcedureId::from_raw(de.read_u64().ok()?)".to_string(),
			KeyColumn::EpochSeconds => "EpochSeconds::new(de.read_u64().ok()?)".to_string(),
			KeyColumn::DateTime => "de.read_datetime().ok()?".to_string(),
			KeyColumn::Partition => "crate::key::partition::read_partition(&mut de)?".to_string(),
			KeyColumn::IndexId => "IndexId::Primary(PrimaryKeyId(de.read_u64().ok()?))".to_string(),
			KeyColumn::ObjectId => "de.read_object_id().ok()?".to_string(),
			KeyColumn::TableId => typed_object_id("Table"),
			KeyColumn::SeriesId => typed_object_id("Series"),
			KeyColumn::RingBufferId => typed_object_id("RingBuffer"),
			KeyColumn::StorageId => "StorageId::from_object(de.read_object_id().ok()?)?".to_string(),
			KeyColumn::OptionU8 => "match de.read_u8().ok()? { 1u8 => Some(de.read_u8().ok()?), 0u8 => { \
				de.read_u8().ok()?; None }, _ => return None }"
				.to_string(),
		}
	}
}
