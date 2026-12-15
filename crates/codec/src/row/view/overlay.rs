// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, dictionary::DictionaryEntryId, try_from::TryFromValue, value_type::ValueType};

use super::RowSlot;

pub(crate) fn overlay_read<T>(slot: RowSlot, value: &Value) -> Option<T>
where
	T: TryFromValue,
{
	match value {
		Value::None {
			..
		} => None,
		defined => match T::try_from_value(defined) {
			Ok(read) => Some(read),
			Err(error) => panic!("{slot:?} holds a {} value: {error}", defined.get_type()),
		},
	}
}

pub(crate) fn overlay_utf8(slot: RowSlot, value: &Value) -> Option<&str> {
	match value {
		Value::Utf8(text) => Some(text.as_str()),
		Value::None {
			..
		} => None,
		other => panic!("{slot:?} holds a {} value, read as {}", other.get_type(), ValueType::Utf8),
	}
}

pub(crate) fn overlay_blob(slot: RowSlot, value: &Value) -> Option<&[u8]> {
	match value {
		Value::Blob(blob) => Some(blob.as_bytes()),
		Value::None {
			..
		} => None,
		other => panic!("{slot:?} holds a {} value, read as {}", other.get_type(), ValueType::Blob),
	}
}

pub(crate) fn overlay_dictionary_id(slot: RowSlot, value: &Value) -> Option<DictionaryEntryId> {
	match value {
		Value::DictionaryId(id, _) => Some(*id),
		Value::None {
			..
		} => None,
		other => panic!("{slot:?} holds a {} value, read as a dictionary id", other.get_type()),
	}
}
