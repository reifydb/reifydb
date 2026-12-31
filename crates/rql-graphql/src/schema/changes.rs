// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{system_columns::SystemColumn, value_type::ValueType};

use crate::schema::{
	build::Candidate,
	builtin::type_of,
	types::{
		ColumnEntry, EnumEntry, EnumOrigin, FieldEntry, FieldOrigin, InputEntry, ObjectId, TypeEntry, TypeShape,
	},
};

pub(crate) const SUBSCRIPTION: &str = "Subscription";
pub(crate) const CHANGE_OP: &str = "ChangeOp";
pub(crate) const ROW_NUMBER: &str = "_rownum";
const SILENT_TTL: &str = "Rows removed by ttl are not reported.";

pub(crate) fn change_op_type() -> TypeEntry {
	let values = ["INSERT", "UPDATE", "REMOVE", "ENTER", "LEAVE"].map(|name| EnumEntry {
		name: name.to_string(),
		description: None,
		deprecated: None,
		origin: EnumOrigin::None,
	});
	TypeEntry {
		name: CHANGE_OP.to_string(),
		description: None,
		kind: TypeShape::Enum {
			values: values.to_vec(),
		},
	}
}

pub(crate) fn change_type(object: &Candidate) -> TypeEntry {
	TypeEntry {
		name: change_type_name(&object.ty),
		description: None,
		kind: TypeShape::Object {
			implements: Vec::new(),
			fields: vec![
				field("op", &format!("{CHANGE_OP}!"), FieldOrigin::ChangeOp),
				field("id", "Uint64!", FieldOrigin::ChangeId),
				field("row", &object.ty, FieldOrigin::ChangeRow),
			],
		},
	}
}

pub(crate) fn changes_field(object: &Candidate, id: ObjectId) -> FieldEntry {
	FieldEntry {
		description: object.ttl_is_silent.then(|| SILENT_TTL.to_string()),
		arguments: vec![
			argument("where", &format!("{}Where", object.ty)),
			argument("hydrate", "Int32"),
			argument("maxRows", "Int32"),
			argument("throttle", "Duration"),
			argument("linger", "Duration"),
		],
		..field(&object.field, &format!("[{}!]!", change_type_name(&object.ty)), FieldOrigin::Changes(id))
	}
}

pub(crate) fn change_type_name(ty: &str) -> String {
	format!("{ty}Change")
}

pub(crate) fn row_number_column() -> ColumnEntry {
	let name = SystemColumn::RowNumbers.name().to_string();
	ColumnEntry {
		read_as: name.clone(),
		filter_as: name,
		enum_names: None,
		ty: ValueType::Uint64,
		required: true,
	}
}

fn field(name: &str, ty: &str, origin: FieldOrigin) -> FieldEntry {
	FieldEntry {
		name: name.to_string(),
		description: None,
		arguments: Vec::new(),
		ty: type_of(ty),
		deprecated: None,
		origin,
	}
}

fn argument(name: &str, ty: &str) -> InputEntry {
	InputEntry {
		name: name.to_string(),
		description: None,
		ty: type_of(ty),
		value_by_default: None,
		deprecated: None,
		filter: None,
	}
}
