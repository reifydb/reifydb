// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use crate::schema::{
	build::{Candidate, ORDER_DIRECTION, unique_fields},
	builtin::type_of,
	catalog::LeftOut,
	names::enum_value_name,
	objects::Shown,
	types::{EnumEntry, EnumOrigin, Filter, InputEntry, Operator, TypeEntry, TypeShape},
};

const OPERATORS: [(&str, Operator); 7] = [
	("", Operator::Equal),
	("_not", Operator::NotEqual),
	("_gt", Operator::Greater),
	("_gte", Operator::GreaterOrEqual),
	("_lt", Operator::Less),
	("_lte", Operator::LessOrEqual),
	("_in", Operator::In),
];

pub(crate) fn input(name: String, ty: &str, filter: Option<Filter>) -> InputEntry {
	InputEntry {
		name,
		description: None,
		ty: type_of(ty),
		value_by_default: None,
		deprecated: None,
		filter,
	}
}

pub(crate) fn where_type(object: &Candidate, shown: &[Shown]) -> TypeEntry {
	let mut taken = shown.iter().map(|shown| shown.field.clone()).collect::<HashSet<_>>();
	let mut fields = Vec::new();
	for own in shown {
		for (ending, operator) in OPERATORS {
			let equality = matches!(operator, Operator::Equal | Operator::NotEqual | Operator::In);
			let name = format!("{}{ending}", own.field);
			if (own.is_enum && !equality) || (!ending.is_empty() && !taken.insert(name.clone())) {
				continue;
			}
			let ty = match operator {
				Operator::In => format!("[{}]", own.ty),
				_ => own.ty.clone(),
			};
			let filter = Filter {
				column: own.column,
				operator,
			};
			fields.push(input(name, &ty, Some(filter)));
		}
	}
	let list = format!("[{}Where!]", object.ty);
	fields.extend(["and", "or"]
		.into_iter()
		.filter(|name| !taken.contains(*name))
		.map(|name| input(name.to_string(), &list, None)));
	TypeEntry {
		name: format!("{}Where", object.ty),
		description: None,
		kind: TypeShape::InputObject {
			one_of: false,
			fields,
		},
	}
}

pub(crate) fn order_type(object: &Candidate, shown: &[Shown], left_out: &mut Vec<LeftOut>) -> TypeEntry {
	let (names, lost) =
		unique_fields(shown.iter().map(|shown| shown.field.as_str()), &HashSet::new(), enum_value_name);
	left_out.extend(lost.into_iter().map(|(index, reason)| LeftOut {
		object: format!("{}::{}.{}", object.path, object.name, object.columns[shown[index].column].name),
		reason,
	}));
	let values = shown.iter().zip(names).filter_map(|(shown, name)| {
		Some(EnumEntry {
			name: name?,
			description: None,
			deprecated: None,
			origin: EnumOrigin::SortColumn(shown.column),
		})
	});
	TypeEntry {
		name: format!("{}OrderBy", object.ty),
		description: None,
		kind: TypeShape::Enum {
			values: values.collect(),
		},
	}
}

pub(crate) fn direction_type() -> TypeEntry {
	let values = ["asc", "desc"].map(|name| EnumEntry {
		name: name.to_string(),
		description: None,
		deprecated: None,
		origin: EnumOrigin::None,
	});
	TypeEntry {
		name: ORDER_DIRECTION.to_string(),
		description: None,
		kind: TypeShape::Enum {
			values: values.to_vec(),
		},
	}
}
