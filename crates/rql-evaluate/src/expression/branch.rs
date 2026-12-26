// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::value::group::common_key_type;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{decimal::arith::is_family, value_type::ValueType},
};

pub struct BranchLayout {
	types: Vec<ValueType>,
	open: Vec<bool>,
	described: Vec<String>,
}

impl BranchLayout {
	pub fn new<'a>(columns: impl IntoIterator<Item = (&'a str, ValueType, bool)>) -> Self {
		let mut layout = Self {
			types: Vec::new(),
			open: Vec::new(),
			described: Vec::new(),
		};
		for (name, ty, fits_any) in columns {
			layout.described.push(describe(name, &ty));
			layout.types.push(ty);
			layout.open.push(fits_any);
		}
		layout
	}

	pub fn types(&self) -> &[ValueType] {
		&self.types
	}

	pub fn admit<'a>(
		&mut self,
		columns: impl IntoIterator<Item = (&'a str, ValueType, bool)>,
		fragment: &Fragment,
	) -> Result<(), ValueError> {
		let incoming: Vec<(&str, ValueType, bool)> = columns.into_iter().collect();
		let mut types = self.types.clone();
		let mut open = self.open.clone();
		let mut disagrees = incoming.len() != types.len();
		if !disagrees {
			for ((slot, open), (_, ty, fits_any)) in
				types.iter_mut().zip(open.iter_mut()).zip(incoming.iter())
			{
				if *fits_any {
					continue;
				}
				if *open {
					*slot = ty.clone();
					*open = false;
				} else if ty != slot {
					match common_key_type(slot, ty) {
						Some(common) => *slot = common,
						None if (is_family(slot) && ty.is_floating_point())
							|| (slot.is_floating_point() && is_family(ty)) =>
						{
							*slot = ValueType::Float64
						}
						None => {
							disagrees = true;
							break;
						}
					}
				}
			}
		}

		if disagrees {
			return Err(TypeError::Runtime {
				kind: RuntimeErrorKind::ConditionalBranchMismatch {
					expected: self.described.clone(),
					actual: incoming.iter().map(|(name, ty, _)| describe(name, ty)).collect(),
					fragment: fragment.clone(),
				},
				message: "conditional branches produce different columns".to_string(),
			}
			.into());
		}
		self.types = types;
		self.open = open;
		Ok(())
	}
}

fn describe(name: &str, ty: &ValueType) -> String {
	format!("{}: {}", name, ty)
}
