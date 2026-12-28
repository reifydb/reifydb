// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::routine::ProcedureId;
use reifydb_value::fragment::Fragment;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionId(pub(crate) usize);

#[derive(Debug, Clone)]
pub enum Callee {
	Function {
		id: FunctionId,
		name: Fragment,
	},
	Procedure {
		id: ProcedureId,
		name: Fragment,
	},
	Local(Fragment),
}

impl Callee {
	pub(crate) fn name(&self) -> &str {
		match self {
			Callee::Function {
				name,
				..
			}
			| Callee::Procedure {
				name,
				..
			}
			| Callee::Local(name) => name.text(),
		}
	}

	pub(crate) fn kind(&self) -> &'static str {
		match self {
			Callee::Procedure {
				..
			} => "procedure",
			_ => "function",
		}
	}

	pub(crate) fn is_same(&self, other: &Self) -> bool {
		match (self, other) {
			(
				Callee::Function {
					id: left,
					..
				},
				Callee::Function {
					id: right,
					..
				},
			) => left == right,
			(
				Callee::Procedure {
					id: left,
					..
				},
				Callee::Procedure {
					id: right,
					..
				},
			) => left == right,
			_ => false,
		}
	}
}
