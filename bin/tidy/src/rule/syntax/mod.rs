// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Abi, Attribute, BinOp,
	BinOp::And,
	Expr,
	Expr::{Await, Binary, Call, Field, Index, Let, Lit, MethodCall, Paren, Reference, Try, Unary},
	ExprBinary, ExprUnary, GenericArgument, Ident, Meta,
	PathArguments::AngleBracketed,
	ReturnType, Type, TypePath,
	UnOp::{Deref, Not},
};

const ANSWER: &str = "bool";
const FALLIBLE: &str = "Result";

pub(crate) trait Named {
	fn is_named(&self, name: &str) -> bool;
}

pub(crate) trait DocLine {
	fn is_doc(&self) -> bool;
	fn is_plain_attribute(&self) -> bool;
}

pub(crate) trait Convention {
	fn is_c(&self) -> bool;
}

impl Named for Ident {
	fn is_named(&self, name: &str) -> bool {
		self == name
	}
}

impl DocLine for Attribute {
	fn is_doc(&self) -> bool {
		self.path().is_ident("doc") && matches!(self.meta, Meta::NameValue(_))
	}

	fn is_plain_attribute(&self) -> bool {
		!self.is_doc()
	}
}

impl<T> DocLine for &T
where
	T: DocLine,
{
	fn is_doc(&self) -> bool {
		(**self).is_doc()
	}

	fn is_plain_attribute(&self) -> bool {
		(**self).is_plain_attribute()
	}
}

impl Convention for Abi {
	fn is_c(&self) -> bool {
		match &self.name {
			Some(name) => name.value() == "C",
			None => true,
		}
	}
}

pub(crate) trait Condition {
	fn is_named(&self) -> bool;
	fn has_let(&self) -> bool;
	fn is_question(&self) -> bool;
	fn is_plain(&self) -> bool;
	fn is_raw_answer(&self) -> bool;
}

impl Condition for Expr {
	fn is_named(&self) -> bool {
		match self {
			Let(_) => true,
			Paren(inner) => inner.expr.is_named(),
			Binary(ExprBinary {
				op: And(_),
				left,
				right,
				..
			}) if self.has_let() => left.is_named() && right.is_named(),
			_ => self.is_question(),
		}
	}

	fn has_let(&self) -> bool {
		match self {
			Let(_) => true,
			Binary(ExprBinary {
				op: And(_),
				left,
				right,
				..
			}) => left.has_let() || right.has_let(),
			_ => false,
		}
	}

	fn is_question(&self) -> bool {
		match self {
			Try(tried) => tried.expr.is_question(),
			Await(awaited) => awaited.base.is_question(),
			Call(call) => call.func.is_plain() && call.args.iter().all(Condition::is_plain),
			MethodCall(call) => call.receiver.is_plain() && call.args.iter().all(Condition::is_plain),
			_ => self.is_plain(),
		}
	}

	fn is_plain(&self) -> bool {
		match self {
			Expr::Path(_) | Lit(_) => true,
			Field(field) => field.base.is_plain(),
			Reference(reference) => reference.expr.is_plain(),
			Paren(inner) => inner.expr.is_plain(),
			Unary(ExprUnary {
				op: Deref(_),
				expr,
				..
			}) => expr.is_plain(),
			Index(indexed) => indexed.expr.is_plain() && indexed.index.is_plain(),
			_ => false,
		}
	}

	fn is_raw_answer(&self) -> bool {
		match self {
			Paren(inner) => inner.expr.is_raw_answer(),
			Unary(ExprUnary {
				op: Not(_),
				..
			}) => true,
			Binary(binary) => binary.op.is_asking(),
			_ => false,
		}
	}
}

trait Asking {
	fn is_asking(&self) -> bool;
}

impl Asking for BinOp {
	fn is_asking(&self) -> bool {
		matches!(
			self,
			BinOp::And(_)
				| BinOp::Or(_) | BinOp::Eq(_)
				| BinOp::Ne(_) | BinOp::Lt(_)
				| BinOp::Le(_) | BinOp::Gt(_)
				| BinOp::Ge(_)
		)
	}
}

pub(crate) trait Answer {
	fn is_answer(&self) -> bool;
}

impl Answer for ReturnType {
	fn is_answer(&self) -> bool {
		let ReturnType::Type(_, returned) = self else {
			return false;
		};
		returned.is_answer()
	}
}

impl Answer for Type {
	fn is_answer(&self) -> bool {
		let Type::Path(path) = self else {
			return false;
		};
		if path.is_bool() {
			return true;
		}
		let Some(segment) = path.path.segments.last() else {
			return false;
		};
		let AngleBracketed(arguments) = &segment.arguments else {
			return false;
		};
		let Some(GenericArgument::Type(Type::Path(first))) = arguments.args.first() else {
			return false;
		};
		segment.ident == FALLIBLE && first.is_bool()
	}
}

trait BoolPath {
	fn is_bool(&self) -> bool;
}

impl BoolPath for TypePath {
	fn is_bool(&self) -> bool {
		self.path.is_ident(ANSWER)
	}
}
