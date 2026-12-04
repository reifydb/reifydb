// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Abi, Attribute, BinOp, Expr, ExprBinary, ExprUnary, GenericArgument, Ident, Meta, PathArguments, ReturnType,
	Type, TypePath, UnOp,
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
			Expr::Let(_) => true,
			Expr::Paren(inner) => inner.expr.is_named(),
			Expr::Binary(ExprBinary {
				op: BinOp::And(_),
				left,
				right,
				..
			}) if self.has_let() => left.is_named() && right.is_named(),
			_ => self.is_question(),
		}
	}

	fn has_let(&self) -> bool {
		match self {
			Expr::Let(_) => true,
			Expr::Binary(ExprBinary {
				op: BinOp::And(_),
				left,
				right,
				..
			}) => left.has_let() || right.has_let(),
			_ => false,
		}
	}

	fn is_question(&self) -> bool {
		match self {
			Expr::Try(tried) => tried.expr.is_question(),
			Expr::Await(awaited) => awaited.base.is_question(),
			Expr::Call(call) => call.func.is_plain() && call.args.iter().all(Condition::is_plain),
			Expr::MethodCall(call) => call.receiver.is_plain() && call.args.iter().all(Condition::is_plain),
			_ => self.is_plain(),
		}
	}

	fn is_plain(&self) -> bool {
		match self {
			Expr::Path(_) | Expr::Lit(_) => true,
			Expr::Field(field) => field.base.is_plain(),
			Expr::Reference(reference) => reference.expr.is_plain(),
			Expr::Paren(inner) => inner.expr.is_plain(),
			Expr::Unary(ExprUnary {
				op: UnOp::Deref(_),
				expr,
				..
			}) => expr.is_plain(),
			Expr::Index(indexed) => indexed.expr.is_plain() && indexed.index.is_plain(),
			_ => false,
		}
	}

	fn is_raw_answer(&self) -> bool {
		match self {
			Expr::Paren(inner) => inner.expr.is_raw_answer(),
			Expr::Unary(ExprUnary {
				op: UnOp::Not(_),
				..
			}) => true,
			Expr::Binary(binary) => binary.op.is_asking(),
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
		let PathArguments::AngleBracketed(arguments) = &segment.arguments else {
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
