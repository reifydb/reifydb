// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod routine;

use reifydb_value::fragment::Fragment;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnresolvedObjectIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
	pub alias: Option<Fragment>,
}

impl UnresolvedObjectIdentifier {
	pub fn new(namespace: Vec<Fragment>, name: Fragment) -> Self {
		Self {
			namespace,
			name,
			alias: None,
		}
	}

	pub fn with_alias(mut self, alias: Fragment) -> Self {
		self.alias = Some(alias);
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct UnqualifiedIdentifier {
	pub token: Fragment,
}

impl UnqualifiedIdentifier {
	pub fn new(token: Fragment) -> Self {
		Self {
			token,
		}
	}

	pub fn from_fragment(fragment: Fragment) -> Self {
		Self {
			token: fragment,
		}
	}

	pub fn text(&self) -> &str {
		self.token.text()
	}

	pub fn fragment(&self) -> &Fragment {
		&self.token
	}

	pub fn into_fragment(self) -> Fragment {
		self.token
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedNamespaceIdentifier {
	pub segments: Vec<Fragment>,
}

impl MaybeQualifiedNamespaceIdentifier {
	pub fn new(segments: Vec<Fragment>) -> Self {
		Self {
			segments,
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedTableIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
	pub alias: Option<Fragment>,
}

impl MaybeQualifiedTableIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
			alias: None,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}

	pub fn with_alias(mut self, alias: Fragment) -> Self {
		self.alias = Some(alias);
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedDeferredViewIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
	pub alias: Option<Fragment>,
}

impl MaybeQualifiedDeferredViewIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
			alias: None,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}

	pub fn with_alias(mut self, alias: Fragment) -> Self {
		self.alias = Some(alias);
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedTransactionalViewIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
	pub alias: Option<Fragment>,
}

impl MaybeQualifiedTransactionalViewIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
			alias: None,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}

	pub fn with_alias(mut self, alias: Fragment) -> Self {
		self.alias = Some(alias);
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedViewIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
	pub alias: Option<Fragment>,
}

impl MaybeQualifiedViewIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
			alias: None,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}

	pub fn with_alias(mut self, alias: Fragment) -> Self {
		self.alias = Some(alias);
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedRingBufferIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
	pub alias: Option<Fragment>,
}

impl MaybeQualifiedRingBufferIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
			alias: None,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}

	pub fn with_alias(mut self, alias: Fragment) -> Self {
		self.alias = Some(alias);
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedQueueIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
	pub alias: Option<Fragment>,
}

impl MaybeQualifiedQueueIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
			alias: None,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}

	pub fn with_alias(mut self, alias: Fragment) -> Self {
		self.alias = Some(alias);
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedDictionaryIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
}

impl MaybeQualifiedDictionaryIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedSumTypeIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
}

impl MaybeQualifiedSumTypeIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedSeriesIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
}

impl MaybeQualifiedSeriesIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedSequenceIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
}

impl MaybeQualifiedSequenceIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedIndexIdentifier {
	pub namespace: Vec<Fragment>,
	pub table: Fragment,
	pub name: Fragment,
}

impl MaybeQualifiedIndexIdentifier {
	pub fn new(table: Fragment, name: Fragment) -> Self {
		Self {
			namespace: Vec::new(),
			table,
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<Fragment>) -> Self {
		self.namespace = namespace;
		self
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum MaybeQualifiedColumnObject {
	Qualified {
		namespace: Vec<Fragment>,
		name: Fragment,
	},

	Alias(Fragment),

	Unqualified,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedColumnIdentifier {
	pub object: MaybeQualifiedColumnObject,
	pub name: Fragment,
}

impl MaybeQualifiedColumnIdentifier {
	pub fn unqualified(name: Fragment) -> Self {
		Self {
			object: MaybeQualifiedColumnObject::Unqualified,
			name,
		}
	}

	pub fn with_object(namespace: Vec<Fragment>, object: Fragment, name: Fragment) -> Self {
		Self {
			object: MaybeQualifiedColumnObject::Qualified {
				namespace,
				name: object,
			},
			name,
		}
	}

	pub fn with_alias(alias: Fragment, name: Fragment) -> Self {
		Self {
			object: MaybeQualifiedColumnObject::Alias(alias),
			name,
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedFunctionIdentifier {
	pub namespaces: Vec<Fragment>,

	pub name: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedProcedureIdentifier {
	pub namespace: Vec<Fragment>,

	pub name: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedTestIdentifier {
	pub namespace: Vec<Fragment>,

	pub name: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedSourceIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedHandlerIdentifier {
	pub namespace: Vec<Fragment>,

	pub name: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedSinkIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaybeQualifiedBindingIdentifier {
	pub namespace: Vec<Fragment>,
	pub name: Fragment,
}
