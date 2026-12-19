// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::identifier::{
	MaybeQualifiedBindingIdentifier, MaybeQualifiedFunctionIdentifier, MaybeQualifiedHandlerIdentifier,
	MaybeQualifiedIdentifier, MaybeQualifiedProcedureIdentifier, MaybeQualifiedSinkIdentifier,
	MaybeQualifiedSourceIdentifier, MaybeQualifiedTestIdentifier,
};

impl MaybeQualifiedFunctionIdentifier {
	pub fn new(name: Fragment) -> Self {
		Self {
			namespaces: Vec::new(),
			name,
		}
	}

	pub fn with_namespaces(mut self, namespaces: Vec<Fragment>) -> Self {
		self.namespaces = namespaces;
		self
	}
}

impl MaybeQualifiedProcedureIdentifier {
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

impl MaybeQualifiedTestIdentifier {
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

impl MaybeQualifiedIdentifier {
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

impl MaybeQualifiedSourceIdentifier {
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

impl MaybeQualifiedHandlerIdentifier {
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

impl MaybeQualifiedSinkIdentifier {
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

impl MaybeQualifiedBindingIdentifier {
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
