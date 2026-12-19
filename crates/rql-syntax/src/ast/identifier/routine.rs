// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	ast::identifier::{
		MaybeQualifiedBindingIdentifier, MaybeQualifiedFunctionIdentifier, MaybeQualifiedHandlerIdentifier,
		MaybeQualifiedIdentifier, MaybeQualifiedProcedureIdentifier, MaybeQualifiedSinkIdentifier,
		MaybeQualifiedSourceIdentifier, MaybeQualifiedTestIdentifier,
	},
	bump::BumpFragment,
};

impl<'bump> MaybeQualifiedFunctionIdentifier<'bump> {
	pub fn new(name: BumpFragment<'bump>) -> Self {
		Self {
			namespaces: Vec::new(),
			name,
		}
	}

	pub fn with_namespaces(mut self, namespaces: Vec<BumpFragment<'bump>>) -> Self {
		self.namespaces = namespaces;
		self
	}
}

impl<'bump> MaybeQualifiedProcedureIdentifier<'bump> {
	pub fn new(name: BumpFragment<'bump>) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<BumpFragment<'bump>>) -> Self {
		self.namespace = namespace;
		self
	}
}

impl<'bump> MaybeQualifiedTestIdentifier<'bump> {
	pub fn new(name: BumpFragment<'bump>) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<BumpFragment<'bump>>) -> Self {
		self.namespace = namespace;
		self
	}
}

impl<'bump> MaybeQualifiedIdentifier<'bump> {
	pub fn new(name: BumpFragment<'bump>) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<BumpFragment<'bump>>) -> Self {
		self.namespace = namespace;
		self
	}
}

impl<'bump> MaybeQualifiedSourceIdentifier<'bump> {
	pub fn new(name: BumpFragment<'bump>) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<BumpFragment<'bump>>) -> Self {
		self.namespace = namespace;
		self
	}
}

impl<'bump> MaybeQualifiedHandlerIdentifier<'bump> {
	pub fn new(name: BumpFragment<'bump>) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<BumpFragment<'bump>>) -> Self {
		self.namespace = namespace;
		self
	}
}

impl<'bump> MaybeQualifiedSinkIdentifier<'bump> {
	pub fn new(name: BumpFragment<'bump>) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<BumpFragment<'bump>>) -> Self {
		self.namespace = namespace;
		self
	}
}

impl<'bump> MaybeQualifiedBindingIdentifier<'bump> {
	pub fn new(name: BumpFragment<'bump>) -> Self {
		Self {
			namespace: Vec::new(),
			name,
		}
	}

	pub fn with_namespace(mut self, namespace: Vec<BumpFragment<'bump>>) -> Self {
		self.namespace = namespace;
		self
	}
}
