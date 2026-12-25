// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
};

#[derive(Debug, Clone, PartialEq)]
pub enum CatalogObjectKind {
	Namespace,
	Table,
	View,
	Flow,
	RingBuffer,
	Queue,
	Dictionary,
	Enum,
	Event,
	VirtualTable,
	Handler,
	Series,
	Identity,
	IdentityAttribute,
	Role,
	Policy,
	Migration,
	Column,
	Source,
	Sink,
	Procedure,
	TestProcedure,
	Binding,
	Relationship,
	AuthenticationMethod,
	WindowedViewGroup,
	DurableSubscription,
	Token,
	Credential,
	Grant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameKind {
	Table,
	RingBuffer,
	View,
	Dictionary,
	Series,
	Queue,
	EnumOrEvent,
	Procedure,
	Handler,
	Flow,
	WindowedViewGroup,
	DurableSubscription,
	Sink,
	Source,
	Test,
	Binding,
	Namespace,
	VirtualTable,
}

impl Display for CatalogObjectKind {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			CatalogObjectKind::Namespace => f.write_str("namespace"),
			CatalogObjectKind::Table => f.write_str("table"),
			CatalogObjectKind::View => f.write_str("view"),
			CatalogObjectKind::Flow => f.write_str("flow"),
			CatalogObjectKind::RingBuffer => f.write_str("ring buffer"),
			CatalogObjectKind::Queue => f.write_str("queue"),
			CatalogObjectKind::Dictionary => f.write_str("dictionary"),
			CatalogObjectKind::Enum => f.write_str("enum"),
			CatalogObjectKind::Event => f.write_str("event"),
			CatalogObjectKind::VirtualTable => f.write_str("virtual table"),
			CatalogObjectKind::Handler => f.write_str("handler"),
			CatalogObjectKind::Series => f.write_str("series"),
			CatalogObjectKind::Identity => f.write_str("identity"),
			CatalogObjectKind::IdentityAttribute => f.write_str("user attribute"),
			CatalogObjectKind::Role => f.write_str("role"),
			CatalogObjectKind::Policy => f.write_str("policy"),
			CatalogObjectKind::Migration => f.write_str("migration"),
			CatalogObjectKind::Column => f.write_str("column"),
			CatalogObjectKind::Source => f.write_str("source"),
			CatalogObjectKind::Sink => f.write_str("sink"),
			CatalogObjectKind::Procedure => f.write_str("procedure"),
			CatalogObjectKind::TestProcedure => f.write_str("test procedure"),
			CatalogObjectKind::Binding => f.write_str("binding"),
			CatalogObjectKind::Relationship => f.write_str("relationship"),
			CatalogObjectKind::AuthenticationMethod => f.write_str("authentication method"),
			CatalogObjectKind::WindowedViewGroup => f.write_str("windowed view group"),
			CatalogObjectKind::DurableSubscription => f.write_str("durable subscription"),
			CatalogObjectKind::Token => f.write_str("token"),
			CatalogObjectKind::Credential => f.write_str("credential"),
			CatalogObjectKind::Grant => f.write_str("grant"),
		}
	}
}

impl Display for NameKind {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			NameKind::Table => f.write_str("table"),
			NameKind::RingBuffer => f.write_str("ring buffer"),
			NameKind::View => f.write_str("view"),
			NameKind::Dictionary => f.write_str("dictionary"),
			NameKind::Series => f.write_str("series"),
			NameKind::Queue => f.write_str("queue"),
			NameKind::EnumOrEvent => f.write_str("enum or event"),
			NameKind::Procedure => f.write_str("procedure"),
			NameKind::Handler => f.write_str("handler"),
			NameKind::Flow => f.write_str("flow"),
			NameKind::WindowedViewGroup => f.write_str("windowed view group"),
			NameKind::DurableSubscription => f.write_str("durable subscription"),
			NameKind::Sink => f.write_str("sink"),
			NameKind::Source => f.write_str("source"),
			NameKind::Test => f.write_str("test"),
			NameKind::Binding => f.write_str("binding"),
			NameKind::Namespace => f.write_str("namespace"),
			NameKind::VirtualTable => f.write_str("virtual table"),
		}
	}
}
