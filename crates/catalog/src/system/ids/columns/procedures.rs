// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod list {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const KIND: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [ID, NAMESPACE_ID, NAME, KIND];
}

pub mod rql {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const RETURN_TYPE: ColumnId = ColumnId(4);
	pub const BODY: ColumnId = ColumnId(5);
	pub const TRIGGER_KIND: ColumnId = ColumnId(6);
	pub const EVENT_SUMTYPE_ID: ColumnId = ColumnId(7);
	pub const EVENT_VARIANT_INDEX: ColumnId = ColumnId(8);
	pub const RUN_AS: ColumnId = ColumnId(9);

	pub const ALL: [ColumnId; 9] = [
		ID,
		NAMESPACE_ID,
		NAME,
		RETURN_TYPE,
		BODY,
		TRIGGER_KIND,
		EVENT_SUMTYPE_ID,
		EVENT_VARIANT_INDEX,
		RUN_AS,
	];
}

pub mod test {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const RETURN_TYPE: ColumnId = ColumnId(4);
	pub const BODY: ColumnId = ColumnId(5);
	pub const RUN_AS: ColumnId = ColumnId(6);

	pub const ALL: [ColumnId; 6] = [ID, NAMESPACE_ID, NAME, RETURN_TYPE, BODY, RUN_AS];
}

pub mod in_process {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const HANDLER_NAME: ColumnId = ColumnId(4);

	pub const ALL: [ColumnId; 4] = [ID, NAMESPACE_ID, NAME, HANDLER_NAME];
}

pub mod extern_c {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const HANDLER_NAME: ColumnId = ColumnId(4);
	pub const LIBRARY_PATH: ColumnId = ColumnId(5);
	pub const ENTRY_SYMBOL: ColumnId = ColumnId(6);

	pub const ALL: [ColumnId; 6] = [ID, NAMESPACE_ID, NAME, HANDLER_NAME, LIBRARY_PATH, ENTRY_SYMBOL];
}

pub mod extern_wasm {
	use reifydb_model::interface::catalog::id::column::ColumnId;

	pub const ID: ColumnId = ColumnId(1);
	pub const NAMESPACE_ID: ColumnId = ColumnId(2);
	pub const NAME: ColumnId = ColumnId(3);
	pub const HANDLER_NAME: ColumnId = ColumnId(4);
	pub const MODULE_ID: ColumnId = ColumnId(5);

	pub const ALL: [ColumnId; 5] = [ID, NAMESPACE_ID, NAME, HANDLER_NAME, MODULE_ID];
}
