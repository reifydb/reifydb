// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod statement;
mod time;
mod view_group;
mod window;
mod write;

use reifydb_value::error::{Diagnostic, IntoDiagnostic};

use crate::error::{
	RqlError,
	diagnostic::{
		statement::{
			break_outside_loop, continue_outside_loop, enum_is_not_event, internal_function_error,
			missing_input, missing_semicolon,
		},
		time::{time_populator_dictionary, time_populator_not_date_time, time_populator_unknown_column},
		view_group::{
			windowed_view_group_duplicate_duration, windowed_view_group_members_differ,
			windowed_view_group_no_members, windowed_view_group_requires_one_window,
			windowed_view_group_window_has_duration, windowed_view_group_window_has_immutable,
			windowed_view_group_window_has_pane, windowed_view_group_window_has_slots,
			windowed_view_group_window_kind_unsupported, windowed_view_group_window_not_on_main_chain,
		},
		window::{
			window_immutable_not_smaller_than_drop, window_immutable_not_smaller_than_window,
			window_incompatible_slide_type, window_pane_larger_than_window,
			window_pane_not_dividing_window, window_pane_required, window_slide_not_positive,
			window_slide_too_large, window_slide_too_small,
		},
		write::{
			changes_with_refused, insert_mixed_row_types, insert_ordinal_wrong_length,
			insert_with_key_on_deduplicating_queue, insert_with_only_for_queues, queue_immutable,
			view_not_writable,
		},
	},
};

impl IntoDiagnostic for RqlError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			RqlError::ChangesWithRefused {
				reason,
				fragment,
			} => changes_with_refused(reason, fragment),
			RqlError::WindowSlideTooLarge {
				fragment,
				slide_value,
				window_value,
			} => window_slide_too_large(fragment, slide_value, window_value),
			RqlError::WindowSlideTooSmall {
				fragment,
				slide_value,
				window_value,
				windows,
				max,
			} => window_slide_too_small(fragment, slide_value, window_value, windows, max),
			RqlError::WindowSlideNotPositive {
				fragment,
				window_value,
			} => window_slide_not_positive(fragment, window_value),
			RqlError::WindowIncompatibleSlideType {
				fragment,
				window_type,
				slide_type,
			} => window_incompatible_slide_type(fragment, window_type, slide_type),
			RqlError::WindowImmutableNotSmallerThanDrop {
				fragment,
				immutable_value,
				drop_value,
			} => window_immutable_not_smaller_than_drop(fragment, immutable_value, drop_value),
			RqlError::WindowImmutableNotSmallerThanWindow {
				fragment,
				immutable_value,
				window_value,
			} => window_immutable_not_smaller_than_window(fragment, immutable_value, window_value),
			RqlError::WindowPaneRequired {
				fragment,
				window_value,
			} => window_pane_required(fragment, window_value),
			RqlError::WindowPaneLargerThanWindow {
				fragment,
				pane_value,
				window_value,
			} => window_pane_larger_than_window(fragment, pane_value, window_value),
			RqlError::WindowPaneNotDividingWindow {
				fragment,
				pane_value,
				window_value,
			} => window_pane_not_dividing_window(fragment, pane_value, window_value),
			RqlError::WindowedViewGroupDuplicateDuration {
				duration,
				fragment,
			} => windowed_view_group_duplicate_duration(duration, fragment),
			RqlError::WindowedViewGroupRequiresOneWindow {
				fragment,
			} => windowed_view_group_requires_one_window(fragment),
			RqlError::WindowedViewGroupWindowHasDuration {
				fragment,
			} => windowed_view_group_window_has_duration(fragment),
			RqlError::WindowedViewGroupNoMembers {
				fragment,
			} => windowed_view_group_no_members(fragment),
			RqlError::WindowedViewGroupWindowHasImmutable {
				fragment,
			} => windowed_view_group_window_has_immutable(fragment),
			RqlError::WindowedViewGroupWindowHasPane {
				fragment,
			} => windowed_view_group_window_has_pane(fragment),
			RqlError::WindowedViewGroupWindowHasSlots {
				fragment,
			} => windowed_view_group_window_has_slots(fragment),
			RqlError::WindowedViewGroupWindowKindUnsupported {
				fragment,
			} => windowed_view_group_window_kind_unsupported(fragment),
			RqlError::WindowedViewGroupWindowNotOnMainChain {
				fragment,
			} => windowed_view_group_window_not_on_main_chain(fragment),
			RqlError::WindowedViewGroupMembersDiffer {
				member,
				fragment,
			} => windowed_view_group_members_differ(member, fragment),
			RqlError::InsertWithOnlyForQueues {
				fragment,
			} => insert_with_only_for_queues(fragment),
			RqlError::InsertWithKeyOnDeduplicatingQueue {
				fragment,
				queue,
				by,
			} => insert_with_key_on_deduplicating_queue(fragment, queue, by),
			RqlError::QueueImmutable {
				fragment,
			} => queue_immutable(fragment),
			RqlError::ViewNotWritable {
				namespace,
				view,
				operation,
				fragment,
			} => view_not_writable(namespace, view, operation, fragment),
			RqlError::InsertMixedRowTypes {
				fragment,
			} => insert_mixed_row_types(fragment),
			RqlError::InsertOrdinalWrongLength {
				fragment,
				expected,
				actual,
				column_names,
			} => insert_ordinal_wrong_length(fragment, expected, actual, column_names),
			RqlError::BreakOutsideLoop => break_outside_loop(),
			RqlError::ContinueOutsideLoop => continue_outside_loop(),
			RqlError::MissingInput {
				operator,
				fragment,
			} => missing_input(operator, fragment),
			RqlError::EnumIsNotEvent {
				namespace,
				name,
				fragment,
			} => enum_is_not_event(&namespace, &name, fragment),
			RqlError::MissingSemicolon {
				fragment,
				count,
			} => missing_semicolon(fragment, count),
			RqlError::InternalFunctionError {
				name,
				fragment,
				details,
			} => internal_function_error(name, fragment, details),
			RqlError::TimePopulatorUnknownColumn {
				column,
				available,
				fragment,
			} => time_populator_unknown_column(column, available, fragment),
			RqlError::TimePopulatorNotDateTime {
				column,
				found,
				fragment,
			} => time_populator_not_date_time(column, found, fragment),
			RqlError::TimePopulatorDictionary {
				column,
				fragment,
			} => time_populator_dictionary(column, fragment),
		}
	}
}
