// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error::Error,
	io::{self, Write},
};

use reifydb_client::{
	ResultSet, WireFormat, WsClient,
	codec::result_set::{cell_text, cell_width::CellWidth},
	value::value::system_columns::SystemColumn,
};
use rustyline::{DefaultEditor, error::ReadlineError};
use terminal_size::{Width, terminal_size};

use crate::ws::display_width::DisplayWidth;

#[derive(Clone, Copy)]
enum DisplayMode {
	Truncate,
	Full,
}

enum DotCommandResult {
	Exit,
	Reauthenticate(String),
	Continue,
}

pub async fn start_repl(host: &str, port: u16, token: Option<String>) -> Result<(), Box<dyn Error>> {
	let mut client = WsClient::connect(&format!("ws://{}:{}", host, port), WireFormat::Results)
		.await
		.map_err(|e| format!("Failed to connect to WebSocket server: {}", e))?;

	if let Some(ref token) = token {
		client.authenticate(token).await.map_err(|e| format!("Failed to authenticate: {}", e))?;
	}

	let mut current_token = token;
	let mut display_mode = DisplayMode::Truncate;

	println!("Connected to ws://{}:{}", host, port);
	println!("ValueType .help for help, .quit to exit\n");

	let mut rl = DefaultEditor::new().map_err(|e| format!("Failed to initialize readline: {}", e))?;

	let mut buffer = String::new();

	loop {
		let prompt = if buffer.is_empty() {
			"reifydb> "
		} else {
			"     ... "
		};

		match rl.readline(prompt) {
			Ok(line) => {
				let _ = rl.add_history_entry(&line);

				if buffer.is_empty() && line.trim().starts_with('.') {
					match handle_dot_command(line.trim(), &mut current_token, &mut display_mode) {
						DotCommandResult::Exit => break,
						DotCommandResult::Reauthenticate(new_token) => {
							match client.authenticate(&new_token).await {
								Ok(()) => {
									current_token = Some(new_token);
									println!("Authentication token updated");
								}
								Err(e) => {
									eprintln!(
										"Failed to authenticate with new token: {}",
										e
									);
								}
							}
						}
						DotCommandResult::Continue => {}
					}
					continue;
				}

				buffer.push_str(&line);
				buffer.push(' ');

				if line.trim().ends_with(';') {
					let statement = buffer.trim().to_string();
					buffer.clear();

					if !statement.is_empty() {
						execute_query(&mut client, &statement, display_mode).await;
					}
				}
			}
			Err(ReadlineError::Interrupted) => {
				println!("^C");
				buffer.clear();
			}
			Err(ReadlineError::Eof) => {
				println!("Goodbye!");
				break;
			}
			Err(err) => {
				eprintln!("Error: {}", err);
				break;
			}
		}
	}

	let _ = client.close().await;

	Ok(())
}

fn handle_dot_command(
	cmd: &str,
	current_token: &mut Option<String>,
	display_mode: &mut DisplayMode,
) -> DotCommandResult {
	let parts: Vec<&str> = cmd.split_whitespace().collect();
	let command = parts[0];

	match command {
		".quit" | ".exit" => {
			println!("Goodbye!");
			DotCommandResult::Exit
		}
		".help" => {
			println!("Available commands:");
			println!("  .quit, .exit      - Exit the REPL");
			println!("  .clear            - Clear the screen");
			println!("  .token [TOKEN]    - Set or show authentication token");
			println!("  .mode [truncate|full] - Set display mode");
			println!("  .help             - Show this help message");
			DotCommandResult::Continue
		}
		".clear" => {
			print!("\x1B[2J\x1B[3J\x1B[H");
			io::stdout().flush().unwrap();
			DotCommandResult::Continue
		}
		".mode" => {
			if parts.len() == 1 {
				let mode_str = match display_mode {
					DisplayMode::Truncate => "truncate",
					DisplayMode::Full => "full",
				};
				println!("Current display mode: {}", mode_str);
			} else {
				match parts[1] {
					"truncate" => {
						*display_mode = DisplayMode::Truncate;
						println!("Display mode set to: truncate (auto-fit terminal width)");
					}
					"full" => {
						*display_mode = DisplayMode::Full;
						println!("Display mode set to: full (allow overflow)");
					}
					_ => {
						println!("Unknown mode: {}. Use 'truncate' or 'full'", parts[1]);
					}
				}
			}
			DotCommandResult::Continue
		}
		".token" => {
			if parts.len() == 1 {
				match current_token {
					Some(token) => println!("Current token: {}", token),
					None => println!("No token set (unauthenticated)"),
				}
				DotCommandResult::Continue
			} else {
				let new_token = parts[1..].join(" ");
				DotCommandResult::Reauthenticate(new_token)
			}
		}
		_ => {
			println!("Unknown command: {}. ValueType .help for available commands.", cmd);
			DotCommandResult::Continue
		}
	}
}

async fn execute_query(client: &mut WsClient, rql: &str, display_mode: DisplayMode) {
	let rql = rql.trim_end_matches(';').trim();

	match client.query(rql, None).await {
		Ok(result) => {
			print_query_result(&result, display_mode);
		}
		Err(e) => {
			eprintln!("Error: {}\n", e);
		}
	}
}

fn print_query_result(result_sets: &[ResultSet], display_mode: DisplayMode) {
	if result_sets.is_empty() {
		println!("(no results)\n");
		return;
	}

	let width_max = match display_mode {
		DisplayMode::Truncate => terminal_size().map(|(Width(w), _)| DisplayWidth::new(w as usize)),
		DisplayMode::Full => None,
	};

	for (i, result_set) in result_sets.iter().enumerate() {
		if result_sets.len() > 1 {
			println!("--- Result set {} ---", i + 1);
		}

		if let Some(width) = width_max {
			print_result_set_truncated(result_set, width);
		} else {
			println!("{}", result_set);
		}
	}
	println!();
}

fn print_result_set_truncated(result_set: &ResultSet, width_max: DisplayWidth) {
	use reifydb_client::value::util::unicode::UnicodeWidthStr;

	let row_count = result_set.row_count();
	let row_numbers: Vec<String> = result_set
		.column(SystemColumn::RowNumbers.name())
		.map_or_else(Vec::new, |values| values.map(|value| cell_text(&value)).collect());
	let has_row_numbers = !row_numbers.is_empty();
	let columns: Vec<(&str, Vec<String>)> = result_set
		.layout
		.columns()
		.iter()
		.filter(|column| column.name != SystemColumn::RowNumbers.name())
		.map(|column| {
			(
				column.name.as_str(),
				result_set.rows.iter().map(|row| cell_text(&row.value(column.slot))).collect(),
			)
		})
		.collect();

	let mut natural_widths: Vec<usize> = Vec::new();

	if has_row_numbers {
		let header_width = SystemColumn::RowNumbers.name().width();
		let val_width_max =
			row_numbers.iter().map(|rn| CellWidth::new(rn.width())).max().unwrap_or(CellWidth::new(0));
		natural_widths.push(header_width.max(val_width_max.width()));
	}

	for (name, values) in &columns {
		let header_width = name.width();
		let val_width_max =
			values.iter().map(|value| CellWidth::new(value.width())).max().unwrap_or(CellWidth::new(0));
		natural_widths.push(header_width.max(val_width_max.width()));
	}

	let mut num_cols_to_show = 0;
	let mut current_width = 0;
	for &col_width in &natural_widths {
		let col_total = col_width + 3;
		if current_width + col_total < width_max.width() {
			current_width += col_total;
			num_cols_to_show += 1;
		} else {
			break;
		}
	}

	if num_cols_to_show == natural_widths.len() {
		println!("{}", result_set);
		return;
	}

	if num_cols_to_show == 0 {
		println!("{}", result_set);
		return;
	}

	let sep: String = natural_widths
		.iter()
		.take(num_cols_to_show)
		.map(|w| format!("+{}", "-".repeat(*w + 2)))
		.collect::<String>()
		+ "+";

	println!("{}", sep);

	let mut header_parts = Vec::new();
	let mut col_idx = 0;

	if has_row_numbers && col_idx < num_cols_to_show {
		let name = SystemColumn::RowNumbers.name();
		let w = natural_widths[col_idx];
		let pad = w - name.width();
		let l = pad / 2;
		let r = pad - l;
		header_parts.push(format!(" {:l$}{}{:r$} ", "", name, ""));
		col_idx += 1;
	}

	for (name, _) in &columns {
		if col_idx >= num_cols_to_show {
			break;
		}
		let w = natural_widths[col_idx];
		let pad = w - name.width();
		let l = pad / 2;
		let r = pad - l;
		header_parts.push(format!(" {:l$}{}{:r$} ", "", name, ""));
		col_idx += 1;
	}

	println!("|{}|", header_parts.join("|"));
	println!("{}", sep);

	for row_idx in 0..row_count {
		let mut row_parts = Vec::new();
		let mut col_idx = 0;

		if has_row_numbers && col_idx < num_cols_to_show {
			let w = natural_widths[col_idx];
			let val = if row_idx < row_numbers.len() {
				row_numbers[row_idx].clone()
			} else {
				"none".to_string()
			};
			let pad = w - val.width();
			let l = pad / 2;
			let r = pad - l;
			row_parts.push(format!(" {:l$}{}{:r$} ", "", val, ""));
			col_idx += 1;
		}

		for (_, values) in &columns {
			if col_idx >= num_cols_to_show {
				break;
			}
			let w = natural_widths[col_idx];
			let val = &values[row_idx];
			let pad = w - val.width();
			let l = pad / 2;
			let r = pad - l;
			row_parts.push(format!(" {:l$}{}{:r$} ", "", val, ""));
			col_idx += 1;
		}

		println!("|{}|", row_parts.join("|"));
	}

	println!("{}", sep);
}
