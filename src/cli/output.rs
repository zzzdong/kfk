use comfy_table::Table;
use serde::Serialize;

/// Global output format.
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq)]
pub enum OutputFormat {
    Table,
    Json,
    Text,
}

/// Render items as table, JSON, or text based on format.
pub fn render_items<T: Serialize + TableRow>(items: &[T], format: OutputFormat) -> String {
    match format {
        OutputFormat::Table => {
            if items.is_empty() {
                return "No items found.".to_string();
            }
            let mut table = Table::new();
            table.set_header(items[0].headers());
            for item in items {
                table.add_row(item.row());
            }
            table.to_string()
        }
        OutputFormat::Json => serde_json::to_string_pretty(items)
            .unwrap_or_else(|e| format!("{{\"error\": \"Failed to serialize output: {e}\"}}")),
        OutputFormat::Text => {
            if items.is_empty() {
                return "No items found.".to_string();
            }
            items
                .iter()
                .map(|item| item.row().join("\t"))
                .collect::<Vec<_>>()
                .join("\n")
        }
    }
}

/// Print items as table, JSON, or text based on format.
pub fn print_items<T: Serialize + TableRow>(items: &[T], format: OutputFormat) {
    println!("{}", render_items(items, format));
}

/// Print an arbitrary serializable value as JSON.
pub fn print_json<T: Serialize>(value: &T) {
    match serde_json::to_string_pretty(value) {
        Ok(text) => println!("{text}"),
        Err(e) => eprintln!("Failed to serialize output: {e}"),
    }
}

/// Trait for items that can be displayed as a table row
pub trait TableRow {
    fn headers(&self) -> Vec<String>;
    fn row(&self) -> Vec<String>;
}

/// Print a formatted message to stdout
pub fn print_msg(msg: impl std::fmt::Display) {
    println!("{msg}");
}

/// Print an error message to stderr
pub fn print_err(msg: impl std::fmt::Display) {
    eprintln!("ERROR: {msg}");
}

/// Print a success message
pub fn print_ok(msg: impl std::fmt::Display) {
    println!("✓ {msg}");
}

/// Print a success message, or a JSON status object for `--output json`.
pub fn print_ok_format(format: OutputFormat, msg: impl std::fmt::Display) {
    match format {
        OutputFormat::Json => {
            let value = serde_json::json!({
                "status": "ok",
                "message": msg.to_string(),
            });
            println!("{}", value);
        }
        _ => print_ok(msg),
    }
}

/// Print an info/note message.
///
/// In JSON mode informational messages go to stderr so stdout stays parseable.
pub fn print_note(msg: impl std::fmt::Display) {
    println!("ℹ {msg}");
}

pub fn print_note_format(format: OutputFormat, msg: impl std::fmt::Display) {
    match format {
        OutputFormat::Json => eprintln!("{msg}"),
        _ => print_note(msg),
    }
}

/// Print a status line; in JSON mode keep stdout reserved for data.
pub fn print_status_format(format: OutputFormat, msg: impl std::fmt::Display) {
    match format {
        OutputFormat::Json => eprintln!("{msg}"),
        _ => println!("{msg}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Serialize)]
    struct Row {
        name: String,
    }

    impl TableRow for Row {
        fn headers(&self) -> Vec<String> {
            vec!["NAME".to_string()]
        }
        fn row(&self) -> Vec<String> {
            vec![self.name.clone()]
        }
    }

    #[test]
    fn empty_json_outputs_array() {
        let items: Vec<Row> = Vec::new();
        assert_eq!(render_items(&items, OutputFormat::Json), "[]");
    }

    #[test]
    fn empty_table_prints_message() {
        let items: Vec<Row> = Vec::new();
        assert_eq!(render_items(&items, OutputFormat::Table), "No items found.");
    }

    #[test]
    fn json_output_contains_items() {
        let items = vec![Row {
            name: "alpha".to_string(),
        }];
        let rendered = render_items(&items, OutputFormat::Json);
        assert!(rendered.contains("\"name\": \"alpha\""));
    }

    #[test]
    fn text_output_is_tab_separated() {
        let items = vec![
            Row {
                name: "a".to_string(),
            },
            Row {
                name: "b".to_string(),
            },
        ];
        assert_eq!(render_items(&items, OutputFormat::Text), "a\nb");
    }
}
