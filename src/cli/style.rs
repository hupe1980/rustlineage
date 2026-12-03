//! Terminal output: colours (dropped when not a terminal or under `NO_COLOR`) and escaping.

use anstyle::{AnsiColor, Style};
use rustlineage::EventType;
use std::borrow::Cow;

pub const OK: Style = AnsiColor::Green.on_default();
pub const FAIL: Style = AnsiColor::Red.on_default().bold();
pub const WARN: Style = AnsiColor::Yellow.on_default();
pub const DIM: Style = Style::new().dimmed();
pub const BOLD: Style = Style::new().bold();

/// Event text with control characters escaped, so an event cannot drive the terminal.
pub fn escape(text: &str) -> Cow<'_, str> {
    if text.chars().any(char::is_control) {
        Cow::Owned(
            text.chars()
                .map(|c| {
                    if c.is_control() {
                        c.escape_default().to_string()
                    } else {
                        c.to_string()
                    }
                })
                .collect(),
        )
    } else {
        Cow::Borrowed(text)
    }
}

/// `text` in `style`.
pub fn paint(style: Style, text: impl std::fmt::Display) -> String {
    format!("{}{text}{}", style.render(), style.render_reset())
}

/// The colour of a run state.
pub fn state(event_type: EventType) -> Style {
    match event_type {
        EventType::Complete => OK,
        EventType::Fail => FAIL,
        EventType::Abort => WARN,
        EventType::Start => AnsiColor::Blue.on_default(),
        _ => DIM,
    }
}

#[cfg(test)]
mod tests {
    use super::escape;

    #[test]
    fn control_characters_are_escaped() {
        assert_eq!(escape("plain"), "plain");
        assert_eq!(escape("a\u{1b}[2Jb\n"), "a\\u{1b}[2Jb\\n");
    }
}
