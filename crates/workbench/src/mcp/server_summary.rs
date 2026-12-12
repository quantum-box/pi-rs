pub(super) fn summarize<'a>(
    description: Option<&'a str>,
    instructions: Option<&'a str>,
) -> &'a str {
    let trim = |text: &'a str| {
        text.trim_matches(|ch: char| (ch.is_whitespace() && ch != '\u{0085}') || ch == '\u{feff}')
    };
    let source = description
        .map(trim)
        .filter(|text| !text.is_empty())
        .or(instructions)
        .map(trim)
        .unwrap_or_default();
    let mut lines = source.split('\n').map(trim);
    let first = lines.next().unwrap_or_default();
    if !first.ends_with(':') {
        return first;
    }
    lines
        .find(|line| !line.is_empty() && !line.ends_with(':'))
        .unwrap_or(first)
}

#[cfg(test)]
mod tests {
    use super::summarize;

    #[test]
    fn server_summary_uses_configured_text_then_initialization_instructions() {
        assert_eq!(
            summarize(Some(" Local tools \nLater"), Some("Server")),
            "Local tools"
        );
        assert_eq!(
            summarize(
                Some("\u{feff}\t"),
                Some(" Usage:\r\n\r\n  Query records. \r\nExample:")
            ),
            "Query records."
        );
        assert_eq!(
            summarize(Some("Heading:\nSubheading:"), Some("Server")),
            "Heading:"
        );
        assert_eq!(summarize(None, Some("Heading only:")), "Heading only:");
        assert_eq!(summarize(None, Some("\u{0085}Records")), "\u{0085}Records");
        assert_eq!(summarize(None, None), "");
    }
}
