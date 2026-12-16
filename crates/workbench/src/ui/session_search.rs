//! Session-search fields and matching rules shared by the resume picker.
use std::sync::OnceLock;

pub struct Document {
    pub local: bool,
    pub message_count: u64,
    pub activity: Option<std::time::SystemTime>,
    pub parent: Option<std::path::PathBuf>,
    fields: [String; 4],
    lower: [String; 4],
    normalized: OnceLock<[String; 4]>,
}
impl Document {
    pub fn from_session(
        session: &pi_rs::Session,
        cwd: String,
        messages: String,
        local: bool,
    ) -> Self {
        Self::new(
            session.name().unwrap_or_default().into(),
            session.external_session_id(),
            cwd,
            messages,
            local,
        )
    }
    pub(super) fn name(&self) -> &str {
        &self.fields[0]
    }

    pub fn cwd(&self) -> &str {
        &self.fields[2]
    }

    pub fn new(name: String, id: String, cwd: String, messages: String, local: bool) -> Self {
        let fields = [name, id, cwd, messages];
        let lower = fields.each_ref().map(|field| field.to_lowercase());
        Self {
            local,
            message_count: 0,
            activity: None,
            parent: None,
            fields,
            lower,
            normalized: OnceLock::new(),
        }
    }
}

pub enum Token {
    Fuzzy(String),
    Phrase(String),
}
pub enum Query {
    Tokens(Vec<Token>),
    Regex(SearchRegex),
    Invalid,
}
pub enum SearchRegex {
    Linear(regex::Regex),
    Fancy(fancy_regex::Regex),
}
impl SearchRegex {
    fn is_match(&self, text: &str) -> bool {
        match self {
            Self::Linear(regex) => regex.is_match(text),
            Self::Fancy(regex) => regex.is_match(text).unwrap_or(false),
        }
    }
}
impl Query {
    pub fn new(query: &str) -> Self {
        let query = query.trim_matches(is_whitespace);
        if let Some(pattern) = query.strip_prefix("re:") {
            if pattern.trim_matches(is_whitespace).is_empty() {
                return Self::Invalid;
            }
            let pattern = pattern.trim_matches(is_whitespace);
            let linear = format!(
                "(?i){}",
                js_regex_dots(&ascii_regex_classes(pattern), pattern)
            );
            if let Ok(regex) = regex::Regex::new(&linear) {
                return Self::Regex(SearchRegex::Linear(regex));
            }
            // The advanced engine cannot disable Unicode for boundaries.
            // Avoid mixing its Unicode boundaries with ASCII word classes.
            let advanced = format!(
                "(?i){}",
                js_regex_dots(&translate_regex_classes(pattern, false), pattern)
            );
            return fancy_regex::RegexBuilder::new(&advanced)
                .backtrack_limit(100_000)
                .build()
                .map_or(Self::Invalid, |regex| {
                    Self::Regex(SearchRegex::Fancy(regex))
                });
        }
        let mut tokens = Vec::new();
        let mut buffer = String::new();
        let mut quoted = false;
        for character in query.chars() {
            if character == '"' || (!quoted && is_whitespace(character)) {
                let value = buffer.trim_matches(is_whitespace).to_lowercase();
                if !value.is_empty() {
                    tokens.push(if quoted {
                        Token::Phrase(normalize(&value))
                    } else {
                        Token::Fuzzy(value)
                    });
                }
                buffer.clear();
                if character == '"' {
                    quoted = !quoted;
                }
            } else {
                buffer.push(character);
            }
        }
        if quoted {
            return Self::Tokens(
                query
                    .split(is_whitespace)
                    .filter(|part| !part.is_empty())
                    .map(|value| Token::Fuzzy(value.to_lowercase()))
                    .collect(),
            );
        }
        if !buffer.trim_matches(is_whitespace).is_empty() {
            tokens.push(Token::Fuzzy(
                buffer.trim_matches(is_whitespace).to_lowercase(),
            ));
        }
        Self::Tokens(tokens)
    }

    pub fn score(&self, document: &Document) -> Option<i64> {
        const TEXT: i64 = 10_000_000;
        const FUZZY: i64 = 20_000_000;
        match self {
            Self::Invalid => None,
            Self::Regex(regex) => document
                .fields
                .iter()
                .enumerate()
                .find(|(_, field)| regex.is_match(field))
                .map(|(index, _)| if index == 0 { 0 } else { TEXT }),
            Self::Tokens(tokens) => {
                let mut total = 0;
                for token in tokens {
                    let (value, fields) = match token {
                        Token::Fuzzy(value) => (value, &document.lower),
                        Token::Phrase(value) => (
                            value,
                            document.normalized.get_or_init(|| {
                                document.lower.each_ref().map(|field| normalize(field))
                            }),
                        ),
                    };
                    let score = if fields[0].contains(value) {
                        fuzzy_score(value, &fields[0]).unwrap_or(0)
                    } else if fields[1..].iter().any(|field| field.contains(value)) {
                        TEXT
                    } else if matches!(token, Token::Fuzzy(_)) {
                        [0, 2]
                            .into_iter()
                            .filter_map(|index| fuzzy_score(value, &fields[index]))
                            .min()?
                            + FUZZY
                    } else {
                        return None;
                    };
                    total += score;
                }
                Some(total)
            }
        }
    }
}
// JavaScript's dot excludes all four line terminators. Preserve native inline
// dotall behavior and avoid rewriting patterns with user bracket expressions.
fn js_regex_dots(pattern: &str, original: &str) -> String {
    let mut escaped = false;
    for (offset, ch) in original.char_indices() {
        if escaped {
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '[' {
            return pattern.to_owned();
        } else if ch == '('
            && let Some(flags) = original[offset..].strip_prefix("(?")
            && flags
                .chars()
                .take_while(|c| "imsUx-".contains(*c))
                .any(|c| c == 's')
        {
            return pattern.to_owned();
        }
    }
    let mut result = String::with_capacity(pattern.len());
    let mut escaped = false;
    let mut in_class = false;
    for ch in pattern.chars() {
        if escaped {
            result.push(ch);
            escaped = false;
            continue;
        }
        if ch == '\\' {
            result.push(ch);
            escaped = true;
            continue;
        }
        if ch == '[' {
            in_class = true;
        }
        if ch == ']' {
            in_class = false;
        }
        if ch == '.' && !in_class {
            result.push_str(r"[^\n\r\x{2028}\x{2029}]");
        } else {
            result.push(ch);
        }
    }
    result
}
// JavaScript's non-Unicode regular expressions use ASCII for these classes.
// Translate single-shorthand bracket expressions too. More complex bracket
// expressions remain untouched; their union and negation need a JS parser.
fn ascii_regex_classes(pattern: &str) -> String {
    translate_regex_classes(pattern, true)
}

fn translate_regex_classes(pattern: &str, ascii_boundary: bool) -> String {
    if !ascii_boundary {
        let mut escaped = false;
        for character in pattern.chars() {
            if escaped {
                if matches!(character, 'b' | 'B') {
                    return pattern.to_owned();
                }
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '[' {
                return pattern.to_owned();
            }
        }
    }
    let mut result = String::with_capacity(pattern.len());
    let mut chars = pattern.chars().peekable();
    while let Some(character) = chars.next() {
        if character == '[' {
            let mut probe = chars.clone();
            let negated = probe.peek() == Some(&'^');
            if negated {
                probe.next();
            }
            let shorthand = match (probe.next(), probe.next(), probe.next()) {
                (Some('\\'), Some(kind @ ('d' | 'D' | 'w' | 'W')), Some(']')) => Some(kind),
                _ => None,
            };
            if let Some(kind) = shorthand {
                let positive = matches!(kind, 'd' | 'w') != negated;
                let word = matches!(kind, 'w' | 'W');
                result.push_str(match (word, positive) {
                    (false, true) => "(?-i:[0-9])",
                    (false, false) => "(?-i:[^0-9])",
                    (true, true) => "(?-i:[A-Za-z0-9_])",
                    (true, false) => "(?-i:[^A-Za-z0-9_])",
                });
                chars = probe;
            } else {
                result.push('[');
                let mut escaped = false;
                for next in chars.by_ref() {
                    result.push(next);
                    if escaped {
                        escaped = false;
                    } else if next == '\\' {
                        escaped = true;
                    } else if next == ']' {
                        break;
                    }
                }
            }
        } else if character == '\\' {
            let Some(next) = chars.next() else {
                result.push(character);
                break;
            };
            let replacement = match next {
                'd' => Some("(?-i:[0-9])"),
                'D' => Some("(?-i:[^0-9])"),
                'w' => Some("(?-i:[A-Za-z0-9_])"),
                'W' => Some("(?-i:[^A-Za-z0-9_])"),
                'b' if ascii_boundary => Some(r"(?-u:\b)"),
                'B' if ascii_boundary => Some(r"(?-u:\B)"),
                _ => None,
            };
            if let Some(replacement) = replacement {
                result.push_str(replacement);
            } else {
                result.push(character);
                result.push(next);
            }
        } else {
            result.push(character);
        }
    }
    result
}
pub(super) fn is_whitespace(character: char) -> bool {
    matches!(character, '\u{0009}'..='\u{000d}' | '\u{0020}' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
}
fn normalize(value: &str) -> String {
    value
        .split(is_whitespace)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

pub(super) fn fuzzy_score(query: &str, text: &str) -> Option<i64> {
    fuzzy_score_exact(query, text).map(|score| (score * 10.0).round() as i64)
}

pub(crate) fn fuzzy_score_exact(query: &str, text: &str) -> Option<f64> {
    let query: Vec<_> = query.encode_utf16().collect();
    let text: Vec<_> = text.encode_utf16().collect();
    fuzzy_score_units(&query, &text)
}

pub(crate) fn fuzzy_score_units(query: &[u16], text: &[u16]) -> Option<f64> {
    if let Some(score) = alignment_score(query, text) {
        return Some(score);
    }
    let split = query.iter().position(|character| {
        (u16::from(b'0')..=u16::from(b'9')).contains(character)
            != (u16::from(b'0')..=u16::from(b'9')).contains(&query[0])
    })?;
    let (first, second) = query.split_at(split);
    let letters = |part: &[u16]| {
        part.iter()
            .all(|character| (u16::from(b'a')..=u16::from(b'z')).contains(character))
    };
    let digits = |part: &[u16]| {
        part.iter()
            .all(|character| (u16::from(b'0')..=u16::from(b'9')).contains(character))
    };
    if !((letters(first) && digits(second)) || (digits(first) && letters(second))) {
        return None;
    }
    let swapped: Vec<_> = second.iter().chain(first).copied().collect();
    alignment_score(&swapped, text).map(|score| score + 5.0)
}
fn alignment_score(query: &[u16], text: &[u16]) -> Option<f64> {
    if query.is_empty() {
        return Some(0.0);
    }
    let mut positions = Vec::with_capacity(query.len());
    let mut start = 0;
    for character in query {
        let position = text
            .get(start..)?
            .iter()
            .position(|value| value == character)?
            + start;
        positions.push(position);
        start = position + 1;
    }
    let mut score = position_score(text, &positions);
    for (start, window) in text.windows(query.len()).enumerate() {
        if window == query {
            let positions: Vec<_> = (start..start + query.len()).collect();
            score = score.min(position_score(text, &positions));
        }
    }
    Some(score - if query == text { 100.0 } else { 0.0 })
}
fn position_score(text: &[u16], positions: &[usize]) -> f64 {
    let mut score = 0.0;
    let mut previous = None;
    let mut consecutive = 0;
    for &position in positions {
        if previous.map_or(position == 0, |previous| previous + 1 == position) {
            consecutive += 1;
            score -= consecutive as f64 * 5.0;
        } else {
            consecutive = 0;
            if let Some(previous) = previous {
                score += (position - previous - 1) as f64 * 2.0;
            }
        }
        if position == 0
            || char::from_u32(u32::from(text[position - 1]))
                .is_some_and(|character| is_whitespace(character) || "-_./:".contains(character))
        {
            score -= 10.0;
        }
        score += position as f64 * 0.1;
        previous = Some(position);
    }
    score
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regex_dot_uses_javascript_line_terminators() {
        let doc = |text: &str| {
            Document::new(
                text.into(),
                String::new(),
                String::new(),
                String::new(),
                true,
            )
        };
        for pattern in [r"re:^.$", r"re:^(?=.).$"] {
            for text in ["\n", "\r", "\u{2028}", "\u{2029}"] {
                assert!(
                    Query::new(pattern).score(&doc(text)).is_none(),
                    "{pattern} {text:?}"
                );
            }
            for text in ["a", "\u{85}"] {
                assert!(
                    Query::new(pattern).score(&doc(text)).is_some(),
                    "{pattern} {text:?}"
                );
            }
        }
        assert!(Query::new(r"re:^(?=\.)\.$").score(&doc(".")).is_some());
        assert!(Query::new(r"re:^(.)\1$").score(&doc("\r\r")).is_none());
        let combined = Query::new(r"re:^(?=\w)..$");
        assert!(combined.score(&doc("aZ")).is_some());
        assert!(combined.score(&doc("a\r")).is_none());
        assert!(combined.score(&doc("éZ")).is_none());
        let bracket = Query::new(r"re:^[\w].$");
        assert!(bracket.score(&doc("aZ")).is_some());
        assert!(bracket.score(&doc("éZ")).is_none());
        // Dot rewriting is intentionally skipped for user bracket expressions.
        assert!(bracket.score(&doc("a\r")).is_some());
        assert_eq!(js_regex_dots("(?s:.)", "(?s:.)"), "(?s:.)");
        assert_eq!(js_regex_dots("[.]", "[.]"), "[.]");
        assert!(Query::new(r"re:(?s)^.$").score(&doc("\n")).is_some());
        for text in ["s\r", "(s\r"] {
            assert!(Query::new(r"re:\(?s.").score(&doc(text)).is_none());
        }
        for text in ["sX", "(sX"] {
            assert!(Query::new(r"re:\(?s.").score(&doc(text)).is_some());
        }
        assert_eq!(js_regex_dots(r"\\(?s:.)", r"\\(?s:.)"), r"\\(?s:.)");
        let long = format!("{}z", "a".repeat(50_000));
        assert!(Query::new(r"re:^.*z(?=$)").score(&doc(&long)).is_some());
    }

    #[test]
    fn regex_shorthand_classes_match_javascript_ascii_rules() {
        let doc = |name: &str| {
            Document::new(
                name.into(),
                String::new(),
                String::new(),
                String::new(),
                true,
            )
        };
        for (pattern, yes, no) in [
            (r"re:^\d+$", "123", "١٢٣"),
            (r"re:^\D+$", "١٢٣", "123"),
            (r"re:^\w+$", "A_2", "K"),
            (r"re:^\W+$", "K", "A_2"),
        ] {
            assert!(
                Query::new(pattern).score(&doc(yes)).is_some(),
                "{pattern} {yes}"
            );
            assert!(
                Query::new(pattern).score(&doc(no)).is_none(),
                "{pattern} {no}"
            );
        }
        assert!(Query::new(r"re:^\\d$").score(&doc(r"\d")).is_some());
        assert_eq!(ascii_regex_classes(r"[\d]"), r"(?-i:[0-9])");
    }

    #[test]
    fn regex_single_shorthand_brackets_use_javascript_ascii_classes() {
        let doc = |name: &str| {
            Document::new(
                name.into(),
                String::new(),
                String::new(),
                String::new(),
                true,
            )
        };
        for (pattern, yes, no) in [
            (r"re:^[\d]+$", "123", "١٢٣"),
            (r"re:^[^\d]+$", "١٢٣", "123"),
            (r"re:^[\D]+$", "١٢٣", "123"),
            (r"re:^[^\D]+$", "123", "١٢٣"),
            (r"re:^[\w]+$", "A_2", "K"),
            (r"re:^[^\w]+$", "K", "A"),
            (r"re:^[\W]+$", "K", "A"),
            (r"re:^[^\W]+$", "A_2", "K"),
            (r"re:^[a-z]+\d$", "abc1", "abc١"),
        ] {
            assert!(
                Query::new(pattern).score(&doc(yes)).is_some(),
                "{pattern} {yes}"
            );
            assert!(
                Query::new(pattern).score(&doc(no)).is_none(),
                "{pattern} {no}"
            );
        }
        assert_eq!(ascii_regex_classes(r"[a\d]"), r"[a\d]");
        assert_eq!(ascii_regex_classes(r"\[\d\]"), r"\[(?-i:[0-9])\]");
    }

    #[test]
    fn advanced_regex_brackets_and_boundaries_keep_original_semantics() {
        let doc = |name: &str| {
            Document::new(
                name.into(),
                String::new(),
                String::new(),
                String::new(),
                true,
            )
        };
        for pattern in [r"[\w]+(?=$)", r"\b[\w]+\b(?=$)", r"\b\w+\b(?=$)"] {
            assert_eq!(translate_regex_classes(pattern, false), pattern);
            assert!(
                Query::new(&format!("re:{pattern}"))
                    .score(&doc("fooá"))
                    .is_some()
            );
        }
        assert!(Query::new(r"re:^[\w]+$").score(&doc("fooá")).is_none());
        assert!(Query::new(r"re:^(?=\w)\w+$").score(&doc("fooá")).is_none());
    }

    #[test]
    fn regex_word_boundaries_use_ascii_with_non_ascii_neighbours() {
        let doc = |name: &str| {
            Document::new(
                name.into(),
                String::new(),
                String::new(),
                String::new(),
                true,
            )
        };
        for text in ["Kfoo", "fooá", "Kfooá", "foo"] {
            assert!(
                Query::new(r"re:\b\w+\b").score(&doc(text)).is_some(),
                "{text}"
            );
        }
        for text in ["á", "K", ""] {
            assert!(
                Query::new(r"re:\b\w+\b").score(&doc(text)).is_none(),
                "{text}"
            );
        }
        for text in ["Kfooá", "foo", "a_b"] {
            assert!(
                Query::new(r"re:\B\w+\B").score(&doc(text)).is_some(),
                "{text}"
            );
        }
        for text in ["K", "á", "a"] {
            assert!(
                Query::new(r"re:\B\w+\B").score(&doc(text)).is_none(),
                "{text}"
            );
        }
        for (pattern, text, expected) in [
            (r"re:^K\bfoo\bá$", "Kfooá", true),
            (r"re:^K\bfoo\bá$", "Kfooxá", false),
            (r"re:^K\Bfoo\Bá$", "Kfooá", false),
            (r"re:^K\B!$", "K!", true),
            (r"re:^\Bfoo\b$", "foo", false),
            (r"re:^f\Boo\b$", "foo", true),
        ] {
            assert_eq!(
                Query::new(pattern).score(&doc(text)).is_some(),
                expected,
                "{pattern} {text}"
            );
        }
        assert!(Query::new(r"re:^\\b$").score(&doc(r"\b")).is_some());
        assert_eq!(ascii_regex_classes(r"[\b]\w"), r"[\b](?-i:[A-Za-z0-9_])");
    }

    #[test]
    fn regex_word_boundary_finds_match_after_long_session_text() {
        let text = format!("{} missing", "a".repeat(50_000));
        let document = Document::new(String::new(), String::new(), String::new(), text, true);
        assert!(Query::new(r"re:\bmissing\b").score(&document).is_some());
        assert!(
            Query::new(r"re:\bmissing\b(?=$)")
                .score(&document)
                .is_some()
        );
        let nonmatching = format!("{} missingx", "a".repeat(50_000));
        let document = Document::new(
            String::new(),
            String::new(),
            String::new(),
            nonmatching,
            true,
        );
        assert!(Query::new(r"re:\bmissing\b").score(&document).is_none());
    }

    #[test]
    fn advanced_regex_uses_javascript_ascii_shorthands_and_boundaries() {
        let doc = |text: &str| {
            Document::new(
                text.into(),
                String::new(),
                String::new(),
                String::new(),
                true,
            )
        };
        for (pattern, text, expected) in [
            (r"re:^(?=\w)\w+$", "abc_2", true),
            (r"re:^(?=\w)\w+$", "é", false),
            (r"re:^(?=\W)\W+$", "é", true),
            (r"re:^(?=\W)\W+$", "K", true),
            (r"re:^(?=\D)\D+$", "١", true),
            (r"re:^(?=\D)\D+$", "1", false),
            (r"re:^(.)\1\d$", "aa5", true),
            (r"re:^(.)\1\d$", "éé١", false),
            (r"re:(?<=\w)!", "é!", false),
            (r"re:(?<=\w)!", "a!", true),
            (r"re:\b\w+\b(?=$)", "Kfoo", true),
            (r"re:\b\w+\b(?=á|$)", "fooá", true),
            (r"re:\B\w+\B(?=o)", "fooá", true),
            (r"re:^(?=\\w)\\w$", r"\w", true),
        ] {
            assert_eq!(
                Query::new(pattern).score(&doc(text)).is_some(),
                expected,
                "{pattern} {text}"
            );
        }
        // The bounded engine retains its previous Unicode behavior for a
        // boundary-containing expression. Pi returns false for this input;
        // translating only \w would introduce a different false negative.
        assert!(Query::new(r"re:\b\w+\b(?=$)").score(&doc("fooá")).is_some());
        assert_eq!(translate_regex_classes(r"\b\w+(?=$)", false), r"\b\w+(?=$)");
        assert_ne!(
            translate_regex_classes(r"\\b\w+(?=$)", false),
            r"\\b\w+(?=$)"
        );
    }

    #[test]
    fn advanced_regex_keeps_long_input_and_backtracking_limit() {
        let doc =
            |text: String| Document::new(String::new(), String::new(), String::new(), text, true);
        let text = format!("{} missing", "a".repeat(50_000));
        assert!(Query::new(r"re:(?=\w)missing$").score(&doc(text)).is_some());
        assert!(
            Query::new(r"re:^(a+)+(?=b)$")
                .score(&doc("a".repeat(10_000)))
                .is_none()
        );
    }

    #[test]
    fn imported_external_identity_is_searchable_after_reopen_and_fork_changes_it() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("source.jsonl");
        std::fs::write(
            &input,
            "{\"type\":\"session\",\"version\":3,\"id\":\"legacy-search-id\"}\n",
        )
        .unwrap();
        let imported = crate::session_import::read(&input).unwrap();
        let exported = dir.path().join("export.jsonl");
        imported.export_jsonl(&exported).unwrap();
        let reopened = crate::session_import::read(&exported).unwrap();
        let document = Document::from_session(&reopened, String::new(), String::new(), true);
        assert!(Query::new("legacy-search-id").score(&document).is_some());
        let fork =
            pi_rs::Session::from_records(reopened.fork_records(reopened.head()).unwrap()).unwrap();
        let document = Document::from_session(&fork, String::new(), String::new(), true);
        assert!(Query::new("legacy-search-id").score(&document).is_none());
        assert!(
            Query::new(&fork.session_id().to_string())
                .score(&document)
                .is_some()
        );
    }

    fn document() -> Document {
        Document::new(
            "Planning Rust".into(),
            "abc-123".into(),
            "/work/project".into(),
            "Earlier turn timeout\n retry 日本語 task".into(),
            true,
        )
    }

    #[test]
    fn reference_queries_match_the_same_fields_and_scores() {
        let document = document();
        for (query, score) in [
            ("rust", Some(-358)),
            ("planning timeout", Some(9_998_128)),
            ("\"timeout retry\"", Some(10_000_000)),
            ("re:timeout(?=\\s+retry)", Some(10_000_000)),
            ("pln", Some(19_999_774)),
            ("abc", Some(10_000_000)),
            ("rust unknown", None),
            ("re:[", None),
            ("\"unclosed", None),
        ] {
            assert_eq!(Query::new(query).score(&document), score, "{query}");
        }
    }

    #[test]
    fn body_tokens_are_literal_and_do_not_cross_field_boundaries() {
        let document = Document::new(
            "Alpha".into(),
            "123".into(),
            "/work".into(),
            "separate conversation".into(),
            true,
        );
        assert!(Query::new("scv").score(&document).is_none());
        assert!(Query::new("\"alpha 123\"").score(&document).is_none());
        assert!(Query::new("alpha conversation").score(&document).is_some());
        assert!(Query::new("re:^Alpha$").score(&document).is_some());
    }

    #[test]
    fn numeric_letter_swaps_and_unicode_follow_reference_alignment() {
        assert_eq!(
            fuzzy_score("4o", "GPT-o4"),
            fuzzy_score("o4", "GPT-o4").map(|score| score + 50)
        );
        assert!(fuzzy_score("日本", "計画 日本語").is_some());
        assert_eq!(Query::new("   ").score(&document()), Some(0));
    }
}
