//! Alternative spellings for a tool's path before joining it to a workspace.
use std::sync::LazyLock;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use unicode_normalization::UnicodeNormalization;

/// Spellings to try for a tool that opens an existing entry. The first one is
/// always the supplied name. A creator such as write uses only that name.
///
/// Vary the input, never its resolved location. In particular, the workspace,
/// home directory and a file URL's authority are not alternative names.
pub fn tool_spellings(input: &str) -> Vec<String> {
    tool_spellings_for_platform(input, cfg!(windows))
}

fn tool_spellings_for_platform(input: &str, windows: bool) -> Vec<String> {
    if input.is_ascii() && !input.contains([' ', '\'']) && !input.starts_with("file://") {
        return vec![input.to_owned()];
    }
    let mut candidates = vec![input.to_owned()];
    if input.starts_with("file://") {
        let (mut url, authority) = match url::Url::parse(input) {
            Ok(url) => (url, None),
            Err(_) if windows => match super::malformed_punycode_url(input) {
                Some((url, authority, _)) => (url, Some(authority)),
                None => return candidates,
            },
            Err(_) => return candidates,
        };
        // After rejecting encoded separators, every slash in the decoded
        // path is a real separator. Re-encode the other bytes exactly once.
        if super::validate_path(url.path(), windows).is_err() {
            return candidates;
        }
        let Ok(decoded) = percent_decode_str(url.path()).decode_utf8() else {
            return candidates;
        };
        let path = decoded.into_owned();
        for spelling in forms(&path) {
            if spelling == path {
                continue;
            }
            url.set_path(&utf8_percent_encode(&spelling, PATH_ENCODE).to_string());
            // The fallback's parsed URL has a placeholder host.
            let candidate = if let Some(authority) = authority {
                format!("file://{authority}{}", &url[url::Position::BeforePath..])
            } else {
                url.to_string()
            };
            if !candidates.contains(&candidate) {
                candidates.push(candidate);
            }
        }
    } else {
        for spelling in forms(input) {
            if !candidates.contains(&spelling) {
                candidates.push(spelling);
            }
        }
    }
    candidates
}

// encodeURIComponent on each name, preserving drive colons and path separators.
const PATH_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')')
    .remove(b':')
    .remove(b'/');

fn forms(input: &str) -> Vec<String> {
    let mut forms = Vec::with_capacity(10);
    variants(input, &mut forms);
    let plain = input.replace(
        |c| {
            matches!(
                c,
                '\u{a0}' | '\u{2000}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}'
            )
        },
        " ",
    );
    if input != plain {
        variants(&plain, &mut forms);
    }
    forms
}

fn variants(input: &str, out: &mut Vec<String>) {
    static AM_PM: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r" (?i:(AM|PM))\.").expect("AM/PM pattern"));
    out.push(input.to_owned());
    if let std::borrow::Cow::Owned(adjusted) = AM_PM.replace_all(input, "\u{202f}$1.") {
        out.push(adjusted);
    }
    let nfd: String = input.nfd().collect();
    if nfd != input {
        out.push(nfd.clone());
    }
    if input.contains('\'') {
        out.push(input.replace('\'', "’"));
        if nfd != input {
            out.push(nfd.replace('\'', "’"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tries_written_variants_before_plain_space_variants() {
        assert_eq!(
            tool_spellings("a\u{3000}d'été"),
            [
                "a\u{3000}d'été",
                "a\u{3000}d'e\u{301}te\u{301}",
                "a\u{3000}d’été",
                "a\u{3000}d’e\u{301}te\u{301}",
                "a d'été",
                "a d'e\u{301}te\u{301}",
                "a d’été",
                "a d’e\u{301}te\u{301}"
            ]
        );
        assert_eq!(
            tool_spellings("Capture 11\u{a0}pM.png"),
            [
                "Capture 11\u{a0}pM.png",
                "Capture 11 pM.png",
                "Capture 11\u{202f}pM.png"
            ]
        );
        assert_eq!(tool_spellings("@a\tb\nfile"), ["@a\tb\nfile"]);
    }

    #[test]
    fn file_urls_keep_reserved_bytes_and_vary_the_decoded_path_only() {
        let url = "file:///C:/a%E3%80%80b/p%25%3F%23%09%C2%A0x?keep=%C2%A0#tag";
        assert_eq!(
            tool_spellings(url),
            [url, "file:///C:/a%20b/p%25%3F%23%09%20x?keep=%C2%A0#tag"]
        );
        assert_eq!(
            tool_spellings("file://host/share/a%20AM.png")[1],
            "file://host/share/a%E2%80%AFAM.png"
        );
        #[cfg(unix)]
        assert_eq!(
            tool_spellings("file:///a%5Cb%20PM.txt")[1],
            "file:///a%5Cb%E2%80%AFPM.txt"
        );
        for invalid in ["file:///a%2Fb%C2%A0x", "file:///a%ZZ%C2%A0x"] {
            assert_eq!(tool_spellings(invalid), [invalid]);
        }
    }

    #[test]
    fn windows_unc_spellings_preserve_accepted_malformed_ace_authorities() {
        for authority in ["xn--bad-", "%78N--BAD-%2exn--n3h"] {
            let input = format!("file://{authority}/share/10%20AM.txt?keep=%2f#%5c");
            let alternate = format!("file://{authority}/share/10%E2%80%AFAM.txt?keep=%2f#%5c");
            assert!(url::Url::parse(&input).is_err());
            assert_eq!(
                tool_spellings_for_platform(&input, true),
                [input.as_str(), alternate.as_str()]
            );
            assert_eq!(tool_spellings_for_platform(&input, false), [input.as_str()]);
        }
    }

    #[test]
    fn windows_unc_spellings_keep_authority_and_path_validation() {
        for invalid in [
            "file://user@xn--bad-/share/10%20AM.txt",
            "file://xn--bad-:99/share/10%20AM.txt",
            "file://xn--bad-%2f/share/10%20AM.txt",
            "file://xn--bad-.%E2%98%83/share/10%20AM.txt",
            "file://xn--bad-/share/a%2Fb/10%20AM.txt",
            "file://xn--bad-/share/a%5Cb/10%20AM.txt",
            "file://xn--bad-/share/a%ZZ/10%20AM.txt",
        ] {
            assert_eq!(tool_spellings_for_platform(invalid, true), [invalid]);
        }
    }
}
