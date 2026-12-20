//! Validated file URL conversion for native local and injected tools.
use std::path::PathBuf;

mod spellings;
pub use spellings::tool_spellings;

/// Match Node's path validation before handing a path to a local or remote backend.
pub fn to_file_path(input: &str) -> Result<PathBuf, String> {
    let parsed = url::Url::parse(input);
    #[cfg(windows)]
    let (url, fallback_host) = match parsed {
        Ok(url) => (url, None),
        Err(error) => match malformed_punycode_url(input) {
            Some((url, _, host)) => (url, Some(host)),
            None => return Err(error.to_string()),
        },
    };
    #[cfg(not(windows))]
    let url = parsed.map_err(|error| error.to_string())?;
    #[cfg(not(windows))]
    if url
        .host_str()
        .is_some_and(|host| !host.is_empty() && host != "localhost")
    {
        return Err("invalid file URL".into());
    }
    validate_path(url.path(), cfg!(windows))?;
    #[cfg(windows)]
    if url.scheme() == "file" {
        // url expects the converted Windows path to be absolute. Neither a
        // host without a share nor a bare drive can meet that requirement.
        let path = url.path().strip_prefix('/').unwrap_or_default();
        let incomplete = if url.host().is_some() {
            path.is_empty() || path.starts_with('/')
        } else {
            !path.contains('/')
        };
        if incomplete {
            return Err("invalid file URL".into());
        }
    }
    let path = url
        .to_file_path()
        .map_err(|_| "invalid file URL".to_owned())?;
    #[cfg(windows)]
    if let Some(url::Host::Domain(host)) = url.host() {
        let text = path.to_str().ok_or_else(|| "invalid file URL".to_owned())?;
        if let Some(decoded) = fallback_host {
            return Ok(PathBuf::from(replace_unc_host(text, host, &decoded)?));
        }
        return Ok(PathBuf::from(unicode_unc_path(text, host)?));
    }
    Ok(path)
}

// Node accepts some malformed ACE labels literally. Only retry authorities
// which decode to simple ASCII hostnames; retain structural URL validation.
// Return the original authority for URL spellings and the decoded host for UNC paths.
fn malformed_punycode_url(input: &str) -> Option<(url::Url, &str, String)> {
    let prefix = input.get(..7)?;
    if !prefix.eq_ignore_ascii_case("file://") {
        return None;
    }
    let rest = &input[7..];
    let end = rest.find(['/', '\\', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..end];
    let host = decode_ascii_host(authority)?;
    let mut invalid_ace = false;
    let mut sanitized = Vec::new();
    let decoded = host
        .split('.')
        .map(|label| {
            let (decoded, status) = idna::domain_to_unicode(label);
            if status.is_err() {
                if !label.starts_with("xn--") {
                    return None;
                }
                invalid_ace = true;
                sanitized.push("invalid-ace".to_owned());
                Some(label.to_owned())
            } else {
                sanitized.push(label.to_owned());
                Some(decoded)
            }
        })
        .collect::<Option<Vec<_>>>()?
        .join(".");
    if !invalid_ace {
        return None;
    }
    let replacement = format!("file://{}{}", sanitized.join("."), &rest[end..]);
    Some((url::Url::parse(&replacement).ok()?, authority, decoded))
}

fn decode_ascii_host(host: &str) -> Option<String> {
    let mut decoded = String::with_capacity(host.len());
    let mut bytes = host.bytes();
    while let Some(mut byte) = bytes.next() {
        if byte == b'%' {
            let hex = |b: u8| (b as char).to_digit(16).map(|n| n as u8);
            byte = hex(bytes.next()?)? * 16 + hex(bytes.next()?)?;
        }
        if !byte.is_ascii_alphanumeric() && !b"-._".contains(&byte) {
            return None;
        }
        decoded.push(byte.to_ascii_lowercase() as char);
    }
    (!decoded.is_empty()).then_some(decoded)
}

/// Decode the written path segments before the URL parser removes dot segments.
/// Use these for syntax checks, and use to_file_path for the actual path.
#[doc(hidden)]
pub fn written_file_url_segments(input: &str) -> Vec<String> {
    // Match the URL parser's whitespace and separator handling for file URLs.
    let input = input
        .trim_matches(|ch| ch <= '\u{20}')
        .replace(['\t', '\n', '\r'], "");
    let Some(rest) = input.strip_prefix("file://") else {
        return Vec::new();
    };
    let authority_and_path = rest.split(['?', '#']).next().unwrap_or_default();
    let Some(path_start) = authority_and_path.find(['/', '\\']) else {
        return Vec::new();
    };
    authority_and_path[path_start..]
        .split(['/', '\\'])
        .map(|segment| {
            percent_encoding::percent_decode_str(segment)
                .decode_utf8_lossy()
                .into_owned()
        })
        .collect()
}

/// Node checks encoded separators before decoding the path as UTF-8.
pub fn validate_path(path: &str, windows: bool) -> Result<(), String> {
    let input = path.as_bytes();
    let escape = |index: usize| -> Option<u8> {
        let digit = |byte: u8| match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        };
        Some(digit(*input.get(index + 1)?)? * 16 + digit(*input.get(index + 2)?)?)
    };
    for (index, &character) in input.iter().enumerate() {
        if character == b'%'
            && let Some(byte) = escape(index)
            && (byte == b'/' || (windows && byte == b'\\'))
        {
            return Err(if windows {
                "File URL path must not include encoded \\ or / characters"
            } else {
                "File URL path must not include encoded / characters"
            }
            .into());
        }
    }
    let mut decoded = Vec::with_capacity(input.len());
    let mut index = 0;
    while index < input.len() {
        if input[index] == b'%' {
            decoded.push(escape(index).ok_or_else(|| "URI malformed".to_owned())?);
            index += 3;
        } else {
            decoded.push(input[index]);
            index += 1;
        }
    }
    std::str::from_utf8(&decoded).map_err(|_| "URI malformed".to_owned())?;
    Ok(())
}

// url::Url produces an ASCII/punycode UNC host; Node converts it back to
// Unicode. Replace only the validated host prefix, leaving the path intact.
#[cfg(any(windows, test))]
fn unicode_unc_path(path: &str, host: &str) -> Result<String, String> {
    let (decoded, status) = idna::domain_to_unicode(host);
    status.map_err(|_| "invalid file URL".to_owned())?;
    replace_unc_host(path, host, &decoded)
}

#[cfg(any(windows, test))]
fn replace_unc_host(path: &str, host: &str, decoded: &str) -> Result<String, String> {
    let prefix = format!("\\\\{host}");
    let suffix = path
        .strip_prefix(&prefix)
        .ok_or_else(|| "invalid file URL".to_owned())?;
    if !suffix.is_empty() && !suffix.starts_with('\\') {
        return Err("invalid file URL".into());
    }
    Ok(format!("\\\\{decoded}{suffix}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_separator_precedence_and_utf8() {
        for path in ["/a%2fb", "/a%zz%2f"] {
            assert!(validate_path(path, false).unwrap_err().contains("encoded"));
        }
        for path in ["/a%zz", "/a%ff", "/a%ed%a0%80"] {
            assert_eq!(validate_path(path, false).unwrap_err(), "URI malformed");
        }
        assert!(validate_path("/a%5cb", true).is_err());
        assert!(validate_path("/a%5cb", false).is_ok());
        assert!(validate_path("/a%252fb/%F0%9F%98%80", true).is_ok());
    }
    #[test]
    fn converts_double_encoded_path_and_ignores_query_and_fragment() {
        let root = std::env::temp_dir();
        let base = url::Url::from_directory_path(&root).unwrap();
        let input = format!("{base}literal%252F%F0%9F%98%80?ignored=%2f#%ff");
        assert_eq!(to_file_path(&input).unwrap(), root.join("literal%2F😀"));
    }
    #[test]
    fn decodes_only_the_unc_host() {
        assert_eq!(
            unicode_unc_path(r"\\xn--n3h\share\xn--n3h", "xn--n3h").unwrap(),
            r"\\☃\share\xn--n3h"
        );
        assert_eq!(
            unicode_unc_path(
                r"\\xn--bcher-kva.example\share\a b",
                "xn--bcher-kva.example"
            )
            .unwrap(),
            r"\\bücher.example\share\a b"
        );
        assert!(unicode_unc_path(r"\\other\share", "xn--n3h").is_err());
    }
    #[test]
    fn malformed_ace_fallback_is_limited_to_safe_authorities() {
        for (input, expected) in [
            ("file://XN--BAD-/share", "xn--bad-"),
            ("file://xn--bad-.xn--n3h/share", "xn--bad-.☃"),
            ("file://xn--n3h.xn--bad-/share", "☃.xn--bad-"),
            ("file://%78n--bad-/share", "xn--bad-"),
            ("file://xn--bad-%2exn--n3h/share", "xn--bad-.☃"),
        ] {
            let (url, _, host) = malformed_punycode_url(input).unwrap();
            assert_eq!(host, expected);
            assert_eq!(url.path(), "/share");
        }
        for input in [
            "file://user@xn--bad-/share",
            "file://xn--bad-:99/share",
            "file://xn--bad-%2f/share",
            "file://xn--bad-.127/share",
            "file://xn--bad-.0x7f/share",
            "file://xn--bad-.%31%32%37/share",
            "file://xn--bad-%5c/share",
            "file://xn--bad-%40/share",
            "file://xn--bad-%00/share",
            "file://xn--bad-%zz/share",
            "file://xn--bad-%ff/share",
            "file://xn--n3h/share",
            "https://xn--bad-/share",
        ] {
            assert!(malformed_punycode_url(input).is_none(), "{input}");
        }
    }
    #[test]
    fn non_ascii_hosts_keep_strict_whatwg_validation() {
        for input in [
            "file://xn--bad-.☃/share",
            "file://xn--bad-.%E2%98%83/share",
            "file://☃.xn--bad-/share",
            "file://xn--bad-.Ｅ/share",
            "file://xn--bad-.☃.127/share",
            "file://xn--bad-.☃%40evil/share",
            "file://xn--bad-.%C0%AF/share",
        ] {
            assert!(url::Url::parse(input).is_err(), "{input}");
            assert!(malformed_punycode_url(input).is_none(), "{input}");
        }
        for input in [
            "file://xn--zzzzzzＥ/share",
            "file://xn--zzzzzz%EF%BC%A5/share",
        ] {
            let url = url::Url::parse(input).unwrap();
            assert_eq!(url.host_str(), Some("xn--zzzzzze"));
            assert_eq!(idna::domain_to_unicode(url.host_str().unwrap()).0, "箥糪紡");
        }
    }
    #[cfg(windows)]
    #[test]
    fn windows_file_urls_require_an_absolute_drive_or_share() {
        for input in [
            "file://server/",
            "file://server/share/..",
            "file:///C:",
            "file:///C%3A",
        ] {
            assert!(to_file_path(input).is_err(), "{input}");
        }
        assert_eq!(
            to_file_path("file://server/share").unwrap(),
            PathBuf::from(r"\\server\share")
        );
        assert_eq!(to_file_path("file:///C:/").unwrap(), PathBuf::from(r"C:\"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_file_urls_keep_unicode_unc_and_drive_paths() {
        assert_eq!(
            to_file_path("file://xn--n3h/share/a%20b").unwrap(),
            PathBuf::from(r"\\☃\share\a b")
        );
        assert_eq!(
            to_file_path("file:///C:/hello").unwrap(),
            PathBuf::from(r"C:\hello")
        );
        assert!(to_file_path("file://xn--n3h/share/a%2fb").is_err());
        assert_eq!(
            to_file_path("file://xn--bad-.xn--n3h/share/a%20b").unwrap(),
            PathBuf::from(r"\\xn--bad-.☃\share\a b")
        );
        assert!(to_file_path("file://xn--bad-/share/a%2fb").is_err());
        assert_eq!(
            to_file_path("file://%78n--bad-%2exn--n3h/share/a%20b").unwrap(),
            PathBuf::from(r"\\xn--bad-.☃\share\a b")
        );
        assert_eq!(
            to_file_path("file://xn--zzzzzz%EF%BC%A5/share").unwrap(),
            PathBuf::from(r"\\箥糪紡\share")
        );
        assert!(to_file_path("file://xn--bad-.%E2%98%83/share").is_err());
    }
}
