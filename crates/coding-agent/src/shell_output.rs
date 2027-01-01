//! Bounded shell output with a recoverable full transcript.
use std::fs::File;
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use encoding_rs::{CoderResult, Decoder, UTF_8};
use serde_json::{Value, json};

use super::tool_output::{
    Limit, MAX_BYTES as DISPLAY_BYTES, MAX_LINES as DISPLAY_LINES, Truncation, format_size,
};

/// Format the current shell tool's progress warning for terminal rendering.
#[doc(hidden)]
pub fn shell_progress_notice(details: &Value) -> Option<String> {
    let mut warnings = Vec::new();
    let string = |key: &str| details[key].as_str().filter(|value| !value.is_empty());
    if let Some(path) = string("fullOutputPath") {
        warnings.push(format!("Full output: {path}"));
    } else if let Some(error) = string("fullOutputError") {
        warnings.push(format!("Could not save the full output: {error}"));
    }
    let truncation = &details["truncation"];
    if truncation["truncated"] == true
        && let Some(shown) = truncation["outputLines"].as_u64()
    {
        if truncation["truncatedBy"] == "lines" {
            if let Some(total) = truncation["totalLines"].as_u64() {
                warnings.push(format!("Truncated: showing {shown} of {total} lines"));
            }
        } else {
            let limit = truncation["maxBytes"]
                .as_u64()
                .unwrap_or(DISPLAY_BYTES as u64);
            warnings.push(format!(
                "Truncated: {shown} lines shown ({} limit)",
                format_size(limit)
            ));
        }
    }
    (!warnings.is_empty()).then(|| format!("[{}]", warnings.join(". ")))
}

const SCRIPT_BYTES: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct Accumulator {
    head: Vec<u8>,
    tail: Vec<u8>,
    bytes: u64,
    raw_bytes: u64,
    preserve_bom: bool,
    display: DisplayTail,
    file: Option<Spill>,
    file_error: Option<String>,
}

pub(super) struct Output {
    pub display: String,
    pub display_without_notice: String,
    pub script: String,
    pub script_truncated: bool,
    pub path: Option<PathBuf>,
    pub file_error: Option<String>,
    pub details: Option<Value>,
}

impl Output {
    // Successful results use Pi's empty-output placeholder even when a
    // truncation notice follows an empty snapshot. Errors use `display`
    // directly, since their empty-output placeholder is intentionally empty.
    pub fn result_display(&self) -> String {
        if self.display_without_notice.is_empty() {
            format!("(no output){}", self.display)
        } else {
            self.display.clone()
        }
    }
    pub fn add_structured_file_details(&self, data: &mut Value) {
        if !self.script_truncated {
            return;
        }
        if let Some(path) = &self.path {
            data["full_output_path"] = json!(path.to_string_lossy());
        } else if let Some(error) = &self.file_error {
            data["full_output_error"] = json!(error);
        }
    }
}

impl Accumulator {
    pub fn for_user_shell() -> Self {
        Self {
            preserve_bom: true,
            display: DisplayTail {
                decoder: UTF_8.new_decoder_without_bom_handling(),
                ..DisplayTail::default()
            },
            ..Self::default()
        }
    }

    pub fn record_raw_bytes(&mut self, count: usize) {
        self.raw_bytes = self.raw_bytes.saturating_add(count as u64);
    }

    pub fn append(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        self.bytes += bytes.len() as u64;
        self.display.decode(bytes, false);
        self.spill(true);
        if let Some(file) = &mut self.file
            && let Err(error) = file.file.write_all(bytes)
        {
            // Close the incomplete file and keep collecting bounded output.
            self.file = None;
            self.file_error = Some(error.to_string());
        }
        let head_remaining = SCRIPT_BYTES.saturating_sub(self.head.len());
        self.head
            .extend_from_slice(&bytes[..bytes.len().min(head_remaining)]);
        // Backends may send a single chunk much larger than the retained tail.
        // Discard the excess before appending so allocation stays bounded too.
        if bytes.len() >= SCRIPT_BYTES {
            self.tail.clear();
            self.tail
                .extend_from_slice(&bytes[bytes.len() - SCRIPT_BYTES..]);
        } else {
            let discard = self
                .tail
                .len()
                .saturating_add(bytes.len())
                .saturating_sub(SCRIPT_BYTES);
            if discard != 0 {
                self.tail.drain(..discard);
            }
            self.tail.extend_from_slice(bytes);
        }
    }

    /// A bounded, ephemeral view for tool progress subscribers.
    pub fn partial_result(&mut self) -> Value {
        let (display, limit, lines, partial) = self.display.snapshot();
        let mut details = json!({});
        if let Some(limit) = limit {
            details["truncation"] = json!(Truncation {
                content: &display,
                truncated: true,
                truncated_by: Some(limit),
                total_lines: self.display.lines(),
                total_bytes: self.display.bytes,
                output_lines: lines,
                output_bytes: display.len(),
                last_line_partial: partial,
                first_line_exceeds_limit: false,
                max_lines: DISPLAY_LINES as u64,
                max_bytes: DISPLAY_BYTES,
            });
            if let Some(spill) = &self.file
                && let Err(error) = spill.verify(self.bytes)
            {
                self.file = None;
                self.file_error = Some(error.to_string());
            }
            if let Some(spill) = &self.file {
                details["fullOutputPath"] = json!(spill.path.to_string_lossy());
            } else if let Some(error) = &self.file_error {
                details["fullOutputError"] = json!(error);
            }
        }
        json!({"content":[{"type":"text","text":display}], "details":details})
    }

    fn spill(&mut self, include_raw: bool) {
        if self.file.is_none()
            && self.file_error.is_none()
            && (self.bytes > DISPLAY_BYTES as u64
                || (include_raw && self.raw_bytes > DISPLAY_BYTES as u64 && self.bytes > 0)
                || self.display.is_truncated())
        {
            let result = Spill::create_in(&tempfile::env::temp_dir()).and_then(|mut spill| {
                spill.file.write_all(&self.head)?;
                Ok(spill)
            });
            match result {
                Ok(file) => self.file = Some(file),
                Err(error) => self.file_error = Some(error.to_string()),
            }
        }
    }

    pub fn finish(mut self) -> Output {
        self.display.decode(&[], true);
        self.spill(false);
        let (display, limit, lines, partial) = self.display.snapshot();
        let script_truncated = self.bytes > SCRIPT_BYTES as u64;
        let script = if script_truncated {
            let half = SCRIPT_BYTES / 2;
            let head = decode_head(&self.head[..half], self.preserve_bom);
            let tail = decode_tail(&self.tail[self.tail.len() - half..], self.preserve_bom);
            format!(
                "{head}\n\n[... {} bytes omitted ...]\n\n{tail}",
                self.bytes - SCRIPT_BYTES as u64
            )
        } else {
            let text = String::from_utf8_lossy(&self.head);
            if self.preserve_bom {
                text.into_owned()
            } else {
                text.strip_prefix('\u{feff}').unwrap_or(&text).to_owned()
            }
        };
        let path = self
            .file
            .take()
            .and_then(|spill| match spill.finish(self.bytes) {
                Ok(path) => Some(path),
                Err(error) => {
                    self.file_error = Some(error.to_string());
                    None
                }
            });
        let display_without_notice = display.clone();
        let details = limit.map(|limit| {
            let mut details = json!({
                "truncation": Truncation {
                    content: &display,
                    truncated: true,
                    truncated_by: Some(limit),
                    total_lines: self.display.lines(),
                    total_bytes: self.display.bytes,
                    output_lines: lines,
                    output_bytes: display.len(),
                    last_line_partial: partial,
                    first_line_exceeds_limit: false,
                    max_lines: DISPLAY_LINES as u64,
                    max_bytes: DISPLAY_BYTES,
                },
            });
            if let Some(path) = &path {
                details["fullOutputPath"] = json!(path.to_string_lossy());
            } else if let Some(error) = &self.file_error {
                details["fullOutputError"] = json!(error);
            }
            details
        });
        let file_notice = if let Some(path) = &path {
            format!("Full output: {}", path.display())
        } else if let Some(error) = &self.file_error {
            format!("Could not save the full output: {error}")
        } else {
            "Output truncated".into()
        };
        let display = match limit {
            Some(limit) => {
                let end = self.display.lines();
                let start = end.saturating_sub(lines as u64) + 1;
                let notice = if partial {
                    format!(
                        "Showing last {} of line {start} (line is {})",
                        format_size(display.len() as u64),
                        format_size(self.display.last_line_bytes()),
                    )
                } else {
                    let bytes = if matches!(limit, Limit::Bytes) {
                        " (50.0KB limit)"
                    } else {
                        ""
                    };
                    format!("Showing lines {start}-{end} of {end}{bytes}")
                };
                format!("{display}\n\n[{notice}. {file_notice}]")
            }
            None => display,
        };
        Output {
            display,
            display_without_notice,
            script,
            script_truncated,
            path,
            file_error: self.file_error,
            details,
        }
    }
}

struct Spill {
    file: File,
    path: PathBuf,
}

impl Spill {
    fn create_in(directory: &Path) -> io::Result<Self> {
        // Resolve parent segments through the host filesystem before publishing
        // a name. A parent after a symlink can lead to a different directory
        // than lexical normalization would select.
        let resolved;
        let directory = if directory
            .components()
            .any(|part| part == Component::ParentDir)
        {
            resolved = directory.canonicalize()?;
            resolved.as_path()
        } else {
            directory
        };
        // Allocate an exclusive name and open an ordinary file. A later unlink
        // or tempfile keep() by name could affect a replacement, so the name
        // has no cleanup guard and needs no path-based change on success.
        let spill = tempfile::Builder::new()
            .prefix("pi-bash-")
            .suffix(".log")
            .disable_cleanup(true)
            .make_in(directory, |path| {
                let mut options = File::options();
                options.read(true).write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                options.open(path)
            })?;
        let (file, path) = spill.into_parts();
        Ok(Self {
            file,
            path: path.to_path_buf(),
        })
    }

    fn verify(&self, expected_len: u64) -> io::Result<()> {
        if spill_file_len(&self.file, &self.path)? != expected_len {
            return Err(io::Error::other("full output file size changed"));
        }
        Ok(())
    }

    fn finish(self, expected_len: u64) -> io::Result<PathBuf> {
        self.file.sync_all()?;
        self.verify(expected_len)?;
        Ok(self.path)
    }
}

#[cfg(unix)]
fn spill_file_len(file: &File, path: &Path) -> io::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    let original = file.metadata()?;
    let metadata = path.symlink_metadata()?;
    checked_spill_len(
        &metadata,
        (original.dev(), original.ino()) == (metadata.dev(), metadata.ino()),
    )
}

#[cfg(windows)]
fn spill_file_len(file: &File, path: &Path) -> io::Result<u64> {
    use crate::windows_file_identity::FileIdentity;
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_DEVICE, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
    };
    let original = FileIdentity::from_file(file)?;
    // Obtain attributes, size and the full file ID from one open of the
    // current entry. Opening a reparse point must not resolve its target.
    let current = File::options()
        .access_mode(FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    let metadata = current.metadata()?;
    if metadata.file_attributes() & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DEVICE) != 0 {
        return Err(io::Error::other(
            "full output path is no longer a regular file",
        ));
    }
    checked_spill_len(&metadata, original == FileIdentity::from_file(&current)?)
}

#[cfg(not(any(unix, windows)))]
fn spill_file_len(_file: &File, _path: &Path) -> io::Result<u64> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "cannot verify the full output file on this platform",
    ))
}

#[cfg(any(unix, windows))]
fn checked_spill_len(metadata: &std::fs::Metadata, same: bool) -> io::Result<u64> {
    if !metadata.is_file() {
        return Err(io::Error::other(
            "full output path is no longer a regular file",
        ));
    }
    if !same {
        return Err(io::Error::other(
            "full output path no longer refers to the spill file",
        ));
    }
    Ok(metadata.len())
}

struct DisplayTail {
    decoder: Decoder,
    tail: String,
    starts_at_boundary: bool,
    bytes: u64,
    newlines: u64,
    current_line: u64,
}

impl Default for DisplayTail {
    fn default() -> Self {
        Self {
            decoder: UTF_8.new_decoder_with_bom_removal(),
            tail: String::new(),
            starts_at_boundary: true,
            bytes: 0,
            newlines: 0,
            current_line: 0,
        }
    }
}

impl DisplayTail {
    fn decode(&mut self, mut input: &[u8], finished: bool) {
        let mut buffer = [0; 8192];
        let mut trimmed = false;
        loop {
            let (result, consumed, written, _) =
                self.decoder.decode_to_utf8(input, &mut buffer, finished);
            let text = std::str::from_utf8(&buffer[..written]).expect("UTF-8 decoder output");
            self.bytes += written as u64;
            for chunk in text.split_inclusive('\n') {
                if chunk.ends_with('\n') {
                    self.newlines += 1;
                    self.current_line = 0;
                } else {
                    self.current_line += chunk.len() as u64;
                }
            }
            self.tail.push_str(text);
            if self.tail.len() > 4 * DISPLAY_BYTES {
                // Bound allocation while decoding a large input chunk. Pi
                // trims once per input chunk, so repeat the trim after the
                // decoder has consumed this whole chunk.
                self.trim_tail();
                trimmed = true;
            }
            if result == CoderResult::InputEmpty {
                break;
            }
            input = &input[consumed..];
        }
        if trimmed {
            self.trim_tail();
        }
    }

    fn trim_tail(&mut self) {
        if self.tail.len() <= 2 * DISPLAY_BYTES {
            return;
        }
        let mut start = self.tail.len() - 2 * DISPLAY_BYTES;
        while !self.tail.is_char_boundary(start) {
            start += 1;
        }
        self.starts_at_boundary = self.tail.as_bytes()[start - 1] == b'\n';
        self.tail.drain(..start);
    }

    fn lines(&self) -> u64 {
        self.newlines + u64::from(self.current_line != 0)
    }

    fn last_line_bytes(&self) -> u64 {
        self.current_line
    }

    fn is_truncated(&self) -> bool {
        self.bytes > DISPLAY_BYTES as u64 || self.lines() > DISPLAY_LINES as u64
    }

    fn snapshot(&self) -> (String, Option<Limit>, usize, bool) {
        if !self.is_truncated() {
            return (self.tail.clone(), None, self.lines() as usize, false);
        }
        let full_tail = self.tail.as_str();
        let clipped_tail = if self.starts_at_boundary {
            None
        } else {
            full_tail.split_once('\n').map(|(_, tail)| tail)
        };
        // Keep the last useful characters if skipping the cut line would
        // otherwise leave only blank lines.
        let retained_tail = clipped_tail.filter(|tail| !is_blank(tail));
        let tail = retained_tail.unwrap_or(full_tail);
        // Pi's truncateTail returns the input verbatim when the retained
        // snapshot itself fits, including its final newline. The overall
        // result can still be truncated because earlier output was discarded.
        let retained_lines = tail.split_terminator('\n').count();
        if tail.len() <= DISPLAY_BYTES && retained_lines <= DISPLAY_LINES {
            let limit = if self.bytes > DISPLAY_BYTES as u64 {
                Limit::Bytes
            } else {
                Limit::Lines
            };
            return (tail.to_owned(), Some(limit), retained_lines, false);
        }
        let mut selected = Vec::new();
        let mut bytes = 0;
        let mut partial = false;
        let mut limit = Limit::Lines;
        for line in tail.split_terminator('\n').rev().take(DISPLAY_LINES) {
            let next = line.len() + usize::from(!selected.is_empty());
            if bytes + next > DISPLAY_BYTES {
                limit = Limit::Bytes;
                let remaining =
                    DISPLAY_BYTES.saturating_sub(bytes + usize::from(!selected.is_empty()));
                if selected.is_empty()
                    || (remaining > 0 && !is_blank(line) && selected.iter().copied().all(is_blank))
                {
                    let mut start = line.len() - remaining;
                    while !line.is_char_boundary(start) {
                        start += 1;
                    }
                    selected.push(&line[start..]);
                    partial = true;
                }
                break;
            }
            selected.push(line);
            bytes += next;
        }
        if selected.len() == DISPLAY_LINES {
            limit = Limit::Lines;
        } else if retained_tail.is_some() {
            limit = Limit::Bytes;
        }
        selected.reverse();
        (selected.join("\n"), Some(limit), selected.len(), partial)
    }
}

fn is_blank(text: &str) -> bool {
    text.chars()
        .all(|ch| (ch.is_whitespace() && ch != '\u{0085}') || ch == '\u{feff}')
}

fn decode_tail(bytes: &[u8], preserve_bom: bool) -> String {
    let start = bytes
        .iter()
        .position(|byte| byte & 0xc0 != 0x80)
        .unwrap_or(bytes.len());
    let text = String::from_utf8_lossy(&bytes[start..]);
    if preserve_bom {
        text.into_owned()
    } else {
        text.strip_prefix('\u{feff}').unwrap_or(&text).to_owned()
    }
}
fn decode_head(mut bytes: &[u8], preserve_bom: bool) -> String {
    let mut decoder = if preserve_bom {
        UTF_8.new_decoder_without_bom_handling()
    } else {
        UTF_8.new_decoder_with_bom_removal()
    };
    let mut output = String::with_capacity(bytes.len());
    let mut buffer = [0; 8192];
    loop {
        // Do not flush: Pi's streaming TextDecoder holds an incomplete final
        // sequence even if earlier bytes were malformed.
        let (result, consumed, written, _) = decoder.decode_to_utf8(bytes, &mut buffer, false);
        output.push_str(std::str::from_utf8(&buffer[..written]).expect("UTF-8 decoder output"));
        bytes = &bytes[consumed..];
        if result == CoderResult::InputEmpty {
            break;
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn truncated_script_decodes_each_boundary_like_pi() {
        let half = SCRIPT_BYTES / 2;
        let mut bytes = vec![b'a'; SCRIPT_BYTES + 7];
        bytes[..3].copy_from_slice(&[0xef, 0xbb, 0xbf]);
        bytes[10] = 0xff;
        bytes[half - 1] = 0xe2; // incomplete UTF-8 after an earlier invalid byte
        let tail_start = bytes.len() - half;
        bytes[tail_start..tail_start + 3].copy_from_slice(&[0xef, 0xbb, 0xbf]);
        let mut accumulator = Accumulator::default();
        accumulator.append(&bytes);
        let output = accumulator.finish();
        let (head, tail) = output
            .script
            .split_once("\n\n[... 7 bytes omitted ...]\n\n")
            .unwrap();
        assert!(head.starts_with(&format!("{}�", "a".repeat(7))));
        assert!(head.ends_with('a'));
        assert!(!tail.starts_with('\u{feff}'));
        assert_eq!(tail.len(), half - 3);
        assert_eq!(std::fs::read(output.path.as_ref().unwrap()).unwrap(), bytes);
        std::fs::remove_file(output.path.unwrap()).unwrap();
    }

    #[test]
    fn invalid_spill_at_finish_preserves_bounded_output_and_reports_save_error() {
        enum Change {
            Remove,
            Replace,
            Truncate,
            #[cfg(unix)]
            Symlink,
        }

        for change in [
            Change::Remove,
            Change::Replace,
            Change::Truncate,
            #[cfg(unix)]
            Change::Symlink,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let file = Spill::create_in(directory.path()).unwrap();
            let path = file.path.clone();
            let original = directory.path().join("original");
            let mut output = Accumulator {
                file: Some(file),
                ..Accumulator::default()
            };
            output.append(b"start\n");
            output.append(&vec![b'x'; SCRIPT_BYTES + 1]);
            output.append(b"\ntail\n");

            match change {
                Change::Remove => std::fs::remove_file(&path).unwrap(),
                Change::Replace => {
                    std::fs::rename(&path, &original).unwrap();
                    // Preserve the original byte count so only identity can reject it.
                    std::fs::write(&path, vec![b'z'; output.bytes as usize]).unwrap();
                }
                Change::Truncate => output.file.as_ref().unwrap().file.set_len(10).unwrap(),
                #[cfg(unix)]
                Change::Symlink => {
                    let replacement = directory.path().join("replacement");
                    std::fs::rename(&path, &original).unwrap();
                    std::fs::write(&replacement, b"unrelated contents").unwrap();
                    std::os::unix::fs::symlink(&replacement, &path).unwrap();
                }
            }

            let output = output.finish();
            assert!(output.path.is_none());
            assert!(output.display_without_notice.ends_with("tail\n"));
            assert!(output.display.contains("Could not save the full output:"));
            assert!(output.script_truncated);
            assert!(output.script.starts_with("start\n"));
            assert!(output.script.ends_with("\ntail\n"));
            let details = output.details.as_ref().unwrap();
            assert!(details.get("fullOutputPath").is_none());
            assert!(details["fullOutputError"].is_string());
            let mut structured = json!({});
            output.add_structured_file_details(&mut structured);
            assert!(structured.get("full_output_path").is_none());
            assert_eq!(structured["full_output_error"], details["fullOutputError"]);

            match change {
                Change::Remove => assert!(!path.exists()),
                Change::Truncate => assert_eq!(path.metadata().unwrap().len(), 10),
                Change::Replace => assert_eq!(std::fs::read(&path).unwrap()[0], b'z'),
                #[cfg(unix)]
                Change::Symlink => {
                    let replacement = directory.path().join("replacement");
                    assert_eq!(path.read_link().unwrap(), replacement);
                    assert_eq!(std::fs::read(&replacement).unwrap(), b"unrelated contents");
                }
            }
        }
    }

    #[test]
    fn dropping_a_verified_spill_leaves_a_later_replacement_alone() {
        let directory = tempfile::tempdir().unwrap();
        let spill = Spill::create_in(directory.path()).unwrap();
        spill.verify(0).unwrap();
        let path = spill.path.clone();
        std::fs::rename(&path, directory.path().join("original")).unwrap();
        std::fs::write(&path, b"replacement").unwrap();
        drop(spill);
        assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
    }

    #[test]
    fn progress_rejects_a_same_length_replacement_and_withdraws_the_path() {
        let directory = tempfile::tempdir().unwrap();
        let file = Spill::create_in(directory.path()).unwrap();
        let path = file.path.clone();
        let mut output = Accumulator {
            file: Some(file),
            ..Accumulator::default()
        };
        let bytes = vec![b'x'; DISPLAY_BYTES + 200];
        output.append(&bytes);
        assert!(output.partial_result()["details"]["fullOutputPath"].is_string());

        let original = directory.path().join("original");
        let replacement = vec![b'z'; bytes.len()];
        std::fs::rename(&path, &original).unwrap();
        std::fs::write(&path, &replacement).unwrap();
        let partial = output.partial_result();
        assert!(partial["details"].get("fullOutputPath").is_none());
        assert!(partial["details"]["fullOutputError"].is_string());
        assert_eq!(
            partial["content"][0]["text"].as_str().unwrap().len(),
            DISPLAY_BYTES
        );
        output.append(b"tail");
        let result = output.finish();
        assert!(result.path.is_none());
        assert!(result.display_without_notice.ends_with("tail"));
        assert_eq!(std::fs::read(path).unwrap(), replacement);
        assert_eq!(std::fs::read(original).unwrap(), bytes);
    }

    #[test]
    fn progress_snapshot_is_bounded_and_exposes_complete_output_path() {
        let mut output = Accumulator::default();
        let bytes = vec![b'x'; DISPLAY_BYTES + 200];
        output.append(&bytes);
        let snapshot = output.partial_result();
        assert!(snapshot["content"][0]["text"].as_str().unwrap().len() <= DISPLAY_BYTES);
        assert_eq!(snapshot["details"]["truncation"]["truncated"], true);
        let path = snapshot["details"]["fullOutputPath"].as_str().unwrap();
        assert_eq!(std::fs::read(path).unwrap(), bytes);
        let finished = output.finish();
        std::fs::remove_file(finished.path.unwrap()).unwrap();
    }
    #[test]
    fn small_output_retains_bytes_without_a_file() {
        let mut output = Accumulator::default();
        output.append("日本語\n".as_bytes());
        let output = output.finish();
        assert_eq!(output.display, "日本語\n");
        assert_eq!(output.script, output.display);
        assert!(!output.script_truncated);
        assert!(output.path.is_none());
    }
    #[test]
    fn oversized_backend_chunk_keeps_only_bounded_tail_and_complete_output() {
        let mut accumulator = Accumulator::default();
        let first = vec![b'a'; SCRIPT_BYTES / 2];
        let mut large = vec![b'b'; 8 * SCRIPT_BYTES];
        large.extend_from_slice(b"\nlast line\n");
        accumulator.append(&first);
        accumulator.append(&large);
        assert_eq!(accumulator.tail.len(), SCRIPT_BYTES);
        assert!(accumulator.tail.capacity() <= 2 * SCRIPT_BYTES);
        let output = accumulator.finish();
        assert!(output.script.starts_with(&"a".repeat(20)));
        assert!(output.script.ends_with("\nlast line\n"));
        assert!(output.display_without_notice.ends_with("last line\n"));
        assert!(output.script_truncated);
        assert_eq!(
            output.details.as_ref().unwrap()["truncation"]["truncated"],
            true
        );
        let path = output.path.unwrap();
        let saved = std::fs::read(&path).unwrap();
        assert_eq!(&saved[..first.len()], first);
        assert_eq!(&saved[first.len()..], large);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn line_limit_keeps_tail_and_publishes_complete_file() {
        let input = (1..=2100)
            .map(|line| format!("{line}\n"))
            .collect::<String>();
        let mut output = Accumulator::default();
        for chunk in input.as_bytes().chunks(97) {
            output.append(chunk);
        }
        let output = output.finish();
        assert!(output.display.starts_with("101\n102\n"));
        assert!(output.display.contains("lines 101-2100 of 2100"));
        assert_eq!(output.script, input);
        assert!(!output.script_truncated);
        let path = output.path.unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), input);
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn trailing_newline_at_the_byte_limit_uses_the_reference_limit_kind() {
        let input = format!("{}\n", "x".repeat(DISPLAY_BYTES));
        let mut accumulator = Accumulator::default();
        accumulator.append(input.as_bytes());
        let output = accumulator.finish();
        let truncation = &output.details.as_ref().unwrap()["truncation"];
        assert_eq!(truncation["truncatedBy"], "lines");
        assert_eq!(truncation["outputBytes"], DISPLAY_BYTES);
        assert_eq!(output.display_without_notice, "x".repeat(DISPLAY_BYTES));
        assert!(
            output
                .display
                .contains("[Showing lines 1-1 of 1. Full output: ")
        );
        std::fs::remove_file(output.path.unwrap()).unwrap();
    }

    #[test]
    fn long_discarded_line_before_short_tail_reports_byte_limit() {
        let input = format!("{}\nlast\n", "x".repeat(300_000));
        let mut accumulator = Accumulator::default();
        for chunk in input.as_bytes().chunks(8192) {
            accumulator.append(chunk);
        }
        let output = accumulator.finish();
        let truncation = &output.details.as_ref().unwrap()["truncation"];
        assert_eq!(truncation["truncatedBy"], "bytes");
        assert_eq!(output.display_without_notice, "last\n");
        assert_eq!(truncation["outputBytes"], 5);
        assert_eq!(truncation["outputLines"], 1);
        assert!(
            output
                .display
                .contains("Showing lines 2-2 of 2 (50.0KB limit)")
        );
        std::fs::remove_file(output.path.unwrap()).unwrap();
    }

    #[test]
    fn retained_tail_preserves_newlines_and_counts() {
        for (tail, lines) in [("last\n", 1), ("last", 1), ("last\n\n", 2)] {
            let input = format!("{}\n{tail}", "x".repeat(300_000));
            let mut accumulator = Accumulator::default();
            for chunk in input.as_bytes().chunks(8192) {
                accumulator.append(chunk);
            }
            let progress = accumulator.partial_result();
            assert_eq!(progress["content"][0]["text"], tail);
            let output = accumulator.finish();
            assert_eq!(output.display_without_notice, tail);
            let truncation = &output.details.as_ref().unwrap()["truncation"];
            assert_eq!(truncation["outputBytes"], tail.len());
            assert_eq!(truncation["outputLines"], lines);
            assert_eq!(truncation["truncatedBy"], "bytes");
            std::fs::remove_file(output.path.unwrap()).unwrap();
        }
    }

    #[test]
    fn single_large_chunk_trims_after_complete_chunk_and_stays_bounded() {
        let input = format!(
            "{}\n{}\n{}\n{}\n",
            "a".repeat(250_000),
            "b".repeat(120_000),
            "c".repeat(30_000),
            "d".repeat(500)
        );
        let mut accumulator = Accumulator::default();
        accumulator.append(input.as_bytes());
        assert!(accumulator.display.tail.len() <= 2 * DISPLAY_BYTES);
        assert!(accumulator.display.tail.capacity() <= 8 * DISPLAY_BYTES);
        let expected = format!("{}\n{}\n", "c".repeat(30_000), "d".repeat(500));
        let progress = accumulator.partial_result();
        assert_eq!(progress["content"][0]["text"], expected);
        assert_eq!(progress["details"]["truncation"]["outputBytes"], 30_502);
        let output = accumulator.finish();
        assert_eq!(output.display_without_notice, expected);
        let truncation = &output.details.as_ref().unwrap()["truncation"];
        assert_eq!(truncation["outputLines"], 2);
        assert_eq!(truncation["outputBytes"], 30_502);
        assert_eq!(truncation["truncatedBy"], "bytes");
        let path = output.path.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), input.as_bytes());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn oversized_unterminated_last_line_reports_reference_size() {
        let text = "界".repeat(100_000);
        let mut accumulator = Accumulator::default();
        for chunk in text.as_bytes().chunks(313) {
            accumulator.append(chunk);
        }
        let output = accumulator.finish();
        let details = output.details.unwrap();
        let truncation = &details["truncation"];
        assert_eq!(truncation["truncatedBy"], "bytes");
        assert_eq!(truncation["lastLinePartial"], true);
        assert_eq!(truncation["totalLines"], 1);
        assert_eq!(truncation["totalBytes"], 300000);
        assert_eq!(truncation["outputBytes"], 51198);
        assert!(
            output
                .display
                .contains("Showing last 50.0KB of line 1 (line is 293.0KB)")
        );
        assert!(!output.display.contains('�'));
        std::fs::remove_file(output.path.unwrap()).unwrap();
    }

    #[test]
    fn oversized_line_keeps_its_suffix_before_blank_lines() {
        for (suffix, displayed_suffix, lines, retained_chars) in [
            ("\n", "", 1, 17066),
            ("\n\n", "\n", 2, 17066),
            ("\n \t\n", "\n \t", 2, 17065),
        ] {
            let input = format!("{}{suffix}", "界".repeat(100_000));
            let expected = format!("{}{displayed_suffix}", "界".repeat(retained_chars));
            let mut accumulator = Accumulator::default();
            for chunk in input.as_bytes().chunks(313) {
                accumulator.append(chunk);
            }
            let progress = accumulator.partial_result();
            assert_eq!(progress["content"][0]["text"], expected);
            assert_eq!(progress["details"]["truncation"]["outputLines"], lines);
            let output = accumulator.finish();
            let details = &output.details.as_ref().unwrap()["truncation"];
            assert_eq!(details["truncatedBy"], "bytes");
            assert_eq!(details["totalLines"], lines);
            assert_eq!(details["totalBytes"], input.len());
            assert_eq!(details["outputLines"], lines);
            assert_eq!(details["outputBytes"], expected.len());
            assert_eq!(details["lastLinePartial"], true);
            assert_eq!(output.display_without_notice, expected);
            assert!(
                output
                    .display
                    .contains("Showing last 50.0KB of line 1 (line is 0B)")
            );
            let path = output.path.unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), input.as_bytes());
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn oversized_retained_last_line_ending_in_newline_keeps_suffix() {
        let input = format!("{}\n", "x".repeat(120_000));
        let mut accumulator = Accumulator::default();
        for chunk in input.as_bytes().chunks(313) {
            accumulator.append(chunk);
        }
        let output = accumulator.finish();
        let details = &output.details.as_ref().unwrap()["truncation"];
        assert_eq!(output.display_without_notice, "x".repeat(DISPLAY_BYTES));
        assert_eq!(details["outputLines"], 1);
        assert_eq!(details["outputBytes"], DISPLAY_BYTES);
        assert_eq!(details["lastLinePartial"], true);
        assert!(
            output
                .display
                .contains("Showing last 50.0KB of line 1 (line is 0B)")
        );
        std::fs::remove_file(output.path.unwrap()).unwrap();
    }

    #[test]
    fn large_multibyte_output_has_bounded_views_and_complete_file() {
        let input = format!("head\n{}\ntail\n", "界".repeat(SCRIPT_BYTES));
        let mut output = Accumulator::default();
        for chunk in input.as_bytes().chunks(8192) {
            output.append(chunk);
        }
        let output = output.finish();
        assert!(output.script.starts_with("head\n"));
        assert!(output.script.ends_with("\ntail\n"));
        assert!(!output.script.contains('\u{fffd}'));
        assert!(output.script.len() < SCRIPT_BYTES + 100);
        assert!(output.script_truncated);
        assert!(output.display.starts_with("tail"));
        let path = output.path.unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), input);
        std::fs::remove_file(path).unwrap();
    }
}
