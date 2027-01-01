//! Host-controlled prompt template snapshots for native embedding.
use std::borrow::Cow;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

use pi_rs::{Error, Result};

use crate::resource_factory::SelectedResourceGrant;

mod scalar_events;

const MAX_FILES: usize = 128;
const MAX_DIRECTORY_ENTRIES: usize = 4096;
const MAX_TOTAL_BYTES: usize = 4 * 1024 * 1024;

/// Explicitly granted template files. No directory scanning or implicit reads
/// occur. Symlinks are followed; grants are not a filesystem sandbox.
#[derive(Clone, Debug, Default)]
pub struct TemplateReadGrants {
    pub files: Vec<PathBuf>,
}

/// A template snapshot independent of future reads and permission changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptTemplate {
    pub name: String,
    pub description: String,
    pub argument_hint: Option<String>,
    pub body: String,
    pub path: PathBuf,
}

/// Expand a slash command using the supplied prompt template snapshot.
///
/// The name must immediately follow the slash and match exactly, including
/// case. The first matching template in slice order wins. Arguments use Pi's
/// quoting and placeholder rules. A match can expand to an empty string.
/// Other input returns `None` for host handling. Expansion only uses the
/// supplied name and body, so it performs no file reads or command dispatch.
pub fn expand_prompt_template(input: &str, templates: &[PromptTemplate]) -> Option<String> {
    crate::prompt_template_arguments::expand_command(input, |name| {
        templates
            .iter()
            .find(|template| template.name == name)
            .map(|template| template.body.as_str())
    })
}

impl TemplateReadGrants {
    /// Load explicitly granted files and then the direct `.md` files in each
    /// explicitly granted directory. Directory order follows the caller's
    /// list; entries within a directory are sorted by path. Hidden files and
    /// symlinks to files are included. Nested directories are never traversed.
    /// A path already selected as a file or by an earlier directory is skipped.
    /// The grant follows symlinks and is not a filesystem sandbox. A read or
    /// scan failure rejects the whole snapshot, as do duplicate names and limits.
    pub fn load_with_directories(&self, directories: &[PathBuf]) -> Result<Vec<PromptTemplate>> {
        self.load_with_selection(directories, |_, _| {})
    }

    pub(crate) fn load_with_selection(
        &self,
        directories: &[PathBuf],
        mut selected: impl FnMut(&Path, SelectedResourceGrant<'_>),
    ) -> Result<Vec<PromptTemplate>> {
        if directories.len() > MAX_FILES || self.files.len() > MAX_FILES {
            return Err(Error::Config("too many prompt template paths".into()));
        }
        let mut files = self.files.clone();
        let mut seen: HashSet<_> = files
            .iter()
            .map(|path| {
                selected(path, SelectedResourceGrant::File(path));
                path.clone()
            })
            .collect();
        let mut examined = 0usize;
        for directory in directories {
            let mut entries = Vec::new();
            for item in std::fs::read_dir(directory)? {
                examined += 1;
                if examined > MAX_DIRECTORY_ENTRIES {
                    return Err(Error::Config("too many prompt directory entries".into()));
                }
                let entry = item?;
                let path = entry.path();
                let dot_md = path.file_name().is_some_and(|name| name == ".md");
                if !dot_md && path.extension().is_none_or(|ext| ext != "md") {
                    continue;
                }
                let kind = entry.file_type()?;
                let is_file = if kind.is_symlink() {
                    match std::fs::metadata(&path) {
                        Ok(metadata) => metadata.is_file(),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                        Err(error) => return Err(error.into()),
                    }
                } else {
                    kind.is_file()
                };
                if is_file && seen.insert(path.clone()) {
                    if files.len() + entries.len() >= MAX_FILES {
                        return Err(Error::Config("too many prompt templates".into()));
                    }
                    selected(&path, SelectedResourceGrant::Directory(directory));
                    entries.push(path);
                }
            }
            entries.sort();
            files.extend(entries);
        }
        TemplateReadGrants { files }.load()
    }

    /// Read each granted file in order. Any error rejects the whole snapshot.
    /// Reads are synchronous and must be kept off a UI thread.
    pub fn load(&self) -> Result<Vec<PromptTemplate>> {
        if self.files.len() > MAX_FILES {
            return Err(Error::Config("too many prompt templates".into()));
        }
        let mut seen = HashSet::new();
        let mut total = 0usize;
        let mut templates = Vec::with_capacity(self.files.len());
        for path in &self.files {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_suffix(".md"))
                .ok_or_else(|| {
                    Error::Config("prompt template must have a UTF-8 .md filename".into())
                })?;
            if !seen.insert(name.to_owned()) {
                return Err(Error::Config(format!(
                    "duplicate prompt template name: {name}"
                )));
            }
            let text =
                super::prompt_resources::read_optional_utf8_resource(path, "prompt resource")?
                    .ok_or_else(|| {
                        Error::Config(format!("prompt template is missing: {}", path.display()))
                    })?;
            total = total
                .checked_add(without_bom(&text).len())
                .ok_or_else(|| Error::Config("prompt templates exceed size limit".into()))?;
            if total > MAX_TOTAL_BYTES {
                return Err(Error::Config("prompt templates exceed size limit".into()));
            }
            templates.push(parse_template(path, name, &text)?);
        }
        Ok(templates)
    }
}

fn parse_template(path: &Path, name: &str, text: &str) -> Result<PromptTemplate> {
    let normalized = without_bom(text).replace("\r\n", "\n").replace('\r', "\n");
    let mut description = None;
    let mut argument_hint = None;
    let body = if let Some(end) = normalized
        .strip_prefix("---")
        .and_then(|rest| rest.find("\n---"))
        .map(|index| index + 3)
    {
        let fenced = normalized.get(4..=end).unwrap_or_default();
        // Use the same UTF-8 stream for parser input and scalar source marks.
        let fenced = match fenced.strip_prefix('\u{feff}') {
            Some(rest) if !rest.starts_with('\u{feff}') => rest,
            _ => fenced,
        };
        let source = fenced.strip_suffix('\n').unwrap_or(fenced);
        if source.contains('\0') {
            return Err(Error::Config(
                "invalid template frontmatter: raw NUL character".into(),
            ));
        }
        let yaml = yaml_at_fence(fenced);
        let normalized_yaml = scalar_events::normalize_anchors(&yaml)
            .map_err(|error| Error::Config(format!("invalid template frontmatter: {error}")))?;
        let invalid = |error| Error::Config(format!("invalid template frontmatter: {error}"));
        let (value, source) = match serde_yaml::from_str::<serde_yaml::Value>(&normalized_yaml) {
            Ok(value) => (value, Cow::Borrowed(source)),
            Err(error) => {
                let (repaired, source) =
                    scalar_events::repair_implicit_tab_indent(&yaml, source, &error)
                        .ok_or_else(|| invalid(error))?;
                let repaired = scalar_events::normalize_anchors(&repaired).map_err(|error| {
                    Error::Config(format!("invalid template frontmatter: {error}"))
                })?;
                let value = serde_yaml::from_str(&repaired).map_err(invalid)?;
                (value, Cow::Owned(source))
            }
        };
        let [description_adjustment, hint_adjustment] = scalar_events::adjustments(&source)?;
        description = template_metadata(&value, "description", description_adjustment);
        argument_hint = template_metadata(&value, "argument-hint", hint_adjustment);
        normalized[end + 4..].trim_matches(is_js_space).to_owned()
    } else {
        normalized
    };
    let description = description.unwrap_or_else(|| {
        let first = body
            .lines()
            .find(|line| !line.trim_matches(is_js_space).is_empty())
            .unwrap_or_default();
        let mut units = first.encode_utf16();
        let prefix: Vec<_> = units.by_ref().take(60).collect();
        let mut text = String::from_utf16_lossy(&prefix);
        if units.next().is_some() {
            text.push_str("...");
        }
        text
    });
    Ok(PromptTemplate {
        name: name.to_owned(),
        description,
        argument_hint,
        body,
        path: path.to_owned(),
    })
}

fn template_metadata(
    value: &serde_yaml::Value,
    field: &str,
    adjustment: Option<scalar_events::Adjustment<'_>>,
) -> Option<String> {
    let value = value.get(field)?;
    match adjustment {
        Some(scalar_events::Adjustment::NonString) => None,
        Some(scalar_events::Adjustment::RadixString(text)) if value.is_number() => {
            Some(text.to_owned())
        }
        Some(scalar_events::Adjustment::BlankLines(count)) if value.is_string() => {
            (count > 0).then(|| "\n".repeat(count))
        }
        Some(scalar_events::Adjustment::DropFenceNewline { decoded })
            if value.as_str().and_then(|text| text.strip_suffix('\n'))
                == Some(decoded.as_str()) =>
        {
            Some(decoded)
        }
        _ => value
            .as_str()
            .filter(|text| !text.is_empty())
            .map(str::to_owned),
    }
}

fn without_bom(text: &str) -> &str {
    text.strip_prefix('\u{feff}').unwrap_or(text)
}

fn yaml_at_fence(with_fence_newline: &str) -> Cow<'_, str> {
    let Some(yaml) = with_fence_newline.strip_suffix('\n') else {
        return Cow::Borrowed(with_fence_newline);
    };
    // The last newline belongs to the fence. Supply it to serde_yaml only
    // when it represents a content line that Pi implicitly terminates.
    let mut offset = 0;
    let last_root_line = yaml
        .split_inclusive('\n')
        .filter_map(|line| {
            offset += line.len();
            let line = line.trim_end_matches('\n');
            (!line.is_empty() && !line.starts_with(' ')).then_some((line, offset))
        })
        .last();
    if let Some((header, start)) = last_root_line
        && start < yaml.len()
        && let Some(indent) = template_keep_indent(header)
    {
        let content = &yaml[start..];
        let final_line = content.rsplit('\n').next().unwrap_or_default();
        if final_line.bytes().all(|byte| byte == b' ') {
            let first_text_line = content
                .split('\n')
                .find(|line| !line.trim_start_matches(' ').is_empty());
            if let Some(first) = first_text_line {
                let indent = indent.unwrap_or(first.len() - first.trim_start_matches(' ').len());
                if final_line.len() <= indent {
                    return Cow::Borrowed(yaml.trim_end_matches(' '));
                }
            } else {
                // With no non-space content, Pi keeps line breaks but no
                // indentation. A partial first line must reach the indent.
                let breaks = content.bytes().filter(|&byte| byte == b'\n').count();
                let breaks = breaks.max(usize::from(final_line.len() >= indent.unwrap_or(1)));
                return Cow::Owned(format!("{}{}", &yaml[..start], "\n".repeat(breaks)));
            }
        }
    }
    Cow::Borrowed(if yaml.ends_with('\n') {
        yaml
    } else {
        with_fence_newline
    })
}

/// Recognize the keep-chomp form of a top-level template metadata field.
fn template_keep_indent(header: &str) -> Option<Option<usize>> {
    let (key, value) = header.split_once(':')?;
    if !value.starts_with([' ', '\t']) {
        return None;
    }
    if !matches!(
        key.trim_end(),
        "description"
            | "argument-hint"
            | "'description'"
            | "'argument-hint'"
            | "\"description\""
            | "\"argument-hint\""
    ) {
        return None;
    }
    let marker = value.split_ascii_whitespace().next()?;
    let flags = marker.strip_prefix(['|', '>'])?;
    match flags.as_bytes() {
        [b'+'] => Some(None),
        [b'+', digit @ b'1'..=b'9'] | [digit @ b'1'..=b'9', b'+'] => {
            Some(Some((digit - b'0') as usize))
        }
        _ => None,
    }
}

fn is_js_space(ch: char) -> bool {
    (ch.is_whitespace() && ch != '\u{0085}') || ch == '\u{feff}'
}
