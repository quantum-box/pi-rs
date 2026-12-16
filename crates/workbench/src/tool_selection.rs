//! Startup tool selection shared by the CLI and persistent terminal runtime.
use pi_rs::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};

use super::Cli;

const BUILTINS: &[&str] = &[
    "read",
    "bash",
    "powershell",
    "edit",
    "write",
    "grep",
    "find",
    "ls",
];

#[derive(Clone, Default)]
struct McpSelectionKeys {
    logical: Option<String>,
    exclusions: BTreeSet<String>,
}

#[derive(Clone)]
pub struct Selection {
    active: BTreeSet<String>,
    allow: Option<Vec<regex::Regex>>,
    exclude: Vec<regex::Regex>,
    mcp_names: BTreeMap<String, McpSelectionKeys>,
    mcp_owners: BTreeMap<String, Option<String>>,
    mcp_modifiers: Vec<String>,
    removed: BTreeSet<String>,
    no_tools: bool,
    no_builtin: bool,
    mcp_selected: bool,
}
impl Selection {
    pub fn new(args: &Cli) -> Result<Self> {
        let defaults = args.settings.value().get("defaultTools")
            .filter(|_| !args.no_tools && !args.no_builtin_tools);
        let mut active: BTreeSet<String> = if args.no_tools || args.no_builtin_tools {
            BTreeSet::new()
        } else if let Some(defaults) = defaults {
            let entries: Vec<String> = serde_json::from_value(defaults.clone())?;
            let plain: BTreeSet<String> = entries
                .iter()
                .filter(|entry| !entry.starts_with(['+', '-']))
                .cloned()
                .collect();
            let mut active = if plain.is_empty() && !entries.is_empty() {
                standard()
            } else {
                plain
            };
            let modifiers: Vec<String> = entries
                .into_iter()
                .filter(|entry| entry.starts_with(['+', '-']))
                .collect();
            modify(&mut active, &modifiers)?;
            active
        } else if args.coding_tools {
            BUILTINS.iter().map(|name| (*name).into()).collect()
        } else {
            standard()
        };
        let mut removed = BTreeSet::new();
        if let Some(defaults) = defaults.and_then(serde_json::Value::as_array) {
            for entry in defaults.iter().filter_map(serde_json::Value::as_str) {
                if let Some(name) = entry.strip_prefix('-')
                    && !active.contains(name)
                {
                    removed.insert(name.to_owned());
                }
            }
        }
        let entries = args.tools.as_ref().map(|value| parse_entries(value));
        let allow = if let Some(entries) = &entries {
            if entries.iter().any(|entry| entry.starts_with(['+', '-'])) {
                modify(&mut active, entries)?;
                for entry in entries {
                    if let Some(name) = entry.strip_prefix('-') {
                        removed.insert(name.into());
                    }
                    if let Some(name) = entry.strip_prefix('+') {
                        removed.remove(name);
                    }
                }
                None
            } else {
                Some(patterns(entries)?)
            }
        } else {
            None
        };
        // Apply signed entries in their original order once discovery supplies
        // the mapping. An exact +published can undo a previous -long and vice versa.
        let mcp_modifiers = defaults
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .chain(entries.iter().flatten().map(String::as_str))
            .filter(|entry| entry.starts_with("+mcp__") || entry.starts_with("-mcp__"))
            .map(str::to_owned)
            .collect();
        Ok(Self {
            active,
            mcp_modifiers,
            allow,
            removed,
            exclude: patterns(
                &args
                    .exclude_tools
                    .as_ref()
                    .map(|value| parse_entries(value))
                    .unwrap_or_default(),
            )?,
            mcp_names: BTreeMap::new(),
            mcp_owners: BTreeMap::new(),
            no_tools: args.no_tools,
            no_builtin: args.no_builtin_tools,
            mcp_selected: entries
                .as_ref()
                .is_some_and(|entries| entries.iter().any(|entry| entry.starts_with("mcp__"))),
        })
    }
    pub fn enable_automatic(&mut self, name: &str) {
        if !self.no_tools && self.allow.is_none() {
            self.active.insert(name.into());
        }
    }
    pub fn declares_mcp(&self) -> bool {
        self.allow.is_none() || self.mcp_selected
    }
    pub fn register_mcp_aliases<'a>(&mut self, aliases: impl Iterator<Item = (&'a str, &'a str)>) {
        for (published, logical) in aliases {
            self.mcp_names.entry(published.to_owned()).or_default().logical =
                Some(logical.to_owned());
            // Different pairs of server and tool names may join to the same
            // long key. Never use that key to opt in to either tool.
            let owner = self.mcp_owners.entry(logical.to_owned())
                .or_insert_with(|| Some(published.to_owned()));
            if owner.as_deref() != Some(published) {
                *owner = None;
            }
        }
    }
    pub fn register_mcp_exclusion_aliases<'a>(
        &mut self,
        aliases: impl Iterator<Item = (&'a str, &'a str)>,
    ) {
        for (published, alias) in aliases {
            self.mcp_names
                .entry(published.to_owned())
                .or_default()
                .exclusions
                .insert(alias.to_owned());
        }
    }
    fn unique_mcp_key(&self, name: &str) -> Option<&str> {
        let key = self.mcp_names.get(name)?.logical.as_deref()?;
        self.mcp_owners.get(key)?.as_ref().map(|_| key)
    }
    fn mcp_modifier(&self, name: &str) -> Option<bool> {
        let key = self.mcp_names.get(name)?.logical.as_deref()?;
        self.mcp_modifiers.iter().rev().find_map(|entry| {
            let enable = entry.starts_with('+');
            let target = &entry[1..];
            (target == name || (target == key && (!enable || self.unique_mcp_key(name).is_some())))
                .then_some(enable)
        })
    }
    fn matches(&self, patterns: &[regex::Regex], name: &str) -> bool {
        let logical = self.unique_mcp_key(name);
        patterns.iter().any(|pattern| {
            pattern.is_match(name) || logical.is_some_and(|alias| pattern.is_match(alias))
        })
    }
    fn is_excluded(&self, name: &str) -> bool {
        // Exclude every matching owner, even for an ambiguous key.
        let keys = self.mcp_names.get(name);
        self.exclude.iter().any(|pattern| {
            pattern.is_match(name)
                || keys.is_some_and(|keys| {
                    keys.logical
                        .iter()
                        .chain(&keys.exclusions)
                        .any(|key| pattern.is_match(key))
                })
        })
    }
    pub fn callable(&self, name: &str) -> bool {
        if self.is_excluded(name) {
            return false;
        }
        if name.starts_with("mcp__") && self.mcp_selected {
            return self
                .allow
                .as_ref()
                .is_none_or(|allow| self.matches(allow, name));
        }
        true
    }
    pub fn includes(&self, name: &str) -> bool {
        if self.is_excluded(name) {
            return false;
        }
        if let Some(enabled) = self.mcp_modifier(name) {
            if !enabled || self.allow.is_none() {
                return enabled;
            }
        } else if self.removed.contains(name) {
            return false;
        }
        if let Some(allow) = &self.allow {
            return (name.starts_with("mcp__") && !self.mcp_selected)
                || self.matches(allow, name);
        }
        if self.active.contains(name) {
            return true;
        }
        if self.no_tools {
            return false;
        }
        if self.no_builtin && matches!(name, "read_text" | "count_lines" | "lookup_order") {
            return false;
        }
        if BUILTINS.contains(&name) || matches!(name, "tool_search" | "codemode") {
            return false;
        }
        true
    }
}
fn standard() -> BTreeSet<String> {
    [
        "read",
        if cfg!(windows) { "powershell" } else { "bash" },
        "edit",
        "write",
    ]
    .map(str::to_owned)
    .into()
}
fn parse_entries(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(str::to_owned)
        .collect()
}
fn modify(active: &mut BTreeSet<String>, entries: &[String]) -> Result<()> {
    for entry in entries {
        let Some(name) = entry
            .get(1..)
            .filter(|name| !name.is_empty() && !name.contains('*'))
        else {
            return Err(Error::Config(
                "tool modifiers require an exact nonempty name".into(),
            ));
        };
        match entry.as_bytes()[0] {
            b'+' => {
                active.insert(name.into());
            }
            b'-' => {
                active.remove(name);
            }
            _ => {
                return Err(Error::Config(
                    "tool names cannot be mixed with +name or -name entries".into(),
                ));
            }
        }
    }
    Ok(())
}
fn patterns(entries: &[String]) -> Result<Vec<regex::Regex>> {
    entries
        .iter()
        .map(|entry| {
            regex::Regex::new(&format!("^{}$", regex::escape(entry).replace("\\*", ".*")))
                .map_err(|error| Error::Config(error.to_string()))
        })
        .collect()
}
#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    #[test]
    fn shortened_mcp_names_share_the_same_filter_for_declaration_and_dispatch() {
        let logical = format!("mcp__{}__read_resource", "s".repeat(54));
        let registered = format!("mcp__{}_5ef8d296", "s".repeat(50));
        let pattern = format!("mcp__{}__*", "s".repeat(54));
        for filter in [&logical, &registered, &pattern] {
            let args = Cli::try_parse_from(["pi", "--tools", filter.as_str()]).unwrap();
            let mut selection = Selection::new(&args).unwrap();
            selection.register_mcp_aliases([(registered.as_str(), logical.as_str())].into_iter());
            assert!(selection.includes(&registered));
            assert!(selection.callable(&registered));
            assert!(!selection.includes("mcp__other__read_resource"));
            assert!(!selection.callable("mcp__other__read_resource"));

            let args = Cli::try_parse_from([
                "pi", "--tools", filter.as_str(), "--exclude-tools", &logical
            ]).unwrap();
            let mut selection = Selection::new(&args).unwrap();
            selection.register_mcp_aliases([(registered.as_str(), logical.as_str())].into_iter());
            assert!(!selection.includes(&registered));
            assert!(!selection.callable(&registered));
        }
    }
    #[test]
    fn legacy_mcp_keys_only_filter_exclusions() {
        let legacy = "mcp__docs__A_B";
        let published = "mcp__docs__A__B";
        for filter in [legacy, "mcp__docs__A_*", published] {
            let args = Cli::try_parse_from(["pi", "--exclude-tools", filter]).unwrap();
            let mut selection = Selection::new(&args).unwrap();
            selection.register_mcp_exclusion_aliases([(published, legacy)].into_iter());
            assert!(!selection.includes(published));
            assert!(!selection.callable(published));
            assert!(selection.callable("mcp__docs__unrelated"));
        }
        let args = Cli::try_parse_from(["pi", "--tools", legacy]).unwrap();
        let mut selection = Selection::new(&args).unwrap();
        selection.register_mcp_exclusion_aliases([(published, legacy)].into_iter());
        assert!(!selection.includes(published));
        assert!(!selection.callable(published));
    }

    #[test]
    fn shortened_mcp_modifiers_follow_cli_order_across_both_spellings() {
        let logical = format!("mcp__{}__read_resource", "s".repeat(54));
        let registered = format!("mcp__{}_5ef8d296", "s".repeat(50));
        for (changes, expected) in [
            (format!("-{logical}"), false),
            (format!("+{registered},-{logical}"), false),
            (format!("-{logical},+{registered}"), true),
            (format!("-{registered},+{logical}"), true),
        ] {
            let args = Cli::try_parse_from(["pi", &format!("--tools={changes}")]).unwrap();
            let mut selection = Selection::new(&args).unwrap();
            selection.register_mcp_aliases([(registered.as_str(), logical.as_str())].into_iter());
            assert_eq!(selection.includes(&registered), expected, "{changes}");
        }
    }
    #[test]
    fn ambiguous_overlength_mcp_keys_cannot_select_multiple_owners() {
        let logical = format!("mcp__docs__v2__{}", "a".repeat(60));
        let a = format!("mcp__docs__v2__{}_ab012345", "a".repeat(40));
        let b = format!("mcp__docs__v2__{}_cd678901", "a".repeat(40));
        let selection = |flags: &[&str]| {
            let args = Cli::try_parse_from(std::iter::once("pi").chain(flags.iter().copied())).unwrap();
            let mut selection = Selection::new(&args).unwrap();
            for name in [&a, &b, &a] {
                selection.register_mcp_aliases(std::iter::once((name.as_str(), logical.as_str())));
            }
            selection
        };
        let allow = selection(&["--tools", &format!("codemode,{logical}")]);
        let exclude = selection(&["--exclude-tools", &logical]);
        let enable = selection(&["--no-tools", &format!("--tools=+{logical}")]);
        for name in [&a, &b] {
            assert!(!allow.includes(name) && !allow.callable(name));
            assert!(!exclude.includes(name) && !exclude.callable(name));
            assert!(!enable.includes(name));
        }
        let allow = selection(&["--tools", &a]);
        assert!(allow.callable(&a) && !allow.callable(&b));
    }
    #[test]
    fn no_tools_ignores_default_modifiers_for_shortened_mcp_tools() {
        let logical = format!("mcp__{}__read_resource", "s".repeat(54));
        let published = format!("mcp__{}_5ef8d296", "s".repeat(50));
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("settings.json");
        let defaults = serde_json::json!({"defaultTools":[format!("+{logical}")]});
        std::fs::write(&path, defaults.to_string()).unwrap();
        let mut args = Cli::try_parse_from(["pi", "--no-tools"]).unwrap();
        args.settings = super::super::config::Settings::load_from_paths(root.path(), false, &path).unwrap();
        let mut selection = Selection::new(&args).unwrap();
        selection.register_mcp_aliases(std::iter::once((published.as_str(), logical.as_str())));
        assert!(!selection.includes(&published));
    }
    #[test]
    fn startup_selection_supports_defaults_modifiers_and_mcp_patterns() {
        let args =
            Cli::try_parse_from(["pi", "--no-tools", "--tools", "read,mcp__files__*"]).unwrap();
        let selection = Selection::new(&args).unwrap();
        assert!(selection.includes("read"));
        assert!(selection.includes("mcp__files__read"));
        assert!(!selection.includes("mcp__other__write"));
        assert!(!selection.includes("bash"));
        let args = Cli::try_parse_from(["pi", "--tools=+grep,-bash", "--exclude-tools", "mcp__*"])
            .unwrap();
        let selection = Selection::new(&args).unwrap();
        assert!(selection.includes("grep"));
        assert!(selection.includes("read"));
        assert!(!selection.includes("bash"));
        assert!(!selection.includes("mcp__files__read"));
        let args = Cli::try_parse_from(["pi", "--tools=read,+grep"]).unwrap();
        assert!(Selection::new(&args).is_err());
    }
}
