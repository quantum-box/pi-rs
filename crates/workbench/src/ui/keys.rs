//! Pi action identifiers and user keybinding overrides.
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use pi_rs::{Error, Result};
use serde_json::Value;
use std::collections::BTreeMap;

pub fn windows_keybindings() -> bool {
    cfg!(windows) || crate::platform::is_wsl()
}

pub struct Keys {
    bindings: BTreeMap<String, Vec<KeyEvent>>,
}
impl Keys {
    #[cfg(test)]
    pub(crate) fn set_test_binding(&mut self, action: &str, key: &str) {
        self.bindings
            .insert(action.into(), vec![parse(key).unwrap()]);
    }
    fn defaults() -> Result<BTreeMap<String, Vec<KeyEvent>>> {
        Self::defaults_for(cfg!(windows), windows_keybindings())
    }

    fn defaults_for(windows: bool, windows_keys: bool) -> Result<BTreeMap<String, Vec<KeyEvent>>> {
        let defaults: &[(&str, &[&str])] = &[
            ("tui.editor.cursorUp", &["up"]),
            ("tui.editor.cursorDown", &["down"]),
            ("tui.editor.cursorLeft", &["left", "ctrl+b"]),
            ("tui.editor.cursorRight", &["right", "ctrl+f"]),
            (
                "tui.editor.cursorWordLeft",
                &["alt+left", "ctrl+left", "alt+b"],
            ),
            (
                "tui.editor.cursorWordRight",
                &["alt+right", "ctrl+right", "alt+f"],
            ),
            ("tui.editor.cursorLineStart", &["home", "ctrl+a"]),
            ("tui.editor.cursorLineEnd", &["end", "ctrl+e"]),
            ("tui.editor.jumpForward", &["ctrl+]"]),
            ("tui.editor.jumpBackward", &["ctrl+alt+]"]),
            ("tui.editor.pageUp", &["pageup", "ctrl+pageup"]),
            ("tui.editor.pageDown", &["pagedown", "ctrl+pagedown"]),
            (
                "tui.editor.deleteCharBackward",
                &["backspace", "shift+backspace"],
            ),
            (
                "tui.editor.deleteCharForward",
                &["delete", "shift+delete", "ctrl+d"],
            ),
            (
                "tui.editor.deleteWordBackward",
                &["ctrl+w", "alt+backspace"],
            ),
            ("tui.editor.deleteWordForward", &["alt+d", "alt+delete"]),
            ("tui.editor.deleteToLineStart", &["ctrl+u"]),
            ("tui.editor.deleteToLineEnd", &["ctrl+k"]),
            ("tui.editor.yank", &["ctrl+y"]),
            ("tui.editor.yankPop", &["alt+y"]),
            (
                "tui.editor.undo",
                if windows {
                    &["ctrl+z"]
                } else if windows_keys {
                    &["alt+z"]
                } else {
                    &["ctrl+-"]
                },
            ),
            ("tui.input.newLine", &["shift+enter", "ctrl+j"]),
            ("tui.input.submit", &["enter"]),
            ("tui.input.tab", &["tab"]),
            ("tui.input.copy", &["ctrl+c"]),
            ("tui.select.up", &["up"]),
            ("tui.select.down", &["down"]),
            ("tui.select.pageUp", &["pageup"]),
            ("tui.select.pageDown", &["pagedown"]),
            ("tui.select.confirm", &["enter"]),
            ("tui.select.cancel", &["escape", "ctrl+c"]),
            ("tui.altScreen.pageUp", &["pageup"]),
            ("tui.altScreen.pageDown", &["pagedown"]),
            ("tui.altScreen.halfPageUp", &[]),
            ("tui.altScreen.halfPageDown", &[]),
            ("tui.altScreen.lineUp", &[]),
            ("tui.altScreen.lineDown", &[]),
            (
                "tui.altScreen.previousPrompt",
                if windows_keys {
                    &["ctrl+up"]
                } else {
                    &["ctrl+shift+up", "ctrl+up"]
                },
            ),
            (
                "tui.altScreen.nextPrompt",
                if windows_keys {
                    &["ctrl+down"]
                } else {
                    &["ctrl+shift+down", "ctrl+down"]
                },
            ),
            (
                "tui.altScreen.search",
                if windows_keys {
                    &["ctrl+f"]
                } else {
                    &["ctrl+shift+f"]
                },
            ),
            ("tui.altScreen.searchNext", &["enter", "ctrl+g"]),
            (
                "tui.altScreen.searchPrevious",
                &["shift+enter", "ctrl+shift+g"],
            ),
            ("tui.altScreen.searchClose", &["escape"]),
            ("tui.altScreen.top", &["ctrl+home"]),
            ("tui.altScreen.bottom", &["ctrl+end"]),
            ("app.interrupt", &["escape"]),
            ("app.suspend", if windows { &[] } else { &["ctrl+z"] }),
            ("app.clear", &["ctrl+c"]),
            ("app.exit", &["ctrl+d"]),
            ("app.editor.external", &["ctrl+g"]),
            ("app.tools.expand", &["ctrl+o"]),
            ("app.thinking.toggle", &["ctrl+t"]),
            ("app.thinking.cycle", &["shift+tab"]),
            ("app.thinking.save", &["ctrl+s"]),
            (
                "app.message.followUp",
                if windows_keys {
                    &["ctrl+q"]
                } else {
                    &["alt+enter"]
                },
            ),
            (
                "app.message.dequeue",
                if windows_keys {
                    &["alt+q"]
                } else {
                    &["alt+up"]
                },
            ),
            ("app.model.select", &["ctrl+l"]),
            ("app.model.cycleForward", &["ctrl+p"]),
            (
                "app.model.cycleBackward",
                if windows_keys {
                    &["alt+p"]
                } else {
                    &["ctrl+shift+p"]
                },
            ),
            ("app.message.copy", &["ctrl+x"]),
            (
                "app.clipboard.pasteImage",
                if windows {
                    &["alt+v"]
                } else if windows_keys {
                    &["alt+v", "ctrl+v"]
                } else {
                    &["ctrl+v"]
                },
            ),
            ("app.tree.foldOrUp", &["alt+left", "ctrl+left"]),
            ("app.tree.unfoldOrDown", &["alt+right", "ctrl+right"]),
            ("app.tree.editLabel", &["shift+l"]),
            ("app.tree.toggleLabelTimestamp", &["shift+t"]),
            ("app.tree.filter.default", &["ctrl+d"]),
            ("app.tree.filter.noTools", &["ctrl+t"]),
            ("app.tree.filter.userOnly", &["ctrl+u"]),
            ("app.tree.filter.labeledOnly", &["ctrl+l"]),
            ("app.tree.filter.all", &["ctrl+a"]),
            ("app.tree.filter.cycleForward", &["ctrl+o"]),
            ("app.tree.filter.cycleBackward", &["ctrl+shift+o"]),
            ("app.models.save", &["ctrl+s"]),
            ("app.models.enableAll", &["ctrl+a"]),
            ("app.models.clearAll", &["ctrl+x"]),
            ("app.models.toggleProvider", &["ctrl+p"]),
            ("app.models.reorderUp", &["alt+up"]),
            ("app.models.reorderDown", &["alt+down"]),
            ("app.session.rename", &["ctrl+r"]),
            ("app.session.delete", &["ctrl+d"]),
            ("app.session.deleteNoninvasive", &["ctrl+backspace"]),
            ("app.session.toggleSort", &["ctrl+s"]),
            ("app.session.toggleNamedFilter", &["ctrl+n"]),
            ("app.session.togglePath", &["ctrl+p"]),
        ];
        let mut bindings = BTreeMap::new();
        for (action, keys) in defaults {
            bindings.insert(
                (*action).into(),
                keys.iter()
                    .map(|key| parse(key))
                    .collect::<Result<Vec<_>>>()?,
            );
        }
        Ok(bindings)
    }
    fn load_from_path(path: &std::path::Path) -> Result<Self> {
        let mut bindings = Self::defaults()?;
        let custom = crate::config::read_object(path)?;
        for (action, value) in custom.as_object().expect("object") {
            if action == "$schema" {
                continue;
            }
            let values = match value {
                Value::String(key) => vec![key.as_str()],
                Value::Array(keys) => {
                    let Some(values) = keys.iter().map(Value::as_str).collect::<Option<Vec<_>>>()
                    else {
                        continue;
                    };
                    values
                }
                _ => continue,
            };
            let Ok(parsed) = values.into_iter().map(parse).collect::<Result<Vec<_>>>() else {
                continue;
            };
            bindings.insert(action.clone(), parsed);
        }
        Ok(Self { bindings })
    }
    pub fn load_with_warning() -> Result<(Self, Option<String>)> {
        Self::load_from_path_with_warning(&crate::config::agent_dir().join("keybindings.json"))
    }

    fn load_from_path_with_warning(path: &std::path::Path) -> Result<(Self, Option<String>)> {
        match Self::load_from_path(path) {
            Ok(keys) => Ok((keys, None)),
            Err(error) => Ok((
                Self {
                    bindings: Self::defaults()?,
                },
                Some(format!(
                    "Invalid keybindings file {}: {error}",
                    path.display()
                )),
            )),
        }
    }

    pub(crate) fn enable_durable_agents_binding(&mut self) {
        let default = KeyEvent::new(KeyCode::Char('a'), KeyModifiers::ALT);
        if !self.bindings.values().flatten().any(|key| *key == default) {
            self.bindings
                .entry("app.session.agents".into())
                .or_insert_with(|| vec![default]);
        }
    }

    pub fn matches(&self, action: &str, key: KeyEvent) -> bool {
        let key = normalize(key);
        self.bindings.get(action).is_some_and(|keys| {
            keys.iter()
                .any(|binding| binding.code == key.code && binding.modifiers == key.modifiers)
        })
    }
    pub(super) fn editor_action(&self, key: KeyEvent) -> Option<&str> {
        self.bindings
            .keys()
            .find(|action| action.starts_with("tui.editor.") && self.matches(action, key))
            .map(String::as_str)
    }
    pub fn action(&self, key: KeyEvent, empty: bool) -> Option<&str> {
        let key = normalize(key);
        // Exit shares Ctrl+D with forward delete, and applies only to an empty editor.
        self.bindings
            .iter()
            .find(|(action, keys)| {
                if action.starts_with("app.tree.")
                    || action.starts_with("app.models.")
                    || action.starts_with("tui.select.")
                    || action.starts_with("tui.altScreen.")
                    || matches!(
                        action.as_str(),
                        "tui.input.copy"
                            | "app.thinking.save"
                            | "app.session.rename"
                            | "app.session.delete"
                            | "app.session.deleteNoninvasive"
                            | "app.session.toggleSort"
                            | "app.session.toggleNamedFilter"
                            | "app.session.togglePath"
                    )
                {
                    return false;
                }
                if (action.as_str() == "app.exit") != empty
                    && matches!(action.as_str(), "app.exit" | "tui.editor.deleteCharForward")
                {
                    return false;
                }
                keys.iter()
                    .any(|binding| binding.code == key.code && binding.modifiers == key.modifiers)
            })
            .map(|(action, _)| action.as_str())
    }
    pub fn viewport_action(&self, key: KeyEvent) -> Option<&'static str> {
        [
            "tui.altScreen.pageUp",
            "tui.altScreen.pageDown",
            "tui.altScreen.halfPageUp",
            "tui.altScreen.halfPageDown",
            "tui.altScreen.lineUp",
            "tui.altScreen.lineDown",
            "tui.altScreen.previousPrompt",
            "tui.altScreen.nextPrompt",
            "tui.altScreen.top",
            "tui.altScreen.bottom",
        ]
        .into_iter()
        .find(|action| self.matches(action, key))
    }

    pub fn interrupt_binding(
        &self,
        matches_dispatch: impl Fn(KeyEvent) -> bool,
    ) -> Option<KeyEvent> {
        self.matching_binding("app.interrupt", matches_dispatch)
    }

    pub fn matching_binding(
        &self,
        action: &str,
        matches_dispatch: impl Fn(KeyEvent) -> bool,
    ) -> Option<KeyEvent> {
        self.bindings
            .get(action)?
            .iter()
            .copied()
            .find(|key| matches_dispatch(*key))
    }

    pub fn first_binding(&self, action: &str) -> Option<KeyEvent> {
        self.bindings
            .get(action)
            .and_then(|keys| keys.first())
            .copied()
    }

    pub fn hint(&self, action: &str) -> String {
        binding_hint(self.first_binding(action))
    }
    pub fn describe(&self) -> String {
        let sections: &[(&str, &[(&str, &str)])] = &[
            (
                "Navigation",
                &[
                    ("tui.editor.cursorUp", "Move up / browse previous history"),
                    ("tui.editor.cursorDown", "Move down / browse next history"),
                    ("tui.editor.cursorLeft", "Move left"),
                    ("tui.editor.cursorRight", "Move right"),
                    ("tui.editor.cursorWordLeft", "Move back a word"),
                    ("tui.editor.cursorWordRight", "Move forward a word"),
                    ("tui.editor.cursorLineStart", "Start of line"),
                    ("tui.editor.cursorLineEnd", "End of line"),
                    ("tui.editor.jumpForward", "Jump forward to character"),
                    ("tui.editor.jumpBackward", "Jump backward to character"),
                    ("tui.editor.pageUp", "Move editor up a page"),
                    ("tui.editor.pageDown", "Move editor down a page"),
                    ("tui.editor.historyPrevious", "Previous history entry"),
                    ("tui.editor.historyNext", "Next history entry"),
                ],
            ),
            (
                "Editing",
                &[
                    ("tui.input.submit", "Send message"),
                    ("tui.input.newLine", "New line"),
                    ("tui.editor.deleteCharBackward", "Delete character backward"),
                    ("tui.editor.deleteCharForward", "Delete character forward"),
                    ("tui.editor.deleteWordBackward", "Delete word backward"),
                    ("tui.editor.deleteWordForward", "Delete word forward"),
                    ("tui.editor.deleteToLineStart", "Delete to start of line"),
                    ("tui.editor.deleteToLineEnd", "Delete to end of line"),
                    ("tui.editor.yank", "Paste last deleted text"),
                    ("tui.editor.yankPop", "Cycle deleted text"),
                    ("tui.editor.undo", "Undo"),
                    ("tui.input.tab", "Complete path or accept autocomplete"),
                ],
            ),
            (
                "Application",
                &[
                    ("app.interrupt", "Cancel or abort"),
                    ("app.clear", "Clear editor"),
                    ("app.exit", "Exit when editor is empty"),
                    ("app.suspend", "Suspend to background"),
                    ("app.thinking.cycle", "Cycle thinking level"),
                    ("app.thinking.save", "Save thinking level"),
                    ("app.model.cycleForward", "Cycle to next model"),
                    ("app.model.cycleBackward", "Cycle to previous model"),
                    ("app.model.select", "Open model selector"),
                    ("app.tools.expand", "Toggle tool output"),
                    ("app.thinking.toggle", "Toggle thinking blocks"),
                    ("app.editor.external", "Open external editor"),
                    (
                        "app.message.copy",
                        "Copy selection or last assistant message",
                    ),
                    ("app.message.followUp", "Queue follow-up message"),
                    ("app.message.dequeue", "Restore queued messages"),
                    ("app.clipboard.pasteImage", "Paste files, images, or text"),
                    ("app.session.new", "Start a new session"),
                    ("app.session.tree", "Open session tree"),
                    ("app.session.fork", "Fork current session"),
                    ("app.session.resume", "Resume a session"),
                ],
            ),
            (
                "Fullscreen",
                &[
                    ("tui.altScreen.pageUp", "Scroll up a page"),
                    ("tui.altScreen.pageDown", "Scroll down a page"),
                    ("tui.altScreen.previousPrompt", "Previous prompt"),
                    ("tui.altScreen.nextPrompt", "Next prompt"),
                    ("tui.altScreen.search", "Search transcript"),
                    ("tui.altScreen.top", "Scroll to top"),
                    ("tui.altScreen.bottom", "Scroll to bottom"),
                ],
            ),
        ];
        let mut lines = vec!["Keyboard Shortcuts".to_owned()];
        let mut included = std::collections::BTreeSet::new();
        for (heading, actions) in sections {
            lines.push(format!("\n{heading}"));
            for (action, description) in *actions {
                included.insert(*action);
                let keys = self.bindings.get(*action).map_or_else(
                    || "—".to_owned(),
                    |keys| {
                        if keys.is_empty() {
                            "—".to_owned()
                        } else {
                            keys.iter()
                                .map(|key| binding_hint(Some(*key)))
                                .collect::<Vec<_>>()
                                .join(", ")
                        }
                    },
                );
                lines.push(format!("{keys}  {description}"));
            }
        }
        let other: Vec<_> = self
            .bindings
            .iter()
            .filter(|(name, _)| !included.contains(name.as_str()))
            .collect();
        if !other.is_empty() {
            lines.push("\nOther bindings".into());
            for (name, keys) in other {
                let keys = if keys.is_empty() {
                    "—".to_owned()
                } else {
                    keys.iter()
                        .map(|key| binding_hint(Some(*key)))
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                lines.push(format!("{keys}  {name}"));
            }
        }
        lines.join("\n")
    }
}
pub(crate) fn binding_hint(key: Option<KeyEvent>) -> String {
    let Some(key) = key else {
        return "—".into();
    };
    let mut label = String::new();
    for (modifier, prefix) in [
        (KeyModifiers::CONTROL, "Ctrl+"),
        (KeyModifiers::ALT, "Alt+"),
        (KeyModifiers::SHIFT, "Shift+"),
        (KeyModifiers::SUPER, "Super+"),
    ] {
        if key.modifiers.contains(modifier) {
            label.push_str(prefix);
        }
    }
    match key.code {
        KeyCode::Char(' ') => label.push_str("Space"),
        KeyCode::Char(character) => label.push(character.to_ascii_uppercase()),
        KeyCode::Up => label.push('↑'),
        KeyCode::Down => label.push('↓'),
        KeyCode::Left => label.push('←'),
        KeyCode::Right => label.push('→'),
        code => label.push_str(&format!("{code:?}")),
    }
    label
}

pub(super) fn normalize(mut key: KeyEvent) -> KeyEvent {
    if key.code == KeyCode::BackTab {
        key.code = KeyCode::Tab;
        key.modifiers |= KeyModifiers::SHIFT;
    }
    if let KeyCode::Char(character) = key.code {
        key.code = KeyCode::Char(character.to_ascii_lowercase());
    }
    key
}

pub(super) fn parse(text: &str) -> Result<KeyEvent> {
    let lower = text.to_lowercase();
    let mut rest = lower.as_str();
    let mut modifiers = KeyModifiers::NONE;
    while let Some((prefix, suffix)) = rest.split_once('+') {
        let modifier = match prefix {
            "ctrl" => KeyModifiers::CONTROL,
            "alt" => KeyModifiers::ALT,
            "shift" => KeyModifiers::SHIFT,
            "super" => KeyModifiers::SUPER,
            _ => break,
        };
        modifiers |= modifier;
        rest = suffix;
    }
    let code = match rest {
        "escape" | "esc" => KeyCode::Esc,
        "enter" | "return" => KeyCode::Enter,
        "tab" => KeyCode::Tab,
        "space" => KeyCode::Char(' '),
        "backspace" => KeyCode::Backspace,
        "delete" => KeyCode::Delete,
        "insert" => KeyCode::Insert,
        "home" => KeyCode::Home,
        "end" => KeyCode::End,
        "clear" => KeyCode::Null,
        "pageup" => KeyCode::PageUp,
        "pagedown" => KeyCode::PageDown,
        "up" => KeyCode::Up,
        "down" => KeyCode::Down,
        "left" => KeyCode::Left,
        "right" => KeyCode::Right,
        _ if rest.starts_with('f') && rest.len() > 1 => KeyCode::F(
            rest[1..]
                .parse::<u8>()
                .ok()
                .filter(|n| (1..=12).contains(n))
                .ok_or_else(|| Error::Config(format!("invalid key {text:?}")))?,
        ),
        _ if rest.chars().count() == 1 => KeyCode::Char(rest.chars().next().unwrap()),
        _ => return Err(Error::Config(format!("invalid key {text:?}"))),
    };
    Ok(KeyEvent::new(code, modifiers))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn invalid_keybindings_warn_and_reload_recovers_with_bom() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("keybindings.json");
        for invalid in [r#"{"app.exit": ["ctrl+q"],}"#, "[]"] {
            std::fs::write(&path, invalid).unwrap();
            let (keys, warning) = Keys::load_from_path_with_warning(&path).unwrap();
            assert!(keys.matches("app.exit", parse("ctrl+d").unwrap()));
            assert!(!keys.matches("app.exit", parse("ctrl+q").unwrap()));
            assert!(warning.unwrap().contains(&path.display().to_string()));
        }
        std::fs::write(&path, r#"{"app.exit":"ctrl+q","app.clear":42}"#).unwrap();
        let (keys, warning) = Keys::load_from_path_with_warning(&path).unwrap();
        assert!(warning.is_none());
        assert!(keys.matches("app.exit", parse("ctrl+q").unwrap()));
        assert!(!keys.matches("app.exit", parse("ctrl+d").unwrap()));
        std::fs::write(&path, b"\xef\xbb\xbf{\"app.exit\":\"ctrl+q\"}").unwrap();
        let (keys, warning) = Keys::load_from_path_with_warning(&path).unwrap();
        assert!(warning.is_none());
        assert!(keys.matches("app.exit", parse("ctrl+q").unwrap()));
        assert!(!keys.matches("app.exit", parse("ctrl+d").unwrap()));
    }

    #[test]
    fn parses_combined_modifiers_and_literal_plus() {
        assert_eq!(
            parse("alt+ctrl+x").unwrap(),
            KeyEvent::new(
                KeyCode::Char('x'),
                KeyModifiers::ALT | KeyModifiers::CONTROL
            )
        );
        assert_eq!(parse("ctrl++").unwrap().code, KeyCode::Char('+'));
        assert!(parse("f99").is_err());
    }

    #[test]
    fn draft_shifted_character_deletion_respects_remaps() {
        use crate::ui::editor::Editor;

        for (key, action, cursor) in [
            ("shift+backspace", "tui.editor.deleteCharBackward", 2),
            ("shift+delete", "tui.editor.deleteCharForward", 1),
        ] {
            let mut keys = Keys::default();
            let event = parse(key).unwrap();
            let mut editor = Editor::default();
            editor.insert("ab");
            editor.cursor = cursor;
            assert_eq!(keys.action(event, false), Some(action));
            assert!(editor.action(keys.action(event, false).unwrap()));
            assert_eq!(editor.text, "a");

            keys.set_test_binding(action, "f4");
            assert_eq!(keys.action(event, false), None);
            assert_eq!(keys.action(parse("f4").unwrap(), false), Some(action));
        }
    }

    #[test]
    fn platform_defaults_match_windows_wsl_and_other_terminals() {
        for (windows, windows_keys, undo, search, suspend) in [
            (true, true, "ctrl+z", "ctrl+f", None),
            (false, true, "alt+z", "ctrl+f", Some("ctrl+z")),
            (false, false, "ctrl+-", "ctrl+shift+f", Some("ctrl+z")),
        ] {
            let keys = Keys {
                bindings: Keys::defaults_for(windows, windows_keys).unwrap(),
            };
            let paste_keys: &[&str] = match (windows, windows_keys) {
                (true, _) => &["alt+v"],
                (false, true) => &["alt+v", "ctrl+v"],
                (false, false) => &["ctrl+v"],
            };
            let expected: Vec<_> = paste_keys.iter().map(|key| parse(key).unwrap()).collect();
            assert_eq!(keys.bindings["app.clipboard.pasteImage"], expected);
            assert!(keys.matches("tui.editor.undo", parse(undo).unwrap()));
            assert!(keys.matches("tui.altScreen.search", parse(search).unwrap()));
            assert_eq!(
                keys.first_binding("app.suspend"),
                suspend.map(|key| parse(key).unwrap())
            );
            assert_eq!(
                keys.bindings["tui.altScreen.previousPrompt"].len(),
                if windows_keys { 1 } else { 2 }
            );
            assert_eq!(
                keys.bindings["tui.altScreen.nextPrompt"].len(),
                if windows_keys { 1 } else { 2 }
            );
        }
    }

    #[test]
    fn durable_agents_key_respects_user_bindings() {
        let default = parse("alt+a").unwrap();
        let mut durable = Keys::default();
        assert_eq!(durable.action(default, false), None);
        durable.enable_durable_agents_binding();
        assert_eq!(durable.action(default, false), Some("app.session.agents"));

        let mut overridden = Keys::default();
        overridden.set_test_binding("app.session.agents", "alt+h");
        overridden.enable_durable_agents_binding();
        assert!(!overridden.matches("app.session.agents", default));
        assert_eq!(
            overridden.action(parse("alt+h").unwrap(), false),
            Some("app.session.agents")
        );

        let mut disabled = Keys::default();
        disabled
            .bindings
            .insert("app.session.agents".into(), vec![]);
        disabled.enable_durable_agents_binding();
        assert_eq!(disabled.action(default, false), None);

        let mut occupied = Keys::default();
        occupied.set_test_binding("app.session.tree", "alt+a");
        occupied.enable_durable_agents_binding();
        assert_eq!(occupied.action(default, false), Some("app.session.tree"));
    }

    #[test]
    fn interrupt_binding_skips_keys_claimed_by_other_actions() {
        let mut keys = Keys::default();
        let shadowed = parse("ctrl+g").unwrap();
        let available = parse("f8").unwrap();
        keys.bindings
            .insert("app.interrupt".into(), vec![shadowed, available]);
        let binding = |keys: &Keys| {
            keys.interrupt_binding(|key| keys.action(key, true) == Some("app.interrupt"))
        };
        assert_eq!(keys.action(shadowed, true), Some("app.editor.external"));
        assert_eq!(binding(&keys), Some(available));

        keys.bindings.insert("app.interrupt".into(), vec![shadowed]);
        assert_eq!(binding(&keys), None);
    }

    #[test]
    fn hotkeys_show_readable_effective_bindings_and_unbound_actions() {
        let mut keys = Keys::default();
        keys.bindings.insert(
            "app.model.select".into(),
            vec![parse("alt+m").unwrap(), parse("ctrl+l").unwrap()],
        );
        keys.bindings.insert("app.message.copy".into(), Vec::new());
        let text = keys.describe();
        assert!(text.contains("Alt+M, Ctrl+L  Open model selector"));
        assert!(text.contains("—  Copy selection or last assistant message"));
        assert!(text.contains("Shift+Enter, Ctrl+J  New line"));
        assert!(text.contains("Ctrl+T  app.tree.filter.noTools"));
        assert!(!text.contains("KeyEvent"));
    }
}

#[cfg(test)]
mod session_tests {
    use super::*;
    #[test]
    fn session_bindings_remain_local_to_the_picker() {
        let keys = Keys {
            bindings: [
                ("app.session.delete".into(), vec![parse("ctrl+d").unwrap()]),
                ("app.exit".into(), vec![parse("ctrl+d").unwrap()]),
                (
                    "tui.editor.deleteCharForward".into(),
                    vec![parse("ctrl+d").unwrap()],
                ),
            ]
            .into(),
        };
        let key = parse("ctrl+d").unwrap();
        assert!(keys.matches("app.session.delete", key));
        assert_eq!(keys.action(key, true), Some("app.exit"));
        assert_eq!(
            keys.action(key, false),
            Some("tui.editor.deleteCharForward")
        );
    }
}

#[cfg(test)]
impl Default for Keys {
    fn default() -> Self {
        Self {
            bindings: Self::defaults().expect("valid built-in keybindings"),
        }
    }
}
