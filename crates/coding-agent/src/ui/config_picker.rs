//! Terminal view for the standalone package resource picker.
use std::io::{self, Write};
use std::time::{Duration, Instant};

use crossterm::cursor::{Hide, MoveTo, Show};
use crossterm::event::{
    DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEventKind, KeyModifiers,
};
use crossterm::style::ResetColor;
use crossterm::terminal::{self, Clear, ClearType, EnterAlternateScreen, LeaveAlternateScreen};
use crossterm::{execute, queue};
use pi_rs::{CancellationToken, Error, Result};

use super::cell_width::text_width;
use super::color::ColorMode;
use super::editor::Editor;
use super::input::{InputEvent, Reader};
use super::keys::Keys;
use super::picker::{InputText, clip_completion, edit_input};
use super::render::{Line, Span, clean};
use super::theme::{Theme, ThemeWatcher};
use crate::config::Settings;
use crate::packages::package_config::{Item, Override, Scope};
use crate::resource_paths;

// Full layout includes the scroll indicator and a row for save errors.
const FULL_CHROME_ROWS: usize = 12;
const FULL_SEARCH_ROW: u16 = 6;
const COMPACT_WIDTH: usize = 48;
const RESOURCE_LABEL_COLUMN: usize = 10;

#[derive(Clone, Copy)]
enum Row {
    Package(usize),
    Kind(usize),
    Resource(usize),
}

struct Picker {
    items: Vec<Item>,
    rows: Vec<Row>,
    selected: usize,
    search: Editor,
    scope: Scope,
    feedback: Option<String>,
}

impl Picker {
    fn new(items: Vec<Item>, scope: Scope) -> Self {
        let mut picker = Self {
            items,
            rows: Vec::new(),
            selected: 0,
            search: Editor::default(),
            scope,
            feedback: None,
        };
        picker.filter();
        picker
    }

    fn filter(&mut self) {
        self.feedback = None;
        self.rows.clear();
        let query = self.search.text.to_lowercase();
        let mut previous: Option<&Item> = None;
        for (index, item) in self.items.iter().enumerate() {
            if !query.trim().is_empty()
                && !item.name.to_lowercase().contains(&query)
                && !item.group.to_lowercase().contains(&query)
                && !item.kind.label().to_lowercase().contains(&query)
                && !item.path.to_string_lossy().to_lowercase().contains(&query)
            {
                continue;
            }
            if previous.is_none_or(|prior| prior.group != item.group) {
                self.rows.push(Row::Package(index));
            }
            if previous.is_none_or(|prior| prior.group != item.group || prior.kind != item.kind) {
                self.rows.push(Row::Kind(index));
            }
            self.rows.push(Row::Resource(index));
            previous = Some(item);
        }
        self.selected = self.rows.iter().position(is_resource).unwrap_or(0);
    }

    fn selected_item(&self) -> Option<&Item> {
        match self.rows.get(self.selected) {
            Some(Row::Resource(index)) => self.items.get(*index),
            _ => None,
        }
    }

    fn move_selection(&mut self, down: bool, page: Option<usize>) {
        if self.rows.is_empty() {
            return;
        }
        let after = self.selected + 1;
        let next_resource = || {
            self.rows[after..]
                .iter()
                .position(is_resource)
                .map(|index| after + index)
        };
        let previous_resource = || self.rows[..self.selected].iter().rposition(is_resource);
        let next = match (down, page) {
            (true, None) => next_resource(),
            (false, None) => previous_resource(),
            (true, Some(step)) => {
                let end = self.selected.saturating_add(step).saturating_add(1).min(self.rows.len());
                self.rows[after..end]
                    .iter()
                    .rposition(is_resource)
                    .map(|index| after + index)
                    .or_else(next_resource)
            }
            (false, Some(step)) => {
                let start = self.selected.saturating_sub(step);
                self.rows[start..self.selected]
                    .iter()
                    .position(is_resource)
                    .map(|index| start + index)
                    .or_else(previous_resource)
            }
        };
        if let Some(next) = next {
            self.selected = next;
            self.feedback = None;
        }
    }

    fn selection_is_distinct(&self, item: &Item, width: usize) -> bool {
        let label_width = width.saturating_sub(RESOURCE_LABEL_COLUMN);
        let label = clip_completion(&resource_label(item, true), label_width);
        !label.trim().is_empty() && self.rows.iter().enumerate().all(|(row_index, row)| {
            match row {
                Row::Resource(index) if row_index != self.selected => {
                    clip_completion(&resource_label(&self.items[*index], true), label_width).trim_end()
                            != label.trim_end()
                }
                _ => true,
            }
        })
    }

    fn apply(&mut self, scope: Scope, result: Result<Vec<Item>>) {
        match result {
            Ok(items) => {
                let selected = if self.scope == scope {
                    self.selected_item().and_then(|previous| {
                        let path_key = resource_paths::path_key(&previous.path);
                        items.iter().position(|item| {
                            item.kind == previous.kind
                                && resource_paths::path_key(&item.path) == path_key
                        })
                    })
                } else {
                    None
                };
                self.scope = scope;
                self.items = items;
                self.filter();
                if let Some(selected) = selected
                    && let Some(row) = self
                        .rows
                        .iter()
                        .position(|row| matches!(row, Row::Resource(index) if *index == selected))
                {
                    self.selected = row;
                }
            }
            Err(error) => self.feedback = Some(error.to_string()),
        }
    }

    fn render(
        &self,
        width: usize,
        layout: Layout,
        appearance: &Appearance<'_>,
    ) -> (Vec<Line>, Option<(u16, usize)>) {
        let theme = &appearance.theme;
        if !layout.can_show_resource(width) {
            return (
                vec![Line::themed("Terminal too small", theme, "muted")],
                None,
            );
        }
        let scope = if self.scope == Scope::Project {
            "Project"
        } else {
            "Global"
        };
        let prefix = match (layout.compact, self.scope) {
            (true, Scope::Project) => "Project > ",
            (true, Scope::User) => "Global > ",
            (false, _) => "> ",
        };
        let (query, cursor) = InputText::new(&self.search).window(prefix, width);
        let mut search = Line::themed(&query, theme, "text");
        if !appearance.settings.show_hardware_cursor()
            && let Some(column) = cursor
        {
            search.mark_cursor(column);
        }
        let mut feedback = self.feedback.as_ref().map(|feedback| {
            let message = clean(feedback).replace('\n', " ");
            let message = if layout.compact && layout.height == 2 {
                format!("{scope} · {message}")
            } else {
                message
            };
            Line::themed(&message, theme, "error")
        });
        let mut cursor = cursor.map(|column| (layout.search_row(), column));
        let mut lines = if layout.compact {
            if layout.height == 2
                && let Some(error) = feedback.take()
            {
                cursor = None;
                vec![error]
            } else {
                vec![search]
            }
        } else {
            self.header(width, appearance, search)
        };

        let visible = layout.page_size();
        let start = self
            .selected
            .saturating_sub(visible / 2)
            .min(self.rows.len().saturating_sub(visible));
        if self.rows.is_empty() {
            lines.push(Line::themed("  No resources found", theme, "muted"));
        }
        for (offset, row) in self.rows[start..].iter().take(visible).enumerate() {
            lines.push(self.render_row(*row, start + offset == self.selected, layout.compact, theme));
        }
        if !layout.compact && (start > 0 || start + visible < self.rows.len()) {
            let index = self.rows[..self.selected]
                .iter()
                .filter(|row| is_resource(row))
                .count()
                + 1;
            let total = self.rows.iter().filter(|row| is_resource(row)).count();
            lines.push(Line::themed(&format!("  ({index}/{total})"), theme, "dim"));
        }
        if let Some(feedback) = feedback
            && layout.height > 2
        {
            lines.push(feedback);
        }
        if !layout.compact {
            lines.push(Line::default());
            lines.push(Line::themed(&"─".repeat(width), theme, "border"));
        }
        (lines, cursor)
    }

    fn header(&self, width: usize, appearance: &Appearance<'_>, search: Line) -> Vec<Line> {
        let theme = &appearance.theme;
        let project = self.scope == Scope::Project;
        let border = Line::themed(&"─".repeat(width), theme, "border");
        let mut title = Line::themed(
            if project {
                "Project Local Resources"
            } else {
                "Global Resources"
            },
            theme,
            "text",
        );
        title.spans[0].bold = true;
        let mut hint = Vec::new();
        if appearance.project_available {
            hint.extend([
                Span::themed(appearance.keys.hint("tui.input.tab"), theme, "dim"),
                Span::themed(" switch mode · ", theme, "muted"),
            ]);
        }
        hint.extend([
            Span::themed("space", theme, "dim"),
            Span::themed(
                if project {
                    " cycle inherit/+/- · "
                } else {
                    " toggle · "
                },
                theme,
                "muted",
            ),
            Span::themed(appearance.keys.hint("tui.select.cancel"), theme, "dim"),
            Span::themed(" close", theme, "muted"),
        ]);
        let hint_width: usize = hint.iter().map(|span| text_width(&span.text)).sum();
        let gap = width
            .saturating_sub(text_width(&title.spans[0].text) + hint_width)
            .max(1);
        title
            .spans
            .push(Span::themed(" ".repeat(gap), theme, "text"));
        title.spans.extend(hint);
        let settings = if project {
            ".pi/settings.json · inherited global resources are dimmed".to_owned()
        } else {
            crate::config::agent_dir()
                .join("settings.json")
                .display()
                .to_string()
        };
        vec![
            Line::default(),
            border,
            Line::default(),
            title,
            Line::themed(&clean(&settings).replace('\n', " "), theme, "muted"),
            Line::default(),
            search,
            Line::default(),
        ]
    }

    fn render_row(&self, row: Row, selected: bool, compact: bool, theme: &Theme) -> Line {
        match row {
            Row::Package(index) => {
                let item = &self.items[index];
                let suffix = if item.inherited {
                    " · inherited global"
                } else {
                    ""
                };
                let label = clean(&item.group).replace('\n', " ");
                let mut line = Line::themed(
                    &format!("  {label}{suffix}"),
                    theme,
                    if item.inherited { "dim" } else { "accent" },
                );
                line.spans[0].bold = true;
                line
            }
            Row::Kind(index) => {
                let item = &self.items[index];
                Line::themed(
                    &format!("    {}", item.kind.label()),
                    theme,
                    if item.inherited { "dim" } else { "muted" },
                )
            }
            Row::Resource(index) => {
                let item = &self.items[index];
                let (checkbox, role, suffix) = match item.project_override {
                    Override::Load => ("[+]", "success", "  project load"),
                    Override::Unload => ("[-]", "warning", "  project unload"),
                    Override::Inherit if item.project_filtered => (
                        if item.enabled { "[x]" } else { "[ ]" },
                        "dim",
                        "  project filter",
                    ),
                    Override::Inherit if item.inherited => (
                        if item.enabled { "[x]" } else { "[ ]" },
                        "dim",
                        "  inherited global",
                    ),
                    Override::Inherit if item.enabled => (
                        "[x]",
                        if self.scope == Scope::Project {
                            "dim"
                        } else {
                            "success"
                        },
                        "",
                    ),
                    Override::Inherit => ("[ ]", "dim", ""),
                };
                let dimmed = item.inherited
                    && !item.project_filtered
                    && item.project_override == Override::Inherit;
                let mut name = Span::themed(
                    format!(" {}", resource_label(item, compact || selected)),
                    theme,
                    if dimmed { "dim" } else { "text" },
                );
                name.bold = selected && !dimmed;
                Line {
                    spans: vec![
                        Span::themed(if selected { ">     " } else { "      " }, theme, "text"),
                        Span::themed(checkbox, theme, role),
                        name,
                        Span::themed(suffix, theme, if dimmed { "dim" } else { "muted" }),
                    ],
                    ..Line::default()
                }
            }
        }
    }
}

fn resource_label(item: &Item, with_context: bool) -> String {
    if with_context {
        clean(&format!(
            "{} · {} · {} · {}",
            item.name,
            item.group,
            item.kind.label(),
            item.path.display(),
        )).replace('\n', " ")
    } else {
        clean(&item.name).replace('\n', " ")
    }
}

fn is_resource(row: &Row) -> bool {
    matches!(row, Row::Resource(_))
}

struct Layout {
    height: usize,
    compact: bool,
}

impl Layout {
    fn new(width: u16, height: u16) -> Self {
        Self {
            height: usize::from(height),
            compact: usize::from(height) <= FULL_CHROME_ROWS || usize::from(width) < COMPACT_WIDTH,
        }
    }

    fn page_size(&self) -> usize {
        let chrome = if self.compact { 2 } else { FULL_CHROME_ROWS };
        self.height.saturating_sub(chrome).max(1)
    }

    fn search_row(&self) -> u16 {
        if self.compact { 0 } else { FULL_SEARCH_ROW }
    }

    fn can_show_resource(&self, width: usize) -> bool {
        // Six columns of indent, three for the checkbox, one separator and
        // room for the first character of the name, including wide characters.
        self.height >= 2 && width >= RESOURCE_LABEL_COLUMN + 2
    }
}

struct Terminal;
impl Drop for Terminal {
    fn drop(&mut self) {
        let _ = execute!(
            io::stdout(),
            ResetColor,
            Show,
            DisableBracketedPaste,
            LeaveAlternateScreen
        );
        let _ = terminal::disable_raw_mode();
    }
}

pub(crate) struct Appearance<'a> {
    pub(crate) project_available: bool,
    pub(crate) settings: &'a Settings,
    pub(crate) keys: &'a Keys,
    pub(crate) theme: Theme,
}

pub(crate) fn run(
    items: Vec<Item>,
    scope: Scope,
    mut appearance: Appearance<'_>,
    cancel: &CancellationToken,
    mut update: impl FnMut(Scope, Option<&Item>) -> Result<Vec<Item>>,
) -> Result<()> {
    terminal::enable_raw_mode()?;
    let _terminal = Terminal;
    let mut output = io::stdout();
    execute!(output, EnterAlternateScreen, EnableBracketedPaste, Hide)?;
    let mut input = Reader::new_for_handoff()?;
    let color_mode = ColorMode::resolve(appearance.settings.terminal_true_color());
    let keys = appearance.keys;
    let mut theme_watch = ThemeWatcher::new(&appearance.theme);
    let theme_interval = Duration::from_millis(500);
    let mut next_theme_poll = Instant::now() + theme_interval;
    let mut picker = Picker::new(items, scope);
    let mut dirty = true;
    let mut visible = 1;
    let mut rendered_size = None;
    loop {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let now = Instant::now();
        if now >= next_theme_poll {
            next_theme_poll = now + theme_interval;
            dirty |= theme_watch.poll(&mut appearance.theme).unwrap_or(false);
        }
        if dirty {
            let (width, height) = terminal::size().unwrap_or((80, 24));
            let layout = Layout::new(width, height);
            visible = layout.page_size();
            rendered_size = layout
                .can_show_resource(usize::from(width))
                .then_some((width, height));
            let (lines, cursor) = picker.render(usize::from(width), layout, &appearance);
            queue!(output, Hide, MoveTo(0, 0), Clear(ClearType::All))?;
            for (index, line) in lines.iter().take(usize::from(height)).enumerate() {
                queue!(output, MoveTo(0, index as u16))?;
                line.draw(&mut output, usize::from(width), color_mode)?;
            }
            if appearance.settings.show_hardware_cursor()
                && let Some((row, column)) = cursor
            {
                queue!(output, MoveTo(column as u16, row), Show)?;
            }
            output.flush()?;
            dirty = false;
        }
        match input.next(Duration::from_millis(40))? {
            Some(InputEvent::Event(Event::Resize(..))) => dirty = true,
            Some(InputEvent::Event(Event::Paste(text))) => {
                let old = picker.search.text.clone();
                picker.search.insert_settings_search(&text);
                if picker.search.text != old {
                    picker.filter();
                }
                dirty = true;
            }
            Some(InputEvent::Event(Event::Key(key))) if key.kind != KeyEventKind::Release => {
                let scope = picker.scope;
                if keys.matches("tui.select.cancel", key)
                    || (key.code == KeyCode::Char('c') && key.modifiers == KeyModifiers::CONTROL)
                {
                    return Ok(());
                }
                if keys.matches("tui.select.up", key) {
                    picker.move_selection(false, None);
                } else if keys.matches("tui.select.down", key) {
                    picker.move_selection(true, None);
                } else if keys.matches("tui.select.pageUp", key) {
                    picker.move_selection(false, Some(visible));
                } else if keys.matches("tui.select.pageDown", key) {
                    picker.move_selection(true, Some(visible));
                } else if keys.matches("tui.input.tab", key) {
                    if appearance.project_available {
                        let next = if scope == Scope::Project {
                            Scope::User
                        } else {
                            Scope::Project
                        };
                        picker.apply(next, update(next, None));
                    }
                } else if keys.matches("tui.select.confirm", key)
                    || (key.code == KeyCode::Char(' ') && key.modifiers.is_empty())
                {
                    let (width, height) = terminal::size().unwrap_or((80, 24));
                    if rendered_size == Some((width, height))
                        && let Some(item) = picker.selected_item()
                    {
                        if !picker.selection_is_distinct(item, usize::from(width)) {
                            picker.feedback = Some("Resize or filter to identify the resource".into());
                        } else {
                            let result = update(scope, Some(item));
                            picker.apply(scope, result);
                        }
                    }
                } else {
                    let old = picker.search.text.clone();
                    edit_input(&mut picker.search, key, keys);
                    if picker.search.text != old {
                        picker.filter();
                    }
                }
                dirty = true;
            }
            _ => {}
        }
    }
}
