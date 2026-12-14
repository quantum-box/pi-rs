use std::{iter::Peekable, ops::Range};

use super::{Line, MarkdownOptions, Theme};

const MAX_SOURCE_BYTES: usize = 16 * 1024;
const MAX_BLOCK_BYTES: usize = 160;
const MAX_BLOCKS: usize = 192;
const MAX_BLOCK_ROWS: usize = 12;

#[derive(Default)]
pub(crate) struct StreamingMarkdownCache {
    retained: Option<Retained>,
    #[cfg(test)]
    pub(crate) hits: usize,
}

struct Retained {
    raw: String,
    normalized: Option<String>,
    layout: Layout,
    blocks: Vec<Block>,
}

struct Layout {
    theme: Theme,
    width: usize,
    mermaid: crate::ui::mermaid::Mermaid,
    hyperlinks: bool,
    show_link_urls: bool,
    preserve_source: bool,
    code_block_indent: String,
    terminal_block: bool,
}

impl Layout {
    fn matches(&self, theme: &Theme, width: usize, markdown: MarkdownOptions<'_>) -> bool {
        self.width == width
            && self.theme == *theme
            && self.mermaid == markdown.mermaid
            && self.hyperlinks == markdown.hyperlinks
            && self.show_link_urls == markdown.show_link_urls
            && self.preserve_source == markdown.preserve_source
            && self.code_block_indent == markdown.code_block_indent
            && self.terminal_block == markdown.terminal_block
    }
}

struct Block {
    range: Range<usize>,
    lines: Vec<Line>,
}

impl StreamingMarkdownCache {
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    #[cfg(test)]
    pub(crate) fn retained_blocks(&self) -> usize {
        self.retained.as_ref().map_or(0, |state| state.blocks.len())
    }

    pub(super) fn begin<'a>(
        &'a mut self,
        raw: &'a str,
        (text, parsed, reference_source): (&'a str, &str, &str),
        theme: &'a Theme,
        width: usize,
        markdown: MarkdownOptions<'a>,
    ) -> Option<Frame<'a>> {
        // Invalidate up front. Inventory or rendering can still fall back.
        let previous = self.retained.take();
        #[cfg(test)]
        {
            self.hits = 0;
        }
        if raw.len() > MAX_SOURCE_BYTES
            || text.len() > MAX_SOURCE_BYTES
            || text != parsed
            || text != reference_source
            || markdown.code_block_indent.len() > MAX_BLOCK_BYTES
            || crate::ui::strike::frame_expired()
        {
            return None;
        }

        let previous = previous.filter(|previous| {
            let normalized = previous.normalized.as_deref().unwrap_or(&previous.raw);
            let unchanged = raw == previous.raw && text == normalized;
            let appended = raw.len() > previous.raw.len()
                && raw.starts_with(&previous.raw)
                && text.len() > normalized.len()
                && text.starts_with(normalized);
            (unchanged || appended) && previous.layout.matches(theme, width, markdown)
        });
        let (layout, previous) = if let Some(previous) = previous {
            (previous.layout, previous.blocks)
        } else {
            if !theme.can_retain_markdown_style() {
                return None;
            }
            (
                Layout {
                    theme: theme.clone(),
                    width,
                    mermaid: markdown.mermaid,
                    hyperlinks: markdown.hyperlinks,
                    show_link_urls: markdown.show_link_urls,
                    preserve_source: markdown.preserve_source,
                    code_block_indent: markdown.code_block_indent.to_owned(),
                    terminal_block: markdown.terminal_block,
                },
                Vec::new(),
            )
        };
        let blocks = Vec::with_capacity(previous.len());
        Some(Frame {
            cache: self,
            raw,
            text,
            layout,
            previous: previous.into_iter().peekable(),
            blocks,
        })
    }
}

pub(super) struct Frame<'a> {
    cache: &'a mut StreamingMarkdownCache,
    raw: &'a str,
    text: &'a str,
    layout: Layout,
    previous: Peekable<std::vec::IntoIter<Block>>,
    blocks: Vec<Block>,
}

impl Frame<'_> {
    pub(super) fn candidate(&self, range: &Range<usize>) -> bool {
        if range.len() > MAX_BLOCK_BYTES
            || range.start != 0 && self.text.as_bytes()[range.start - 1] != b'\n'
        {
            return false;
        }
        // Restrict reuse to a single unindented line of text and emphasis.
        // Its mask contains no other syntax, and the rest of the frame only
        // supplies offsets, references and neighboring spacing.
        let body = self.text[range.clone()].trim_end_matches('\n').as_bytes();
        body.first().is_some_and(u8::is_ascii_alphanumeric)
            && body
                .last()
                .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'*')
            && body
                .iter()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(*byte, b' ' | b'*'))
    }

    pub(super) fn block(
        &mut self,
        range: Range<usize>,
        render: impl FnOnce() -> Vec<Line>,
    ) -> Vec<Line> {
        while self
            .previous
            .peek()
            .is_some_and(|block| block.range.start < range.start)
        {
            self.previous.next();
        }
        if self
            .previous
            .peek()
            .is_some_and(|block| block.range == range)
        {
            let block = self.previous.next().expect("peeked block");
            let lines = block.lines.clone();
            self.blocks.push(block);
            #[cfg(test)]
            {
                self.cache.hits += 1;
            }
            return lines;
        }
        let lines = render();
        if self.blocks.len() < MAX_BLOCKS && lines.len() <= MAX_BLOCK_ROWS {
            self.blocks.push(Block {
                range,
                lines: lines.clone(),
            });
        }
        lines
    }

    pub(super) fn finish(self) {
        if !self.blocks.is_empty() && !crate::ui::strike::frame_expired() {
            self.cache.retained = Some(Retained {
                raw: self.raw.to_owned(),
                normalized: (self.raw != self.text).then(|| self.text.to_owned()),
                layout: self.layout,
                blocks: self.blocks,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Entry, TranscriptMarkdown, TranscriptOptions};
    use super::*;
    use crate::ui::color::ColorMode;

    const BASE: &str = "First *stable* paragraph\n\n\nSecond **stable** paragraph\n\n\nTail";

    fn theme() -> Theme {
        Theme::parse(include_str!("../../../assets/themes/dark.json"), None).unwrap()
    }

    fn check(
        entry: Entry,
        theme: &Theme,
        width: usize,
        show_thinking: bool,
        options: TranscriptOptions<'_>,
        cache: &mut StreamingMarkdownCache,
    ) {
        let baseline = entry.render(theme, width, false, show_thinking, options);
        let rendered = entry.render_streaming(theme, width, show_thinking, options, cache);
        assert_eq!(baseline.len(), rendered.len());
        for (original, live) in baseline.iter().zip(&rendered) {
            assert_eq!(original.spans, live.spans);
            assert_eq!(original.background, live.background);
            assert!(original.image.is_none() && live.image.is_none());
            let mut original_ansi = Vec::new();
            let mut live_ansi = Vec::new();
            original
                .draw(&mut original_ansi, width, ColorMode::TrueColor)
                .unwrap();
            live.draw(&mut live_ansi, width, ColorMode::TrueColor)
                .unwrap();
            assert_eq!(original_ansi, live_ansi);
        }
    }

    #[test]
    fn streaming_markdown_reuses_only_completed_paragraphs_on_appends_and_redraws() {
        let theme = theme();
        for thinking in [false, true] {
            let mut cache = StreamingMarkdownCache::default();
            let render = |source: &str, visible, cache: &mut StreamingMarkdownCache| {
                let entry = if thinking {
                    Entry::Thinking {
                        text: source.into(),
                        expanded: None,
                    }
                } else {
                    Entry::Assistant(source.into())
                };
                check(
                    entry,
                    &theme,
                    48,
                    visible,
                    TranscriptOptions::default(),
                    cache,
                );
            };
            render(BASE, true, &mut cache);
            assert_eq!(cache.retained_blocks(), 2);
            let partial = format!("{BASE} *emphasis");
            render(&partial, true, &mut cache);
            assert_eq!(cache.hits, 2);
            assert_eq!(cache.retained_blocks(), 2);
            let closed = format!("{partial}*");
            render(&closed, true, &mut cache);
            assert_eq!(cache.hits, 2);
            render(&closed, true, &mut cache);
            assert_eq!(cache.hits, 2);
            assert_eq!(cache.retained_blocks(), 2);
            let continued = format!("{closed} continued");
            render(&continued, true, &mut cache);
            assert_eq!(cache.hits, 2);
            if thinking {
                render(&continued, false, &mut cache);
                assert_eq!(cache.retained_blocks(), 0);
                render(&continued, true, &mut cache);
                assert_eq!(cache.hits, 0);
            }
        }
    }

    #[test]
    fn streaming_markdown_invalidates_on_source_layout_and_transform_changes() {
        let mut cache = StreamingMarkdownCache::default();
        let theme = theme();
        let light = Theme::parse(include_str!("../../../assets/themes/light.json"), None).unwrap();
        let options = TranscriptOptions {
            hyperlinks: true,
            ..Default::default()
        };
        let raw = format!("{}\r", BASE.replace('\n', "\r\n"));
        let render =
            |raw: &str, theme: &Theme, width, options, cache: &mut StreamingMarkdownCache| {
                check(
                    Entry::Assistant(raw.into()),
                    theme,
                    width,
                    true,
                    options,
                    cache,
                );
            };
        render(&raw, &theme, 80, options, &mut cache);
        render(&raw, &theme, 80, options, &mut cache);
        assert_eq!(cache.hits, 2);
        let same_normalized = format!("{raw}\n");
        render(&same_normalized, &theme, 80, options, &mut cache);
        assert_eq!(cache.hits, 0);
        let append = format!("{same_normalized}continues");
        render(&append, &theme, 80, options, &mut cache);
        assert_eq!(cache.hits, 2);
        let replaced = format!("{} further", append.replace("\r\n", "\n"));
        render(&replaced, &theme, 80, options, &mut cache);
        assert_eq!(cache.hits, 0);
        let narrower = format!("{replaced} narrower");
        render(&narrower, &theme, 40, options, &mut cache);
        assert_eq!(cache.hits, 0);
        let themed = format!("{narrower} theme");
        render(&themed, &light, 40, options, &mut cache);
        assert_eq!(cache.hits, 0);
        let without_links = TranscriptOptions {
            hyperlinks: false,
            ..options
        };
        let toggled = format!("{themed} links");
        render(&toggled, &light, 40, without_links, &mut cache);
        assert_eq!(cache.hits, 0);
        let transformed = TranscriptMarkdown {
            rendering: Some((40, Some(format!("{BASE} transformed")))),
            ..format!("{toggled} changed").into()
        };
        check(
            Entry::Assistant(transformed),
            &light,
            40,
            true,
            without_links,
            &mut cache,
        );
        assert_eq!(cache.retained_blocks(), 0);
    }

    #[test]
    fn streaming_markdown_preserves_references_setext_and_other_block_output() {
        let theme = theme();
        let options = TranscriptOptions {
            hyperlinks: true,
            ..Default::default()
        };
        let cases = [
            (
                "[guide][doc]\n\n\nTail\n\n\n",
                "[doc]: https://example.test \"Guide\"",
            ),
            ("Tail", "[^note]\n\n\n[^note]: footnote"),
            ("Tail heading", "\n-----\n\n\nAfter"),
            ("Tail", "\n\n\n- item\n\n- another\n\n> quote\n\nAfter"),
            ("Tail", "\n\n\n$$\nx^2 + y^2\n$$\n\nAfter"),
            (
                "Tail",
                "\n\n\n````rs info\n\x1b[31mcode\x1b[0m\n````\n\nAfter",
            ),
        ];
        for (tail, suffix) in cases {
            let mut cache = StreamingMarkdownCache::default();
            let prefix = format!("{}{}", BASE.strip_suffix("Tail").unwrap(), tail);
            check(
                Entry::Assistant(prefix.clone().into()),
                &theme,
                80,
                true,
                options,
                &mut cache,
            );
            assert_eq!(cache.retained_blocks(), 2);
            for end in suffix
                .char_indices()
                .skip(1)
                .map(|(at, _)| at)
                .chain(std::iter::once(suffix.len()))
            {
                let source = format!("{prefix}{}", &suffix[..end]);
                check(
                    Entry::Assistant(source.into()),
                    &theme,
                    80,
                    true,
                    options,
                    &mut cache,
                );
            }
            if suffix.starts_with("[doc]") || suffix.starts_with("[^note]") || suffix.contains("$$")
            {
                assert_eq!(cache.hits, 0);
                assert_eq!(cache.retained_blocks(), 0);
                check(
                    Entry::Assistant(format!("{prefix}{suffix}").into()),
                    &theme,
                    80,
                    true,
                    options,
                    &mut cache,
                );
                assert_eq!(cache.hits, 0);
                assert_eq!(cache.retained_blocks(), 0);
            }
        }
    }

    #[test]
    fn streaming_markdown_empty_redraw_clears_the_cache() {
        let theme = theme();
        let options = TranscriptOptions::default();
        let mut cache = StreamingMarkdownCache::default();
        for text in [BASE, BASE, " \t\r\n "] {
            check(
                Entry::Assistant(text.into()),
                &theme,
                80,
                true,
                options,
                &mut cache,
            );
        }
        assert_eq!(cache.hits, 0);
        assert_eq!(cache.retained_blocks(), 0);
        check(
            Entry::Assistant(format!("{BASE} again").into()),
            &theme,
            80,
            true,
            options,
            &mut cache,
        );
        assert_eq!(cache.hits, 0);
        assert_eq!(cache.retained_blocks(), 2);
    }

    #[test]
    fn streaming_markdown_drops_rows_on_fallback_and_recovers_on_later_append() {
        let theme = theme();
        let options = TranscriptOptions::default();
        let mut cache = StreamingMarkdownCache::default();
        let source = format!("{BASE} ~~fallback~~");
        let render = |source: &str, cache: &mut StreamingMarkdownCache| {
            check(
                Entry::Assistant(source.into()),
                &theme,
                80,
                true,
                options,
                cache,
            );
        };
        render(&source, &mut cache);
        assert_eq!(cache.retained_blocks(), 2);
        render(&source, &mut cache);
        assert_eq!(cache.hits, 2);
        {
            let _budget = crate::ui::strike::expired_frame_budget();
            render(&source, &mut cache);
            assert_eq!(cache.hits, 0);
            assert_eq!(cache.retained_blocks(), 0);
        }
        render(&source, &mut cache);
        assert_eq!(cache.hits, 0);
        assert_eq!(cache.retained_blocks(), 2);
        render(&source, &mut cache);
        assert_eq!(cache.hits, 2);
        render(&format!("{source} again"), &mut cache);
        assert_eq!(cache.hits, 2);
    }
}
