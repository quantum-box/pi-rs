//! Terminal cell widths for the native TUI.
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

fn is_regional_indicator(ch: char) -> bool {
    matches!(ch, '\u{1f1e6}'..='\u{1f1ff}')
}

pub(crate) fn grapheme_width(grapheme: &str) -> usize {
    // A flag may arrive one indicator at a time. Pi reserves two cells for
    // regional-indicator graphemes, including a base with combining marks.
    if grapheme.starts_with(is_regional_indicator) {
        2
    } else {
        grapheme.width()
    }
}

pub(crate) fn text_width(text: &str) -> usize {
    let width = text.width();
    if text.is_ascii() || !text.contains(is_regional_indicator) {
        return width;
    }
    // Keep contextual widths outside regional-indicator clusters.
    let mut width = width;
    for glyph in text
        .graphemes(true)
        .filter(|glyph| glyph.starts_with(is_regional_indicator))
    {
        width = width.saturating_sub(glyph.width()) + grapheme_width(glyph);
    }
    width
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regional_indicator_review_combining_mark() {
        let glyph = "🇯\u{301}";
        assert_eq!(glyph.graphemes(true).count(), 1);
        assert_eq!(grapheme_width(glyph), 2);
        assert_eq!(text_width(&format!("A{glyph}B")), 4);
        assert_eq!(text_width("🇯🇵"), 2);
        assert_eq!(grapheme_width("e\u{301}"), 1);
    }

    #[test]
    fn regional_indicator_width_matches_pi_and_preserves_other_widths() {
        assert_eq!(grapheme_width("🇯"), 2);
        assert_eq!(text_width("A🇯B"), 4);
        assert_eq!(text_width("🇯🇵🇺"), 4);
        assert_eq!(text_width("🇯 🇵"), 5);

        for glyph in ["🇯🇵", "e\u{301}", "ж\u{483}", "界", "·", "👩🏽‍💻"] {
            assert_eq!(grapheme_width(glyph), glyph.width(), "{glyph}");
            assert_eq!(text_width(glyph), glyph.width(), "{glyph}");
        }
        assert_eq!(text_width("🇯🇵e\u{301}界·"), 6);
        let contextual = "لا";
        assert_eq!(text_width(contextual), contextual.width());
        assert_eq!(
            text_width(&format!("{contextual}🇯")),
            contextual.width() + 2
        );
    }
}
