//! Radius intro choreography and captions adapted from the MIT-licensed Pi coding agent
//! by Mario Zechner, earendil-works/pi at 574ed1e8. See ../../assets/PI-LICENSE.

use std::{
    f64::consts::{FRAC_PI_2, FRAC_PI_4, PI, SQRT_2},
    time::Duration,
};

use crossterm::style::Color;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use crate::ui::{
    render::{Line, Span, clean},
    theme::Theme,
};

type Point = [f64; 2];
type Rgb = [u8; 3];

const BLUE: Rgb = [79, 142, 179];
const CORAL: Rgb = [228, 138, 122];
const GOLD: Rgb = [234, 182, 93];
const TEAL: Rgb = [120, 190, 196];

const PACE: f64 = 1.45;
const RUSH: f64 = 1.61;
const TILT_END: f64 = 2.6;
const LEG_END: f64 = 10.5;
const END: f64 = 11.4;
const RUSH_END: f64 = TILT_END + (LEG_END - TILT_END) / RUSH;
const TITLE_START: f64 = (RUSH_END + END - LEG_END) / PACE - 1.1;
const FEATURE_START: f64 = TITLE_START + 0.9;
const SIGN_UP_START: f64 = FEATURE_START + 1.0;
const HINT_START: f64 = SIGN_UP_START + 0.8;
const REVEAL: f64 = 0.8;
const FADE: f64 = 0.5;

const FEATURES: &[&str] = &[
    "Curated frontier and open models, language, image and decision models, from hand-picked providers",
    "Memberships from $15, with $1 of free usage for every $5 spent",
    "Web search built in",
    "Virtual models and routing rules, set up from inside Pi",
    "Budgets for people, teams and agents",
    "Usage analytics",
    "Rules that trim context, so you pay for less",
    "Share artifacts with your team",
    "One account for your whole team",
];
const RAINBOW: &str = "free usage";

pub(super) struct Timing {
    pub logo: Duration,
    pub captions: Duration,
    pub caption_alpha: f64,
}

pub(super) fn frame(
    width: usize,
    height: usize,
    timing: Timing,
    offer_login: bool,
    confirm_label: &str,
    cancel_label: &str,
    theme: &Theme,
) -> Vec<Line> {
    if width == 0 || height == 0 {
        return Vec::new();
    }

    let caption_time = timing.captions.as_secs_f64();
    let caption_alpha = timing.caption_alpha.clamp(0.0, 1.0);
    let background = theme.color("background");
    let mut lines = vec![
        Line {
            background: (background != Color::Reset).then_some(background),
            ..Line::default()
        };
        height
    ];
    let (reserved, [title, feature, signup, hint]) = if height >= 16 {
        (10, [9, 7, 4, 2])
    } else {
        (5, [5, 4, 2, 1])
    };
    let art_rows = if height <= reserved && caption_time <= TITLE_START {
        height
    } else {
        height.saturating_sub(reserved).max(1)
    };
    draw_logo(&mut lines[..art_rows], width, timing.logo.as_secs_f64());

    let mut place =
        |offset, text: &str, reveal, alpha: f64, style: &dyn Fn(usize) -> (Color, bool)| {
            if let Some(row) = height.checked_sub(offset) {
                draw_caption(
                    &mut lines[row],
                    width,
                    text,
                    reveal,
                    alpha.min(1.0) * caption_alpha,
                    caption_time,
                    style,
                );
            }
        };

    let role = |name| (theme.color(name), theme.is_dim(name));
    place(
        title,
        "Radius extends your Pi",
        progress(caption_time, TITLE_START, TITLE_START + REVEAL),
        1.0,
        &|at| {
            if at < "Radius".len() {
                let palette = [BLUE, TEAL, GOLD, CORAL];
                let phase = (at as f64 / 1.5 - caption_time * 1.6).rem_euclid(4.0);
                let band = phase as usize;
                let color = mix(
                    palette[band],
                    palette[(band + 1) % 4],
                    smooth(phase.fract()),
                );
                (rgb(color), false)
            } else {
                role("text")
            }
        },
    );

    if let Some((text, phase, remaining)) = feature_at(caption_time) {
        let max_width = width.saturating_sub(4).clamp(1, 72);
        let rainbow = text.find(RAINBOW).map(|start| start..start + RAINBOW.len());
        let rows = feature_rows(text, max_width);
        let first_row = if rows[1].is_some() {
            feature
        } else {
            feature - 1
        };
        let light = rgb_components(background).is_some_and(|[r, g, b]| {
            299 * u32::from(r) + 587 * u32::from(g) + 114 * u32::from(b) > 160_000
        });
        for (index, (start, text)) in rows.into_iter().flatten().enumerate() {
            let reveal = (phase / REVEAL).min(1.0);
            let reveal = reveal + (reveal - 1.0) * index as f64 / 2.0;
            place(first_row - index, text, reveal, remaining / FADE, &|at| {
                if let Some(range) = rainbow
                    .as_ref()
                    .filter(|range| range.contains(&(start + at)))
                {
                    (
                        rainbow_color(start + at - range.start, caption_time, light),
                        false,
                    )
                } else {
                    role("muted")
                }
            });
        }
    }

    if offer_login {
        let key = clean(confirm_label).replace('\n', " ");
        place(
            signup,
            &format!("{key} to sign up"),
            progress(caption_time, SIGN_UP_START, SIGN_UP_START + 0.6),
            1.0,
            &|at| {
                role(if at < key.len() {
                    "muted"
                } else if at < key.len() + " to ".len() {
                    "dim"
                } else {
                    "accent"
                })
            },
        );
    }
    let key = clean(cancel_label).replace('\n', " ");
    place(
        hint,
        &format!("{key} to return"),
        1.0,
        progress(caption_time, HINT_START, HINT_START + FADE),
        &|at| role(if at < key.len() { "muted" } else { "dim" }),
    );
    lines
}

fn feature_at(time: f64) -> Option<(&'static str, f64, f64)> {
    fn period(text: &str) -> f64 {
        REVEAL + 1.0 + text.len() as f64 / 15.0 + FADE
    }

    if time <= FEATURE_START {
        return None;
    }
    let cycle: f64 = FEATURES.iter().map(|text| period(text)).sum();
    let mut phase = (time - FEATURE_START).rem_euclid(cycle);
    for &text in FEATURES {
        let remaining = period(text) - phase;
        if remaining > 0.0 {
            return Some((text, phase, remaining));
        }
        phase -= period(text);
    }
    None
}

fn feature_rows(text: &str, width: usize) -> [Option<(usize, &str)>; 2] {
    if text.len() > width
        && let Some((split, _)) = text
            .match_indices(' ')
            .min_by_key(|(at, _)| at.abs_diff(text.len() / 2))
    {
        let (first, second) = text.split_at(split);
        let second = &second[1..];
        return [
            Some((0, &first[..first.len().min(width)])),
            Some((split + 1, &second[..second.len().min(width)])),
        ];
    }
    [Some((0, text)), None]
}

fn draw_caption(
    line: &mut Line,
    width: usize,
    text: &str,
    reveal: f64,
    alpha: f64,
    time: f64,
    style: &dyn Fn(usize) -> (Color, bool),
) {
    if reveal <= 0.0 || alpha <= 0.0 {
        return;
    }
    let mut columns = 0;
    let glyphs: Vec<_> = text
        .grapheme_indices(true)
        .take_while(|(_, glyph)| {
            let next = glyph.width();
            if next > width - columns {
                return false;
            }
            columns += next;
            true
        })
        .collect();
    let mut spans = Vec::new();
    append(
        &mut spans,
        &" ".repeat((width - columns) / 2),
        Color::Reset,
        None,
        false,
    );

    let front = reveal.min(1.0) * (glyphs.len() as f64 + 8.0);
    for (index, (at, glyph)) in glyphs.into_iter().enumerate() {
        let (color, dim) = style(at);
        let (color, fading) = fade_color(color, line.background, alpha);
        if index as f64 + 8.0 < front || glyph.trim().is_empty() {
            append(&mut spans, glyph, color, None, dim || fading);
        } else if (index as f64) < front {
            const DUST: &[char] = &['⠁', '⠂', '⠄', '⡀', '⠈', '⠐', '⠠', '⢀'];
            let tick = (time * 24.0) as usize;
            let dust = DUST[(index.wrapping_mul(13) ^ tick.wrapping_add(index / 3)) % DUST.len()];
            append(&mut spans, dust.encode_utf8(&mut [0; 4]), color, None, true);
            append(
                &mut spans,
                &" ".repeat(glyph.width().saturating_sub(1)),
                Color::Reset,
                None,
                false,
            );
        } else {
            append(
                &mut spans,
                &" ".repeat(glyph.width()),
                Color::Reset,
                None,
                false,
            );
        }
    }
    line.spans = spans;
}

fn fade_color(color: Color, background: Option<Color>, alpha: f64) -> (Color, bool) {
    if alpha >= 1.0 {
        return (color, false);
    }
    if let Some((back, fore)) = background
        .and_then(rgb_components)
        .zip(rgb_components(color))
    {
        (rgb(mix(back, fore, alpha)), false)
    } else {
        (color, true)
    }
}

fn rgb_components(color: Color) -> Option<Rgb> {
    match color {
        Color::Rgb { r, g, b } => Some([r, g, b]),
        Color::AnsiValue(index @ 16..=231) => {
            let n = (index - 16) as usize;
            let cube = [0, 95, 135, 175, 215, 255];
            Some([cube[n / 36], cube[n / 6 % 6], cube[n % 6]])
        }
        Color::AnsiValue(index @ 232..=255) => Some([8 + 10 * (index - 232); 3]),
        _ => None,
    }
}

fn rainbow_color(index: usize, time: f64, light: bool) -> Color {
    let hue = (index as f64 * 0.6 - time * 4.0).rem_euclid(6.0);
    let value = if light { 178.0 } else { 255.0 };
    let channel = |offset| {
        let k: f64 = (hue + offset) % 6.0;
        (value * (1.0 - 0.55 * k.min(4.0 - k).clamp(0.0, 1.0))).round() as u8
    };
    rgb([channel(5.0), channel(3.0), channel(1.0)])
}

fn append(spans: &mut Vec<Span>, text: &str, color: Color, background: Option<Color>, dim: bool) {
    if text.is_empty() {
        return;
    }
    if let Some(last) = spans.last_mut()
        && (last.color, last.background, last.dim) == (color, background, dim)
    {
        last.text.push_str(text);
    } else {
        let mut span = Line::plain(text, color).spans.remove(0);
        span.background = background;
        span.dim = dim;
        spans.push(span);
    }
}

fn progress(time: f64, start: f64, end: f64) -> f64 {
    ((time - start) / (end - start)).clamp(0.0, 1.0)
}

fn smooth(t: f64) -> f64 {
    t * t * (3.0 - 2.0 * t)
}

fn sine(t: f64) -> f64 {
    (1.0 - (PI * t).cos()) / 2.0
}

fn mix(a: Rgb, b: Rgb, amount: f64) -> Rgb {
    std::array::from_fn(|i| {
        (f64::from(a[i]) * (1.0 - amount) + f64::from(b[i]) * amount).round() as u8
    })
}

fn rgb([r, g, b]: Rgb) -> Color {
    Color::Rgb { r, g, b }
}

fn story_time(time: f64) -> f64 {
    let paced = time * PACE;
    let rush = (paced - TILT_END).clamp(0.0, RUSH_END - TILT_END);
    (paced + rush * (RUSH - 1.0)).min(END)
}

struct Block {
    outline: Vec<Point>,
    lift: f64,
    color: Rgb,
}

fn blocks(story: f64) -> Vec<Block> {
    let slide = sine(progress(story, 2.8, 7.4));
    let along = smooth(slide);
    let height = 3.0 * slide * (1.0 - slide);
    let mut blocks = Vec::with_capacity(11);
    let mut add = |outline, lift, color| {
        blocks.push(Block {
            outline,
            lift,
            color,
        })
    };
    for row in 1..4 {
        add(square([0.5, row as f64 + 0.5]).to_vec(), 0.0, BLUE);
    }
    for column in 0..3 {
        add(
            square([column as f64 + 0.5 + along, 0.5]).to_vec(),
            height * 1.05,
            CORAL,
        );
    }

    let meet = ring(2.0, 0.25);
    if slide < 0.97 {
        add(
            square(between([2.5, 1.5], meet, along)).to_vec(),
            0.0,
            CORAL,
        );
    }
    let [left, y] = between([1.5, 2.5], meet, along);
    let [right, _] = between([3.5, 2.5], meet, along);
    let lift = height * (0.5 + 0.55 * SQRT_2);
    if story >= 7.4 {
        let sweep = sine(progress(story, 8.0, 9.2));
        let wedge = wedge(0.5 + (FRAC_PI_2 - 0.5) * sweep);
        let bend = smooth(progress(story, 7.4, 8.0));
        add(morph(edges(square(meet)).collect(), wedge, bend), 0.0, TEAL);
    } else if right - left < 1.0 {
        for (a, b, color) in [
            (left - 0.5, right - 0.5, BLUE),
            (right - 0.5, left + 0.5, TEAL),
            (left + 0.5, right + 0.5, GOLD),
        ] {
            add(rect(a, y - 0.5, b, y + 0.5).to_vec(), lift, color);
        }
    } else {
        add(square([left, y]).to_vec(), lift, BLUE);
        add(square([right, y]).to_vec(), lift, GOLD);
    }
    add(leg(story), height * 0.5, GOLD);
    blocks
}

fn rect(left: f64, top: f64, right: f64, bottom: f64) -> [Point; 4] {
    [[left, top], [right, top], [right, bottom], [left, bottom]]
}

fn square([x, y]: Point) -> [Point; 4] {
    rect(x - 0.5, y - 0.5, x + 0.5, y + 0.5)
}

fn between(a: Point, b: Point, amount: f64) -> Point {
    std::array::from_fn(|i| a[i] + (b[i] - a[i]) * amount)
}

fn morph(from: Vec<Point>, to: Vec<Point>, amount: f64) -> Vec<Point> {
    from.into_iter()
        .zip(to)
        .map(|(a, b)| between(a, b, amount))
        .collect()
}

const EDGE_SAMPLES: usize = 12;

fn edge(a: Point, b: Point) -> impl Iterator<Item = Point> {
    (0..EDGE_SAMPLES).map(move |i| between(a, b, i as f64 / EDGE_SAMPLES as f64))
}

fn edges(points: [Point; 4]) -> impl Iterator<Item = Point> {
    (0..4).flat_map(move |i| edge(points[i], points[(i + 1) % 4]))
}

fn ring(radius: f64, angle: f64) -> Point {
    [1.0 + radius * angle.cos(), 1.0 + radius * angle.sin()]
}

fn arc(radius: f64, start: f64, end: f64) -> impl Iterator<Item = Point> {
    (0..EDGE_SAMPLES).map(move |i| {
        ring(
            radius,
            start + (end - start) * i as f64 / EDGE_SAMPLES as f64,
        )
    })
}

fn wedge(angle: f64) -> Vec<Point> {
    edge(ring(1.5, 0.0), ring(2.5, 0.0))
        .chain(arc(2.5, 0.0, angle))
        .chain(edge(ring(2.5, angle), ring(1.5, angle)))
        .chain(arc(1.5, angle, 0.0))
        .collect()
}

fn leg(story: f64) -> Vec<Point> {
    let top = [432.014 / 140.0, 333.019 / 140.0];
    let right = [4.0, 461.005 / 140.0];
    let bottom = [right[1], right[0]];
    let left = [top[1], top[0]];
    let offset = 1.0 / SQRT_2;
    let foot = [
        [right[0] - offset, right[1] - offset],
        right,
        bottom,
        [bottom[0] - offset, bottom[1] - offset],
    ];

    if story > 9.8 {
        let angle = |[x, y]: Point| (y - 1.0).atan2(x - 1.0);
        let outline = edge(top, right)
            .chain(edge(right, bottom))
            .chain(edge(bottom, left))
            .chain(arc(2.5, angle(left), angle(top)))
            .collect();
        return morph(
            edges(foot).collect(),
            outline,
            smooth(progress(story, 9.8, LEG_END)),
        );
    }
    let turn = smooth(progress(story, 9.2, 9.8));
    let center = between([3.5, 3.5], between(foot[0], foot[2], 0.5), turn);
    let (sin, cos) = (FRAC_PI_4 * turn).sin_cos();
    square([0.0, 0.0])
        .into_iter()
        .map(|[x, y]| [center[0] + x * cos - y * sin, center[1] + x * sin + y * cos])
        .collect()
}

fn draw_logo(lines: &mut [Line], width: usize, time: f64) {
    // Keep a bounded, centered canvas of square half-cell samples on large terminals.
    const MAX_CANVAS_EDGE: usize = 240;
    let rows = lines.len().min(MAX_CANVAS_EDGE / 2);
    if rows == 0 {
        return;
    }
    let top = (lines.len() - rows) / 2;
    let canvas_width = width.min(MAX_CANVAS_EDGE);
    let story = story_time(time);
    let tilt = smooth(progress(story, 1.0, TILT_END)) * (1.0 - smooth(progress(story, 10.3, END)));
    let (yaw_sin, yaw_cos) = (-0.5 * tilt).sin_cos();
    let (pitch_sin, pitch_cos) = (0.62 * tilt).sin_cos();
    let zoom = 0.5 + 0.5 * smooth(progress(time, 0.1, 1.4));
    let scale = (canvas_width as f64 * 0.55).min(rows as f64 * 1.65) / 4.0 * zoom;
    let columns = canvas_width.min((6.0 * scale).ceil() as usize + 2);
    let left = (width - columns) / 2;
    let center_x = width as f64 / 2.0 - left as f64;
    let center_y = (lines.len() - 2 * top) as f64;
    let project = |[x, y]: Point, lift: f64| {
        let x = x - 2.0;
        let y = y - 2.0;
        let depth = lift * yaw_cos - x * yaw_sin;
        [
            center_x + scale * (x * yaw_cos + lift * yaw_sin),
            center_y + scale * (y * pitch_cos - depth * pitch_sin),
        ]
    };
    let mut pixels = vec![None; columns * rows * 2];
    let mut blocks = blocks(story);
    blocks.sort_by(|a, b| a.lift.total_cmp(&b.lift));
    for block in blocks {
        let front: Vec<_> = block
            .outline
            .iter()
            .map(|&p| project(p, block.lift))
            .collect();
        if tilt > 0.0 {
            // A shallow extrusion in screen space gives the rotating blocks their side faces.
            let back: Vec<_> = block
                .outline
                .iter()
                .map(|&p| project(p, block.lift - 0.38))
                .collect();
            for i in 0..front.len() {
                let j = (i + 1) % front.len();
                let side = [front[i], front[j], back[j], back[i]];
                let shade = if front[i][1] < front[j][1] {
                    0.68
                } else {
                    0.79
                };
                rasterize(&mut pixels, columns, &side, mix([0; 3], block.color, shade));
            }
        }
        rasterize(&mut pixels, columns, &front, block.color);
    }

    for (line, pair) in lines[top..]
        .iter_mut()
        .zip(pixels.chunks_exact(columns * 2))
    {
        let (top, bottom) = pair.split_at(columns);
        let Some(last) = (0..columns).rfind(|&x| top[x].is_some() || bottom[x].is_some()) else {
            continue;
        };
        append(
            &mut line.spans,
            &" ".repeat(left),
            Color::Reset,
            None,
            false,
        );
        for x in 0..=last {
            let (glyph, color, background) = match (top[x], bottom[x]) {
                (Some(a), Some(b)) if a == b => ("█", rgb(a), None),
                (Some(a), b) => ("▀", rgb(a), b.map(rgb)),
                (None, Some(b)) => ("▄", rgb(b), None),
                (None, None) => (" ", Color::Reset, None),
            };
            append(&mut line.spans, glyph, color, background, false);
        }
    }
}

fn rasterize(pixels: &mut [Option<Rgb>], width: usize, outline: &[Point], color: Rgb) {
    let min = outline.iter().map(|p| p[1]).fold(f64::INFINITY, f64::min);
    let max = outline
        .iter()
        .map(|p| p[1])
        .fold(f64::NEG_INFINITY, f64::max);
    let start = (min - 0.5).ceil() as usize;
    let end = ((max - 0.5).ceil() as usize).min(pixels.len() / width);
    let mut intersections = Vec::with_capacity(outline.len());
    for row in start..end {
        let y = row as f64 + 0.5;
        intersections.clear();
        for (&[ax, ay], &[bx, by]) in outline.iter().zip(outline.iter().cycle().skip(1)) {
            if (ay <= y && y < by) || (by <= y && y < ay) {
                intersections.push(ax + (bx - ax) * (y - ay) / (by - ay));
            }
        }
        intersections.sort_by(f64::total_cmp);
        for pair in intersections.chunks_exact(2) {
            let left = ((pair[0] - 0.5).ceil() as usize).min(width);
            let right = ((pair[1] - 0.5).ceil() as usize).min(width);
            pixels[row * width + left..row * width + right].fill(Some(color));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running(elapsed: Duration) -> Timing {
        Timing {
            logo: elapsed,
            captions: elapsed,
            caption_alpha: 1.0,
        }
    }

    #[test]
    fn ten_pi_blocks_join_into_the_radius_bars_swoop_and_leg() {
        let start = blocks(0.0);
        let mut cells: Vec<_> = start
            .iter()
            .map(|block| [block.outline[0][0] as u8, block.outline[0][1] as u8])
            .collect();
        cells.sort();
        assert_eq!(
            cells,
            [
                [0, 0],
                [0, 1],
                [0, 2],
                [0, 3],
                [1, 0],
                [1, 2],
                [2, 0],
                [2, 1],
                [3, 2],
                [3, 3]
            ]
        );
        let moving = blocks(5.8);
        assert!(moving.iter().any(|block| block.lift > 0.4));
        assert!((8..=11).contains(&moving.len()));
        let finish = blocks(story_time(10.0));
        assert_eq!(finish.len(), 8);
        let counts = [BLUE, CORAL, TEAL, GOLD]
            .map(|color| finish.iter().filter(|block| block.color == color).count());
        assert_eq!(counts, [3, 3, 1, 1]);
        assert!(finish.iter().all(|block| block.lift == 0.0));
        let swoop = finish.iter().find(|block| block.color == TEAL).unwrap();
        assert!(
            swoop
                .outline
                .iter()
                .any(|&[x, y]| (x - 1.0).abs() < 1e-9 && (y - 3.5).abs() < 1e-9)
        );
        let leg = finish.iter().find(|block| block.color == GOLD).unwrap();
        assert!(leg.outline.iter().any(|point| point[0] == 4.0));
    }

    #[test]
    fn features_cycle_in_order_and_free_usage_has_animated_colors() {
        let mut seen = Vec::new();
        let mut rainbow_time = None;
        for step in 0..900 {
            let time = FEATURE_START + (step as f64 + 0.5) / 10.0;
            let (text, phase, _) = feature_at(time).unwrap();
            if seen.last() != Some(&text) {
                seen.push(text);
            }
            if text.contains(RAINBOW) && phase > REVEAL {
                rainbow_time = Some(time);
            }
        }
        assert_eq!(&seen[..FEATURES.len()], FEATURES);
        assert_eq!(seen[FEATURES.len()], FEATURES[0]);

        let theme = Theme::system();
        let time = rainbow_time.unwrap();
        let rendered = |time: f64| {
            frame(
                100,
                28,
                running(Duration::from_secs_f64(time)),
                true,
                "Enter",
                "Esc",
                &theme,
            )
        };
        let colors_at = |lines: Vec<Line>| {
            lines[22]
                .spans
                .iter()
                .filter(|span| matches!(span.color, Color::Rgb { .. }))
                .map(|span| span.color)
                .collect::<Vec<_>>()
        };
        let first = colors_at(rendered(time - 0.2));
        assert!(first.len() >= 8);
        assert_ne!(first, colors_at(rendered(time - 0.3)));
    }

    #[test]
    fn exit_rewinds_the_logo_and_fades_the_retained_caption() {
        let theme = Theme::from_named_palette(
            pi_rs::UiThemePalette {
                name: "Exit test".into(),
                path: None,
                colors: [
                    (
                        "background".into(),
                        pi_rs::UiThemeColor::Rgb { r: 0, g: 0, b: 0 },
                    ),
                    (
                        "muted".into(),
                        pi_rs::UiThemeColor::Rgb {
                            r: 200,
                            g: 200,
                            b: 200,
                        },
                    ),
                ]
                .into_iter()
                .collect(),
                dim: Default::default(),
            },
            None,
        );
        let captions = Duration::from_secs(17);
        let draw = |logo, caption_alpha| {
            frame(
                100,
                28,
                Timing {
                    logo,
                    captions,
                    caption_alpha,
                },
                true,
                "Enter",
                "Esc",
                &theme,
            )
        };
        let shown = draw(captions, 1.0);
        let fading = draw(Duration::ZERO, 0.5);
        assert!(
            shown[..18]
                .iter()
                .zip(&fading[..18])
                .any(|(a, b)| a.spans != b.spans)
        );
        for (lines, intensity) in [(&shown, 200), (&fading, 100)] {
            let spans = &lines[22].spans;
            let text: String = spans.iter().map(|span| span.text.as_str()).collect();
            assert_eq!(text.trim(), FEATURES[1]);
            assert_eq!(
                spans
                    .iter()
                    .find(|span| span.text.contains("Memberships"))
                    .unwrap()
                    .color,
                rgb([intensity; 3]),
            );
        }
        let hidden = draw(Duration::ZERO, 0.0);
        assert!(hidden[18..].iter().all(|line| line.spans.is_empty()));
    }

    #[test]
    fn large_viewports_keep_the_logo_bounded_and_centered() {
        let mut lines = vec![Line::default(); 400];
        draw_logo(&mut lines, 1800, 0.0);
        let occupied: Vec<_> = lines
            .iter()
            .enumerate()
            .filter(|(_, line)| !line.spans.is_empty())
            .collect();
        let (first, _) = occupied.first().unwrap();
        let (last, line) = occupied.last().unwrap();
        assert!(last - first < 120);
        assert!((first + last).abs_diff(399) <= 1);
        let start = line.spans[0].text.len();
        let end: usize = line.spans.iter().map(|span| span.text.width()).sum();
        assert!(end - start <= 240);
        assert!((start + end).abs_diff(1800) <= 1);
    }

    #[test]
    fn frame_reveals_labels_in_order_and_clips_terminal_columns() {
        let theme = Theme::system();
        let render = |width, height, time, offer| {
            frame(
                width,
                height,
                running(Duration::from_secs_f64(time)),
                offer,
                "Enter",
                "Esc",
                &theme,
            )
        };
        let contents = |lines: Vec<Line>| {
            lines
                .iter()
                .flat_map(|line| line.spans.iter().map(|span| span.text.as_str()))
                .collect::<String>()
        };
        assert!(!contents(render(100, 28, 0.0, true)).contains("Radius"));
        let title = contents(render(100, 28, FEATURE_START - 0.05, true));
        assert!(title.contains("Radius extends your Pi"));
        assert!(!title.contains("sign up"));
        let end = contents(render(100, 28, HINT_START + 1.0, true));
        assert!(end.contains("Enter to sign up") && end.contains("Esc to return"));
        assert!(!contents(render(100, 28, HINT_START + 1.0, false)).contains("sign up"));

        for height in 0..=18 {
            for width in [0, 1, 2, 8, 29, 80] {
                let lines = frame(
                    width,
                    height,
                    running(Duration::from_secs(10)),
                    true,
                    "👩‍💻\nEnter",
                    "界\x1b",
                    &theme,
                );
                assert!(lines.len() <= height);
                for line in lines {
                    let text: String = line.spans.into_iter().map(|span| span.text).collect();
                    assert!(text.width() <= width);
                    assert!(!text.chars().any(char::is_control));
                }
            }
        }
    }
}
