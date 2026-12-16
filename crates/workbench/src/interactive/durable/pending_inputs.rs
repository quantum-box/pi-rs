//! Transient queue rows, separate from the editor and committed transcript.
use super::*;

#[derive(Default)]
pub(crate) struct InputQueue {
    session: Option<Uuid>,
    inflight: Option<Uuid>,
    dirty: bool,
    attempts: u8,
    retry_after: Option<Instant>,
    total: usize,
    editable: usize,
    pub(super) dequeue_blocked: bool,
    rows: Vec<String>,
}

fn uuid(value: &Value) -> Option<Uuid> {
    Uuid::parse_str(value.as_str()?).ok()
}

impl InputQueue {
    fn invalidate(&mut self) {
        self.dirty = self.session.is_some();
        self.attempts = 0;
        self.retry_after = None;
        self.total = 0;
        self.editable = 0;
        self.rows.clear();
    }

    /// Consume only replies to preview requests. All ordinary events continue
    /// through the transcript and draft restoration paths.
    pub(crate) fn observe(&mut self, event: &Value) -> bool {
        let data = &event["data"];
        match event["type"].as_str() {
            Some("response") if event["command"] == "durable_get_pending_inputs" => {
                if self.inflight.is_some() && uuid(&event["id"]) == self.inflight {
                    self.inflight = None;
                    if !self.dirty {
                        if event["success"] == true
                            && uuid(&data["sessionId"]) == self.session
                            && data["inputs"].is_array()
                            && data["total"].is_u64()
                        {
                            self.attempts = 0;
                            self.apply(data);
                        } else if self.attempts < 3 {
                            self.dirty = true;
                            self.retry_after = Some(
                                Instant::now()
                                    + Duration::from_millis(250 * u64::from(self.attempts)),
                            );
                        }
                    }
                }
                return true;
            }
            Some("response") if event["command"] == "durable_defer_compaction_input" => {
                self.invalidate();
            }
            Some("response") if event["success"] == true => match event["command"].as_str() {
                Some("get_state") => {
                    *self = Self {
                        dequeue_blocked: self.dequeue_blocked,
                        ..Self::default()
                    };
                    if data["durablePendingInputs"] == 1 {
                        self.session = uuid(&data["sessionId"]);
                        if data["pendingMessageCount"].as_u64().unwrap_or(0) > 0
                            || uuid(&data["durableDeferredCompactionInputs"]["operationId"]).is_some()
                        {
                            self.invalidate();
                        }
                    }
                }
                Some("prompt" | "steer" | "follow_up") if data["disposition"] == "queued" => {
                    self.invalidate()
                }
                Some("clear_queue" | "abort") => self.invalidate(),
                Some("durable_cancel_compaction") if data["cancelled"] == true => self.invalidate(),
                Some("fork_at_entry" | "checkout_entry" | "navigate_entry")
                    if self.session.is_some() =>
                {
                    self.session = uuid(&data["sessionId"]);
                    self.inflight = None;
                    self.invalidate();
                }
                _ => {}
            },
            Some("message_start")
                if event["message"]["role"] == "user"
                    && (self.total > 0 || self.inflight.is_some()) =>
            {
                self.invalidate()
            }
            Some("agent_end" | "durable_compaction_end") => self.invalidate(),
            _ => {}
        }
        false
    }

    pub(crate) fn refresh(
        &mut self,
        now: Instant,
        send: impl FnOnce(Value) -> Result<()>,
    ) -> Result<()> {
        if self.dirty && self.inflight.is_none() && self.retry_after.is_none_or(|at| at <= now) {
            let id = Uuid::new_v4();
            send(json!({"type":"durable_get_pending_inputs","id":id}))?;
            self.attempts += 1;
            self.retry_after = None;
            self.inflight = Some(id);
            self.dirty = false;
        }
        Ok(())
    }

    fn apply(&mut self, data: &Value) {
        self.total = data["total"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(0);
        self.editable = data["editable"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(self.total)
            .min(self.total);
        self.rows = data["inputs"]
            .as_array()
            .into_iter()
            .flatten()
            .take(self.total.min(8))
            .filter_map(|input| {
                let label = match input["inputMode"].as_str()? {
                    "steer" => "Steering",
                    "followUp" => "Follow-up",
                    _ => return None,
                };
                let text: String = input["text"]
                    .as_str()?
                    .chars()
                    .take(257)
                    .take_while(|ch| *ch != '\n')
                    .map(|c| if c.is_control() { ' ' } else { c })
                    .collect();
                let images = match input["imageCount"].as_u64().unwrap_or(0) {
                    0 => String::new(),
                    1 => "[1 image] ".into(),
                    n => format!("[{n} images] "),
                };
                let access = if input["editable"] == false {
                    "[read-only] "
                } else {
                    ""
                };
                Some(format!("{label}: {access}{images}{text}").trim_end().to_owned())
            })
            .collect();
    }

    pub(crate) fn dequeue_binding(&self, view: &View, args: &Cli, keys: &Keys) -> Option<KeyEvent> {
        if self.dequeue_blocked || self.editable == 0 {
            return None;
        }
        let empty = view.editor.text.is_empty() && view.draft_images.is_empty();
        keys.matching_binding("app.message.dequeue", |key| {
            viewport_action(keys, key, args.tui_mode).is_none()
                && view.keyboard_selection_text(args, keys, key).is_none()
                && keys.action(key, empty) == Some("app.message.dequeue")
        })
    }

    pub(crate) fn append(
        &self,
        rows: &mut Vec<Line>,
        theme: &Theme,
        binding: Option<KeyEvent>,
        width: usize,
        limit: usize,
    ) {
        let space = limit.saturating_sub(rows.len());
        if space > 0 && self.attempts >= 3 && self.inflight.is_none() {
            rows.push(dim_row("Queue preview unavailable", theme, width));
            return;
        }
        if self.total == 0 || space == 0 {
            return;
        }
        let shown = self.rows.len().min(space.saturating_sub(usize::from(
            binding.is_some() || self.total > self.rows.len().min(space),
        )));
        for row in self.rows.iter().take(shown) {
            rows.push(dim_row(row, theme, width));
        }
        let mut hint = String::new();
        if shown < self.total {
            hint = if shown == 0 {
                format!("{} queued", self.total)
            } else {
                format!("+{} more", self.total - shown)
            };
        }
        if binding.is_some() {
            if !hint.is_empty() {
                hint.push_str(" · ");
            }
            let action = if self.editable == self.total {
                "edit all queued messages"
            } else {
                "edit available queued messages"
            };
            hint.push_str(&format!(
                "↳ {} to {action}",
                crate::ui::keys::binding_hint(binding)
            ));
        }
        if !hint.is_empty() {
            rows.push(dim_row(&hint, theme, width));
        }
    }
}

fn dim_row(text: &str, theme: &Theme, width: usize) -> Line {
    if text_width(text) <= width {
        return Line::themed(text, theme, "dim");
    }
    let mut cells = 0;
    let mut clipped = String::new();
    for glyph in text.graphemes(true) {
        cells += grapheme_width(glyph);
        if cells >= width {
            break;
        }
        clipped.push_str(glyph);
    }
    if width > 0 {
        clipped.push('…');
    }
    Line::themed(&clipped, theme, "dim")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(command: &str, data: Value) -> Value {
        json!({"type":"response", "command":command, "data":data, "success":true})
    }

    fn pending(session: Uuid) -> Value {
        response(
            "get_state",
            json!({"sessionId":session,"pendingMessageCount":2,"durablePendingInputs":1}),
        )
    }

    fn refresh(queue: &mut InputQueue) -> Option<Uuid> {
        let mut requested = None;
        queue
            .refresh(Instant::now(), |request| {
                assert_eq!(request["type"], "durable_get_pending_inputs");
                requested = uuid(&request["id"]);
                Ok(())
            })
            .unwrap();
        requested
    }

    fn answer(request: Uuid, session: Uuid) -> Value {
        let mut event = response(
            "durable_get_pending_inputs",
            json!({
                "sessionId":session,"total":2,
                "inputs":[{"inputMode":"steer","text":"first\nline","imageCount":0},
                          {"inputMode":"followUp","text":"","imageCount":2}]
            }),
        );
        event["id"] = json!(request);
        event
    }

    #[test]
    fn legacy_companions_do_not_receive_preview_requests() {
        let mut queue = InputQueue::default();
        let mut state = pending(Uuid::new_v4());
        state["data"]
            .as_object_mut()
            .unwrap()
            .remove("durablePendingInputs");
        assert!(!queue.observe(&state));
        queue.observe(&response("prompt", json!({"disposition":"queued"})));
        queue.observe(&json!({"type":"agent_end"}));
        assert!(refresh(&mut queue).is_none());
    }

    #[test]
    fn queue_updates_coalesce_and_ignore_old_snapshots() {
        let mut queue = InputQueue::default();
        let session = Uuid::new_v4();
        queue.observe(&pending(session));
        let previous = refresh(&mut queue).unwrap();
        queue.observe(&response("prompt", json!({"disposition":"queued"})));
        queue.observe(&json!({"type":"message_start","message":{"role":"user"}}));
        assert!(refresh(&mut queue).is_none());
        assert!(queue.observe(&answer(previous, session)));
        assert!(queue.rows.is_empty());
        let next = refresh(&mut queue).unwrap();
        queue.observe(&answer(previous, session));
        assert!(queue.rows.is_empty());
        queue.observe(&answer(next, session));
        assert_eq!(queue.rows, ["Steering: first", "Follow-up: [2 images]"]);
        queue.observe(&response("clear_queue", json!({})));
        assert!(queue.rows.is_empty());
        let cleared = refresh(&mut queue).unwrap();
        let other = Uuid::new_v4();
        queue.observe(&response("fork_at_entry", json!({"sessionId":other})));
        let switched = refresh(&mut queue).unwrap();
        queue.observe(&answer(cleared, session));
        assert!(queue.rows.is_empty());
        queue.observe(&answer(switched, other));
        assert_eq!(queue.total, 2);
        queue.observe(&response("abort", json!({})));
        assert!(queue.rows.is_empty());
    }

    #[test]
    fn previews_deferred_inputs_and_discards_snapshots_after_withdrawal_or_settlement() {
        let args = Cli::parse_from(["pi"]);
        let theme = Theme::system();
        let mut keys = Keys::default();
        keys.set_test_binding("app.message.dequeue", "alt+up");
        let mut view = View::default();
        let session = Uuid::new_v4();
        let operation = Uuid::new_v4();
        view.durable_queue.observe(&response(
            "get_state",
            json!({"sessionId":session,"pendingMessageCount":0,"durablePendingInputs":1,
                   "durableDeferredCompactionInputs":{"operationId":operation}}),
        ));
        let prior = |id| {
            let mut event = answer(id, session);
            event["data"]["total"] = json!(1);
            event["data"]["editable"] = json!(0);
            event["data"]["inputs"] = json!([
                {"inputMode":"followUp","text":"kept across restart","editable":false}
            ]);
            event
        };
        let with_live = |id| {
            let mut event = prior(id);
            event["data"]["total"] = json!(2);
            event["data"]["editable"] = json!(1);
            event["data"]["inputs"].as_array_mut().unwrap().insert(
                0,
                json!({"inputMode":"steer","text":"edit me","imageCount":1}),
            );
            event
        };
        let request = refresh(&mut view.durable_queue).unwrap();
        view.durable_queue.observe(&prior(request));
        assert_eq!(
            view.durable_queue.rows,
            ["Follow-up: [read-only] kept across restart"]
        );
        assert!(
            view.durable_queue
                .dequeue_binding(&view, &args, &keys)
                .is_none()
        );

        view.durable_queue.observe(&response(
            "durable_defer_compaction_input",
            json!({"disposition":"deferred"}),
        ));
        let request = refresh(&mut view.durable_queue).unwrap();
        view.durable_queue.observe(&with_live(request));
        let binding = view.durable_queue.dequeue_binding(&view, &args, &keys);
        let mut rows = Vec::new();
        view.durable_queue.append(&mut rows, &theme, binding, 80, 4);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].spans[0].text, "Steering: [1 image] edit me");
        assert_eq!(
            rows[1].spans[0].text,
            "Follow-up: [read-only] kept across restart"
        );
        assert_eq!(
            rows[2].spans[0].text,
            "↳ Alt+↑ to edit available queued messages"
        );
        assert!(rows.iter().all(|row| row.spans[0].color == theme.color("dim")));

        view.durable_queue.observe(&response(
            "durable_defer_compaction_input",
            json!({"disposition":"deferred"}),
        ));
        let stale = refresh(&mut view.durable_queue).unwrap();
        view.durable_queue.observe(&response("clear_queue", json!({})));
        view.durable_queue.observe(&with_live(stale));
        assert!(view.durable_queue.rows.is_empty());
        let request = refresh(&mut view.durable_queue).unwrap();
        view.durable_queue.observe(&prior(request));
        assert_eq!(view.durable_queue.rows.len(), 1);

        view.durable_queue
            .observe(&json!({"type":"durable_compaction_end","operationId":operation}));
        assert!(view.durable_queue.rows.is_empty());
        let request = refresh(&mut view.durable_queue).unwrap();
        let mut settled = answer(request, session);
        settled["data"]["total"] = json!(0);
        settled["data"]["inputs"] = json!([]);
        view.durable_queue.observe(&settled);
        view.durable_queue.observe(&prior(stale));
        assert!(view.durable_queue.rows.is_empty());
        assert_eq!(view.durable_queue.total, 0);
    }

    #[test]
    fn temporary_preview_failure_retries_with_a_limit_and_keeps_session_identity() {
        let session = Uuid::new_v4();
        let mut queue = InputQueue::default();
        for recover in [true, false] {
            queue.observe(&pending(session));
            let mut request = refresh(&mut queue).unwrap();
            for attempt in 1..=3 {
                let mut reply = answer(request, session);
                if attempt == 1 {
                    reply["success"] = json!(false);
                } else if !recover || attempt < 3 {
                    reply["data"]["sessionId"] = json!(Uuid::new_v4());
                }
                assert!(queue.observe(&reply));
                if attempt == 3 {
                    break;
                }
                let retry = queue.retry_after.unwrap();
                queue
                    .refresh(retry - Duration::from_millis(1), |_| {
                        panic!("retried before backoff")
                    })
                    .unwrap();
                queue
                    .refresh(retry, |event| {
                        request = uuid(&event["id"]).unwrap();
                        Ok(())
                    })
                    .unwrap();
            }
            assert_eq!(queue.rows.is_empty(), !recover);
            assert!(!queue.dirty);
            assert!(refresh(&mut queue).is_none());
            assert_eq!(queue.session, Some(session));
        }
        queue.observe(&response("prompt", json!({"disposition":"queued"})));
        assert!(refresh(&mut queue).is_some());
    }

    #[test]
    fn regular_preview_yields_to_short_modals_and_returns_with_remapped_binding() {
        let mut args = Cli::parse_from(["pi"]);
        args.tui_mode = Some(TuiMode::Regular);
        let mut keys = Keys::default();
        keys.set_test_binding("app.message.dequeue", "ctrl+alt+q");
        let theme = Theme::system();
        let mut view = View::default();
        let session = Uuid::new_v4();
        view.durable_queue.observe(&pending(session));
        let request = refresh(&mut view.durable_queue).unwrap();
        view.durable_queue.observe(&answer(request, session));

        let assert_preview = |view: &View| {
            let overlay = view.regular_overlay(&args, &theme, 80, 4, 7, &keys);
            assert!(overlay.rows.is_empty());
            assert_eq!(overlay.widgets.len(), 3);
            assert_eq!(overlay.widgets[0].spans[0].text, "Steering: first");
            assert_eq!(overlay.widgets[1].spans[0].text, "Follow-up: [2 images]");
            assert_eq!(
                overlay.widgets[2].spans[0].text,
                "↳ Ctrl+Alt+Q to edit all queued messages"
            );
            let short = view.regular_overlay(&args, &theme, 80, 3, 7, &keys);
            assert_eq!(short.widgets.len(), 2);
            assert!(short.widgets[1].spans[0].text.starts_with("+1 more"));
        };
        assert_preview(&view);

        let mut picker = Picker::sessions(
            vec![Item {
                label: "held-session".into(),
                selection: Selection::Resume(PathBuf::from("held.jsonl")),
            }],
            PathBuf::from("active.jsonl"),
            Default::default(),
        );
        picker.paste("held");
        view.picker = Some(picker);
        let overlay = view.regular_overlay(&args, &theme, 16, 2, 7, &keys);
        assert!(overlay.widgets.is_empty());
        assert_eq!(overlay.cursor, Some((0, 4)));
        assert_eq!(overlay.rows.len(), 2);
        assert_eq!(overlay.rows[1].background, Some(theme.color("selectedBg")));

        view.picker = None;
        view.dialogs
            .push_back(crate::ui::dialog::Dialog::secret("Code".into()));
        let overlay = view.regular_overlay(&args, &theme, 80, 4, 7, &keys);
        assert!(overlay.widgets.is_empty());
        assert!(!overlay.rows.is_empty());
        view.dialogs.clear();
        assert_preview(&view);
    }

    #[test]
    fn preview_uses_dim_theme_and_limits_rows_to_editor_space() {
        let mut queue = InputQueue::default();
        let session = Uuid::new_v4();
        queue.observe(&pending(session));
        let request = refresh(&mut queue).unwrap();
        queue.observe(&answer(request, session));
        let keys = Keys::default();
        for palette in [
            include_str!("../../../assets/themes/dark.json"),
            include_str!("../../../assets/themes/light.json"),
        ] {
            let theme = Theme::parse(palette, None).unwrap();
            assert_eq!(dim_row("界界界", &theme, 4).spans[0].text, "界…");
            assert_eq!(dim_row("界界界", &theme, 6).spans[0].text, "界界界");
            let mut unbound = Vec::new();
            queue.append(&mut unbound, &theme, None, 100, 3);
            assert_eq!(unbound.len(), 2);
            assert!(
                unbound
                    .iter()
                    .all(|row| !row.spans[0].text.contains("edit all"))
            );
            for limit in 0..=4 {
                let mut rows = Vec::new();
                queue.append(
                    &mut rows,
                    &theme,
                    keys.first_binding("app.message.dequeue"),
                    100,
                    limit,
                );
                assert_eq!(rows.len(), limit.min(3));
                for row in &rows {
                    assert_eq!(row.spans[0].color, theme.color("dim"));
                }
                if let Some(row) = rows.last() {
                    assert!(
                        row.spans[0]
                            .text
                            .contains(&keys.hint("app.message.dequeue"))
                    );
                }
                if limit == 2 {
                    assert!(rows[1].spans[0].text.contains("+1 more"));
                }
            }
        }
    }
}
