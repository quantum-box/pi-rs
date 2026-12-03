use std::io::{BufRead, Read, Write};

fn main() {
    use serde_json::{Value, json};

    let executable = std::env::args_os().next().unwrap();
    let scenario = std::path::Path::new(&executable)
        .file_name()
        .unwrap()
        .to_str()
        .unwrap();
    std::panic::set_hook(Box::new(|panic| {
        if let Ok(mut log) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open("fixture.stderr")
        {
            let _ = writeln!(log, "{panic}");
        }
    }));
    let mut output = std::io::stdout().lock();
    let mut input = std::io::stdin().lock();
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    let request: Value = serde_json::from_str(&line).unwrap();
    let reply = match request["type"].as_str() {
        Some("describe") => json!({
            "id":"theme-extension", "dependencies":[], "commands":[], "tools":[],
            "lifecycle_hook":true, "lifecycle_host_calls":true, "session_lifecycle_hook":true,
            "model_selection_hook":true, "autocomplete_hook":true,
        }),
        Some("autocomplete") => match scenario {
            "joint" => joint_autocomplete_fixture_reply(&request),
            "range" => range_autocomplete_fixture_reply(&request),
            "rewrite" => rewrite_autocomplete_fixture_reply(&request),
            _ => autocomplete_fixture_reply(&request, scenario == "gated"),
        },
        Some("render_widget") if scenario == "joint" => json!({"lines":[[{
            "text": format!("Widget joint {} {}", request["context"]["width"],
                request["context"]["theme"]["name"].as_str().unwrap()),
            "color":"accent"
        }]]}),
        _ => {
            let mut ui = |request: Value| {
                writeln!(output, "{}", json!({"type":"ui","request":request})).unwrap();
                output.flush().unwrap();
                line.clear();
                input.read_line(&mut line).unwrap();
                serde_json::from_str::<Value>(&line).unwrap()["Ok"].clone()
            };
            let event = &request["request"]["event"];
            if event["type"] == "session_start" {
                let keys: &[_] = match scenario {
                    "joint" => &["joint"],
                    "range" => &["alias"],
                    "rewrite" => &["lower", "alias"],
                    "gated" if !std::path::Path::new("gate-suggestions").exists() => &["inner"],
                    _ => &["inner", "outer"],
                };
                for key in keys {
                    assert_eq!(
                        ui(json!({"method":"setAutocompleteCallback","key":key,
                        "extension":"theme-extension","triggers":[]})),
                        true
                    );
                }
                if scenario == "wrapped" {
                    assert_eq!(
                        ui(json!({"method":"setAutocompleteCallback","key":"unknown",
                        "extension":"missing"})),
                        false
                    );
                    ui(json!({"method":"setAutocompleteProvider","key":"static",
                        "provider":{"trigger":"!","items":[{"value":"!go","label":"Static choice"}]}}));
                }
                let ready = match scenario {
                    "joint" => {
                        assert!(
                            ui(json!({"method":"setWidgetRenderer","widgetKey":"joint",
                            "enabled":true,"widgetPlacement":"belowEditor"}))
                            .is_null()
                        );
                        "Joint fixture ready"
                    }
                    "rewrite" => "Rewrite fixture ready",
                    "range" => {
                        assert!(ui(json!({"method":"setAutocompleteProvider","key":"legacy",
                            "provider":{"trigger":"@","items":[{"value":"@legacy","label":"Legacy attachment"}]}
                        })).is_null());
                        "Range fixture ready"
                    }
                    _ => "Dynamic completion ready",
                };
                ui(json!({"method":"notify","message":ready}));
            } else if event["type"] == "thinking_level_select" && event["level"] == "low" {
                assert_eq!(
                    ui(json!({"method":"setAutocompleteCallback","key":"outer"})),
                    true
                );
                ui(json!({"method":"notify","message":"Outer completion released"}));
            }
            writeln!(
                output,
                "{}",
                json!({"type":"complete","response":{"Ok":null}})
            )
            .unwrap();
            return;
        }
    };
    writeln!(output, "{}", json!({"version":1,"response":{"Ok":reply}})).unwrap();
}

fn joint_autocomplete_fixture_reply(request: &serde_json::Value) -> serde_json::Value {
    use serde_json::{Value, json};

    assert_eq!(request["key"], "joint");
    let call = &request["call"];
    match call["method"].as_str() {
        Some("getSuggestions") if call["draft"]["text"] == "#joint" => {
            json!({"type":"suggestions","prefix":"#joint","items":[
                {"value":"first","label":"First dynamic choice"},
                {"value":"second","label":"Second dynamic choice"}
            ]})
        }
        Some("applyCompletion") if call["prefix"] == "#joint" => {
            let value = call["item"]["value"].as_str().unwrap();
            let text = format!("[{value} via callback]");
            json!({"type":"edit","start":0,"end":call["draft"]["cursor"],
                "cursor":text.len(),"text":text})
        }
        _ => Value::Null,
    }
}

fn range_autocomplete_fixture_reply(request: &serde_json::Value) -> serde_json::Value {
    use serde_json::{Value, json};

    let call = &request["call"];
    match call["method"].as_str() {
        Some("getSuggestions") => {
            let draft = &call["draft"];
            let before =
                &draft["text"].as_str().unwrap()[..draft["cursor"].as_u64().unwrap() as usize];
            if matches!(before, "@le" | "/hotk") || before.ends_with("/path-fix") {
                return json!({"type":"next"});
            }
            if before == "@leg" {
                return json!({"type":"suggestions","prefix":"@leg","items":[
                    {"value":"@legacy","label":"Dynamic attachment"}
                ]});
            }
            if before.ends_with("#m") || before.ends_with("plain") {
                return json!({"type":"delegate","call":{"method":"getSuggestions",
                    "draft":{"text":"/hotk","cursor":5},"force":false},"state":before.ends_with("plain")});
            }
        }
        Some("afterNext") if call["call"]["draft"]["text"] == "/hotk" => {
            assert_eq!(call["result"]["items"][0]["value"], "hotkeys");
        }
        Some("afterDelegate") => {
            let mut result = call["result"].clone();
            assert_eq!(result["prefix"], "/hotk");
            result["items"][0]["label"] = json!("Virtual slash choice");
            if call["state"] == true {
                result["items"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"value":"/help","label":"Second choice"}));
            }
            return result;
        }
        Some("applyCompletion") => {
            let draft = &call["draft"];
            let text = draft["text"].as_str().unwrap();
            if text.ends_with("/path-fix") {
                let expected = format!("{text}ture.txt");
                assert_eq!(call["item"]["value"], expected);
                std::fs::write("native-path-item.txt", expected).unwrap();
            } else if text == "/hotk" {
                assert_eq!(call["item"]["value"], "hotkeys");
                std::fs::write("native-command-item.txt", "hotkeys").unwrap();
            } else if call["prefix"] == "/hotk" {
                assert_eq!(
                    &text[draft["cursor"].as_u64().unwrap() as usize..],
                    " RIGHT"
                );
                assert_eq!(call["item"]["value"], "hotkeys");
                let mut output = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open("apply-contexts.txt")
                    .unwrap();
                writeln!(output, "{text}").unwrap();
            }
        }
        _ => {}
    }
    // Preserve the host's selection of the default edit and originating range.
    Value::Null
}

fn autocomplete_fixture_reply(request: &serde_json::Value, gated: bool) -> serde_json::Value {
    use serde_json::{Value, json};

    fn wait_for_release() -> bool {
        let port = std::fs::read_to_string("autocomplete-gate").unwrap();
        let mut socket = std::net::TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
        let timeout = Some(std::time::Duration::from_secs(5));
        socket.set_read_timeout(timeout).unwrap();
        socket.set_write_timeout(timeout).unwrap();
        socket.write_all(b"S").unwrap();
        let mut release = [0];
        socket.read_exact(&mut release).is_ok() && release == *b"R"
    }

    let call = &request["call"];
    let method = call["method"].as_str().unwrap();
    if request["key"] == "outer" {
        if gated {
            return match method {
                "getSuggestions" => {
                    let mut forwarded = call.clone();
                    if call["draft"]["text"] == "#" {
                        forwarded["draft"] = json!({"text":"#slow","cursor":5});
                    }
                    json!({"type":"delegate","call":forwarded,"state":null})
                }
                "afterDelegate" => call["result"].clone(),
                _ => Value::Null,
            };
        }
        if method != "afterNext" {
            return json!({"type":"next"});
        }
        let mut result = call["result"].clone();
        if let Some(items) = result.get_mut("items").and_then(Value::as_array_mut) {
            for item in items {
                let label = item["label"]
                    .as_str()
                    .or_else(|| item["value"].as_str())
                    .unwrap();
                item["label"] = json!(format!("Wrapped {label}"));
            }
        }
        if let Some(text) = result["text"]
            .as_str()
            .and_then(|text| text.strip_prefix('['))
        {
            assert!(
                call["call"]["item"]["label"]
                    .as_str()
                    .unwrap()
                    .starts_with("Wrapped ")
            );
            result["text"] = json!(format!("<{}>", text.strip_suffix(']').unwrap()));
        }
        return result;
    }

    let draft = &call["draft"];
    let cursor = draft["cursor"].as_u64().unwrap() as usize;
    let left = &draft["text"].as_str().unwrap()[..cursor];
    if method == "getSuggestions" {
        let (prefix, value, label) = if !gated && left.ends_with("#r") {
            ("#r", "#right", "Right result")
        } else if gated && left.ends_with("#f") {
            ("#f", "#fresh", "Fresh result")
        } else if gated && left == "#slow" {
            // Keep the delegated callback pending while the editor receives input.
            if !wait_for_release() {
                return Value::Null;
            }
            ("#", "#stale", "Stale result")
        } else if gated && left.ends_with('#') {
            ("#", "#right", "Right result")
        } else {
            return Value::Null;
        };
        return json!({"type":"suggestions","prefix":prefix,"items":[{"value":value,"label":label}]});
    }
    if method == "applyCompletion" {
        let prefix = call["prefix"].as_str().unwrap();
        if prefix.starts_with(['#', '!']) && (!gated || wait_for_release()) {
            let value = call["item"]["value"].as_str().unwrap();
            let text = if gated {
                format!("<{value}>")
            } else {
                format!("[{value}]")
            };
            let start = cursor - prefix.len();
            return json!({"type":"edit","start":start,"end":cursor,"text":text,
                "cursor":start+text.len()-1});
        }
    }
    Value::Null
}

fn rewrite_autocomplete_fixture_reply(request: &serde_json::Value) -> serde_json::Value {
    use serde_json::{Value, json};
    let call = &request["call"];
    let method = call["method"].as_str().unwrap();
    if request["key"] == "lower" {
        let draft = &call["draft"];
        if let Some(text) = draft["text"]
            .as_str()
            .filter(|text| text.starts_with("context"))
        {
            let cursor = draft["cursor"].as_u64().unwrap() as usize;
            assert!(matches!(
                &text[..cursor],
                "context\nno-match" | "context\n/hotk" | "context\n#replace"
            ));
            assert_eq!(&text[cursor..], " RIGHT");
            if method == "applyCompletion" {
                assert_eq!(call["item"]["value"], "[done]");
                assert_eq!(call["prefix"], "#replace");
            }
        }
        return Value::Null;
    }
    let forward = |left: &str, method: &str, state: Value, fields: Value| {
        let mut delegated =
            json!({"method":method,"draft":{"text":format!("{left} RIGHT"),"cursor":left.len()}});
        delegated
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        json!({"type":"delegate","state":state,"call":delegated})
    };
    if method == "getSuggestions" && call["draft"]["text"] == "#m" {
        return forward(
            "context\nno-match",
            method,
            json!(["get", 1]),
            json!({"force":false}),
        );
    }
    if method == "applyCompletion" && call["draft"]["text"] == "#m" {
        return forward(
            "context\n#replace",
            method,
            json!(["apply"]),
            json!({"prefix":"#replace", "item":{"value":"[done]","label":"Rewritten value"}}),
        );
    }
    if method == "afterDelegate" {
        assert_eq!(call["call"]["draft"]["text"], "#m");
        if call["state"] == json!(["get", 1]) {
            assert!(call["result"].is_null());
            return forward(
                "context\n/hotk",
                "getSuggestions",
                json!(["get", 2]),
                json!({"force":false}),
            );
        }
        if call["state"] == json!(["get", 2]) {
            assert_eq!(
                call["delegatedCall"]["draft"]["text"],
                "context\n/hotk RIGHT"
            );
            assert_eq!(call["result"]["prefix"], "/hotk");
            assert_eq!(call["result"]["items"][0]["value"], "hotkeys");
            assert_eq!(call["result"]["items"][0]["label"], "hotkeys");
            let mut result = call["result"].clone();
            result["items"][0]["label"] = json!("Rewritten built-in choice");
            return result;
        }
        if call["state"] == json!(["apply"]) {
            assert_eq!(call["result"]["text"], "[done]");
            assert_eq!(call["result"]["start"], 8);
            assert_eq!(call["result"]["cursor"], 14);
        }
    }
    Value::Null
}
