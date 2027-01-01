use pi_rs_coding_agent::template_resources::{
    PromptTemplate, TemplateReadGrants, expand_prompt_template,
};

#[test]
fn prompt_template_command_expands_snapshot_after_source_removal() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    std::fs::write(&path, "$1|$2|$ARGUMENTS|${2:-default}|${@:2:2}|${4:-$1}").unwrap();
    let snapshot = TemplateReadGrants {
        files: vec![path.clone()],
    }
    .load()
    .unwrap();
    std::fs::remove_file(path).unwrap();

    assert_eq!(
        expand_prompt_template(r#"/review 'two words' "" '$2'"#, &snapshot).as_deref(),
        Some("two words||two words  $2|default| $2|$1")
    );
}

#[test]
fn prompt_template_command_matches_exact_names_in_snapshot_order() {
    let template = |name: &str, body: &str| PromptTemplate {
        name: name.into(),
        description: String::new(),
        argument_hint: None,
        body: body.into(),
        path: Default::default(),
    };
    let mut snapshot = [
        template("review", "${ARGUMENTS:-default}"),
        template("review", "override $1"),
        template("review-all", "all"),
        template("blank", ""),
        template("", "unreachable"),
    ];

    for (input, expected) in [
        ("please review", None),
        ("/unknown 'two words'", None),
        ("/rev", None),
        ("/Review", None),
        ("/review-all", Some("all")),
        ("", None),
        (" \t\n", None),
        ("/", None),
        ("/ \t\n", None),
        ("/ review", None),
        (" /review", None),
        ("/review\u{0085}one", None),
        ("/review", Some("default")),
        ("/review \t\n", Some("default")),
        ("/review\u{feff}\t\none\u{00a0}two", Some("one two")),
        ("/blank", Some("")),
    ] {
        assert_eq!(
            expand_prompt_template(input, &snapshot).as_deref(),
            expected,
            "{input:?}"
        );
    }
    snapshot.swap(0, 1);
    assert_eq!(
        expand_prompt_template("/review file", &snapshot).as_deref(),
        Some("override file")
    );
}

#[test]
fn templates_are_explicit_snapshots_with_pi_metadata() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    std::fs::write(&path, "\u{feff}---\r\ndescription: Review this\r\nargument-hint: '<file>'\r\n---\r\n  Inspect $1.  \r\n").unwrap();
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    let snapshot = grants.load().unwrap();
    assert_eq!(snapshot[0].name, "review");
    assert_eq!(snapshot[0].description, "Review this");
    assert_eq!(snapshot[0].argument_hint.as_deref(), Some("<file>"));
    assert_eq!(snapshot[0].body, "Inspect $1.");
    assert_eq!(snapshot[0].path, path);
    std::fs::write(&path, "Next\nbody").unwrap();
    assert_eq!(grants.load().unwrap()[0].description, "Next");
    assert_eq!(snapshot[0].body, "Inspect $1.");
    assert!(TemplateReadGrants::default().load().unwrap().is_empty());
}

#[test]
fn clip_and_strip_chomp_drop_space_only_block_metadata() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("blank.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for marker in ["|3", ">3", "|2-", ">2-"] {
        for content in [
            format!("description: {marker}\n\n    \nargument-hint: {marker}\n    "),
            format!(
                "value: &blank !!str {marker}\n\n    \ndescription: *blank\nargument-hint: *blank"
            ),
        ] {
            std::fs::write(&path, format!("---\n{content}\n---\nBody")).unwrap();
            let snapshot = grants.load().unwrap();
            assert_eq!(snapshot[0].description, "Body", "{content:?}");
            assert_eq!(snapshot[0].argument_hint, None, "{content:?}");
        }
    }
}

#[test]
fn invalid_or_duplicate_files_fail_without_partial_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("test.md");
    std::fs::write(&file, "valid").unwrap();
    assert!(
        TemplateReadGrants {
            files: vec![file.clone(), file.clone()]
        }
        .load()
        .is_err()
    );
    assert!(
        TemplateReadGrants {
            files: vec![file.clone(), root.path().join("missing.md")]
        }
        .load()
        .is_err()
    );
    std::fs::write(&file, "---\ndescription: [\n---\nbody").unwrap();
    assert!(TemplateReadGrants { files: vec![file] }.load().is_err());
}

#[test]
fn template_frontmatter_preserves_yaml_validation_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("boundary.md");
    let grants = TemplateReadGrants {
        files: vec![file.clone()],
    };
    for depth in [127, 128] {
        let nested = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        std::fs::write(&file, format!("---\nx: {nested}\n---\nBody")).unwrap();
        assert_eq!(grants.load().is_ok(), depth == 127, "depth {depth}");
    }
    for (source, accepted) in [
        ("x: [&a 0, *a]", true),
        ("x: &a [*a]", false),
        ("x: \"\\0\"", true),
        ("x: \0", false),
        ("key: &k description\n*k: valid", true),
    ] {
        std::fs::write(&file, format!("---\n{source}\n---\nBody")).unwrap();
        assert_eq!(grants.load().is_ok(), accepted, "source {source:?}");
    }
}

#[test]
fn fallback_description_truncates_in_utf16_units() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("long.md");
    std::fs::write(&file, format!("{}more", "a".repeat(61))).unwrap();
    let templates = TemplateReadGrants { files: vec![file] }.load().unwrap();
    assert_eq!(templates[0].description, format!("{}...", "a".repeat(60)));
}

#[test]
fn invalid_utf8_and_oversized_template_fail() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("test.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    std::fs::write(&path, [0xff]).unwrap();
    assert!(grants.load().is_err());
    std::fs::write(&path, vec![b'x'; 256 * 1024 + 1]).unwrap();
    assert!(grants.load().is_err());
}

#[cfg(unix)]
#[test]
fn fifo_template_is_rejected_without_waiting_for_a_writer() {
    use std::os::unix::ffi::OsStrExt;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("pipe.md");
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
    assert!(TemplateReadGrants { files: vec![path] }.load().is_err());
}

#[test]
fn directory_grants_load_only_sorted_direct_markdown_files() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("prompts");
    std::fs::create_dir_all(directory.join("nested")).unwrap();
    for (name, text) in [
        ("z.md", "last"),
        (".md", "empty name"),
        (".hidden.md", "hidden"),
        ("a.md", "first"),
        ("skip.txt", "skip"),
        ("nested/inner.md", "nested"),
    ] {
        std::fs::write(directory.join(name), text).unwrap();
    }
    let explicit = root.path().join("explicit.md");
    std::fs::write(&explicit, "explicit").unwrap();
    let grants = TemplateReadGrants {
        files: vec![explicit],
    };
    let result = grants
        .load_with_directories(std::slice::from_ref(&directory))
        .unwrap();
    assert_eq!(
        result
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        ["explicit", ".hidden", "", "a", "z"]
    );
    let dot_md = TemplateReadGrants {
        files: vec![directory.join(".md")],
    }
    .load()
    .unwrap();
    assert_eq!(
        (dot_md[0].name.as_str(), dot_md[0].body.as_str()),
        ("", "empty name")
    );
    assert!(
        grants
            .load_with_directories(&[directory, root.path().join("missing")])
            .is_err()
    );
}

#[cfg(unix)]
#[test]
fn directory_grants_follow_file_symlinks_and_skip_broken_links() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("prompts");
    std::fs::create_dir(&directory).unwrap();
    let target = root.path().join("target");
    std::fs::write(&target, "target text").unwrap();
    std::os::unix::fs::symlink(&target, directory.join("linked.md")).unwrap();
    std::os::unix::fs::symlink(root.path().join("missing"), directory.join("broken.md")).unwrap();
    let result = TemplateReadGrants::default()
        .load_with_directories(std::slice::from_ref(&directory))
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].path, directory.join("linked.md"));
    assert_eq!(result[0].body, "target text");
}

#[test]
fn directory_grants_reject_duplicate_names_and_too_many_paths() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("prompts");
    std::fs::create_dir(&directory).unwrap();
    let file = root.path().join("one.md");
    std::fs::write(&file, "exact").unwrap();
    std::fs::write(directory.join("one.md"), "scanned").unwrap();
    let error = TemplateReadGrants { files: vec![file] }
        .load_with_directories(std::slice::from_ref(&directory))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("duplicate prompt template name: one")
    );
    assert!(
        TemplateReadGrants::default()
            .load_with_directories(&vec![directory; 129])
            .is_err()
    );
}

#[test]
fn directory_grants_enforce_template_count_at_the_boundary() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("prompts");
    std::fs::create_dir(&directory).unwrap();
    for index in 0..128 {
        std::fs::write(directory.join(format!("{index}.md")), "text").unwrap();
    }
    let grants = TemplateReadGrants::default();
    assert_eq!(
        grants
            .load_with_directories(std::slice::from_ref(&directory))
            .unwrap()
            .len(),
        128
    );
    std::fs::write(directory.join("extra.md"), "text").unwrap();
    assert!(grants.load_with_directories(&[directory]).is_err());
}

#[test]
fn template_frontmatter_keeps_only_upstream_block_scalar_newlines() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for (yaml, expected_description) in [
        ("description: |+\n  Review this", "Review this\n"),
        ("description: |+\n  Review this\n", "Review this\n"),
        ("description: |+\n  Review this\n\n", "Review this\n\n"),
        ("description: |\n  Review this", "Review this\n"),
        ("description: |+\n", "Template body"),
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nTemplate body\n")).unwrap();
        let templates = grants.load().unwrap();
        assert_eq!(templates[0].description, expected_description, "{yaml:?}");
        assert_eq!(templates[0].body, "Template body");
    }
}

#[test]
fn template_frontmatter_handles_keep_scalars_and_bom_at_the_fence() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for newline in ["\n", "\r\n", "\r"] {
        for bom in ["", "\u{feff}"] {
            for (yaml, description, hint) in [
                ("description: |+\n  one\n\n ", "one\n\n", None),
                ("description: |+\n  one\n    ", "one\n  \n", None),
                ("description: |2+\n    ", "\n", None),
                ("description: |2+\n ", "Body", None),
                ("description: |2+\n    \n  \n", "\n\n", None),
                ("argument-hint: >+2\n    ", "Body", Some("\n")),
                (
                    "argument-hint: >+2\n  one\n  two\n ",
                    "Body",
                    Some("one two\n"),
                ),
                (
                    "description: 'quoted  '\nargument-hint: '|2+'",
                    "quoted  ",
                    Some("|2+"),
                ),
            ] {
                let text = format!("{bom}---\n{yaml}\n---\n  Body\n").replace('\n', newline);
                std::fs::write(&path, text).unwrap();
                let templates = grants.load().unwrap();
                assert_eq!(templates[0].description, description, "{yaml:?}");
                assert_eq!(templates[0].argument_hint.as_deref(), hint, "{yaml:?}");
                assert_eq!(templates[0].body, "Body");
            }
        }
    }

    std::fs::write(&path, "\u{feff}\u{feff}---\ndescription: text\n---\nBody").unwrap();
    let templates = grants.load().unwrap();
    assert_eq!(
        templates[0].body,
        "\u{feff}---\ndescription: text\n---\nBody"
    );
}

#[test]
fn template_frontmatter_removes_one_bom_inside_the_opening_fence() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for newline in ["\n", "\r\n", "\r"] {
        let text = "\u{feff}---\n\u{feff}\"é 🍰\": prefix\ndescription: |1 # |1# in comment\n \tfirst\nargument-hint: \"\u{feff}hint\"\n---\n  Body  "
            .replace('\n', newline);
        std::fs::write(&path, text).unwrap();
        let templates = grants.load().unwrap();
        assert_eq!(templates[0].description, "\tfirst\n");
        assert_eq!(templates[0].argument_hint.as_deref(), Some("\u{feff}hint"));
        assert_eq!(templates[0].body, "Body");
    }

    std::fs::write(&path, "---\n\u{feff}description: |+1\n x\n \n---\nBody").unwrap();
    assert_eq!(grants.load().unwrap()[0].description, "x\n");

    for yaml in [
        "\u{feff}description: |1#invalid\n \tword",
        "\u{feff}description: \"raw\0nul\"",
        "key: value\n\u{feff}description: invalid",
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody")).unwrap();
        assert!(grants.load().is_err(), "{yaml:?}");
    }

    for bom in ["", "\u{feff}"] {
        let yaml = "other: |\n \tword\ndescription: |1#invalid\n \tmore";
        std::fs::write(&path, format!("---\n{bom}{yaml}\n---\nBody")).unwrap();
        let error = grants.load().unwrap_err().to_string();
        assert!(
            error.contains("block scalar header comment requires whitespace"),
            "{error}"
        );
    }

    std::fs::write(
        &path,
        "---\n\u{feff}\u{feff}\"description\": hidden\n---\nBody",
    )
    .unwrap();
    assert_eq!(grants.load().unwrap()[0].description, "Body");
}

#[test]
fn combined_yaml_repairs_share_bom_normalized_positions() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("combined.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    let yaml = "\u{feff}\"é 🍰\": prefix\nfirst: &item before\ndescription: *item\nsecond: &item |- # spaced\n          \tword\nextra: &other unrelated\nargument-hint: *item";
    for newline in ["\n", "\r\n", "\r"] {
        let text = format!("\u{feff}---\n{yaml}\n---\nBody").replace('\n', newline);
        std::fs::write(&path, text).unwrap();
        let templates = grants.load().unwrap();
        assert_eq!(templates[0].description, "before");
        assert_eq!(templates[0].argument_hint.as_deref(), Some("\tword"));

        let invalid =
            format!("---\n{yaml}\nother: |1#attached\n \tmore\n---\nBody").replace('\n', newline);
        std::fs::write(&path, invalid).unwrap();
        let error = grants.load().unwrap_err().to_string();
        assert!(
            error.contains("block scalar header comment requires whitespace"),
            "{error}"
        );
    }
}

#[test]
fn bare_root_strings_accept_yaml12_unicode_nonbreaks() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for separator in ['\u{0085}', '\u{2028}', '\u{2029}'] {
        for header in ["|", ">-", "\u{feff}&root !!str # prior\n  |+"] {
            let text = format!("---\n{header}\n\tword\n{separator}extra\n---\nBody\nNext");
            std::fs::write(&path, text).unwrap();
            let templates = grants.load().unwrap();
            assert_eq!(templates[0].description, "Body");
            assert_eq!(templates[0].argument_hint, None);
            assert_eq!(templates[0].body, "Body\nNext");
        }
    }
}

#[test]
fn bare_root_unicode_nonbreak_repair_keeps_yaml_validation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for separator in ['\u{0085}', '\u{2028}', '\u{2029}'] {
        for yaml in [
            format!("|\n\tword\n{separator}\0x"),
            format!("|\n\tword\n{separator}\u{000b}x"),
            format!("|\n\tword\n{separator}extra\n... # real end\nsecond: denied"),
            format!("!!binary |\n\tword\n{separator}extra"),
            format!("!example |\n\tword\n{separator}extra"),
        ] {
            std::fs::write(&path, format!("---\n{yaml}\n---\nBody")).unwrap();
            assert!(grants.load().is_err(), "{yaml:?}");
        }

        let yaml = format!("description: \"A\\u{:04x}B\"", separator as u32);
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody")).unwrap();
        assert_eq!(
            grants.load().unwrap()[0].description,
            format!("A{separator}B")
        );
    }
}

#[test]
fn template_metadata_uses_scalar_syntax_and_resolves_anchors() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for newline in ["\n", "\r\n"] {
        for (yaml, description, hint) in [
            ("argument-hint: |2+\n   \nx: y", "Body", Some("\n")),
            (" description: |2+\n    ", "\n", None),
            (" description: |2+\n   text", "text\n", None),
            ("description: |2+\n ", "Body", None),
            ("description: |2+\n  text\n    \nx: y", "text\n  \n", None),
            ("é: x\ncode: &a >+2\n   \ndescription: *a", "\n", None),
            ("description: 0123\nargument-hint: 1e999", "Body", None),
            (
                "description: '0123'\nargument-hint: !!str 1e999",
                "0123",
                Some("1e999"),
            ),
            ("code: &a !!str 0123\ndescription: *a", "0123", None),
            (
                "code: &a 0123\ndescription: *a\nargument-hint: \"0123\"",
                "Body",
                Some("0123"),
            ),
            ("a: &a '0123'\nb: &a 0123\ndescription: *a", "Body", None),
            ("a: &a 0123\nb: &a '0123'\ndescription: *a", "0123", None),
            (
                "x: {description: 0123}\ndescription: \"0123\"",
                "0123",
                None,
            ),
            ("description: 0123a", "0123a", None),
            ("key: &k description\n*k: 0123", "0123", None),
            ("key: &k description\n*k: +01", "+01", None),
            ("key: &k description\n*k: 1e999", "1e999", None),
            ("key: &k argument-hint\n*k: 0123", "Body", Some("0123")),
            ("key: &k description\nvalue: &v 0123\n*k: *v", "0123", None),
            ("key: &k description\n*k : 0123", "Body", None),
            ("# é\nkey: &k description\n*k: 0123", "0123", None),
            ("# é 🍰\nkey: &k description\n*k : 0123", "Body", None),
            ("key: &k description\n*k : 0b10", "0b10", None),
            ("key: &k description\n*k : !!binary YQ==", "Body", None),
            ("key: &k description\n*k : !!str 0123", "0123", None),
            ("key: &k argument-hint\n*k : 0123", "Body", None),
            ("key: &k argument-hint\n*k : +0x10", "Body", Some("+0x10")),
            ("key: &k description\n? *k\n: 0123", "Body", None),
            ("key: &k description\nvalue: &v 0123\n*k : *v", "Body", None),
            (
                "d: &d description\na: &k other\nb: &k argument-hint\n*k : 0123\nc: &v unrelated\n*d: Keep me",
                "Keep me",
                None,
            ),
        ] {
            let input = format!("---\n{yaml}\n---\nBody\n").replace('\n', newline);
            std::fs::write(&path, input).unwrap();
            let template = &grants.load().unwrap()[0];
            assert_eq!(template.description, description, "{yaml:?}");
            assert_eq!(template.argument_hint.as_deref(), hint, "{yaml:?}");
            assert_eq!(template.body, "Body", "{yaml:?}");
        }
    }

    for yaml in [
        "description: *missing",
        "description: 0123\nx: [broken",
        "description: 0123\nx: first\nx: second",
        "description: |+\n\t",
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody\n")).unwrap();
        assert!(grants.load().is_err(), "{yaml:?}");
    }
}

#[test]
fn template_metadata_resolves_redefined_anchors_in_source_order() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for (yaml, description, hint) in [
        (
            "one: &v before\ndescription: *v\ntwo: &v after\nthree: &w later\nargument-hint: *v",
            "before",
            Some("after"),
        ),
        (
            "one: &v before\ntwo: &v after\nthree: &w later\ndescription: *w\nargument-hint: *v\nescaped: \"\\0\"",
            "later",
            Some("after"),
        ),
        (
            "\u{feff}{one: &v before, description: *v, two: &v after, three: &0 later, argument-hint: *v}",
            "before",
            Some("after"),
        ),
        (
            "key: &k description\n*k : 0123\nnext: &k argument-hint\nother: &v unrelated\n? *k\n: +0x10",
            "Body",
            Some("+0x10"),
        ),
        (
            concat!(
                "préface: &k description\n",
                "é: [\"&k *k 🍰\", !!map # &k false\n",
                "  &k { inner: !<tag:yaml.org,2002:str> &label \"snow 雪\" }]\n",
                "after: &late \"new hint\"\ndescription: *label\nargument-hint: *late\ncollection: *k",
            ),
            "snow 雪",
            Some("new hint"),
        ),
        (
            "first: &value scalar\nsecond: &value [nested]\nlater: &w hint\ndescription: *value\nargument-hint: *w",
            "Body",
            Some("hint"),
        ),
        (
            "one: &k other\ntwo: &k description\nthree: &v unrelated\n*k: 0123",
            "0123",
            None,
        ),
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody\n")).unwrap();
        let templates = grants
            .load()
            .unwrap_or_else(|error| panic!("{yaml:?}: {error}"));
        assert_eq!(templates[0].description, description, "{yaml:?}");
        assert_eq!(templates[0].argument_hint.as_deref(), hint, "{yaml:?}");
        assert_eq!(templates[0].body, "Body", "{yaml:?}");
    }
}

#[test]
fn redefined_anchors_preserve_whole_document_validation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for suffix in [
        "two: &v [*v]\nthree: &w later",
        "two: &v after\nthree: &w later\nextra: *0",
        "two: &v after\nthree: &w later\nextra: *w-missing",
        "two: &v after\nthree: &w later\nextra: x\nextra: y",
        "two: &v after\nthree: &w later\nkey: &k description\n*k : duplicate",
        "two: &v after\nthree: &w later\nextra: \0",
    ] {
        std::fs::write(
            &path,
            format!("---\none: &v before\ndescription: *v\n{suffix}\n---\nBody"),
        )
        .unwrap();
        assert!(grants.load().is_err(), "{suffix:?}");
    }
    for depth in [127, 128] {
        let nested = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        std::fs::write(
            &path,
            format!(
                "---\none: &v before\ntwo: &v after\nthree: &w later\nextra: {nested}\n---\nBody"
            ),
        )
        .unwrap();
        assert_eq!(grants.load().is_ok(), depth == 127, "depth {depth}");
    }
}

#[test]
fn redefined_anchors_preserve_key_length_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    let wide = ["&wide unused"; 65].join(", ");
    let reserved = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_-"
        .chars()
        .filter(|&name| name != 'k')
        .map(|name| format!("&{name} unused"))
        .collect::<Vec<_>>()
        .join(", ");
    for (anchors, growth) in [(&wide, 0), (&reserved, 1)] {
        let prefix = format!("anchors: [{anchors}]\none: &k other\ntwo: &k description\n");
        // Wider redefinitions leave the short namespace free. When all short
        // names are reserved, the rewrite has to fit the same parser limit.
        for key in ["*k", "&k description"] {
            let limit = 1024 - key.len();
            for spaces in [limit - 1, limit, limit + 1] {
                let padding = " ".repeat(spaces);
                std::fs::write(
                    &path,
                    format!("---\n{prefix}{key}{padding}: Example\n---\nBody"),
                )
                .unwrap();
                let result = grants.load();
                if spaces + growth <= limit {
                    assert_eq!(result.unwrap()[0].description, "Example");
                } else {
                    assert!(result.is_err(), "{key}, {spaces} spaces, growth {growth}");
                }
            }
        }

        let padding = " ".repeat(1023);
        std::fs::write(
            &path,
            format!("---\n{prefix}? *k{padding}\n: Example\n---\nBody"),
        )
        .unwrap();
        assert_eq!(grants.load().unwrap()[0].description, "Example");
    }
}

#[test]
fn redefined_anchors_preserve_original_syntax_diagnostics() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    let prefix = "one: &v before\ntwo: &v after\n";
    let short_names = ["&v before"; 64].join(", ");
    let padding = " ".repeat(1022);
    for yaml in [
        format!("{prefix}extra: [broken\n"),
        format!("{prefix}extra: \"unterminated\n"),
        // Widening v breaks the implicit key before the original syntax error.
        format!("anchors: [{short_names}, &v description]\n*v{padding}: Example\nextra: [broken\n"),
    ] {
        std::fs::write(&path, format!("---\n{yaml}---\nBody")).unwrap();
        let expected = serde_yaml::from_str::<serde_yaml::Value>(&yaml).unwrap_err();
        let actual = grants.load().unwrap_err();
        assert_eq!(
            actual.to_string(),
            format!("configuration: invalid template frontmatter: {expected}")
        );
    }
}

#[test]
fn untagged_noncore_radix_metadata_keeps_the_original_spelling() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("palette.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for newline in ["\n", "\r\n"] {
        for (yaml, description, hint) in [
            (
                "description: 0b10\nargument-hint: +0x10",
                "0b10",
                Some("+0x10"),
            ),
            (
                "description: -0o10\nargument-hint: -0b10",
                "-0o10",
                Some("-0b10"),
            ),
            (
                "description: +0b10\nargument-hint: -0x10",
                "+0b10",
                Some("-0x10"),
            ),
            ("description: 0x10\nargument-hint: 0o10", "Body", None),
            (
                "description: '0b10'\nargument-hint: !!str +0x10",
                "0b10",
                Some("+0x10"),
            ),
            ("description: !!int 0x10", "Body", None),
            ("source: &v !!str 0b10\ndescription: *v", "0b10", None),
            ("source: &v !!int 0x10\ndescription: *v", "Body", None),
            ("é: {nested: &v +0o10}\ndescription: *v", "+0o10", None),
            (
                "source: &v 0b10\nreplace: &v []\ndescription: *v",
                "Body",
                None,
            ),
            ("key: &k description\n*k: 0b10", "Body", None),
        ] {
            let input = format!("---\n{yaml}\n---\nBody\n").replace('\n', newline);
            std::fs::write(&path, input).unwrap();
            let template = &grants.load().unwrap()[0];
            assert_eq!(template.description, description, "{yaml:?}");
            assert_eq!(template.argument_hint.as_deref(), hint, "{yaml:?}");
            assert_eq!(template.body, "Body", "{yaml:?}");
        }
    }
    for yaml in [
        "description: 0b10\nx: *missing",
        "description: 0b10\nx: one\nx: two",
        "description: 0b10\nx: &a [*a]",
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody\n")).unwrap();
        assert!(grants.load().is_err(), "{yaml:?}");
    }
}

#[test]
fn keep_chomp_metadata_uses_scalar_spans_with_properties_and_indentation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for newline in ["\n", "\r\n", "\r"] {
        for (yaml, description, hint) in [
            ("description: &a |2+\n\n ", "\n", None),
            ("description: !!str |2+\n\n   \nx: y", "\n\n", None),
            (
                "argument-hint: !<tag:yaml.org,2002:str> |2+\n\n   \nx: y",
                "Body",
                Some("\n\n"),
            ),
            ("\"descript\\u0069on\": |+\n  a\n ", "a\n", None),
            (" description: |+\n\n\n   ", "\n\n", None),
            ("argument-hint: &a |2+\n  a\n ", "Body", Some("a\n")),
            (
                "source: &a !!str |2+\n\n   \nargument-hint: *a",
                "Body",
                Some("\n\n"),
            ),
            (" description: |1+\n  a\n   ", "a\n \n", None),
        ] {
            let input = format!("---\n{yaml}\n---\nBody\n").replace('\n', newline);
            std::fs::write(&path, input).unwrap();
            let template = &grants.load().unwrap()[0];
            assert_eq!(template.description, description, "{yaml:?}");
            assert_eq!(template.argument_hint.as_deref(), hint, "{yaml:?}");
            assert_eq!(template.body, "Body", "{yaml:?}");
        }
    }
    for yaml in [
        "source: &a !!str |2+\n   \ndescription: *missing",
        "description: |2+\n   \nx: one\nx: two",
        "description: |+\n\t",
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody\n")).unwrap();
        assert!(grants.load().is_err(), "{yaml:?}");
    }
}

#[test]
fn explicit_tags_preserve_metadata_types_and_allow_separate_block_headers() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("review.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for newline in ["\n", "\r\n", "\r"] {
        for (yaml, description, hint) in [
            ("description: !!binary YQ==", "Body", None),
            ("description: !!%62inary YQ==", "Body", None),
            (
                "description: !<tag:yaml.org,2002:%62inary> YQ==",
                "YQ==",
                None,
            ),
            (
                "source: &v # !<tag:yaml.org,2002:binary>\n  !<tag:yaml.org,2002:%62inary> YQ==\nargument-hint: *v",
                "Body",
                Some("YQ=="),
            ),
            (
                "description: !<tag:yaml.org,2002:%73tr>\n  |2+\n\n   ",
                "\n",
                None,
            ),
            (
                "{description: !!binary YQ==, argument-hint: !!binary YQ==}",
                "Body",
                None,
            ),
            (
                "source: {nested: &v !<tag:yaml.org,2002:binary> YQ==}\nargument-hint: *v",
                "Body",
                None,
            ),
            (
                "description: !!binary \"not base64!\"\nargument-hint: !!str YQ==",
                "Body",
                Some("YQ=="),
            ),
            (
                "source: &v !!binary YQ==\nrebind: &v !!str YQ==\ndescription: *v",
                "YQ==",
                None,
            ),
            ("key: &k description\n*k: !!binary YQ==", "YQ==", None),
            ("description: !!str \n  |2+ # 日本語\n\n ", "\n", None),
            (
                "argument-hint: !!str # tag\n  # 日本語\n  >+2\n\n ",
                "Body",
                Some("\n"),
            ),
            (
                "source: &a !!str\n  |2+\n\n   \nargument-hint: *a",
                "Body",
                Some("\n\n"),
            ),
            ("description: !!str\n  |2+\n  a\n ", "a\n", None),
            (
                "description: !<tag:yaml.org,2002:str>\n  |2+\n\n ",
                "\n",
                None,
            ),
            ("description: !custom\n  |2+\n\n   ", "\n \n", None),
        ] {
            let input = format!("---\n{yaml}\n---\nBody\n").replace('\n', newline);
            std::fs::write(&path, input).unwrap();
            let template = &grants.load().unwrap()[0];
            assert_eq!(template.description, description, "{yaml:?}");
            assert_eq!(template.argument_hint.as_deref(), hint, "{yaml:?}");
            assert_eq!(template.body, "Body", "{yaml:?}");
        }
    }
    for yaml in [
        "description: !!int \"0123\"",
        "x: {nested: &v !!int \"0123\"}\ndescription: *v",
        "description: !!binary YQ==\nx: &a [*a]",
        "description: !!binary YQ==\nx: one\nx: two",
        "description: !!str\n  |2+\n\t",
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody\n")).unwrap();
        assert!(grants.load().is_err(), "{yaml:?}");
    }
}

#[test]
fn implicit_block_scalars_keep_tabs_after_space_indentation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("tabs.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for newline in ["\n", "\r\n", "\r"] {
        for (yaml, description, hint) in [
            (
                "description: |\n\n \tfirst\n regular",
                "\n\tfirst\nregular\n",
                None,
            ),
            (
                "é: prefix\nouter:\n  - name: &v !!str\n      >- # note\n      \tfirst\n      normal\ndescription: *v\nargument-hint: |+\n \targ\n",
                "\tfirst\nnormal",
                Some("\targ\n"),
            ),
            (
                "quoted: &q \"one\n \tlooks: |-\n \tend\"\nsource: &v |-\n \tfirst\nrebind: &v !!str \"replacement\"\ndescription: *v\nargument-hint: *q",
                "replacement",
                Some("one looks: |- end"),
            ),
            (
                "source: &b !!binary |-\n \tYQ==\ndescription: *b",
                "Body",
                None,
            ),
            // The alias key still identifies numeric metadata after redefinition.
            (
                "source: &a |-\n \tunused\nkey: &k description\nrebind: &a 'replacement'\n*k : 0123",
                "Body",
                None,
            ),
            (
                "description: >-\n \tfirst\n normal\n \tlast",
                "\tfirst\nnormal\n\tlast",
                None,
            ),
            (
                "flow: [\n \t\"literal, @ in quote\",\n foo\n]\nsource: &v |-\n \tfirst\nafter: [\n \t# , @ is a comment\n foo\n]\ndescription: *v",
                "\tfirst",
                None,
            ),
            (
                "flow: {\n \t\"quoted, @\": true\n}\nsource: &v >-\n \tfirst\n normal\n \tlast\ndescription: *v\n\"hint # key\": &h |- # actual comment\n \targ\nargument-hint: *h",
                "\tfirst\nnormal\n\tlast",
                Some("\targ"),
            ),
        ] {
            let input = format!("---\n{yaml}\n---\n  Body\n").replace('\n', newline);
            std::fs::write(&path, input).unwrap();
            let template = &grants
                .load()
                .unwrap_or_else(|err| panic!("{yaml:?}: {err}"))[0];
            assert_eq!(template.description, description, "{yaml:?}");
            assert_eq!(template.argument_hint.as_deref(), hint, "{yaml:?}");
            assert_eq!(template.body, "Body");
        }
    }
}

#[test]
fn recovering_implicit_block_tabs_preserves_frontmatter_validation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("tabs.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for yaml in [
        "description: |\n\tbad",
        "outer:\n  item: |\n  \tbad",
        "description: |\n   \n \tbad",
        "description: |2\n \tbad",
        "description: |\n \tgood\n\tx: bad",
        "description: \"quoted\n  example: |-\n  \tline\"\njunk:\n \tunexpected: thing",
        "description: |-\n \tok\nrepeat: first\nrepeat: second",
        "source: |-\n \tok\ndescription: *missing",
        "description: |-\n \tok\nx: &a [*a]",
        "description: |-\n \tok\nx: !<bad",
        "description: |-\n \tok\nflow: [\n \t\"quoted, @\"\n]\nrepeated: first\nrepeated: second",
        "flow: [\n \t# , @ is a comment\n foo\n]\ndescription: |-\n \tok\njunk:\n\tbad: true",
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody\n")).unwrap();
        assert!(grants.load().is_err(), "{yaml:?}");
    }
}

#[test]
fn implicit_content_tabs_keep_redefined_anchor_scope() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("tab-anchor.md");
    std::fs::write(
        &path,
        "---\nfirst: &a |-\n  \tearly\ndescription: *a\nsecond: &a >-\n  \tlater\nother: &b other\nargument-hint: *a\n---\nBody",
    )
    .unwrap();
    let snapshot = TemplateReadGrants { files: vec![path] }.load().unwrap();
    assert_eq!(snapshot[0].description, "\tearly");
    assert_eq!(snapshot[0].argument_hint.as_deref(), Some("\tlater"));
}

#[test]
fn deep_implicit_block_tabs_keep_folding_and_fence_whitespace() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deep-tabs.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    let indent = " ".repeat(10);
    let nested_indent = " ".repeat(24);
    for newline in ["\n", "\r\n", "\r"] {
        for (yaml, description, hint) in [
            (
                format!(
                    "description: >-\n{indent}\tfirst\n{indent}alpha\n{indent}beta\n{indent}  indented\n{indent}last\nargument-hint: |+\n{indent}\tanother\n{indent}"
                ),
                "\tfirst\nalpha beta\n  indented\nlast",
                "\tanother\n",
            ),
            (
                format!(
                    "before: &v |-\n \told\nouter:\n  - text: &v !!str >-\n{nested_indent}\tfirst\n{nested_indent}alpha\n{nested_indent}beta\ndescription: *v\nargument-hint: >-\n \tlast"
                ),
                "\tfirst\nalpha beta",
                "\tlast",
            ),
            (
                format!(
                    "flow: [ # pipe |\n \t\"literal, @\"\n]\nouter:\n  - text: &v !!str >-\n{nested_indent}\tfirst\n{nested_indent}alpha\n{nested_indent}beta\ndescription: *v\nafter: {{\n \t# , @ is a comment\n key: true\n}}\nargument-hint: |+\n{indent}\tlast\n{indent}"
                ),
                "\tfirst\nalpha beta",
                "\tlast\n",
            ),
        ] {
            let input = format!("---\n{yaml}\n---\nBody\n").replace('\n', newline);
            std::fs::write(&path, input).unwrap();
            let template = &grants.load().unwrap()[0];
            assert_eq!(template.description, description, "{yaml:?}");
            assert_eq!(template.argument_hint.as_deref(), Some(hint), "{yaml:?}");
            assert_eq!(template.body, "Body");
        }
    }
}

#[test]
fn deep_keep_chomp_retains_unfinished_space_line_at_fence() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("keep-tabs.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for (parent, increment, trailing_spaces) in [(0, 10, 1), (1, 10, 1), (2, 11, 2)] {
        let key_indent = " ".repeat(parent);
        let content_indent = " ".repeat(parent + increment);
        let unfinished = " ".repeat(trailing_spaces);
        for marker in ["|+", ">+"] {
            let yaml =
                format!("{key_indent}description: {marker}\n{content_indent}\ttext\n{unfinished}");
            for newline in ["\n", "\r\n", "\r"] {
                let input = format!("---\n{yaml}\n---\nBody").replace('\n', newline);
                std::fs::write(&path, input).unwrap();
                let template = &grants.load().unwrap()[0];
                assert_eq!(template.description, "\ttext\n", "{yaml:?}");
                assert_eq!(template.body, "Body");
            }
        }
    }
}

#[test]
fn deep_tab_recovery_preserves_the_block_end_and_invalid_indent() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deep-tabs.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for (yaml, diagnostic) in [
        (
            "description: >-\n          \tfirst\n         sibling: outside",
            "at line 2 column 11, while scanning a block scalar at line 1 column 14",
        ),
        (
            "description: >-\n          \tfirst\n         sibling: outside\nflow: [\n \t\"literal, @\"\n]",
            "at line 2 column 11, while scanning a block scalar at line 1 column 14",
        ),
        (
            "description: >-\n          \tfirst\n         \tbad",
            "at line 2 column 11, while scanning a block scalar at line 1 column 14",
        ),
        (
            "description: |-\n           \n          \tfirst",
            "at line 3 column 11, while scanning a block scalar at line 1 column 14",
        ),
        (
            "description: |-\n          \tfirst\nx: one\nx: two",
            "duplicate entry with key",
        ),
        (
            "source: |-\n          \tfirst\ndescription: *missing",
            "unknown anchor at line 3 column 14",
        ),
        (
            "description: !!int |-\n          \tfirst",
            "expected an integer at line 1 column 14",
        ),
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody\n")).unwrap();
        let error = grants.load().unwrap_err().to_string();
        assert!(error.contains(diagnostic), "{yaml:?}: {error}");
    }
}

#[test]
fn equal_indent_whitespace_tabs_match_nested_block_metadata() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("equal-tab.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for newline in ["\n", "\r\n", "\r"] {
        for (yaml, description, hint) in [
            ("outer:\n  value: &a |\n  \t\ndescription: *a", "\t\n", None),
            (
                "outer:\n  value: &a |\n  \t\n # note\ndescription: *a",
                "\t\n",
                None,
            ),
            (
                "outer:\n  value: &a >-\n  \t\n  # note\n  sibling: yes\ndescription: *a",
                "\t",
                None,
            ),
            (
                "outer:\n  value: &a |+\n  \t\n    # note\ndescription: *a",
                "\t\n  \n",
                None,
            ),
            (
                "outer:\n  value: &a |-\n  \t\n  description: *a",
                "\t",
                None,
            ),
            (
                "outer:\n  value: &a |+\n  \t# note\n  sibling: yes\ndescription: *a",
                "\t\n",
                None,
            ),
            (
                "outer:\n  value: &a |\n  \t# note\ndescription: *a",
                "\t\n",
                None,
            ),
            (
                "outer:\n  - &a >-\n  \t \t# colon: [fold] é\nargument-hint: *a",
                "Body",
                Some("\t \t"),
            ),
            (
                "outer:\n  value: &a |+\n  \t\n  \t  # finish\ndescription: *a",
                "\t\n\t  \n",
                None,
            ),
            (
                "outer:\n  value: &a |-\n    \t# literal\ndescription: *a",
                "\t# literal",
                None,
            ),
            (
                "flow: [\n \t\"literal, @\"\n]\nouter:\n  value: &a |\n  \t\ndescription: *a",
                "\t\n",
                None,
            ),
            (
                "outer:\n  - &a >-\n  \t\n  \t \nargument-hint: *a",
                "Body",
                Some("\t\n\t "),
            ),
            (
                "outer:\n  - value: &a !!str >+\n    \t\n      \ndescription: *a",
                "\t\n  \n",
                None,
            ),
            (
                "outer:\n  value: &a !!binary |-\n  \t\ndescription: *a",
                "Body",
                None,
            ),
        ] {
            let input = format!("---\n{yaml}\n---\nBody").replace('\n', newline);
            std::fs::write(&path, input).unwrap();
            let template = &grants
                .load()
                .unwrap_or_else(|err| panic!("{yaml:?}: {err}"))[0];
            assert_eq!(template.description, description, "{yaml:?}");
            assert_eq!(template.argument_hint.as_deref(), hint, "{yaml:?}");
        }
    }
}

#[test]
fn root_block_scalars_with_unindented_content_load_the_template_body() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("root-block.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for yaml in [
        "|-\n\ttext",
        "|-\nplain",
        "!!str >+\n\nplain\n\tmore",
        ">+\n\n\ttext\n next",
        "# header\n&root |\n\t # scalar content\n  more",
        "|\n\ttext\n...",
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody")).unwrap();
        let templates = grants
            .load()
            .unwrap_or_else(|err| panic!("{yaml:?}: {err}"));
        assert_eq!(templates[0].description, "Body", "{yaml:?}");
        assert_eq!(templates[0].argument_hint, None, "{yaml:?}");
        assert_eq!(templates[0].body, "Body", "{yaml:?}");
    }

    std::fs::write(&path, "---\n|\n\ttext\n...\nsecond: document\n---\nBody").unwrap();
    assert!(grants.load().is_err());
}

#[test]
fn mixed_indent_tab_blocks_recover_in_either_order() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("mixed-tabs.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    let equal = "outer:\n  value: &a |-\n  \t\ndescription: *a";
    for indent in [1, 9, 10, 17] {
        let positive = format!("argument-hint: >-\n{}\tliteral", " ".repeat(indent));
        for yaml in [
            format!("{equal}\n{positive}"),
            format!("{positive}\n{equal}"),
        ] {
            std::fs::write(&path, format!("---\n{yaml}\n---\nBody")).unwrap();
            let templates = grants
                .load()
                .unwrap_or_else(|err| panic!("{yaml:?}: {err}"));
            assert_eq!(templates[0].description, "\t", "{yaml:?}");
            assert_eq!(
                templates[0].argument_hint.as_deref(),
                Some("\tliteral"),
                "{yaml:?}"
            );
        }
    }

    std::fs::write(
        &path,
        "---\ndescription: |-\n          \tfirst\nouter:\n  scalar: |\n  \t\n---\nBody",
    )
    .unwrap();
    let templates = grants.load().unwrap();
    assert_eq!(templates[0].description, "\tfirst");
    assert_eq!(templates[0].argument_hint, None);

    std::fs::write(
        &path,
        format!("---\n{equal}\nargument-hint: |\n  \tvalue\nx: 1\nx: 2\n---\nBody"),
    )
    .unwrap();
    assert!(grants.load().is_err());
}

#[test]
fn equal_indent_tab_recovery_rejects_invalid_tab_and_control_content() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("equal-tab.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for yaml in [
        "description: |\n\t",
        "outer:\n  value: &a |\n \t\ndescription: *a",
        "outer:\n  value: &a |\n  \tword\ndescription: *a",
        "outer:\n  value: &a |\n   \n  \t\ndescription: *a",
        "outer:\n  value: &a |\n  \t\0\ndescription: *a",
        "outer:\n  value: &a |\n  \t\u{0008}\ndescription: *a",
        "outer:\n  value: &a |\n  \t\u{0085}\ndescription: *a",
        "outer:\n  value: &a |\n  \t\n\tbad: indented",
        "outer:\n  value: &a |\n  \t\nx: &r [*r]",
        "outer:\n  value: &a |\n  \t\nx: one\nx: two",
        "description: old\nouter:\n  value: &a |-\n  \t\n  description: *a",
        "outer:\n  value: &a |-\n  \t\n  sibling: yes\n  later: no\ndescription: *a",
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody")).unwrap();
        assert!(grants.load().is_err(), "{yaml:?}");
    }
}

#[test]
fn block_scalar_header_comments_require_a_separator() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("block-comment.md");
    let grants = TemplateReadGrants {
        files: vec![path.clone()],
    };
    for yaml in [
        "|1#no-space\n \tword",
        "description: >-1#no-space\n text",
        "description: &a !!str |+1#no-space\n text",
        "description: |#no-space",
        "\u{feff}|1#hello |1#comment\n \tword",
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody")).unwrap();
        let error = grants.load().unwrap_err().to_string();
        assert!(
            error.contains("block scalar header comment requires whitespace"),
            "{yaml:?}: {error}"
        );
    }
    for (yaml, expected) in [
        ("description: &a !!str |-1 # note\n text", "text"),
        ("description: >-1\t# note\n text", "text"),
        ("description: |-\n  |1#literal", "|1#literal"),
        ("description: \"|1#quoted\"", "|1#quoted"),
    ] {
        std::fs::write(&path, format!("---\n{yaml}\n---\nBody")).unwrap();
        let templates = grants
            .load()
            .unwrap_or_else(|error| panic!("{yaml:?}: {error}"));
        assert_eq!(templates[0].description, expected, "{yaml:?}");
    }
}
