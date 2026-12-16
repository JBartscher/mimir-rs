use mimirtool::commands::alerts::matcher_compat::{check_config, parse_matchers, warn_strict_mode};

fn cfg(matchers: &str) -> String {
    format!(
        "route:\n  receiver: r\n  routes:\n  - receiver: r\n    matchers: [{matchers}]\nreceivers:\n- name: r\n"
    )
}

fn run(config: &str, strict: bool) -> (Result<(), String>, String) {
    let mut out = Vec::new();
    let result = check_config(config, strict, &mut out);
    let text = String::from_utf8(out).unwrap();
    let normalized = text
        .lines()
        .map(|line| {
            let mut parts: Vec<String> = line.splitn(4, ' ').map(str::to_string).collect();
            if parts.len() == 4 {
                parts[2] = "time=T".into();
            }
            parts.join(" ")
        })
        .collect::<Vec<_>>()
        .join("\n");
    (result, normalized)
}

#[test]
fn strict_mode_rejects_classic_only_matchers() {
    let (res, out) = run(&cfg("'a=b c'"), true);
    assert_eq!(
        res.unwrap_err(),
        "4:5: unexpected c: expected a comma or close brace"
    );
    assert_eq!(out, "");
}

#[test]
fn fallback_mode_warns_on_stdout_with_go_fields() {
    let (res, out) = run(&cfg("'a=b c'"), false);
    assert!(res.is_ok());
    assert!(out.starts_with(
        "level=warn caller=parse.go:176 time=T msg=\"Alertmanager is moving to a new parser"
    ));
    assert!(out.ends_with(
        "input=\"a=b c\" origin=config err=\"4:5: unexpected c: expected a comma or close brace\" suggestion=\"a=\\\"b c\\\"\""
    ));
}

#[test]
fn disagreement_and_empty_inputs_warn_like_go() {
    let (res, out) = run(&cfg("''"), false);
    assert!(res.is_ok());
    assert_eq!(
        out,
        "level=warn caller=parse.go:183 time=T msg=\"Matchers input has disagreement\" input= origin=config"
    );
}

#[test]
fn valid_utf8_matchers_are_silent_in_both_modes() {
    for strict in [false, true] {
        let (res, out) = run(&cfg("'a=\"b\"', '\"föö\"=\"bar\"', 'c=~\"d+\"'"), strict);
        assert!(res.is_ok());
        assert_eq!(out, "");
    }
}

#[test]
fn inhibit_rules_are_checked() {
    let config = "route:\n  receiver: r\ninhibit_rules:\n- source_matchers: ['a=b']\n  target_matchers: ['c!=d e']\n  equal: [a]\nreceivers:\n- name: r\n";
    assert!(run(config, true).0.is_err());
    assert_eq!(run(config, false).1.lines().count(), 1);
}

#[test]
fn error_texts_match_go() {
    let mut sink = Vec::new();
    let cases = [
        (
            "a=\"b",
            true,
            "2:4: \"b: missing end \": expected label value",
        ),
        (
            "a ! b",
            true,
            "2:3: !: expected one of '=~': expected an operator such as '=', '!=', '=~' or '!~'",
        ),
        ("{a=b", true, "0:4: end of input: expected close brace"),
        (
            "a=\"b",
            false,
            "matcher value contains unescaped double quote: \"b",
        ),
        ("a ! b", false, "bad matcher format: a ! b"),
        (
            "a=\\\"b",
            true,
            "2:3: \\: invalid input: expected label value",
        ),
        (
            "a}",
            true,
            "1:2: unexpected }: expected an operator such as '=', '!=', '=~' or '!~'",
        ),
        ("}a=b", true, "0:1: }: expected opening brace"),
        ("{a=b}}", true, "5:6: }: expected end of input"),
        (
            "a=b,,c=d",
            true,
            "4:5: unexpected ,: expected a matcher or close brace after comma",
        ),
        ("a=b,,c=d", false, "bad matcher format: "),
    ];
    for (input, strict, want) in cases {
        let got = parse_matchers(input, "config", strict, &mut sink).unwrap_err();
        assert_eq!(got, want, "{input} strict={strict}");
    }
}

#[test]
fn strict_mode_warning_line() {
    let mut out = Vec::new();
    warn_strict_mode(&mut out);
    let text = String::from_utf8(out).unwrap();
    assert!(text.starts_with("level=warn caller=featurecontrol.go:160 time="));
    assert!(text.ends_with("msg=\"UTF-8 strict mode enabled\"\n"));
}
