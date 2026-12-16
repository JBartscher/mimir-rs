use mimirtool::commands::template_render::{TemplateRender, TemplateRenderCmd};

fn render(glob: String, text: &str) -> Result<String, String> {
    TemplateRender(&TemplateRenderCmd {
        template_files_globs: vec![glob],
        template_type: "text".into(),
        template_text: text.into(),
        template_data: None,
        tenant_id: "tenant".into(),
    })
}

fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("a.tmpl"),
        "{{ define \"probe\" }}works{{ end }}",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("b.tmpl"),
        "{{ define \"other\" }}x{{ end }}",
    )
    .unwrap();
    std::fs::create_dir(dir.path().join("d1")).unwrap();
    std::fs::write(
        dir.path().join("d1/p.tmpl"),
        "{{ define \"nested\" }}deep{{ end }}",
    )
    .unwrap();
    dir
}

#[test]
fn glob_character_class_matches_like_go() {
    let dir = fixture();
    let root = dir.path().display();
    let call = "{{ template \"probe\" . }}";
    assert_eq!(render(format!("{root}/a.tmpl"), call).unwrap(), "works");
    assert_eq!(render(format!("{root}/[ab].tmpl"), call).unwrap(), "works");
    assert_eq!(render(format!("{root}/[a-b].tmpl"), call).unwrap(), "works");
    assert_eq!(render(format!("{root}/[^b].tmpl"), call).unwrap(), "works");
    assert_eq!(render(format!("{root}/?.tmpl"), call).unwrap(), "works");
    assert_eq!(render(format!("{root}/\\a.tmpl"), call).unwrap(), "works");
    assert!(render(format!("{root}/[^a].tmpl"), call).is_err());
    assert!(render(format!("{root}/[c-z].tmpl"), call).is_err());
}

#[test]
fn glob_matches_per_component_and_rejects_bad_patterns() {
    let dir = fixture();
    let root = dir.path().display();
    assert_eq!(
        render(
            format!("{root}/d[0-9]/*.tmpl"),
            "{{ template \"nested\" . }}"
        )
        .unwrap(),
        "deep"
    );
    assert!(render(format!("{root}/*.tmpl"), "{{ template \"nested\" . }}").is_err());
    assert_eq!(
        render(format!("{root}/[a.tmpl"), "x").unwrap_err(),
        "syntax error in pattern"
    );
    assert_eq!(
        render(format!("{root}/a[.tmpl"), "x").unwrap_err(),
        "syntax error in pattern"
    );
}
