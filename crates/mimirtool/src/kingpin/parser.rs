//! kingpin tokenizer, parser and `Application.Parse` flow.
//!
//! Ported from github.com/alecthomas/kingpin/v2/{parser.go,flags.go,app.go,usage.go,global.go}.

use std::collections::{BTreeMap, BTreeSet};

use super::context::Context;
use super::help;
use super::model::{Arg, Cmd, Flag, APP};
use super::values;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TokenType {
    Short,
    Long,
    Arg,
    Error,
    Eol,
}

#[derive(Clone, Debug)]
struct Token {
    ty: TokenType,
    value: String,
}

impl Token {
    fn display(&self) -> String {
        match self.ty {
            TokenType::Short => format!("-{}", self.value),
            TokenType::Long => format!("--{}", self.value),
            TokenType::Arg => self.value.clone(),
            TokenType::Error => format!("error: {}", self.value),
            TokenType::Eol => "<EOL>".to_string(),
        }
    }
}

enum Element<'a> {
    Flag(&'a Flag, String),
    Arg(&'a Arg, String),
    Cmd(&'a Cmd),
}

struct ParseContext<'a> {
    selected: Vec<&'a Cmd>,
    args_only: bool,
    peek: Vec<Token>,
    argi: usize,
    args: Vec<String>,
    raw_args: Vec<String>,
    long: BTreeMap<String, &'a Flag>,
    short: BTreeMap<String, &'a Flag>,
    flag_order: Vec<&'a Flag>,
    arguments: Vec<&'a Arg>,
    argumenti: usize,
    elements: Vec<Element<'a>>,
}

impl<'a> ParseContext<'a> {
    fn new(args: &[String]) -> Self {
        Self {
            selected: Vec::new(),
            args_only: false,
            peek: Vec::new(),
            argi: 0,
            args: args.to_vec(),
            raw_args: args.to_vec(),
            long: BTreeMap::new(),
            short: BTreeMap::new(),
            flag_order: Vec::new(),
            arguments: Vec::new(),
            argumenti: 0,
            elements: Vec::new(),
        }
    }

    fn merge(&mut self, cmd: &'a Cmd) {
        for f in &cmd.flags {
            if let Some(s) = &f.short {
                self.short.insert(s.clone(), f);
            }
            self.long.insert(f.name.clone(), f);
            self.flag_order.push(f);
        }
        self.arguments.extend(cmd.args.iter());
    }

    fn matched_cmd(&mut self, cmd: &'a Cmd) {
        self.elements.push(Element::Cmd(cmd));
        self.merge(cmd);
        self.selected.push(cmd);
    }

    fn next_arg(&mut self) -> Option<&'a Arg> {
        let arg = *self.arguments.get(self.argumenti)?;
        if !arg.cumulative {
            self.argumenti += 1;
        }
        Some(arg)
    }

    fn advance(&mut self) {
        self.argi += 1;
        self.args.remove(0);
    }

    fn next(&mut self) -> Token {
        if let Some(t) = self.peek.pop() {
            return t;
        }
        if self.args.is_empty() {
            return Token {
                ty: TokenType::Eol,
                value: String::new(),
            };
        }
        if self.argi > 0 && self.argi <= self.raw_args.len() && self.raw_args[self.argi - 1] == "--"
        {
            self.args_only = true;
        }
        let arg = self.args[0].clone();
        self.advance();
        if self.args_only {
            return Token {
                ty: TokenType::Arg,
                value: arg,
            };
        }
        if arg == "--" {
            return self.next();
        }
        if let Some(rest) = arg.strip_prefix("--") {
            let mut parts = rest.splitn(2, '=');
            let name = parts.next().unwrap_or_default().to_string();
            if let Some(v) = parts.next() {
                self.peek.push(Token {
                    ty: TokenType::Arg,
                    value: v.to_string(),
                });
            }
            return Token {
                ty: TokenType::Long,
                value: name,
            };
        }
        if let Some(rest) = arg.strip_prefix('-') {
            let Some(c) = rest.chars().next() else {
                return Token {
                    ty: TokenType::Arg,
                    value: String::new(),
                };
            };
            let short = c.to_string();
            let tail = &rest[c.len_utf8()..];
            let is_bool = self.short.get(&short).map(|f| f.bool);
            if is_bool == Some(false) {
                if !tail.is_empty() {
                    self.peek.push(Token {
                        ty: TokenType::Arg,
                        value: tail.to_string(),
                    });
                }
                return Token {
                    ty: TokenType::Short,
                    value: short,
                };
            }
            if !tail.is_empty() {
                self.args.insert(0, format!("-{tail}"));
            }
            return Token {
                ty: TokenType::Short,
                value: short,
            };
        }
        if let Some(file) = arg.strip_prefix('@') {
            match expand_args_from_file(file) {
                Err(e) => {
                    return Token {
                        ty: TokenType::Error,
                        value: e,
                    }
                }
                Ok(expanded) => {
                    let rest = std::mem::take(&mut self.args);
                    self.args = expanded;
                    self.args.extend(rest);
                    return self.next();
                }
            }
        }
        Token {
            ty: TokenType::Arg,
            value: arg,
        }
    }

    fn peek_token(&mut self) -> Token {
        if self.peek.is_empty() {
            let t = self.next();
            self.peek.push(t);
        }
        self.peek.last().cloned().unwrap_or(Token {
            ty: TokenType::Eol,
            value: String::new(),
        })
    }

    fn eol(&mut self) -> bool {
        self.peek_token().ty == TokenType::Eol
    }

    fn error(&mut self) -> bool {
        self.peek_token().ty == TokenType::Error
    }

    fn full_command(&self) -> String {
        self.selected
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// `flagGroup.parse`.
    fn parse_flag(&mut self) -> Result<Option<&'a Flag>, String> {
        let token = self.peek_token();
        if !matches!(token.ty, TokenType::Long | TokenType::Short) {
            return Ok(None);
        }
        let flag_token = token.clone();
        let mut invert = false;
        let flag = if token.ty == TokenType::Long {
            let mut f = self.long.get(&token.value).copied();
            if f.is_none() {
                if let Some(stripped) = token.value.strip_prefix("no-") {
                    invert = true;
                    f = self.long.get(stripped).copied();
                }
            }
            f.ok_or_else(|| format!("unknown long flag '{}'", flag_token.display()))?
        } else {
            self.short
                .get(&token.value)
                .copied()
                .ok_or_else(|| format!("unknown short flag '{}'", flag_token.display()))?
        };
        self.next();
        let value = if flag.bool {
            if invert { "false" } else { "true" }.to_string()
        } else {
            if invert {
                self.peek.push(token);
                return Err(format!("unknown long flag '{}'", flag_token.display()));
            }
            let t = self.peek_token();
            if t.ty != TokenType::Arg {
                self.peek.push(t);
                return Err(format!(
                    "expected argument for flag '{}'",
                    flag_token.display()
                ));
            }
            self.next();
            t.value
        };
        self.elements.push(Element::Flag(flag, value));
        Ok(Some(flag))
    }
}

/// kingpin `ExpandArgsFromFile` (`@file` arguments, `EnableFileExpansion`).
fn expand_args_from_file(filename: &str) -> Result<Vec<String>, String> {
    if filename.is_empty() {
        return Err("expected @ file to expand arguments from".to_string());
    }
    let content = std::fs::read_to_string(filename).map_err(|e| {
        format!(
            "failed to open arguments file {filename:?}: {}",
            mimir_config::error::go_path_error("open", filename, &e)
        )
    })?;
    Ok(content
        .lines()
        .filter(|l| !l.starts_with('#') && !l.trim().is_empty())
        .map(str::to_string)
        .collect())
}

/// kingpin `parse(context, app)`.
fn parse<'a>(ctx: &mut ParseContext<'a>, app: &'a Cmd, ignore_default: bool) -> Result<(), String> {
    ctx.merge(app);
    let mut cmds: &'a Cmd = app;
    let mut ignore_default = ignore_default;
    'outer: while !ctx.eol() && !ctx.error() {
        let token = ctx.peek_token();
        match token.ty {
            TokenType::Long | TokenType::Short => match ctx.parse_flag() {
                Err(e) => {
                    if !ignore_default {
                        if let Some(cmd) = cmds.default_subcommand() {
                            ctx.matched_cmd(cmd);
                            cmds = cmd;
                            continue;
                        }
                    }
                    return Err(e);
                }
                Ok(Some(f)) if f.name == "help" && std::ptr::eq(f, &app.flags[0]) => {
                    ignore_default = true;
                }
                Ok(_) => {}
            },
            TokenType::Arg => {
                if !cmds.commands.is_empty() {
                    let mut selected_default = false;
                    let cmd = match cmds.command(&token.display()) {
                        Some(c) => c,
                        None => {
                            let d = if ignore_default {
                                None
                            } else {
                                cmds.default_subcommand()
                            };
                            match d {
                                Some(c) => {
                                    selected_default = true;
                                    c
                                }
                                None => {
                                    return Err(format!(
                                        "expected command but got {:?}",
                                        token.display()
                                    ))
                                }
                            }
                        }
                    };
                    if std::ptr::eq(cmds, app) && cmd.name == "help" {
                        ignore_default = true;
                    }
                    ctx.matched_cmd(cmd);
                    cmds = cmd;
                    if !selected_default {
                        ctx.next();
                    }
                } else if ctx.argumenti < ctx.arguments.len() {
                    let Some(arg) = ctx.next_arg() else {
                        break 'outer;
                    };
                    ctx.elements.push(Element::Arg(arg, token.display()));
                    ctx.next();
                } else {
                    break 'outer;
                }
            }
            TokenType::Eol | TokenType::Error => break 'outer,
        }
    }
    if !ignore_default {
        while let Some(cmd) = cmds.default_subcommand() {
            ctx.matched_cmd(cmd);
            cmds = cmd;
        }
    }
    if ctx.error() {
        return Err(ctx.peek_token().value);
    }
    if !ctx.eol() {
        return Err(format!("unexpected {}", ctx.peek_token().display()));
    }
    Ok(())
}

/// Pre-actions the caller implements, in kingpin's `applyPreActions` order.
pub enum PreAction<'p> {
    /// `app.PreAction` hooks (push-gateway setup, validate's logger).
    App,
    /// `--log.level` flag `PreAction(registerLogLevel)` (only when given on the command line).
    LogLevel(&'p str),
    /// A matched command's `PreAction`, by full command path.
    Command(&'p str),
}

pub trait Hooks {
    fn pre_action(&mut self, action: PreAction<'_>, ctx: &Context) -> Result<(), String>;
}

/// What `main` must do after parsing.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Run the selected command's action.
    Run(Context),
    /// Print and exit (help, usage, errors).
    Exit {
        code: i32,
        stdout: String,
        stderr: String,
    },
}

fn exit_err(argv0: &str, err: &str) -> Outcome {
    // kingpin.MustParse: `Fatalf("%s, try --help", err)` on the global CommandLine, whose name
    // is filepath.Base(os.Args[0]).
    Outcome::Exit {
        code: 1,
        stdout: String::new(),
        stderr: format!("{argv0}: error: {err}, try --help\n"),
    }
}

fn usage(path: &str) -> Outcome {
    Outcome::Exit {
        code: 0,
        stdout: String::new(),
        stderr: help::usage(path),
    }
}

#[derive(Default)]
struct Values {
    flags: BTreeMap<String, Vec<String>>,
    explicit: BTreeSet<String>,
    args: BTreeMap<String, Vec<String>>,
}

fn record(slot: &mut Vec<String>, cumulative: bool, v: String) {
    if !cumulative {
        slot.clear();
    }
    slot.push(v);
}

fn envar_value(name: &Option<String>) -> Option<String> {
    name.as_ref()
        .and_then(|n| std::env::var(n).ok())
        .filter(|v| !v.is_empty())
}

/// `FlagClause.setDefault` / `ArgClause.setDefault`.
fn set_default(
    ty: &str,
    enum_options: &[String],
    stat: Option<&str>,
    cumulative: bool,
    envar: &Option<String>,
    defaults: &[String],
    slot: &mut Vec<String>,
) -> Result<bool, String> {
    if let Some(env) = envar_value(envar) {
        if !cumulative {
            record(slot, false, values::set(ty, enum_options, stat, &env)?);
        } else {
            for line in env.split('\n').map(|l| l.strip_suffix('\r').unwrap_or(l)) {
                record(slot, true, values::set(ty, enum_options, stat, line)?);
            }
        }
        return Ok(true);
    }
    for d in defaults {
        record(slot, cumulative, values::set(ty, enum_options, stat, d)?);
    }
    Ok(false)
}

/// `Application.Parse` + `kingpin.MustParse` for `os.Args[1:]`.
pub fn parse_command_line(argv0: &str, args: &[String], hooks: &mut dyn Hooks) -> Outcome {
    let app: &Cmd = &APP;
    let mut ctx = ParseContext::new(args);
    let parse_err = parse(&mut ctx, app, false).err();

    // setDefaults (skipped entirely when --help or --version was given).
    let mut vals = Values::default();
    let help_or_version = ctx
        .elements
        .iter()
        .any(|e| matches!(e, Element::Flag(f, _) if f.name == "help" || f.name == "version"));
    if !help_or_version {
        let given: BTreeSet<&str> = ctx
            .elements
            .iter()
            .filter_map(|e| match e {
                Element::Flag(f, _) => Some(f.name.as_str()),
                _ => None,
            })
            .collect();
        for f in &ctx.flag_order {
            if given.contains(f.name.as_str()) {
                continue;
            }
            let slot = vals.flags.entry(f.name.clone()).or_default();
            match set_default(
                &f.ty,
                &f.enum_options,
                f.stat.as_deref(),
                f.cumulative,
                &f.envar,
                &f.default,
                slot,
            ) {
                Ok(true) => {
                    vals.explicit.insert(f.name.clone());
                }
                Ok(false) => {}
                Err(e) => return exit_err(argv0, &e),
            }
        }
        let given_args: BTreeSet<&str> = ctx
            .elements
            .iter()
            .filter_map(|e| match e {
                Element::Arg(a, _) => Some(a.name.as_str()),
                _ => None,
            })
            .collect();
        for a in &ctx.arguments {
            if given_args.contains(a.name.as_str()) {
                continue;
            }
            let slot = vals.args.entry(a.name.clone()).or_default();
            if let Err(e) = set_default(
                &a.ty,
                &a.enum_options,
                a.stat.as_deref(),
                a.cumulative,
                &a.envar,
                &a.default,
                slot,
            ) {
                return exit_err(argv0, &e);
            }
        }
    }

    // setValues.
    let mut set_values_err: Option<String> = None;
    {
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        let mut last_cmd: Option<&Cmd> = None;
        for e in &ctx.elements {
            match e {
                Element::Flag(f, v) => {
                    if seen.contains(f.name.as_str()) && !f.cumulative {
                        set_values_err = Some(format!("flag '{}' cannot be repeated", f.name));
                        break;
                    }
                    match values::set(&f.ty, &f.enum_options, f.stat.as_deref(), v) {
                        Ok(v) => {
                            let slot = vals.flags.entry(f.name.clone()).or_default();
                            if !seen.contains(f.name.as_str()) {
                                slot.clear();
                            }
                            record(slot, f.cumulative, v);
                            vals.explicit.insert(f.name.clone());
                        }
                        Err(err) => {
                            set_values_err = Some(err);
                            break;
                        }
                    }
                    seen.insert(f.name.as_str());
                }
                Element::Arg(a, v) => {
                    match values::set(&a.ty, &a.enum_options, a.stat.as_deref(), v) {
                        Ok(v) => {
                            let slot = vals.args.entry(a.name.clone()).or_default();
                            record(slot, a.cumulative, v);
                        }
                        Err(err) => {
                            set_values_err = Some(err);
                            break;
                        }
                    }
                }
                Element::Cmd(c) => last_cmd = Some(c),
            }
        }
        if set_values_err.is_none() {
            if let Some(c) = last_cmd {
                if !c.commands.is_empty() {
                    set_values_err = Some(format!(
                        "must select a subcommand of '{}'",
                        ctx.full_command()
                    ));
                }
            }
        }
    }

    let context = build_context(&ctx, &vals);

    // applyPreActions: app-level first, then every matched element in order.
    if let Err(e) = hooks.pre_action(PreAction::App, &context) {
        return exit_err(argv0, &e);
    }
    let mut path: Vec<&str> = Vec::new();
    for e in &ctx.elements {
        match e {
            Element::Flag(f, v) if std::ptr::eq(*f, flag_of(app, &f.name)) => match f.name.as_str()
            {
                "log.level" => {
                    if let Err(err) = hooks.pre_action(PreAction::LogLevel(v), &context) {
                        return exit_err(argv0, &err);
                    }
                }
                "help-long" => {
                    return Outcome::Exit {
                        code: 0,
                        stdout: help::help_long(&ctx.full_command()),
                        stderr: String::new(),
                    }
                }
                "help-man" => {
                    return Outcome::Exit {
                        code: 0,
                        stdout: help::man(),
                        stderr: String::new(),
                    }
                }
                _ => {}
            },
            Element::Cmd(c) => {
                path.push(&c.name);
                if path == ["help"] {
                    return help_command(&vals);
                }
                let p = path.join(" ");
                if let Err(err) = hooks.pre_action(PreAction::Command(&p), &context) {
                    return exit_err(argv0, &err);
                }
            }
            _ => {}
        }
    }

    if let Some(e) = parse_err {
        return exit_err(argv0, &e);
    }

    // maybeHelp: usage for the context re-parsed with ignoreDefault.
    if ctx.elements.iter().any(
        |e| matches!(e, Element::Flag(f, _) if f.name == "help" && std::ptr::eq(*f, &app.flags[0])),
    ) {
        let mut reparsed = ParseContext::new(&ctx.raw_args);
        let _ = parse(&mut reparsed, app, true);
        return usage(&reparsed.full_command());
    }

    if let Some(e) = set_values_err {
        return exit_err(argv0, &e);
    }

    // execute: validateRequired.
    let given: BTreeSet<&str> = ctx
        .elements
        .iter()
        .filter_map(|e| match e {
            Element::Flag(f, _) => Some(f.name.as_str()),
            _ => None,
        })
        .collect();
    let missing: Vec<String> = ctx
        .flag_order
        .iter()
        .filter(|f| {
            !given.contains(f.name.as_str())
                && f.required
                && f.default.is_empty()
                && envar_value(&f.envar).is_none()
        })
        .map(|f| format!("'--{}'", f.name))
        .collect();
    if !missing.is_empty() {
        return exit_err(
            argv0,
            &format!("required flag(s) {} not provided", missing.join(", ")),
        );
    }
    let given_args: BTreeSet<&str> = ctx
        .elements
        .iter()
        .filter_map(|e| match e {
            Element::Arg(a, _) => Some(a.name.as_str()),
            _ => None,
        })
        .collect();
    for a in &ctx.arguments {
        if !given_args.contains(a.name.as_str())
            && a.required
            && a.default.is_empty()
            && envar_value(&a.envar).is_none()
        {
            return exit_err(
                argv0,
                &format!("required argument '{}' not provided", a.name),
            );
        }
    }

    if ctx.selected.is_empty() {
        // ErrCommandNotSpecified: usage, exit 0.
        return usage("");
    }
    Outcome::Run(context)
}

fn flag_of<'a>(app: &'a Cmd, name: &str) -> &'a Flag {
    app.flags
        .iter()
        .find(|f| f.name == name)
        .unwrap_or(&app.flags[0])
}

/// The `help [<command>...]` command's PreAction: `Application.Usage(command)`.
fn help_command(vals: &Values) -> Outcome {
    let app: &Cmd = &APP;
    let command = vals.args.get("command").cloned().unwrap_or_default();
    let mut ctx = ParseContext::new(&command);
    if let Err(e) = parse(&mut ctx, app, true) {
        // FatalIfError uses the application's own name.
        return Outcome::Exit {
            code: 1,
            stdout: String::new(),
            stderr: format!("mimirtool: error: {e}\n"),
        };
    }
    usage(&ctx.full_command())
}

fn build_context(ctx: &ParseContext<'_>, vals: &Values) -> Context {
    let mut c = Context::new(ctx.selected.iter().map(|c| c.name.clone()).collect());
    for f in &ctx.flag_order {
        if let Some(vs) = vals.flags.get(&f.name) {
            let explicit = vals.explicit.contains(&f.name);
            for v in vs {
                c.set_flag(&f.name, v, explicit);
            }
        }
    }
    for a in &ctx.arguments {
        for v in vals.args.get(&a.name).into_iter().flatten() {
            c.push_arg(&a.name, v);
        }
    }
    c
}
