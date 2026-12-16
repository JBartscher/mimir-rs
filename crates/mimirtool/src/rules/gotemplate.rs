//! Ported from Go text/template/parse (lex.go, parse.go, node.go newNumber) and strconv
//! (Unquote, UnquoteChar, ParseInt/ParseUint base 0, ParseFloat syntax) as used by
//! github.com/prometheus/prometheus/template/template.go (Expander.ParseTest).

use std::collections::HashMap;

use mimir_promql::ast::go_quote;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ItemType {
    Error,
    Bool,
    Char,
    CharConstant,
    Comment,
    Complex,
    Assign,
    Declare,
    Eof,
    Field,
    Identifier,
    LeftDelim,
    LeftParen,
    Number,
    Pipe,
    RawString,
    RightDelim,
    RightParen,
    Space,
    String,
    Text,
    Variable,
    Keyword,
    Block,
    Break,
    Continue,
    Dot,
    Define,
    Else,
    End,
    If,
    Nil,
    Range,
    Template,
    With,
}

#[derive(Clone, Debug)]
struct Item {
    typ: ItemType,
    val: String,
    line: usize,
}

impl Item {
    fn eof() -> Self {
        Item {
            typ: ItemType::Eof,
            val: String::new(),
            line: 0,
        }
    }

    fn display(&self) -> String {
        if self.typ == ItemType::Eof {
            return "EOF".to_string();
        }
        if self.typ == ItemType::Error {
            return self.val.clone();
        }
        if self.typ > ItemType::Keyword {
            return format!("<{}>", self.val);
        }
        if self.val.len() > 10 {
            let truncated: String = self.val.chars().take(10).collect();
            return format!("{}...", go_quote(&truncated));
        }
        go_quote(&self.val)
    }
}

fn keyword(word: &str) -> Option<ItemType> {
    Some(match word {
        "." => ItemType::Dot,
        "block" => ItemType::Block,
        "break" => ItemType::Break,
        "continue" => ItemType::Continue,
        "define" => ItemType::Define,
        "else" => ItemType::Else,
        "end" => ItemType::End,
        "if" => ItemType::If,
        "range" => ItemType::Range,
        "nil" => ItemType::Nil,
        "template" => ItemType::Template,
        "with" => ItemType::With,
        _ => return None,
    })
}

const LEFT_DELIM: &str = "{{";
const RIGHT_DELIM: &str = "}}";
const LEFT_COMMENT: &str = "/*";
const RIGHT_COMMENT: &str = "*/";
const SPACE_CHARS: &[char] = &[' ', '\t', '\r', '\n'];
const TRIM_MARKER_LEN: usize = 2;
const RAW_QUOTE: char = '`';

#[derive(Clone, Copy)]
enum State {
    Text,
    LeftDelim,
    Comment,
    RightDelim,
    InsideAction,
    Space,
    Identifier,
    Field,
    Variable,
    Char,
    Number,
    Quote,
    RawQuote,
}

struct Lexer {
    input: String,
    pos: usize,
    start: usize,
    at_eof: bool,
    paren_depth: i64,
    line: usize,
    start_line: usize,
    item: Item,
    inside_action: bool,
}

fn is_space(r: char) -> bool {
    matches!(r, ' ' | '\t' | '\r' | '\n')
}

fn is_alphanumeric(r: char) -> bool {
    r == '_' || r.is_alphabetic() || r.is_numeric()
}

fn has_left_trim_marker(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2 && b[0] == b'-' && is_space(b[1] as char)
}

fn has_right_trim_marker(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2 && is_space(b[0] as char) && b[1] == b'-'
}

fn right_trim_length(s: &str) -> usize {
    s.len() - s.trim_end_matches(SPACE_CHARS).len()
}

fn left_trim_length(s: &str) -> usize {
    s.len() - s.trim_start_matches(SPACE_CHARS).len()
}

fn is_print(r: char) -> bool {
    r == ' '
        || !(r.is_control()
            || r.is_whitespace()
            || ('\u{200b}'..='\u{200f}').contains(&r)
            || r == '\u{feff}')
}

fn format_unicode(r: Option<char>) -> String {
    match r {
        None => "U+FFFFFFFFFFFFFFFF".to_string(),
        Some(r) if is_print(r) => format!("U+{:04X} '{}'", r as u32, r),
        Some(r) => format!("U+{:04X}", r as u32),
    }
}

impl Lexer {
    fn new(input: &str) -> Self {
        Lexer {
            input: input.to_string(),
            pos: 0,
            start: 0,
            at_eof: false,
            paren_depth: 0,
            line: 1,
            start_line: 1,
            item: Item::eof(),
            inside_action: false,
        }
    }

    fn next(&mut self) -> Option<char> {
        if self.pos >= self.input.len() {
            self.at_eof = true;
            return None;
        }
        let r = self.input[self.pos..].chars().next()?;
        self.pos += r.len_utf8();
        if r == '\n' {
            self.line += 1;
        }
        Some(r)
    }

    fn peek(&mut self) -> Option<char> {
        let r = self.next();
        self.backup();
        r
    }

    fn backup(&mut self) {
        if !self.at_eof && self.pos > 0 {
            if let Some(r) = self.input[..self.pos].chars().next_back() {
                self.pos -= r.len_utf8();
                if r == '\n' {
                    self.line -= 1;
                }
            }
        }
    }

    fn this_item(&mut self, typ: ItemType) -> Item {
        let item = Item {
            typ,
            val: self.input[self.start..self.pos].to_string(),
            line: self.start_line,
        };
        self.start = self.pos;
        self.start_line = self.line;
        item
    }

    fn emit(&mut self, typ: ItemType) -> Option<State> {
        self.item = self.this_item(typ);
        None
    }

    fn ignore(&mut self) {
        self.line += self.input[self.start..self.pos].matches('\n').count();
        self.start = self.pos;
        self.start_line = self.line;
    }

    fn accept(&mut self, valid: &str) -> bool {
        if self.next().is_some_and(|r| valid.contains(r)) {
            return true;
        }
        self.backup();
        false
    }

    fn accept_run(&mut self, valid: &str) {
        while self.next().is_some_and(|r| valid.contains(r)) {}
        self.backup();
    }

    fn errorf(&mut self, message: String) -> Option<State> {
        self.item = Item {
            typ: ItemType::Error,
            val: message,
            line: self.start_line,
        };
        self.start = 0;
        self.pos = 0;
        self.input.clear();
        None
    }

    fn next_item(&mut self) -> Item {
        self.item = Item {
            typ: ItemType::Eof,
            val: "EOF".to_string(),
            line: self.start_line,
        };
        let mut state = if self.inside_action {
            State::InsideAction
        } else {
            State::Text
        };
        loop {
            let next = match state {
                State::Text => self.lex_text(),
                State::LeftDelim => self.lex_left_delim(),
                State::Comment => self.lex_comment(),
                State::RightDelim => self.lex_right_delim(),
                State::InsideAction => self.lex_inside_action(),
                State::Space => self.lex_space(),
                State::Identifier => self.lex_identifier(),
                State::Field => self.lex_field_or_variable(ItemType::Field),
                State::Variable => self.lex_variable(),
                State::Char => self.lex_quoted(
                    '\'',
                    "unterminated character constant",
                    ItemType::CharConstant,
                ),
                State::Number => self.lex_number(),
                State::Quote => {
                    self.lex_quoted('"', "unterminated quoted string", ItemType::String)
                }
                State::RawQuote => self.lex_raw_quote(),
            };
            match next {
                Some(next) => state = next,
                None => return self.item.clone(),
            }
        }
    }

    fn lex_text(&mut self) -> Option<State> {
        if let Some(x) = self.input[self.pos..].find(LEFT_DELIM) {
            if x > 0 {
                self.pos += x;
                let mut trim_length = 0;
                let delim_end = self.pos + LEFT_DELIM.len();
                if has_left_trim_marker(&self.input[delim_end..]) {
                    trim_length = right_trim_length(&self.input[self.start..self.pos]);
                }
                self.pos -= trim_length;
                self.line += self.input[self.start..self.pos].matches('\n').count();
                let item = self.this_item(ItemType::Text);
                self.pos += trim_length;
                self.ignore();
                if !item.val.is_empty() {
                    self.item = item;
                    return None;
                }
            }
            return Some(State::LeftDelim);
        }
        self.pos = self.input.len();
        if self.pos > self.start {
            self.line += self.input[self.start..self.pos].matches('\n').count();
            return self.emit(ItemType::Text);
        }
        self.emit(ItemType::Eof)
    }

    fn at_right_delim(&self) -> (bool, bool) {
        let rest = &self.input[self.pos..];
        if has_right_trim_marker(rest) && rest[TRIM_MARKER_LEN..].starts_with(RIGHT_DELIM) {
            return (true, true);
        }
        if rest.starts_with(RIGHT_DELIM) {
            return (true, false);
        }
        (false, false)
    }

    fn lex_left_delim(&mut self) -> Option<State> {
        self.pos += LEFT_DELIM.len();
        let trim_space = has_left_trim_marker(&self.input[self.pos..]);
        let after_marker = if trim_space { TRIM_MARKER_LEN } else { 0 };
        if self.input[self.pos + after_marker..].starts_with(LEFT_COMMENT) {
            self.pos += after_marker;
            self.ignore();
            return Some(State::Comment);
        }
        let item = self.this_item(ItemType::LeftDelim);
        self.inside_action = true;
        self.pos += after_marker;
        self.ignore();
        self.paren_depth = 0;
        self.item = item;
        None
    }

    fn lex_comment(&mut self) -> Option<State> {
        self.pos += LEFT_COMMENT.len();
        let Some(x) = self.input[self.pos..].find(RIGHT_COMMENT) else {
            return self.errorf("unclosed comment".to_string());
        };
        self.pos += x + RIGHT_COMMENT.len();
        let (delim, trim_space) = self.at_right_delim();
        if !delim {
            return self.errorf("comment ends before closing delimiter".to_string());
        }
        self.line += self.input[self.start..self.pos].matches('\n').count();
        let _comment = self.this_item(ItemType::Comment);
        if trim_space {
            self.pos += TRIM_MARKER_LEN;
        }
        self.pos += RIGHT_DELIM.len();
        if trim_space {
            self.pos += left_trim_length(&self.input[self.pos..]);
        }
        self.ignore();
        Some(State::Text)
    }

    fn lex_right_delim(&mut self) -> Option<State> {
        let (_, trim_space) = self.at_right_delim();
        if trim_space {
            self.pos += TRIM_MARKER_LEN;
            self.ignore();
        }
        self.pos += RIGHT_DELIM.len();
        let item = self.this_item(ItemType::RightDelim);
        if trim_space {
            self.pos += left_trim_length(&self.input[self.pos..]);
            self.ignore();
        }
        self.inside_action = false;
        self.item = item;
        None
    }

    fn lex_inside_action(&mut self) -> Option<State> {
        let (delim, _) = self.at_right_delim();
        if delim {
            if self.paren_depth == 0 {
                return Some(State::RightDelim);
            }
            return self.errorf("unclosed left paren".to_string());
        }
        let Some(r) = self.next() else {
            return self.errorf("unclosed action".to_string());
        };
        match r {
            r if is_space(r) => {
                self.backup();
                Some(State::Space)
            }
            '=' => self.emit(ItemType::Assign),
            ':' => {
                if self.next() != Some('=') {
                    return self.errorf("expected :=".to_string());
                }
                self.emit(ItemType::Declare)
            }
            '|' => self.emit(ItemType::Pipe),
            '"' => Some(State::Quote),
            RAW_QUOTE => Some(State::RawQuote),
            '$' => Some(State::Variable),
            '\'' => Some(State::Char),
            '.' => {
                if self.pos < self.input.len() {
                    let b = self.input.as_bytes()[self.pos];
                    if !b.is_ascii_digit() {
                        return Some(State::Field);
                    }
                }
                self.backup();
                Some(State::Number)
            }
            '+' | '-' | '0'..='9' => {
                self.backup();
                Some(State::Number)
            }
            r if is_alphanumeric(r) => {
                self.backup();
                Some(State::Identifier)
            }
            '(' => {
                self.paren_depth += 1;
                self.emit(ItemType::LeftParen)
            }
            ')' => {
                self.paren_depth -= 1;
                if self.paren_depth < 0 {
                    return self.errorf("unexpected right paren".to_string());
                }
                self.emit(ItemType::RightParen)
            }
            r if (' '..='~').contains(&r) => self.emit(ItemType::Char),
            r => self.errorf(format!(
                "unrecognized character in action: {}",
                format_unicode(Some(r))
            )),
        }
    }

    fn lex_space(&mut self) -> Option<State> {
        let mut num_spaces = 0;
        while self.peek().is_some_and(is_space) {
            self.next();
            num_spaces += 1;
        }
        let rest = &self.input[self.pos - 1..];
        if has_right_trim_marker(rest) && rest[TRIM_MARKER_LEN..].starts_with(RIGHT_DELIM) {
            self.backup();
            if num_spaces == 1 {
                return Some(State::RightDelim);
            }
        }
        self.emit(ItemType::Space)
    }

    fn lex_identifier(&mut self) -> Option<State> {
        loop {
            let r = self.next();
            if r.is_some_and(is_alphanumeric) {
                continue;
            }
            self.backup();
            let word = self.input[self.start..self.pos].to_string();
            if !self.at_terminator() {
                return self.errorf(format!("bad character {}", format_unicode(r)));
            }
            if let Some(item) = keyword(&word).filter(|item| *item > ItemType::Keyword) {
                return self.emit(item);
            }
            if word.starts_with('.') {
                return self.emit(ItemType::Field);
            }
            if word == "true" || word == "false" {
                return self.emit(ItemType::Bool);
            }
            return self.emit(ItemType::Identifier);
        }
    }

    fn lex_variable(&mut self) -> Option<State> {
        if self.at_terminator() {
            return self.emit(ItemType::Variable);
        }
        self.lex_field_or_variable(ItemType::Variable)
    }

    fn lex_field_or_variable(&mut self, typ: ItemType) -> Option<State> {
        if self.at_terminator() {
            if typ == ItemType::Variable {
                return self.emit(ItemType::Variable);
            }
            return self.emit(ItemType::Dot);
        }
        let mut r;
        loop {
            r = self.next();
            if !r.is_some_and(is_alphanumeric) {
                self.backup();
                break;
            }
        }
        if !self.at_terminator() {
            return self.errorf(format!("bad character {}", format_unicode(r)));
        }
        self.emit(typ)
    }

    fn at_terminator(&mut self) -> bool {
        match self.peek() {
            Some(r) if is_space(r) => return true,
            None | Some('.' | ',' | '|' | ':' | ')' | '(') => return true,
            _ => {}
        }
        self.input[self.pos..].starts_with(RIGHT_DELIM)
    }

    fn lex_quoted(&mut self, quote: char, unterminated: &str, typ: ItemType) -> Option<State> {
        loop {
            match self.next() {
                Some('\\') => match self.next() {
                    Some(r) if r != '\n' => {}
                    _ => return self.errorf(unterminated.to_string()),
                },
                None | Some('\n') => return self.errorf(unterminated.to_string()),
                Some(r) if r == quote => break,
                _ => {}
            }
        }
        self.emit(typ)
    }

    fn lex_raw_quote(&mut self) -> Option<State> {
        loop {
            match self.next() {
                None => return self.errorf("unterminated raw quoted string".to_string()),
                Some(RAW_QUOTE) => break,
                _ => {}
            }
        }
        self.emit(ItemType::RawString)
    }

    fn lex_number(&mut self) -> Option<State> {
        if !self.scan_number() {
            let text = self.input[self.start..self.pos].to_string();
            return self.errorf(format!("bad number syntax: {}", go_quote(&text)));
        }
        if let Some('+' | '-') = self.peek() {
            if !self.scan_number() || self.input.as_bytes()[self.pos - 1] != b'i' {
                let text = self.input[self.start..self.pos].to_string();
                return self.errorf(format!("bad number syntax: {}", go_quote(&text)));
            }
            return self.emit(ItemType::Complex);
        }
        self.emit(ItemType::Number)
    }

    fn scan_number(&mut self) -> bool {
        self.accept("+-");
        let mut digits = "0123456789_";
        if self.accept("0") {
            if self.accept("xX") {
                digits = "0123456789abcdefABCDEF_";
            } else if self.accept("oO") {
                digits = "01234567_";
            } else if self.accept("bB") {
                digits = "01_";
            }
        }
        self.accept_run(digits);
        if self.accept(".") {
            self.accept_run(digits);
        }
        if digits.len() == 10 + 1 && self.accept("eE") {
            self.accept("+-");
            self.accept_run("0123456789_");
        }
        if digits.len() == 16 + 6 + 1 && self.accept("pP") {
            self.accept("+-");
            self.accept_run("0123456789_");
        }
        self.accept("i");
        if self.peek().is_some_and(is_alphanumeric) {
            self.next();
            return false;
        }
        true
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Node {
    Text(bool),
    Comment,
    Action,
    If,
    Range,
    With,
    Template,
    Break,
    Continue,
    End,
    Else,
    Identifier,
    Dot,
    Nil,
    Variable,
    Field,
    Chain,
    Pipe,
    Bool(bool),
    Number(String),
    Str(String),
}

impl Node {
    fn string(&self) -> String {
        match self {
            Node::End => "{{end}}".to_string(),
            Node::Else => "{{else}}".to_string(),
            Node::Dot => ".".to_string(),
            Node::Nil => "nil".to_string(),
            Node::Bool(value) => value.to_string(),
            Node::Number(text) | Node::Str(text) => text.clone(),
            other => format!("{other:?}"),
        }
    }
}

fn is_empty_tree(nodes: &[Node]) -> bool {
    nodes
        .iter()
        .all(|node| matches!(node, Node::Text(true) | Node::Comment))
}

type ParseResult<T> = Result<T, String>;

struct Tree<'a> {
    name: String,
    parse_name: String,
    lex: &'a mut Lexer,
    tree_set: &'a mut HashMap<String, bool>,
    funcs: &'a [&'a str],
    token: [Item; 3],
    peek_count: usize,
    vars: Vec<String>,
    action_line: usize,
    range_depth: usize,
    stack_depth: usize,
}

const MAX_STACK_DEPTH: usize = 10000;

impl<'a> Tree<'a> {
    fn new(
        name: String,
        parse_name: String,
        lex: &'a mut Lexer,
        tree_set: &'a mut HashMap<String, bool>,
        funcs: &'a [&'a str],
    ) -> Self {
        Tree {
            name,
            parse_name,
            lex,
            tree_set,
            funcs,
            token: [Item::eof(), Item::eof(), Item::eof()],
            peek_count: 0,
            vars: vec!["$".to_string()],
            action_line: 0,
            range_depth: 0,
            stack_depth: 0,
        }
    }

    fn sub_tree(&mut self, name: String) -> Tree<'_> {
        Tree::new(
            name,
            self.parse_name.clone(),
            &mut *self.lex,
            &mut *self.tree_set,
            self.funcs,
        )
    }

    fn next(&mut self) -> Item {
        if self.peek_count > 0 {
            self.peek_count -= 1;
        } else {
            self.token[0] = self.lex.next_item();
        }
        self.token[self.peek_count].clone()
    }

    fn backup(&mut self) {
        self.peek_count += 1;
    }

    fn backup2(&mut self, t1: Item) {
        self.token[1] = t1;
        self.peek_count = 2;
    }

    fn backup3(&mut self, t2: Item, t1: Item) {
        self.token[1] = t1;
        self.token[2] = t2;
        self.peek_count = 3;
    }

    fn peek(&mut self) -> Item {
        if self.peek_count > 0 {
            return self.token[self.peek_count - 1].clone();
        }
        self.peek_count = 1;
        self.token[0] = self.lex.next_item();
        self.token[0].clone()
    }

    fn next_non_space(&mut self) -> Item {
        loop {
            let token = self.next();
            if token.typ != ItemType::Space {
                return token;
            }
        }
    }

    fn peek_non_space(&mut self) -> Item {
        let token = self.next_non_space();
        self.backup();
        token
    }

    fn errorf<T>(&self, message: impl AsRef<str>) -> ParseResult<T> {
        Err(format!(
            "template: {}:{}: {}",
            self.parse_name,
            self.token[0].line,
            message.as_ref()
        ))
    }

    fn expect(&mut self, expected: ItemType, context: &str) -> ParseResult<Item> {
        let token = self.next_non_space();
        if token.typ != expected {
            return self.unexpected(&token, context);
        }
        Ok(token)
    }

    fn expect_one_of(&mut self, e1: ItemType, e2: ItemType, context: &str) -> ParseResult<Item> {
        let token = self.next_non_space();
        if token.typ != e1 && token.typ != e2 {
            return self.unexpected(&token, context);
        }
        Ok(token)
    }

    fn unexpected<T>(&self, token: &Item, context: &str) -> ParseResult<T> {
        if token.typ == ItemType::Error {
            let mut extra = String::new();
            if self.action_line != 0 && self.action_line != token.line {
                extra = format!(
                    " in action started at {}:{}",
                    self.parse_name, self.action_line
                );
                if token.val.ends_with(" action") {
                    extra = extra[" in action".len()..].to_string();
                }
            }
            return self.errorf(format!("{}{}", token.display(), extra));
        }
        self.errorf(format!("unexpected {} in {}", token.display(), context))
    }

    fn has_function(&self, name: &str) -> bool {
        self.funcs.contains(&name) || BUILTINS.contains(&name)
    }

    fn add(&mut self, root: &[Node]) -> ParseResult<()> {
        let empty = is_empty_tree(root);
        match self.tree_set.get(&self.name) {
            Some(true) => {
                if !empty {
                    return self.errorf(format!(
                        "template: multiple definition of template {}",
                        go_quote(&self.name)
                    ));
                }
            }
            _ => {
                self.tree_set.insert(self.name.clone(), !empty);
            }
        }
        Ok(())
    }

    fn parse(&mut self) -> ParseResult<Vec<Node>> {
        let mut root = Vec::new();
        self.peek();
        while self.peek().typ != ItemType::Eof {
            if self.peek().typ == ItemType::LeftDelim {
                let delim = self.next();
                if self.next_non_space().typ == ItemType::Define {
                    let mut definition = self.sub_tree("definition".to_string());
                    definition.parse_definition()?;
                    continue;
                }
                self.backup2(delim);
            }
            let node = self.text_or_action()?;
            match node {
                Node::End | Node::Else => {
                    return self.errorf(format!("unexpected {}", node.string()))
                }
                node => root.push(node),
            }
        }
        Ok(root)
    }

    fn parse_definition(&mut self) -> ParseResult<()> {
        const CONTEXT: &str = "define clause";
        let name = self.expect_one_of(ItemType::String, ItemType::RawString, CONTEXT)?;
        self.name = match unquote(&name.val) {
            Ok(name) => name,
            Err(err) => return self.errorf(err),
        };
        self.expect(ItemType::RightDelim, CONTEXT)?;
        let (root, end) = self.item_list()?;
        if end != Node::End {
            return self.errorf(format!("unexpected {} in {}", end.string(), CONTEXT));
        }
        self.add(&root)
    }

    fn item_list(&mut self) -> ParseResult<(Vec<Node>, Node)> {
        let mut list = Vec::new();
        self.peek_non_space();
        while self.peek_non_space().typ != ItemType::Eof {
            let node = self.text_or_action()?;
            if matches!(node, Node::End | Node::Else) {
                return Ok((list, node));
            }
            list.push(node);
        }
        self.errorf("unexpected EOF")
    }

    fn text_or_action(&mut self) -> ParseResult<Node> {
        let token = self.next_non_space();
        match token.typ {
            ItemType::Text => Ok(Node::Text(token.val.trim().is_empty())),
            ItemType::LeftDelim => {
                self.action_line = token.line;
                let result = self.action();
                self.action_line = 0;
                result
            }
            ItemType::Comment => Ok(Node::Comment),
            _ => self.unexpected(&token, "input"),
        }
    }

    fn action(&mut self) -> ParseResult<Node> {
        let token = self.next_non_space();
        match token.typ {
            ItemType::Block => return self.block_control(),
            ItemType::Break => return self.loop_control("{{break}}", Node::Break),
            ItemType::Continue => return self.loop_control("{{continue}}", Node::Continue),
            ItemType::Else => return self.else_control(),
            ItemType::End => {
                self.expect(ItemType::RightDelim, "end")?;
                return Ok(Node::End);
            }
            ItemType::If => return self.parse_control("if").map(|_| Node::If),
            ItemType::Range => return self.parse_control("range").map(|_| Node::Range),
            ItemType::Template => return self.template_control(),
            ItemType::With => return self.parse_control("with").map(|_| Node::With),
            _ => {}
        }
        self.backup();
        self.peek();
        self.pipeline("command", ItemType::RightDelim)?;
        Ok(Node::Action)
    }

    fn loop_control(&mut self, context: &str, node: Node) -> ParseResult<Node> {
        let token = self.next_non_space();
        if token.typ != ItemType::RightDelim {
            return self.unexpected(&token, context);
        }
        if self.range_depth == 0 {
            return self.errorf(format!("{context} outside {{{{range}}}}"));
        }
        Ok(node)
    }

    fn pipeline(&mut self, context: &str, end: ItemType) -> ParseResult<()> {
        self.peek_non_space();
        let mut first_args = Vec::new();
        let mut decls = 0;
        loop {
            let v = self.peek_non_space();
            if v.typ == ItemType::Variable {
                self.next();
                let token_after_variable = self.peek();
                let next = self.peek_non_space();
                if next.typ == ItemType::Assign || next.typ == ItemType::Declare {
                    self.next_non_space();
                    self.vars.push(v.val.clone());
                } else if next.typ == ItemType::Char && next.val == "," {
                    self.next_non_space();
                    decls += 1;
                    self.vars.push(v.val.clone());
                    if context == "range" && decls < 2 {
                        match self.peek_non_space().typ {
                            ItemType::Variable | ItemType::RightDelim | ItemType::RightParen => {
                                continue
                            }
                            _ => return self.errorf("range can only initialize variables"),
                        }
                    }
                    return self.errorf(format!("too many declarations in {context}"));
                } else if token_after_variable.typ == ItemType::Space {
                    self.backup3(v, token_after_variable);
                } else {
                    self.backup2(v);
                }
            }
            break;
        }
        loop {
            let token = self.next_non_space();
            if token.typ == end {
                if first_args.is_empty() {
                    return self.errorf(format!("missing value for {context}"));
                }
                for (i, first) in first_args.iter().enumerate().skip(1) {
                    if matches!(
                        first,
                        Node::Bool(_) | Node::Dot | Node::Nil | Node::Number(_) | Node::Str(_)
                    ) {
                        return self.errorf(format!(
                            "non executable command in pipeline stage {}",
                            i + 1
                        ));
                    }
                }
                return Ok(());
            }
            match token.typ {
                ItemType::Bool
                | ItemType::CharConstant
                | ItemType::Complex
                | ItemType::Dot
                | ItemType::Field
                | ItemType::Identifier
                | ItemType::Number
                | ItemType::Nil
                | ItemType::RawString
                | ItemType::String
                | ItemType::Variable
                | ItemType::LeftParen => {
                    self.backup();
                    let first = self.command()?;
                    first_args.push(first);
                }
                _ => return self.unexpected(&token, context),
            }
        }
    }

    fn parse_control(&mut self, context: &str) -> ParseResult<()> {
        let saved = self.vars.len();
        let result = self.parse_control_inner(context);
        self.vars.truncate(saved);
        result
    }

    fn parse_control_inner(&mut self, context: &str) -> ParseResult<()> {
        self.pipeline(context, ItemType::RightDelim)?;
        if context == "range" {
            self.range_depth += 1;
        }
        let (_, next) = self.item_list()?;
        if context == "range" {
            self.range_depth -= 1;
        }
        if next == Node::Else {
            if context == "if" && self.peek().typ == ItemType::If {
                self.next();
                self.parse_control("if")?;
            } else if context == "with" && self.peek().typ == ItemType::With {
                self.next();
                self.parse_control("with")?;
            } else {
                let (_, next) = self.item_list()?;
                if next != Node::End {
                    return self.errorf(format!("expected end; found {}", next.string()));
                }
            }
        }
        Ok(())
    }

    fn else_control(&mut self) -> ParseResult<Node> {
        let peek = self.peek_non_space();
        if peek.typ == ItemType::If || peek.typ == ItemType::With {
            return Ok(Node::Else);
        }
        self.expect(ItemType::RightDelim, "else")?;
        Ok(Node::Else)
    }

    fn block_control(&mut self) -> ParseResult<Node> {
        const CONTEXT: &str = "block clause";
        let token = self.next_non_space();
        let name = self.parse_template_name(&token, CONTEXT)?;
        self.pipeline(CONTEXT, ItemType::RightDelim)?;
        let end = {
            let mut block = self.sub_tree(name);
            let (root, end) = block.item_list()?;
            if end == Node::End {
                block.add(&root)?;
            }
            end
        };
        if end != Node::End {
            return self.errorf(format!("unexpected {} in {}", end.string(), CONTEXT));
        }
        Ok(Node::Template)
    }

    fn template_control(&mut self) -> ParseResult<Node> {
        const CONTEXT: &str = "template clause";
        let token = self.next_non_space();
        self.parse_template_name(&token, CONTEXT)?;
        if self.next_non_space().typ != ItemType::RightDelim {
            self.backup();
            self.pipeline(CONTEXT, ItemType::RightDelim)?;
        }
        Ok(Node::Template)
    }

    fn parse_template_name(&mut self, token: &Item, context: &str) -> ParseResult<String> {
        match token.typ {
            ItemType::String | ItemType::RawString => match unquote(&token.val) {
                Ok(name) => Ok(name),
                Err(err) => self.errorf(err),
            },
            _ => self.unexpected(token, context),
        }
    }

    fn command(&mut self) -> ParseResult<Node> {
        self.peek_non_space();
        let mut args = Vec::new();
        loop {
            self.peek_non_space();
            if let Some(operand) = self.operand()? {
                args.push(operand);
            }
            let token = self.next();
            match token.typ {
                ItemType::Space => continue,
                ItemType::RightDelim | ItemType::RightParen => self.backup(),
                ItemType::Pipe => {}
                _ => return self.unexpected(&token, "operand"),
            }
            break;
        }
        if args.is_empty() {
            return self.errorf("empty command");
        }
        Ok(args.swap_remove(0))
    }

    fn operand(&mut self) -> ParseResult<Option<Node>> {
        let Some(node) = self.term()? else {
            return Ok(None);
        };
        if self.peek().typ == ItemType::Field {
            while self.peek().typ == ItemType::Field {
                self.next();
            }
            return match node {
                Node::Field => Ok(Some(Node::Field)),
                Node::Variable => Ok(Some(Node::Variable)),
                Node::Bool(_) | Node::Str(_) | Node::Number(_) | Node::Nil | Node::Dot => self
                    .errorf(format!(
                        "unexpected . after term {}",
                        go_quote(&node.string())
                    )),
                _ => Ok(Some(Node::Chain)),
            };
        }
        Ok(Some(node))
    }

    fn term(&mut self) -> ParseResult<Option<Node>> {
        let token = self.next_non_space();
        let node = match token.typ {
            ItemType::Identifier => {
                if !self.has_function(&token.val) {
                    return self.errorf(format!("function {} not defined", go_quote(&token.val)));
                }
                Node::Identifier
            }
            ItemType::Dot => Node::Dot,
            ItemType::Nil => Node::Nil,
            ItemType::Variable => {
                let ident = token.val.split('.').next().unwrap_or_default();
                if !self.vars.iter().any(|name| name == ident) {
                    return self.errorf(format!("undefined variable {}", go_quote(ident)));
                }
                Node::Variable
            }
            ItemType::Field => Node::Field,
            ItemType::Bool => Node::Bool(token.val == "true"),
            ItemType::CharConstant | ItemType::Complex | ItemType::Number => {
                if let Err(err) = check_number(&token.val, token.typ) {
                    return self.errorf(err);
                }
                Node::Number(token.val)
            }
            ItemType::LeftParen => {
                if self.stack_depth >= MAX_STACK_DEPTH {
                    return self.errorf("max expression depth exceeded");
                }
                self.stack_depth += 1;
                let result = self.pipeline("parenthesized pipeline", ItemType::RightParen);
                self.stack_depth -= 1;
                result?;
                Node::Pipe
            }
            ItemType::String | ItemType::RawString => {
                if let Err(err) = unquote(&token.val) {
                    return self.errorf(err);
                }
                Node::Str(token.val)
            }
            _ => {
                self.backup();
                return Ok(None);
            }
        };
        Ok(Some(node))
    }
}

const BUILTINS: &[&str] = &[
    "and", "call", "html", "index", "slice", "js", "len", "not", "or", "print", "printf",
    "println", "urlquery", "eq", "ge", "gt", "le", "lt", "ne",
];

/// Functions registered by prometheus/template NewTemplateExpander.
pub const PROMETHEUS_TEMPLATE_FUNCS: &[&str] = &[
    "query",
    "first",
    "label",
    "value",
    "strvalue",
    "args",
    "reReplaceAll",
    "safeHtml",
    "match",
    "title",
    "toUpper",
    "toLower",
    "graphLink",
    "tableLink",
    "sortByLabel",
    "stripPort",
    "stripDomain",
    "humanize",
    "humanize1024",
    "humanizeDuration",
    "humanizePercentage",
    "humanizeTimestamp",
    "toTime",
    "toDuration",
    "now",
    "pathPrefix",
    "externalURL",
    "parseDuration",
    "urlQueryEscape",
];

/// text/template Template.Parse: returns Go's parse error text.
pub fn parse_check(name: &str, text: &str, funcs: &[&str]) -> Result<(), String> {
    let mut lexer = Lexer::new(text);
    let mut tree_set = HashMap::new();
    let mut tree = Tree::new(
        name.to_string(),
        name.to_string(),
        &mut lexer,
        &mut tree_set,
        funcs,
    );
    let root = tree.parse()?;
    tree.add(&root)
}

const ERR_SYNTAX: &str = "invalid syntax";

fn unhex(b: u8) -> Option<u32> {
    (b as char).to_digit(16)
}

/// strconv.UnquoteChar.
fn unquote_char(s: &str, quote: u8) -> Result<(u32, &str), &'static str> {
    let bytes = s.as_bytes();
    let Some(&c) = bytes.first() else {
        return Err(ERR_SYNTAX);
    };
    if c == quote && (quote == b'\'' || quote == b'"') {
        return Err(ERR_SYNTAX);
    }
    if c >= 0x80 {
        let r = s.chars().next().ok_or(ERR_SYNTAX)?;
        return Ok((r as u32, &s[r.len_utf8()..]));
    }
    if c != b'\\' {
        return Ok((c as u32, &s[1..]));
    }
    if bytes.len() <= 1 {
        return Err(ERR_SYNTAX);
    }
    let c = bytes[1];
    let s = &s[2..];
    let value = match c {
        b'a' => 7,
        b'b' => 8,
        b'f' => 12,
        b'n' => 10,
        b'r' => 13,
        b't' => 9,
        b'v' => 11,
        b'x' | b'u' | b'U' => {
            let n = match c {
                b'x' => 2,
                b'u' => 4,
                _ => 8,
            };
            if s.len() < n {
                return Err(ERR_SYNTAX);
            }
            let mut v = 0u32;
            for &b in &s.as_bytes()[..n] {
                v = (v << 4) | unhex(b).ok_or(ERR_SYNTAX)?;
            }
            if c != b'x' && (v > 0x10FFFF || (0xD800..0xE000).contains(&v)) {
                return Err(ERR_SYNTAX);
            }
            return Ok((v, &s[n..]));
        }
        b'0'..=b'7' => {
            let mut v = (c - b'0') as u32;
            if s.len() < 2 {
                return Err(ERR_SYNTAX);
            }
            for &b in &s.as_bytes()[..2] {
                if !(b'0'..=b'7').contains(&b) {
                    return Err(ERR_SYNTAX);
                }
                v = v * 8 + (b - b'0') as u32;
            }
            if v > 255 {
                return Err(ERR_SYNTAX);
            }
            return Ok((v, &s[2..]));
        }
        b'\\' => b'\\' as u32,
        b'\'' | b'"' => {
            if c != quote {
                return Err(ERR_SYNTAX);
            }
            c as u32
        }
        _ => return Err(ERR_SYNTAX),
    };
    Ok((value, s))
}

/// strconv.Unquote.
fn unquote(s: &str) -> Result<String, &'static str> {
    let bytes = s.as_bytes();
    if bytes.len() < 2 {
        return Err(ERR_SYNTAX);
    }
    let quote = bytes[0];
    if quote != bytes[bytes.len() - 1] {
        return Err(ERR_SYNTAX);
    }
    let inner = &s[1..s.len() - 1];
    if quote == RAW_QUOTE as u8 {
        if inner.contains(RAW_QUOTE) {
            return Err(ERR_SYNTAX);
        }
        return Ok(inner.replace('\r', ""));
    }
    if quote != b'"' && quote != b'\'' {
        return Err(ERR_SYNTAX);
    }
    if inner.contains('\n') {
        return Err(ERR_SYNTAX);
    }
    let mut out = String::new();
    let mut rest = inner;
    let mut count = 0;
    while !rest.is_empty() {
        let (value, tail) = unquote_char(rest, quote)?;
        out.push(char::from_u32(value).unwrap_or('\u{fffd}'));
        rest = tail;
        count += 1;
        if quote == b'\'' && count > 1 {
            return Err(ERR_SYNTAX);
        }
    }
    if quote == b'\'' && count != 1 {
        return Err(ERR_SYNTAX);
    }
    Ok(out)
}

fn lower(b: u8) -> u8 {
    b | 0x20
}

/// strconv underscoreOK.
fn underscore_ok(s: &str) -> bool {
    let mut b = s.as_bytes();
    let mut saw = b'^';
    let mut i = 0;
    if !b.is_empty() && (b[0] == b'-' || b[0] == b'+') {
        b = &b[1..];
    }
    let mut hex = false;
    if b.len() >= 2 && b[0] == b'0' && matches!(lower(b[1]), b'b' | b'o' | b'x') {
        i = 2;
        saw = b'0';
        hex = lower(b[1]) == b'x';
    }
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_digit() || (hex && (b'a'..=b'f').contains(&lower(c))) {
            saw = b'0';
        } else if c == b'_' {
            if saw != b'0' {
                return false;
            }
            saw = b'_';
        } else {
            if saw == b'_' {
                return false;
            }
            saw = b'!';
        }
        i += 1;
    }
    saw != b'_'
}

/// strconv.ParseUint(s, 0, 64) result.
fn parse_uint(s0: &str) -> Option<u64> {
    if s0.is_empty() {
        return None;
    }
    let mut s = s0.as_bytes();
    let mut base = 10u64;
    if s[0] == b'0' {
        if s.len() >= 3 && lower(s[1]) == b'b' {
            base = 2;
            s = &s[2..];
        } else if s.len() >= 3 && lower(s[1]) == b'o' {
            base = 8;
            s = &s[2..];
        } else if s.len() >= 3 && lower(s[1]) == b'x' {
            base = 16;
            s = &s[2..];
        } else {
            base = 8;
            s = &s[1..];
        }
    }
    let mut n: u128 = 0;
    let mut underscores = false;
    for &c in s {
        let d = match c {
            b'_' => {
                underscores = true;
                continue;
            }
            b'0'..=b'9' => (c - b'0') as u64,
            b'a'..=b'z' | b'A'..=b'Z' => (lower(c) - b'a' + 10) as u64,
            _ => return None,
        };
        if d >= base {
            return None;
        }
        n = n * base as u128 + d as u128;
        if n > u64::MAX as u128 {
            return None;
        }
    }
    if underscores && !underscore_ok(s0) {
        return None;
    }
    Some(n as u64)
}

/// strconv.ParseInt(s, 0, 64) succeeds.
fn parse_int_ok(s0: &str) -> bool {
    let (neg, s) = match s0.as_bytes().first() {
        None => return false,
        Some(b'+') => (false, &s0[1..]),
        Some(b'-') => (true, &s0[1..]),
        Some(_) => (false, s0),
    };
    match parse_uint(s) {
        None => false,
        Some(value) if neg => value <= 1u64 << 63,
        Some(value) => value < 1u64 << 63,
    }
}

/// strconv.ParseFloat(s, 64) succeeds (the lexer never yields inf/nan words).
fn parse_float_ok(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
        i += 1;
    }
    let mut hex = false;
    if i + 2 < b.len() && b[i] == b'0' && lower(b[i + 1]) == b'x' {
        hex = true;
        i += 2;
    }
    let mantissa_start = i;
    let mut saw_dot = false;
    let mut saw_digits = false;
    let mut underscores = false;
    while i < b.len() {
        let c = b[i];
        if c == b'_' {
            underscores = true;
        } else if c == b'.' {
            if saw_dot {
                break;
            }
            saw_dot = true;
        } else if c.is_ascii_digit() || (hex && (b'a'..=b'f').contains(&lower(c))) {
            saw_digits = true;
        } else {
            break;
        }
        i += 1;
    }
    if !saw_digits {
        return false;
    }
    let mantissa_end = i;
    let mut exponent: i64 = 0;
    let exp_char = if hex { b'p' } else { b'e' };
    if i < b.len() && lower(b[i]) == exp_char {
        i += 1;
        if i >= b.len() {
            return false;
        }
        let mut sign = 1;
        if b[i] == b'+' || b[i] == b'-' {
            if b[i] == b'-' {
                sign = -1;
            }
            i += 1;
        }
        if i >= b.len() || !b[i].is_ascii_digit() {
            return false;
        }
        while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'_') {
            if b[i] == b'_' {
                underscores = true;
            } else if exponent < 100_000 {
                exponent = exponent * 10 + (b[i] - b'0') as i64;
            }
            i += 1;
        }
        exponent *= sign;
    } else if hex {
        return false;
    }
    if underscores && !underscore_ok(&s[..i]) {
        return false;
    }
    if i != b.len() {
        return false;
    }
    let value = if hex {
        let mut mantissa = 0f64;
        let mut frac_digits = 0i64;
        let mut after_dot = false;
        for &c in &b[mantissa_start..mantissa_end] {
            match c {
                b'_' => {}
                b'.' => after_dot = true,
                c => {
                    mantissa = mantissa * 16.0 + unhex(c).unwrap_or(0) as f64;
                    if after_dot {
                        frac_digits += 1;
                    }
                }
            }
        }
        mantissa * 2f64.powi((exponent - 4 * frac_digits).clamp(-100_000, 100_000) as i32)
    } else {
        let cleaned: String = s.chars().filter(|c| *c != '_').collect();
        cleaned.parse::<f64>().unwrap_or(f64::INFINITY)
    };
    value.is_finite()
}

/// parse.Tree.newNumber error semantics.
fn check_number(text: &str, typ: ItemType) -> Result<(), String> {
    match typ {
        ItemType::CharConstant => {
            let (_, tail) = unquote_char(&text[1..], text.as_bytes()[0]).map_err(str::to_string)?;
            if tail != "'" {
                return Err(format!("malformed character constant: {text}"));
            }
            return Ok(());
        }
        ItemType::Complex => {
            let body = text.strip_suffix('i').unwrap_or(text);
            let split = body
                .char_indices()
                .skip(1)
                .filter(|(i, c)| {
                    (*c == '+' || *c == '-')
                        && !matches!(body.as_bytes()[i - 1], b'e' | b'E' | b'p' | b'P')
                })
                .map(|(i, _)| i)
                .last();
            let ok = match split {
                Some(at) => parse_float_ok(&body[..at]) && parse_float_ok(&body[at..]),
                None => false,
            };
            if !ok {
                return Err("syntax error scanning complex number".to_string());
            }
            return Ok(());
        }
        _ => {}
    }
    if let Some(imaginary) = text.strip_suffix('i') {
        if parse_float_ok(imaginary) {
            return Ok(());
        }
    }
    if parse_uint(text).is_some() || parse_int_ok(text) {
        return Ok(());
    }
    if parse_float_ok(text) {
        if !text.contains(['.', 'e', 'E', 'p', 'P']) {
            return Err(format!("integer overflow: {}", go_quote(text)));
        }
        return Ok(());
    }
    Err(format!("illegal number syntax: {}", go_quote(text)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(text: &str) -> Result<(), String> {
        parse_check("t", text, PROMETHEUS_TEMPLATE_FUNCS)
    }

    #[test]
    fn valid_templates_parse() {
        for text in [
            "",
            "plain text",
            "{{ $labels := .Labels }}{{ $labels.instance }} is down",
            "{{ .Value | humanize }}",
            "{{ if gt .Value 1.5 }}high{{ else if lt .Value 0.0 }}neg{{ else }}ok{{ end }}",
            "{{ range $i, $e := .Labels }}{{ $i }}={{ $e }}{{ break }}{{ end }}",
            "{{ with query \"up\" }}{{ . | first | value }}{{ end }}",
            "{{- /* comment */ -}} x",
            "{{ define \"a\" }}A{{ end }}{{ template \"a\" . }}",
            "{{ block \"b\" . }}B{{ end }}",
            "{{ printf \"%d\" 0x1F }} {{ 1_000 }} {{ 1e3 }} {{ 'a' }} {{ 1+2i }} {{ 0x1p-2 }}",
            "{{ (len .Labels) }}",
            "{{ $x := 1 }}{{ $x = 2 }}{{ $x }}",
            "{{ `raw` }}",
        ] {
            assert_eq!(check(text), Ok(()), "{text}");
        }
    }

    #[test]
    fn invalid_templates_match_go_errors() {
        let cases = [
            ("{{ foo }}", "template: t:1: function \"foo\" not defined"),
            ("{{ $nope }}", "template: t:1: undefined variable \"$nope\""),
            ("{{ end }}", "template: t:1: unexpected {{end}}"),
            ("{{ else }}", "template: t:1: unexpected {{else}}"),
            ("{{ if true }}", "template: t:1: unexpected EOF"),
            ("{{ .Labels", "template: t:1: unclosed action"),
            (
                "a\n{{ .Labels\n",
                "template: t:3: unclosed action started at t:2",
            ),
            ("{{ break }}", "template: t:1: {{break}} outside {{range}}"),
            (
                "{{ . | 1 }}",
                "template: t:1: non executable command in pipeline stage 2",
            ),
            ("{{ }}", "template: t:1: missing value for command"),
            ("{{ 08 }}", "template: t:1: integer overflow: \"08\""),
            (
                "{{ 1__0 }}",
                "template: t:1: illegal number syntax: \"1__0\"",
            ),
            ("{{ 3k }}", "template: t:1: bad number syntax: \"3k\""),
            ("{{ \"\\q\" }}", "template: t:1: invalid syntax"),
            (
                "{{ 'ab' }}",
                "template: t:1: malformed character constant: 'ab'",
            ),
            (
                "{{ \"unterminated }}",
                "template: t:1: unterminated quoted string",
            ),
            ("{{ ) }}", "template: t:1: unexpected right paren"),
            ("{{ ( }}", "template: t:1: unclosed left paren"),
            ("{{ # }}", "template: t:1: unexpected \"#\" in command"),
            ("{{ 1 2 = }}", "template: t:1: unexpected \"=\" in operand"),
            (
                "{{ \"x\".y }}",
                "template: t:1: unexpected . after term \"\\\"x\\\"\"",
            ),
            (
                "{{/* x */ y }}",
                "template: t:1: comment ends before closing delimiter",
            ),
            (
                "{{ /* x */ }}",
                "template: t:1: unexpected \"/\" in command",
            ),
            ("{{/* x ", "template: t:1: unclosed comment"),
            (
                "{{ define \"a\" }}x{{ end }}{{ define \"a\" }}y{{ end }}",
                "template: t:1: template: multiple definition of template \"a\"",
            ),
            (
                "{{ range $a, $b, $c := . }}{{ end }}",
                "template: t:1: too many declarations in range",
            ),
            (
                "{{ if . }}{{ else }}{{ else }}{{ end }}",
                "template: t:1: expected end; found {{else}}",
            ),
            (
                "{{ template foo }}",
                "template: t:1: unexpected \"foo\" in template clause",
            ),
            ("{{ .x€ }}", "template: t:1: bad character U+20AC '€'"),
            (
                "{{ € }}",
                "template: t:1: unrecognized character in action: U+20AC '€'",
            ),
            ("{{ $a@ }}", "template: t:1: bad character U+0040 '@'"),
            (
                "{{ define abcdefghijklmnop }}",
                "template: t:1: unexpected \"abcdefghij\"... in define clause",
            ),
            ("{{ if }}{{ end }}", "template: t:1: missing value for if"),
        ];
        for (text, want) in cases {
            assert_eq!(check(text), Err(want.to_string()), "{text}");
        }
    }
}
