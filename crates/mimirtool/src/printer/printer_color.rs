//! Syntax highlighting helpers for printer output.

const ANSI_RESET: &str = "[0m";
const ANSI_TEXT: &str = "[37m";
const ANSI_NAME_TAG: &str = "[1m[37m";
const ANSI_STRING: &str = "[1m[1m[36m";
const LF: u8 = 10;
const CR: u8 = 13;
const BACKSLASH: u8 = 92;

fn write_token(out: &mut String, formatting: &str, text: &str) {
    if formatting.is_empty() {
        out.push_str(text);
        return;
    }
    let bytes = text.as_bytes();
    let mut start = 0;
    let mut index = 0;
    while index < bytes.len() {
        let newline_end = if bytes[index] == CR && bytes.get(index + 1) == Some(&LF) {
            Some(index + 2)
        } else if bytes[index] == LF {
            Some(index + 1)
        } else {
            None
        };
        let Some(after_newline) = newline_end else {
            index += 1;
            continue;
        };
        out.push_str(formatting);
        out.push_str(&text[start..index]);
        out.push_str(ANSI_RESET);
        out.push_str(&text[index..after_newline]);
        start = after_newline;
        index = after_newline;
    }
    if start < text.len() {
        out.push_str(formatting);
        out.push_str(&text[start..]);
        out.push_str(ANSI_RESET);
    }
}

pub(crate) fn colorize_json(input: &str) -> String {
    let mut out = String::new();
    let bytes = input.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index].is_ascii_whitespace() {
            let start = index;
            while index < bytes.len() && bytes[index].is_ascii_whitespace() {
                index += 1;
            }
            write_token(&mut out, ANSI_TEXT, &input[start..index]);
            continue;
        }
        if bytes[index] == b'"' {
            let start = index;
            index += 1;
            while index < bytes.len() {
                if bytes[index] == BACKSLASH {
                    index += 2;
                } else {
                    index += 1;
                    if bytes[index - 1] == b'"' {
                        break;
                    }
                }
            }
            let mut lookahead = index;
            while lookahead < bytes.len() && bytes[lookahead].is_ascii_whitespace() {
                lookahead += 1;
            }
            let formatting = if bytes.get(lookahead) == Some(&b':') {
                ANSI_NAME_TAG
            } else {
                ANSI_STRING
            };
            write_token(&mut out, formatting, &input[start..index]);
            continue;
        }
        let start = index;
        while index < bytes.len()
            && !bytes[index].is_ascii_whitespace()
            && bytes[index] != b'"'
            && !matches!(bytes[index], b':' | b',' | b'[' | b']' | b'{' | b'}')
        {
            index += 1;
        }
        if start == index {
            while index < bytes.len()
                && !bytes[index].is_ascii_whitespace()
                && bytes[index] != b'"'
                && !bytes[index].is_ascii_alphanumeric()
            {
                index += 1;
            }
            if start == index {
                index += 1;
            }
        }
        write_token(&mut out, ANSI_TEXT, &input[start..index]);
    }
    out
}

pub(crate) fn colorize_yaml(input: &str) -> String {
    let mut out = String::new();
    let bytes = input.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index].is_ascii_whitespace() {
            let start = index;
            while index < bytes.len() && bytes[index].is_ascii_whitespace() {
                if bytes[index] == LF {
                    write_token(
                        &mut out, ANSI_TEXT, "
",
                    );
                } else {
                    let mut end = index + 1;
                    while end < bytes.len() && bytes[end].is_ascii_whitespace() && bytes[end] != LF
                    {
                        end += 1;
                    }
                    write_token(&mut out, ANSI_TEXT, &input[index..end]);
                    index = end - 1;
                }
                index += 1;
            }
            debug_assert!(start <= index);
            continue;
        }
        if bytes[index] == b'-' && bytes.get(index + 1) == Some(&b' ') {
            write_token(&mut out, ANSI_TEXT, "- ");
            index += 2;
            continue;
        }
        let key_start = index;
        while index < bytes.len() && bytes[index] != b':' && bytes[index] != LF {
            index += 1;
        }
        if index < bytes.len() && bytes[index] == b':' {
            write_token(&mut out, ANSI_NAME_TAG, &input[key_start..index]);
            write_token(&mut out, ANSI_TEXT, ":");
            index += 1;
            if index < bytes.len() && bytes[index] == b' ' {
                write_token(&mut out, ANSI_TEXT, " ");
                index += 1;
            }
            let value_start = index;
            while index < bytes.len() && bytes[index] != LF {
                index += 1;
            }
            write_token(&mut out, ANSI_TEXT, &input[value_start..index]);
            continue;
        }
        write_token(&mut out, ANSI_TEXT, &input[key_start..index]);
    }
    out
}
