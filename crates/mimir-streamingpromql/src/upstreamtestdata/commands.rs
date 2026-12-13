//! Parsing and rewriting of promqltest command blocks.

use std::collections::{BTreeSet, HashSet};

use super::UNSUPPORTED_MARKER;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandKind {
    Other,
    Load,
    Clear,
    Eval,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandBlock {
    pub kind: CommandKind,
    pub start: usize,
    pub end: usize,
}

/// A set of 1-based eval line numbers.
pub trait EvalLines {
    fn contains_line(&self, line: usize) -> bool;
    fn iter_lines(&self) -> Vec<usize>;
}

impl<T: EvalLines + ?Sized> EvalLines for &T {
    fn contains_line(&self, line: usize) -> bool {
        (*self).contains_line(line)
    }

    fn iter_lines(&self) -> Vec<usize> {
        (*self).iter_lines()
    }
}

impl EvalLines for BTreeSet<usize> {
    fn contains_line(&self, line: usize) -> bool {
        self.contains(&line)
    }

    fn iter_lines(&self) -> Vec<usize> {
        self.iter().copied().collect()
    }
}

impl EvalLines for HashSet<usize> {
    fn contains_line(&self, line: usize) -> bool {
        self.contains(&line)
    }

    fn iter_lines(&self) -> Vec<usize> {
        self.iter().copied().collect()
    }
}

impl EvalLines for Vec<usize> {
    fn contains_line(&self, line: usize) -> bool {
        self.contains(&line)
    }

    fn iter_lines(&self) -> Vec<usize> {
        self.clone()
    }
}

impl EvalLines for [usize] {
    fn contains_line(&self, line: usize) -> bool {
        self.contains(&line)
    }

    fn iter_lines(&self) -> Vec<usize> {
        self.to_vec()
    }
}

impl<const N: usize> EvalLines for [usize; N] {
    fn contains_line(&self, line: usize) -> bool {
        self.contains(&line)
    }

    fn iter_lines(&self) -> Vec<usize> {
        self.to_vec()
    }
}

/// Splits the file into command blocks like promqltest does: each starts at a
/// non-blank, non-comment line and runs to the next blank or comment line.
pub fn parse_command_blocks(lines: &[String]) -> Vec<CommandBlock> {
    let mut blocks = Vec::new();
    let mut i = 0;

    while i < lines.len() {
        let trimmed = lines[i].trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }

        let start = i;
        let kind = classify_command(trimmed);
        i += 1;
        while i < lines.len() {
            let line = lines[i].trim();
            if line.is_empty() || line.starts_with('#') {
                break;
            }
            i += 1;
        }

        blocks.push(CommandBlock {
            kind,
            start,
            end: i,
        });
    }

    blocks
}

fn classify_command(line: &str) -> CommandKind {
    let word = line
        .split([' ', '\t'])
        .next()
        .unwrap_or_default()
        .to_lowercase();

    if word == "clear" {
        CommandKind::Clear
    } else if word.starts_with("load") {
        CommandKind::Load
    } else if word.starts_with("eval") {
        CommandKind::Eval
    } else {
        CommandKind::Other
    }
}

/// Comments out the eval blocks beginning at the given 1-based line numbers
/// (as reported by promqltest's "line N" subtests), in the form
/// restore_unsupported_test_cases reverses. Returns the rewritten content and
/// any requested lines that did not start an eval block.
pub fn comment_out_evals<L: EvalLines>(content: &str, eval_lines: L) -> (String, Vec<usize>) {
    let lines: Vec<String> = content.split('\n').map(str::to_string).collect();
    let blocks = parse_command_blocks(&lines);

    let mut disabled = vec![false; blocks.len()];
    let mut matched = BTreeSet::new();
    for (i, block) in blocks.iter().enumerate() {
        let line = block.start + 1;
        if block.kind == CommandKind::Eval && eval_lines.contains_line(line) {
            disabled[i] = true;
            matched.insert(line);
        }
    }

    let mut unmatched: Vec<usize> = eval_lines
        .iter_lines()
        .into_iter()
        .filter(|line| !matched.contains(line))
        .collect();
    unmatched.sort_unstable();

    let mut out: Vec<String> = Vec::new();
    let mut next_block = 0;
    let mut i = 0;

    while i < lines.len() {
        if next_block < blocks.len() && blocks[next_block].start == i {
            let block = &blocks[next_block];
            let disable = disabled[next_block];
            next_block += 1;

            if !disable {
                out.extend(lines[block.start..block.end].iter().cloned());
                i = block.end;
                continue;
            }

            out.push(UNSUPPORTED_MARKER.to_string());
            for line in &lines[block.start..block.end] {
                out.push(comment_line(line));
            }

            // RestoreUnsupportedTestCases also un-comments any "# " or "#\t"
            // lines directly after the block, so comment them too.
            i = block.end;
            while i < lines.len()
                && lines[i] != UNSUPPORTED_MARKER
                && (lines[i].starts_with("# ") || lines[i].starts_with("#\t"))
            {
                out.push(comment_line(&lines[i]));
                i += 1;
            }
            continue;
        }

        out.push(lines[i].clone());
        i += 1;
    }

    (out.join("\n"), unmatched)
}

fn comment_line(line: &str) -> String {
    if line.starts_with('\t') {
        format!("#{line}")
    } else {
        format!("# {line}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOAD_AND_TWO_EVALS: &str =
        "load 1m\n  metric 1 2 3\n\neval instant at 0m metric\n  metric 1\n\neval instant at 0m metric * 2\n  {} 2\n";

    #[test]
    fn parses_command_blocks_like_promqltest() {
        let lines: Vec<String> = LOAD_AND_TWO_EVALS.split('\n').map(str::to_string).collect();
        let blocks = parse_command_blocks(&lines);
        assert_eq!(3, blocks.len());
        assert_eq!(CommandKind::Load, blocks[0].kind);
        assert_eq!(CommandKind::Eval, blocks[1].kind);
        assert_eq!(3, blocks[1].start);
        assert_eq!(5, blocks[1].end);
        assert_eq!(CommandKind::Eval, blocks[2].kind);
        assert_eq!(6, blocks[2].start);
        assert_eq!(8, blocks[2].end);
    }

    #[test]
    fn leaves_non_eval_blocks_alone() {
        let (actual, unmatched) = comment_out_evals(LOAD_AND_TWO_EVALS, [1, 5]);
        assert_eq!(LOAD_AND_TWO_EVALS, actual);
        assert_eq!(vec![1, 5], unmatched);
    }

    #[test]
    fn comments_space_indented_eval_blocks() {
        let (actual, unmatched) =
            comment_out_evals(LOAD_AND_TWO_EVALS, std::collections::BTreeSet::from([7]));
        assert_eq!(
            "load 1m\n  metric 1 2 3\n\neval instant at 0m metric\n  metric 1\n\n# Unsupported by streaming engine.\n# eval instant at 0m metric * 2\n#   {} 2\n",
            actual
        );
        assert!(unmatched.is_empty());
    }

    #[test]
    fn comments_tab_indented_eval_blocks_in_the_hash_tab_form() {
        let (actual, unmatched) = comment_out_evals("eval instant at 0m metric\n\tmetric 1\n", [1]);
        assert_eq!(
            "# Unsupported by streaming engine.\n# eval instant at 0m metric\n#\tmetric 1\n",
            actual
        );
        assert!(unmatched.is_empty());
    }

    #[test]
    fn comments_expect_lines_and_comment_lines_directly_after_the_block() {
        let content =
            "eval instant at 0m foo\n  {} 1\n# empty\n#\tnote\neval instant at 0m bar\n  {} 2\n";
        let (actual, unmatched) = comment_out_evals(content, [1]);
        assert_eq!(
            "# Unsupported by streaming engine.\n# eval instant at 0m foo\n#   {} 1\n# # empty\n# #\tnote\neval instant at 0m bar\n  {} 2\n",
            actual
        );
        assert!(unmatched.is_empty());
    }

    #[test]
    fn leaves_a_disabled_case_directly_after_the_block_alone() {
        let content = "eval instant at 0m foo\n  {} 1\n# Unsupported by streaming engine.\n# eval instant at 0m bar\n#   {} 2\n";
        let (actual, unmatched) = comment_out_evals(content, [1]);
        assert_eq!(
            "# Unsupported by streaming engine.\n# eval instant at 0m foo\n#   {} 1\n# Unsupported by streaming engine.\n# eval instant at 0m bar\n#   {} 2\n",
            actual
        );
        assert!(unmatched.is_empty());
    }
}
