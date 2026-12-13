//! Small slice helpers used by the streaming engine.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/sliceutil.

/// Returns the index of the first element in `s` for which `f` returns true,
/// searching backwards from the end of `s`. It returns `-1` if no such element
/// is found.
pub fn backwards_index_func<T>(s: &[T], f: impl Fn(&T) -> bool) -> isize {
    for i in (0..s.len()).rev() {
        if f(&s[i]) {
            return i as isize;
        }
    }
    -1
}
