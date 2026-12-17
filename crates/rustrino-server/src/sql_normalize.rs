//! Ingress SQL normalization for Grafana-sourced queries.
//!
//! Grafana multi-value template variables, when they resolve to an empty
//! selection, emit a sentinel artifact in the rendered SQL:
//!
//! ```text
//! AND ('-' = '-' OR '-' = '' OR "host_uuid" IN (-))
//! ```
//!
//! The `'-' = '-'` guard is always true when the variable is empty, so the
//! `IN (-)` branch is *dead* — semantically a no-op. But the bare `-` inside
//! the value list does not parse as valid SQL (it reads as a prefix-minus with
//! no operand), so the **whole statement** fails to parse before the optimizer
//! can ever evaluate the guard. The surfaced error is a misleading parser
//! message pointing at an unrelated token (`Expected: ), found: '600'`).
//!
//! This was the dominant dashboard regression (102 / 172 errors in the
//! 2026-06-13 audit; TODO D-16). Because the input does not parse, the fix
//! cannot be an AST rewrite — it must happen on the raw text before parsing.
//!
//! **Pass 1** — [`normalize_grafana_sql`] rewrites the empty value-list
//! artifact `IN (-)` / `IN ()` to `IN (NULL)`, which parses for any column
//! type and is type-coercion-safe (`NULL` coerces to the column's type). The
//! branch stays dead — `TRUE OR (col IN (NULL))` is still `TRUE` under
//! three-valued logic — so behavior is preserved while the statement now
//! parses.
//!
//! **Pass 2** — After Pass 1 the pattern
//! `('-' = '-' OR '-' = '' OR col IN (NULL))` remains in the text. The
//! `'-' = '-'` sub-expression is a compile-time constant TRUE, so the whole
//! parenthesized group is always TRUE. The qw_agg pushdown optimizer
//! (`rustrino_qw_agg_pushdown`) fails when it encounters this structure because
//! it cannot translate the literal-comparison `'-' = '-'` to a Tantivy query.
//! Pass 2 replaces such a group — `(` immediately followed by `'-' = '-'` and
//! then `OR` — with `(1=1)`, which the optimizer treats as a trivially true
//! constant and ignores. A group where the tautology is followed by `AND` (or
//! sits in an argument list) keeps its other operands and only the tautology
//! becomes `1=1`, so the rewrite never changes a result; see
//! [`rewrite_empty_guards`].
//!
//! **Pass 3** — Grafana `:regexp` variables emit the sentinel `-` when empty,
//! producing `regexp_match(col, '-') IS NOT NULL` in WHERE clauses.  (See Pass
//! 3 details below.)
//!
//! **Pass 4** — Same sentinel pattern, but using the boolean `REGEXP_LIKE`
//! function: `REGEXP_LIKE(col, '-')` (no trailing `IS NOT NULL`).  DataFusion
//! predicate pushdown propagates this into the inner `qw_agg` scan the same
//! way as Pass 3.  Pass 4 rewrites `REGEXP_LIKE(expr, '-')` → `(1=1)`.
//!
//! **Pass 3 details** — Grafana `:regexp` variables emit the sentinel `-` when empty,
//! producing `regexp_match(col, '-') IS NOT NULL` in WHERE clauses.  DataFusion
//! can push predicates from outer CTE queries down into the inner `qw_agg`
//! scan; the pushdown rule then sees `regexp_match(qw_terms(…), '-') IS NOT
//! NULL` which it cannot translate to a Tantivy query.  Pass 3 rewrites any
//! `regexp_match(expr, '-') IS NOT NULL` expression to `(1=1)` — the dash is
//! the empty-variable sentinel meaning "match all", so replacing it with the
//! trivially-true constant is semantically correct.  Only the exact sentinel
//! value `'-'` triggers the rewrite; real patterns like `'abc-123'` are left
//! unchanged.
//!
//! **Known limitation of Passes 3/4 (accepted, R03)** — the rewrite cannot
//! tell the sentinel from a hand-written pattern that really means "contains
//! a hyphen": `regexp_like(col, '-')` and `regexp_match(col, '-') IS NOT NULL`
//! always become `(1=1)`. Write such a pattern as `'[-]'` (or `chr(45)`),
//! which is left alone.
//!
//! Scope is deliberately tight: only a parenthesized list whose entire content
//! is empty or a single `-` (with optional whitespace) is rewritten. A
//! populated list such as `IN (1, 2, 3)` or a negative literal `IN (-5)` is
//! never touched. Matches inside single-quoted string literals are skipped.
//!
//! **Pass 5** — `trim(<string>, <characters>)` (Postgres/DataFusion 2-arg
//! comma form) → `TRIM(<characters> FROM <string>)` (SQL-standard form).
//! Unrelated to the Grafana sentinel passes above: pgwire ingress (every
//! Grafana panel) parses with a separate, stricter parser
//! (`datafusion-postgres`'s `PostgresCompatibilityParser`) than the HTTP
//! `/query` bypass (DataFusion's own parser via `SessionContext::sql`), and
//! that stricter parser rejects the comma form outright. See
//! [`rewrite_trim_two_arg`] for the full explanation and internal notes root cause #9.

use std::borrow::Cow;
use std::collections::HashMap;

/// Normalise Grafana-generated SQL before it reaches the DataFusion parser.
///
/// 1. Rewrites empty IN-list artifacts `IN (-)` / `IN ()` → `IN (NULL)`.
/// 2. Replaces always-true empty-variable guard groups
///    `('-' = '-' OR '-' = '' OR … IN (NULL))` → `(1=1)` so the
///    qw_agg pushdown optimizer does not fail on non-translatable literal
///    comparisons (`('-' = '-' AND …)` keeps its other operands:
///    `(1=1 AND …)`).
/// 3. Replaces `regexp_match(expr, '-') IS NOT NULL` → `(1=1)` — the dash is
///    the Grafana `:regexp` empty-variable sentinel.
/// 4. Replaces `REGEXP_LIKE(expr, '-')` → `(1=1)` — same sentinel but using
///    the boolean `REGEXP_LIKE` form (Overlay dashboard pattern).
/// 5. Rewrites `trim(str, chars)` → `TRIM(chars FROM str)` — pgwire ingress's
///    stricter parser rejects the comma form; DataFusion's own parser (HTTP
///    bypass) accepts both, so this is safe on every ingress path.
///
/// Returns [`Cow::Borrowed`] unchanged when no artifact is present (the
/// common case — no allocation).  Safe to call on every ingress query.
pub fn normalize_grafana_sql(sql: &str) -> Cow<'_, str> {
    let after_in = rewrite_empty_in(sql);
    let after_guard = rewrite_empty_guards(&after_in);
    let after_regexp = rewrite_regexp_match_dash(&after_guard);
    let after_like = rewrite_regexp_like_dash(&after_regexp);
    let after_trim = rewrite_trim_two_arg(&after_like);
    let lifted = lift_nested_ctes(&after_trim);
    let after_qw = rewrite_quickwit_queries(&lifted);
    match after_qw {
        Cow::Owned(s) => Cow::Owned(s),
        Cow::Borrowed(_) => match lifted {
            Cow::Owned(s) => Cow::Owned(s),
            Cow::Borrowed(_) => match after_trim {
                Cow::Owned(s) => Cow::Owned(s),
                Cow::Borrowed(_) => match after_like {
                    Cow::Owned(s) => Cow::Owned(s),
                    Cow::Borrowed(_) => match after_regexp {
                        Cow::Owned(s) => Cow::Owned(s),
                        Cow::Borrowed(_) => match after_guard {
                            Cow::Owned(s) => Cow::Owned(s),
                            Cow::Borrowed(_) => after_in,
                        },
                    },
                },
            },
        },
    }
}

/// Rewrites Quickwit KQL field-filter artifacts (`field:` with nothing after
/// it, meaning "match any value of field", and a bare `ip_address:` field
/// that needs the `attributes.` prefix) — but **only** inside the string
/// literals that make up the query-string arguments of `qw_raw(...)` /
/// `qw_agg(...)` calls.
///
/// This must stay scoped to those calls: the byte-level `:` → `:*` rewrite
/// below fires on *any* colon immediately followed by whitespace and then a
/// quote/paren/boolean-keyword boundary. Applied to the whole SQL text (as
/// an earlier version of this function did) it also matches colons inside
/// unrelated Postgres string literals — e.g. a bare `'foo:'` value — and
/// silently injects a `*` into data that has nothing to do with Quickwit,
/// corrupting query results without ever producing an error.
fn rewrite_quickwit_queries(sql: &str) -> std::borrow::Cow<'_, str> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut out: Option<Vec<u8>> = None;
    let mut last_copied = 0usize;
    let mut i = 0usize;
    let mut in_string = false;
    let mut call_stack: Vec<bool> = Vec::new();

    let is_ident_byte = |b: u8| b.is_ascii_alphanumeric() || b == b'_';

    while i < n {
        let b = bytes[i];

        if in_string {
            if b == b'\'' && i + 1 < n && bytes[i + 1] == b'\'' {
                i += 2;
                continue;
            }
            if b == b'\'' {
                in_string = false;
                i += 1;
                continue;
            }

            let in_qw_call = call_stack.last().copied().unwrap_or(false);

            // Only the BARE field: a longer or already-qualified name
            // (`attributes.ip_address:`, `src_ip_address:`) must stay as written.
            let at_field_start = i == 0 || !(is_ident_byte(bytes[i - 1]) || bytes[i - 1] == b'.');
            if in_qw_call
                && at_field_start
                && (bytes[i..].starts_with(b"ip_address:")
                    || bytes[i..].starts_with(b"IP_ADDRESS:"))
            {
                let v = out.get_or_insert_with(|| Vec::with_capacity(n + 16));
                v.extend_from_slice(&bytes[last_copied..i]);
                v.extend_from_slice(b"attributes.ip_address");
                i += "ip_address".len();
                last_copied = i;
                continue;
            }

            if in_qw_call && b == b':' {
                let mut j = i + 1;
                while j < n
                    && (bytes[j] == b' '
                        || bytes[j] == b'\t'
                        || bytes[j] == b'\r'
                        || bytes[j] == b'\n')
                {
                    j += 1;
                }

                let mut is_empty = false;
                // A `"` right after the colon is a quoted PHRASE value
                // (`field:"x"`, or the JSON text `"field":"host"`), never an empty
                // artifact — treating it as empty produced `field:*"x"`, which
                // Quickwit rejects (TBD-38 grok #3).
                if j == n || bytes[j] == b')' {
                    is_empty = true;
                } else if bytes[j] == b'\'' {
                    // A lone `'` here closes the enclosing SQL string literal
                    // around the whole DSL text (genuinely empty: `field:` at
                    // the end of the query string). A doubled `''` is SQL's
                    // escape for a literal apostrophe — i.e. the DSL text
                    // itself starts a quoted term right after the colon
                    // (`field:'value'`), which must NOT be treated as empty.
                    // Without this check both cases look identical (a lone
                    // `'` byte here), corrupting `field:'value'` into
                    // `field:*'value'`.
                    if !(j + 1 < n && bytes[j + 1] == b'\'') {
                        is_empty = true;
                    }
                } else if j + 3 <= n
                    && bytes[j].eq_ignore_ascii_case(&b'a')
                    && bytes[j + 1].eq_ignore_ascii_case(&b'n')
                    && bytes[j + 2].eq_ignore_ascii_case(&b'd')
                {
                    let next_char = j + 3;
                    if next_char == n
                        || bytes[next_char].is_ascii_whitespace()
                        || bytes[next_char] == b')'
                        || bytes[next_char] == b'\''
                        || bytes[next_char] == b'"'
                    {
                        is_empty = true;
                    }
                } else if j + 2 <= n
                    && bytes[j].eq_ignore_ascii_case(&b'o')
                    && bytes[j + 1].eq_ignore_ascii_case(&b'r')
                {
                    let next_char = j + 2;
                    if next_char == n
                        || bytes[next_char].is_ascii_whitespace()
                        || bytes[next_char] == b')'
                        || bytes[next_char] == b'\''
                        || bytes[next_char] == b'"'
                    {
                        is_empty = true;
                    }
                } else if j + 3 <= n
                    && bytes[j].eq_ignore_ascii_case(&b'n')
                    && bytes[j + 1].eq_ignore_ascii_case(&b'o')
                    && bytes[j + 2].eq_ignore_ascii_case(&b't')
                {
                    let next_char = j + 3;
                    if next_char == n
                        || bytes[next_char].is_ascii_whitespace()
                        || bytes[next_char] == b')'
                        || bytes[next_char] == b'\''
                        || bytes[next_char] == b'"'
                    {
                        is_empty = true;
                    }
                }

                if is_empty {
                    let v = out.get_or_insert_with(|| Vec::with_capacity(n + 16));
                    v.extend_from_slice(&bytes[last_copied..i + 1]);
                    v.push(b'*');
                    i += 1;
                    last_copied = i;
                } else {
                    i += 1;
                }
                continue;
            }

            i += 1;
            continue;
        }

        if b == b'\'' {
            in_string = true;
            i += 1;
            continue;
        }
        if b == b'(' {
            // Whitespace may separate the function name from its parenthesis
            // (`qw_raw ('idx', 'f:')`): skip it before reading the identifier.
            let mut end = i;
            while end > 0 && bytes[end - 1].is_ascii_whitespace() {
                end -= 1;
            }
            let mut start = end;
            while start > 0 && is_ident_byte(bytes[start - 1]) {
                start -= 1;
            }
            let ident = &bytes[start..end];
            let is_qw_call =
                ident.eq_ignore_ascii_case(b"qw_raw") || ident.eq_ignore_ascii_case(b"qw_agg");
            call_stack.push(is_qw_call || call_stack.last().copied().unwrap_or(false));
            i += 1;
            continue;
        }
        if b == b')' {
            call_stack.pop();
            i += 1;
            continue;
        }

        i += 1;
    }

    match out {
        Some(mut v) => {
            v.extend_from_slice(&bytes[last_copied..]);
            std::borrow::Cow::Owned(String::from_utf8(v).unwrap_or_else(|_| sql.to_string()))
        }
        None => std::borrow::Cow::Borrowed(sql),
    }
}

/// Pass 1: `IN (-)` / `IN ()` → `IN (NULL)`.
fn rewrite_empty_in(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut out: Option<String> = None;
    let mut last_copied = 0usize;
    let mut i = 0usize;
    let mut in_string = false;

    while i < n {
        let b = bytes[i];

        if in_string {
            if b == b'\'' {
                if i + 1 < n && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_string = false;
            }
            i += 1;
            continue;
        }

        if b == b'\'' {
            in_string = true;
            i += 1;
            continue;
        }

        if (b == b'i' || b == b'I')
            && i + 1 < n
            && (bytes[i + 1] == b'n' || bytes[i + 1] == b'N')
            && is_word_boundary_before(bytes, i)
        {
            if let Some(close) = match_empty_in_list(bytes, i + 2) {
                let o = out.get_or_insert_with(|| String::with_capacity(n + 8));
                o.push_str(&sql[last_copied..i]);
                o.push_str(&sql[i..i + 2]);
                o.push_str(" (NULL)");
                last_copied = close;
                i = close;
                continue;
            }
        }

        i += 1;
    }

    match out {
        Some(mut s) => {
            s.push_str(&sql[last_copied..]);
            Cow::Owned(s)
        }
        None => Cow::Borrowed(sql),
    }
}

/// Pass 2: neutralise the `'-' = '-'` tautology that opens a Grafana
/// empty-variable guard group, without changing what the SQL means.
///
/// The guard pattern — generated by Grafana for empty multi-value variables
/// (after Pass 1 has already converted the `IN (-)` artifact) — is
/// `('-' = '-' OR '-' = '' OR col IN (NULL))`, always TRUE because its first
/// disjunct is a tautology. The qw_agg pushdown rule was written against the
/// `1=1` constant this pass emits, not against string-literal comparisons, so
/// the pass keeps every `'-' = '-'` it can prove equivalent away from it.
///
/// For a group that starts with the exact bytes `('-' = '-'`, the token after
/// the tautology (skipping whitespace and comments) decides:
///
/// * `)` — the group is just the tautology: `(1=1)`.
/// * `OR`, the `(` opens an expression (see [`opens_expression`]) and the group
///   has no top-level comma — `TRUE OR <anything>` is TRUE under three-valued
///   logic whatever the rest is (`OR` binds loosest, so `a OR b AND c` is
///   still `a OR (b AND c)`): the whole group becomes `(1=1)`. This is the
///   Grafana shape and the original behaviour of this pass.
/// * `AND`, `,`, or an `OR` that fails the conditions above (function
///   arguments such as `coalesce('-' = '-' OR a, b)`, `CAST(… AS t)`, an
///   `IN (…, …)` list): only the tautology itself becomes `1=1`. Its left
///   neighbour is `(` and its right neighbour binds looser than `=`, so it is
///   a complete operand; `1=1` is an operand of the same type and value, so
///   the parse tree and the result are unchanged — `('-' = '-' AND false)`
///   stays FALSE (`(1=1 AND false)`), where replacing the whole group used to
///   turn it TRUE. Keeping the rest also keeps the optimiser's input the same
///   as before for everything but the constant.
/// * anything else (`||`, `IS`, `::`, a second quote that continues the
///   literal as in `'-''x'`, …): the group is left untouched, because the
///   tautology is then not a complete operand (`'-' = '-' || 'x'` is
///   `'-' = ('-' || 'x')`, FALSE).
///
/// Matches inside string literals, quoted identifiers and comments are
/// ignored, and the group's closing paren is found with the same lexer, so a
/// `)` inside `"c)"` or after `--` cannot end the group early.
fn rewrite_empty_guards(sql: &str) -> Cow<'_, str> {
    // Every rewrite starts at the byte-exact `('-' = '-'`; most queries have none.
    if !sql.contains("('-' = '-'") {
        return Cow::Borrowed(sql);
    }
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut out: Option<String> = None;
    let mut last_copied = 0usize;
    // Every `(` in code, with what the decision needs, from one linear pass:
    // nested guards never re-scan their group.
    for group in paren_groups(bytes) {
        let open = group.open;
        // Skip groups inside a group already replaced as a whole, and any `(`
        // not immediately followed by `'-' = '-'` (byte-exact, as Grafana
        // renders it).
        if open < last_copied || !bytes[open + 1..].starts_with(GUARD_TAUTOLOGY) {
            continue;
        }
        let taut_end = open + 1 + GUARD_TAUTOLOGY.len();
        match classify_guard(bytes, &group, taut_end) {
            Some(GuardRewrite::WholeGroup { close }) => {
                let o = out.get_or_insert_with(|| String::with_capacity(n));
                o.push_str(&sql[last_copied..open]);
                o.push_str("(1=1)");
                last_copied = close + 1;
            }
            Some(GuardRewrite::TautologyOnly) => {
                let o = out.get_or_insert_with(|| String::with_capacity(n));
                o.push_str(&sql[last_copied..open + 1]);
                o.push_str("1=1");
                last_copied = taut_end;
            }
            None => {}
        }
    }

    match out {
        Some(mut s) => {
            s.push_str(&sql[last_copied..]);
            Cow::Owned(s)
        }
        None => Cow::Borrowed(sql),
    }
}

/// The empty-variable tautology as Grafana renders it.
const GUARD_TAUTOLOGY: &[u8] = b"'-' = '-'";

/// What [`rewrite_empty_guards`] may do with one `('-' = '-'…` group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GuardRewrite {
    /// Replace the whole group, `(` through the `)` at `close`, with `(1=1)`.
    WholeGroup { close: usize },
    /// Replace only the `'-' = '-'` tautology with `1=1`.
    TautologyOnly,
}

/// Decide the rewrite for `group`, whose tautology ends at `taut_end`.
/// `None` means "leave the group untouched". See [`rewrite_empty_guards`].
fn classify_guard(bytes: &[u8], group: &ParenGroup, taut_end: usize) -> Option<GuardRewrite> {
    let close = group.close?;
    let next = skip_trivia(bytes, taut_end, close);
    if next >= close {
        return Some(GuardRewrite::WholeGroup { close });
    }
    let is_or = keyword_at(bytes, next, b"or");
    if is_or && opens_expression(bytes, group.prev_sig) && !group.top_level_comma {
        return Some(GuardRewrite::WholeGroup { close });
    }
    if is_or || keyword_at(bytes, next, b"and") || bytes[next] == b',' {
        return Some(GuardRewrite::TautologyOnly);
    }
    None
}

/// A `(` group as seen by [`paren_groups`].
#[derive(Debug, Clone, Copy)]
struct ParenGroup {
    open: usize,
    /// Index of the matching `)`; `None` if the group never closes.
    close: Option<usize>,
    /// Whether a `,` sits directly in the group (not inside nested
    /// parentheses, brackets or braces): an argument or element list.
    top_level_comma: bool,
    /// Last byte of the significant (non-whitespace, non-comment) token
    /// before the `(`, for [`opens_expression`].
    prev_sig: Option<usize>,
}

/// Every `(` outside literals, quoted identifiers and comments, in text
/// order, with its matching `)`, whether it has a top-level `,`, and the
/// token before it — one linear pass. A `)` closes the innermost open `(`
/// (brackets left open inside it are dropped); a stray `]`/`}` is ignored.
fn paren_groups(bytes: &[u8]) -> Vec<ParenGroup> {
    let mut groups: Vec<ParenGroup> = Vec::new();
    // (opening byte, index into `groups` for `(`)
    let mut stack: Vec<(u8, usize)> = Vec::new();
    let mut prev_sig: Option<usize> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some((kind, end, _)) = skip_non_code(bytes, i) {
            if !kind.is_comment() {
                prev_sig = Some(end - 1);
            }
            i = end;
            continue;
        }
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match bytes[i] {
            b'(' => {
                stack.push((b'(', groups.len()));
                groups.push(ParenGroup {
                    open: i,
                    close: None,
                    top_level_comma: false,
                    prev_sig,
                });
            }
            b'[' | b'{' => stack.push((bytes[i], usize::MAX)),
            b')' => {
                while let Some((opener, k)) = stack.pop() {
                    if opener == b'(' {
                        groups[k].close = Some(i);
                        break;
                    }
                }
            }
            b']' | b'}' => {
                let opener = if bytes[i] == b']' { b'[' } else { b'{' };
                if stack.last().is_some_and(|&(o, _)| o == opener) {
                    stack.pop();
                }
            }
            b',' => {
                if let Some(&(b'(', k)) = stack.last() {
                    groups[k].top_level_comma = true;
                }
            }
            _ => {}
        }
        prev_sig = Some(i);
        i += 1;
    }
    groups
}

/// Whether the `(` that follows the token ending at `prev_sig` opens a
/// parenthesised expression — so the whole group is one value and may be
/// replaced by one constant — rather than an argument list (`coalesce(`,
/// `CAST(`, `"f"(`). True at the start of the text, after punctuation or an
/// operator, and after the keywords below; false after any other word.
fn opens_expression(bytes: &[u8], prev_sig: Option<usize>) -> bool {
    const EXPRESSION_KEYWORDS: [&[u8]; 11] = [
        b"and", b"or", b"not", b"where", b"on", b"when", b"then", b"else", b"having", b"select",
        b"in",
    ];
    let Some(p) = prev_sig else {
        return true;
    };
    let Some(&b) = bytes.get(p) else {
        return false;
    };
    if is_ident_byte(b) {
        let mut s = p;
        while s > 0 && is_ident_byte(bytes[s - 1]) {
            s -= 1;
        }
        let word = &bytes[s..=p];
        return EXPRESSION_KEYWORDS
            .iter()
            .any(|k| word.eq_ignore_ascii_case(k));
    }
    !matches!(b, b'"' | b'`' | b'\'' | b')' | b']')
}

/// Pass 3: `regexp_match(expr, '-') IS NOT NULL` → `(1=1)`.
///
/// The Grafana `:regexp` format variable emits `-` as the empty-selection
/// sentinel.  After rendering, `regexp_match(col, '${sites:regexp}') IS NOT
/// NULL` becomes `regexp_match(col, '-') IS NOT NULL`.  DataFusion predicate
/// push-down can propagate this into an inner `qw_agg` scan where the
/// pushdown rule cannot translate it to a Tantivy query.  The dash sentinel
/// means "match all", so the expression is always logically TRUE and can be
/// replaced with `(1=1)`.
///
/// Only triggers when the regex argument is exactly `'-'` (the sentinel).
/// Accepted limitation (R03): a hand-written `regexp_match(x, '-') IS NOT
/// NULL` meaning "x contains a hyphen" is rewritten too; spell that pattern
/// `'[-]'` or `chr(45)`.
fn rewrite_regexp_match_dash(sql: &str) -> Cow<'_, str> {
    const FUNC: &[u8] = b"regexp_match(";
    const IS_NOT_NULL: &[u8] = b"IS NOT NULL";

    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut out: Option<String> = None;
    let mut last_copied = 0usize;
    let mut i = 0usize;
    let mut in_string = false;

    while i < n {
        let b = bytes[i];

        if in_string {
            if b == b'\'' {
                if i + 1 < n && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_string = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_string = true;
            i += 1;
            continue;
        }

        // Detect `regexp_match(` (case-insensitive).
        if i + FUNC.len() <= n && bytes[i..i + FUNC.len()].eq_ignore_ascii_case(FUNC) {
            let paren_open = i + FUNC.len() - 1; // index of `(`
            if let Some(paren_close) = find_matching_paren(bytes, paren_open) {
                if let Some(end) = dash_arg_is_not_null(bytes, paren_close, IS_NOT_NULL) {
                    let o = out.get_or_insert_with(|| String::with_capacity(n));
                    o.push_str(&sql[last_copied..i]);
                    o.push_str("(1=1)");
                    last_copied = end;
                    i = end;
                    continue;
                }
            }
        }

        i += 1;
    }

    match out {
        Some(mut s) => {
            s.push_str(&sql[last_copied..]);
            Cow::Owned(s)
        }
        None => Cow::Borrowed(sql),
    }
}

/// Return the index just past `IS NOT NULL` when `bytes[paren_close]` is `)`,
/// the last argument before `)` is the literal `'-'`, and `IS NOT NULL`
/// follows (with optional whitespace, word-boundary checked).
fn dash_arg_is_not_null(bytes: &[u8], paren_close: usize, is_not_null: &[u8]) -> Option<usize> {
    // Walk backwards from paren_close-1 to find `'-'`.
    if paren_close < 3 {
        return None;
    }
    let mut j = paren_close - 1;
    // Skip whitespace before )
    while j > 0 && bytes[j].is_ascii_whitespace() {
        j -= 1;
    }
    // Must end with closing '\'' of '-'
    if bytes[j] != b'\'' {
        return None;
    }
    if j < 2 {
        return None;
    }
    j -= 1;
    if bytes[j] != b'-' {
        return None;
    }
    j -= 1;
    if bytes[j] != b'\'' {
        return None;
    }
    // Before the `'-'` must be a comma (with optional whitespace).
    if j == 0 {
        return None;
    }
    j -= 1;
    while j > 0 && bytes[j].is_ascii_whitespace() {
        j -= 1;
    }
    if bytes[j] != b',' {
        return None;
    }

    // After paren_close: optional whitespace then IS NOT NULL + word boundary.
    let mut k = paren_close + 1;
    let n = bytes.len();
    while k < n && bytes[k].is_ascii_whitespace() {
        k += 1;
    }
    if k + is_not_null.len() > n {
        return None;
    }
    if !bytes[k..k + is_not_null.len()].eq_ignore_ascii_case(is_not_null) {
        return None;
    }
    k += is_not_null.len();
    // Word boundary: next char must not be alphanumeric or `_`.
    if k < n && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_') {
        return None;
    }
    Some(k)
}

/// Pass 4: `REGEXP_LIKE(expr, '-')` → `(1=1)`.
///
/// Same Grafana empty-variable sentinel as Pass 3 but using the boolean form
/// `REGEXP_LIKE(col, pattern)` (returns true/false rather than a nullable
/// array).  DataFusion pushes this into qw_agg scans the same way; the
/// qw_agg optimizer cannot translate it to Tantivy.
///
/// Accepted limitation (R03): a hand-written `regexp_like(x, '-')` meaning
/// "x contains a hyphen" is rewritten to `(1=1)` as well; spell that pattern
/// `'[-]'` or `chr(45)`.
fn rewrite_regexp_like_dash(sql: &str) -> Cow<'_, str> {
    const FUNC: &[u8] = b"regexp_like(";

    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut out: Option<String> = None;
    let mut last_copied = 0usize;
    let mut i = 0usize;
    let mut in_string = false;

    while i < n {
        let b = bytes[i];

        if in_string {
            if b == b'\'' {
                if i + 1 < n && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_string = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_string = true;
            i += 1;
            continue;
        }

        // Detect `REGEXP_LIKE(` (case-insensitive).
        if i + FUNC.len() <= n && bytes[i..i + FUNC.len()].eq_ignore_ascii_case(FUNC) {
            let paren_open = i + FUNC.len() - 1;
            if let Some(paren_close) = find_matching_paren(bytes, paren_open) {
                // Check last arg is '-' (no IS NOT NULL suffix needed).
                if is_dash_last_arg(bytes, paren_close) {
                    let o = out.get_or_insert_with(|| String::with_capacity(n));
                    o.push_str(&sql[last_copied..i]);
                    o.push_str("(1=1)");
                    last_copied = paren_close + 1;
                    i = paren_close + 1;
                    continue;
                }
            }
        }

        i += 1;
    }

    match out {
        Some(mut s) => {
            s.push_str(&sql[last_copied..]);
            Cow::Owned(s)
        }
        None => Cow::Borrowed(sql),
    }
}

/// Return true when the last argument inside `bytes[..]` where `paren_close`
/// points to `)` is the literal `'-'` (the Grafana empty-variable sentinel).
fn is_dash_last_arg(bytes: &[u8], paren_close: usize) -> bool {
    if paren_close < 3 {
        return false;
    }
    let mut j = paren_close - 1;
    while j > 0 && bytes[j].is_ascii_whitespace() {
        j -= 1;
    }
    if bytes[j] != b'\'' {
        return false;
    }
    if j < 2 {
        return false;
    }
    j -= 1;
    if bytes[j] != b'-' {
        return false;
    }
    j -= 1;
    if bytes[j] != b'\'' {
        return false;
    }
    if j == 0 {
        return false;
    }
    j -= 1;
    while j > 0 && bytes[j].is_ascii_whitespace() {
        j -= 1;
    }
    bytes[j] == b','
}

/// Pass 5: rewrite the Postgres/DataFusion 2-argument comma form of `TRIM`,
/// `trim(<string>, <characters>)`, to the SQL-standard
/// `TRIM(<characters> FROM <string>)` form.
///
/// DataFusion's own SQL parser (used directly by the HTTP `/query` bypass
/// via `SessionContext::sql`) accepts the comma form fine — it desugars to
/// `btrim(string, characters)`. But pgwire ingress (every Grafana panel)
/// goes through the `datafusion-postgres` crate's `DfSessionService`, which
/// parses with its own `PostgresCompatibilityParser`
/// (`sqlparser::Parser::new(&PostgreSqlDialect{})`, from `datafusion-pg-catalog`)
/// *before* the query ever reaches DataFusion. That parser only accepts the
/// SQL-standard `FROM` form and hard-fails on the comma form with a
/// misleading, unrelated-looking error (`Expected: ), found: '<chars>'`) —
/// minimal repro: `select trim('abc-', '-')` succeeds over HTTP, fails over
/// pgwire. Since `trim(str, chars)` is a common Postgres idiom used
/// throughout the migrated dashboards, this was silently breaking every
/// Grafana panel that used it (TODO -1e / root cause #9). Rewriting to the
/// `FROM` form here — before either parser sees it — fixes pgwire without
/// affecting the HTTP path, since DataFusion accepts both forms equally.
///
/// Scope is deliberately conservative: only a `trim(` call whose argument
/// list contains exactly one depth-0, out-of-string comma and no depth-0
/// `FROM` keyword is rewritten. `ltrim`/`rtrim`/`btrim` (different names),
/// single-argument `trim(x)`, the SQL-standard `TRIM(... FROM ...)` form,
/// and anything with more than one top-level comma are left untouched.
fn rewrite_trim_two_arg(sql: &str) -> Cow<'_, str> {
    const FUNC: &[u8] = b"trim(";

    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut out: Option<String> = None;
    let mut last_copied = 0usize;
    let mut i = 0usize;
    let mut in_string = false;

    while i < n {
        let b = bytes[i];

        if in_string {
            if b == b'\'' {
                if i + 1 < n && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_string = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_string = true;
            i += 1;
            continue;
        }

        // Detect a standalone `trim(` (case-insensitive, word boundary
        // before so `ltrim(`/`rtrim(`/`btrim(` never match).
        if i + FUNC.len() <= n
            && bytes[i..i + FUNC.len()].eq_ignore_ascii_case(FUNC)
            && is_word_boundary_before(bytes, i)
        {
            let paren_open = i + FUNC.len() - 1;
            if let Some(paren_close) = find_matching_paren(bytes, paren_open) {
                if let Some((comma, saw_from)) =
                    find_top_level_comma(bytes, paren_open + 1, paren_close)
                {
                    if !saw_from {
                        let arg1 = sql[paren_open + 1..comma].trim();
                        let arg2 = sql[comma + 1..paren_close].trim();
                        let o = out.get_or_insert_with(|| String::with_capacity(n));
                        o.push_str(&sql[last_copied..paren_open + 1]);
                        o.push_str(arg2);
                        o.push_str(" FROM ");
                        o.push_str(arg1);
                        last_copied = paren_close;
                        i = paren_close;
                        continue;
                    }
                }
            }
        }

        i += 1;
    }

    match out {
        Some(mut s) => {
            s.push_str(&sql[last_copied..]);
            Cow::Owned(s)
        }
        None => Cow::Borrowed(sql),
    }
}

/// Scan `bytes[start..end)` (the inside of a `trim(...)` argument list) for
/// a depth-0, out-of-string comma. Returns `(comma_index, saw_from_keyword)`
/// on the first such comma; `saw_from_keyword` is true when a depth-0
/// `FROM` keyword also appears anywhere in the range, which signals either
/// the SQL-standard form or an expression too unusual to safely rewrite —
/// callers should leave the text untouched in that case. Returns `None`
/// when there is no depth-0 comma at all (single-argument `trim(x)`, or the
/// `FROM`-only standard form) or when a second depth-0 comma is found (not
/// a simple 2-argument call).
fn find_top_level_comma(bytes: &[u8], start: usize, end: usize) -> Option<(usize, bool)> {
    let mut depth = 0i32;
    let mut in_str = false;
    let mut j = start;
    let mut saw_from = false;
    let mut first_comma: Option<usize> = None;

    while j < end {
        let c = bytes[j];
        if in_str {
            if c == b'\'' {
                if j + 1 < end && bytes[j + 1] == b'\'' {
                    j += 2;
                    continue;
                }
                in_str = false;
            }
            j += 1;
            continue;
        }
        match c {
            b'\'' => in_str = true,
            b'(' => depth += 1,
            b')' => depth -= 1,
            b',' if depth == 0 => {
                if first_comma.is_none() {
                    first_comma = Some(j);
                } else {
                    return None;
                }
            }
            b'F' | b'f' if depth == 0 && is_word_boundary_before(bytes, j) => {
                const FROM: &[u8] = b"from";
                if j + 4 <= end && bytes[j..j + 4].eq_ignore_ascii_case(FROM) {
                    let after = j + 4;
                    if after == end
                        || !(bytes[after].is_ascii_alphanumeric() || bytes[after] == b'_')
                    {
                        saw_from = true;
                    }
                }
            }
            _ => {}
        }
        j += 1;
    }

    first_comma.map(|c| (c, saw_from))
}

/// Find the `)` that closes the `(` at `open`, handling nested parens and
/// single-quoted string literals.  Returns the index of the `)` on success.
fn find_matching_paren(bytes: &[u8], open: usize) -> Option<usize> {
    let n = bytes.len();
    let mut depth = 0usize;
    let mut j = open;
    let mut in_str = false;

    while j < n {
        let c = bytes[j];
        if in_str {
            if c == b'\'' {
                if j + 1 < n && bytes[j + 1] == b'\'' {
                    j += 2;
                    continue;
                }
                in_str = false;
            }
            j += 1;
            continue;
        }
        if c == b'\'' {
            in_str = true;
        } else if c == b'(' {
            depth += 1;
        } else if c == b')' {
            depth -= 1;
            if depth == 0 {
                return Some(j);
            }
        }
        j += 1;
    }
    None
}

/// True when the byte before `i` is not an identifier char, so the `IN` at `i`
/// is a standalone token rather than the tail of `MIN`, `JOIN`, `MAIN`, …
fn is_word_boundary_before(bytes: &[u8], i: usize) -> bool {
    if i == 0 {
        return true;
    }
    let p = bytes[i - 1];
    !(p.is_ascii_alphanumeric() || p == b'_')
}

/// Starting just after the `IN` keyword (at `start`), match the artifact tail
/// `\s* \( \s* -? \s* \)`. Returns the index just past the closing `)` on a
/// match, else `None`. Only an empty or single-`-` list matches; any real
/// element (digit, identifier, second char) bails out.
fn match_empty_in_list(bytes: &[u8], start: usize) -> Option<usize> {
    let n = bytes.len();
    let mut j = start;

    while j < n && bytes[j].is_ascii_whitespace() {
        j += 1;
    }
    if j >= n || bytes[j] != b'(' {
        return None;
    }
    j += 1;

    while j < n && bytes[j].is_ascii_whitespace() {
        j += 1;
    }
    // Optional single sentinel dash.
    if j < n && bytes[j] == b'-' {
        j += 1;
        while j < n && bytes[j].is_ascii_whitespace() {
            j += 1;
        }
    }
    if j < n && bytes[j] == b')' {
        Some(j + 1)
    } else {
        None
    }
}

// ── Lexical helpers for Pass 2 and the nested-CTE lift ────────────────────
//
// These two passes make structural decisions (which group a guard spans,
// which text moves across the statement), so they must agree with the real
// tokenizer about what is code. On both ingress paths that is sqlparser 0.61
// (`PostgreSqlDialect` on pgwire, `GenericDialect` on HTTP), which reads
// `'…'` (`''` escape), `E'…'` (backslash escapes), `$tag$…$tag$`, `"…"`
// (`""` escape), `` `…` `` (Generic only), `-- …` to end of line, and
// *nested* `/* … */` (`supports_nested_comments` is true for both dialects).
// Passes 1 and 3-5 only model `'…'`; they are unchanged.

/// A byte that may continue an identifier on either ingress dialect: ASCII
/// alphanumerics, `_`, `$`, and every byte of a non-ASCII character. Used for
/// keyword boundaries, where erring towards "identifier" only makes a
/// keyword match — and therefore a rewrite — less likely.
fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

/// A span that is not code, as recognised by [`skip_non_code`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NonCode {
    /// `'…'`
    Str,
    /// `E'…'` (backslash escapes)
    EscapeStr,
    /// `$tag$…$tag$`
    DollarStr,
    /// `"…"`
    QuotedIdent,
    /// `` `…` ``
    BacktickIdent,
    /// `-- …` through the newline
    LineComment,
    /// `/* … */`, possibly containing nested `/* … */`
    BlockComment { nested: bool },
}

impl NonCode {
    fn is_comment(self) -> bool {
        matches!(self, NonCode::LineComment | NonCode::BlockComment { .. })
    }
}

/// If a string literal, quoted identifier or comment starts at `i`, returns
/// its kind, the index just past it, and whether it is terminated (an
/// unterminated one runs to the end of the text). `None` for code.
#[inline(always)]
fn skip_non_code(bytes: &[u8], i: usize) -> Option<(NonCode, usize, bool)> {
    // Callers ask at every byte: answer ordinary code bytes inline.
    let next = bytes.get(i + 1).copied();
    let may_start = match *bytes.get(i)? {
        b'\'' | b'"' | b'`' | b'$' => true,
        b'E' | b'e' => next == Some(b'\''),
        b'-' => next == Some(b'-'),
        b'/' => next == Some(b'*'),
        _ => false,
    };
    if may_start {
        skip_non_code_at(bytes, i)
    } else {
        None
    }
}

#[inline(never)]
fn skip_non_code_at(bytes: &[u8], i: usize) -> Option<(NonCode, usize, bool)> {
    let b = *bytes.get(i)?;
    let n = bytes.len();
    let next = bytes.get(i + 1).copied();
    let token_start = i == 0 || !is_ident_byte(bytes[i - 1]);
    match b {
        b'\'' => Some(scan_quoted(bytes, i + 1, b'\'', false, NonCode::Str)),
        b'"' => Some(scan_quoted(bytes, i + 1, b'"', false, NonCode::QuotedIdent)),
        b'`' => Some(scan_quoted(
            bytes,
            i + 1,
            b'`',
            false,
            NonCode::BacktickIdent,
        )),
        b'E' | b'e' if token_start && next == Some(b'\'') => {
            Some(scan_quoted(bytes, i + 2, b'\'', true, NonCode::EscapeStr))
        }
        b'-' if next == Some(b'-') => {
            let end = bytes[i + 2..]
                .iter()
                .position(|&c| c == b'\n')
                .map_or(n, |p| i + 2 + p + 1);
            Some((NonCode::LineComment, end, true))
        }
        b'/' if next == Some(b'*') => {
            let mut depth = 1usize;
            let mut nested = false;
            let mut j = i + 2;
            while j < n {
                if bytes[j] == b'*' && bytes.get(j + 1) == Some(&b'/') {
                    depth -= 1;
                    j += 2;
                    if depth == 0 {
                        return Some((NonCode::BlockComment { nested }, j, true));
                    }
                } else if bytes[j] == b'/' && bytes.get(j + 1) == Some(&b'*') {
                    depth += 1;
                    nested = true;
                    j += 2;
                } else {
                    j += 1;
                }
            }
            Some((NonCode::BlockComment { nested }, n, false))
        }
        b'$' if token_start => {
            // `$tag$` opens a dollar-quoted string; `$1`, `${…}`, `$__x` do not.
            let mut k = i + 1;
            while k < n
                && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_' || bytes[k] >= 0x80)
            {
                k += 1;
            }
            if bytes.get(k) != Some(&b'$') {
                return None;
            }
            let delimiter = &bytes[i..=k];
            let body = k + 1;
            match bytes[body..]
                .windows(delimiter.len())
                .position(|w| w == delimiter)
            {
                Some(p) => Some((NonCode::DollarStr, body + p + delimiter.len(), true)),
                None => Some((NonCode::DollarStr, n, false)),
            }
        }
        _ => None,
    }
}

/// Scan a quoted span whose body starts at `j`, where a doubled `quote` is an
/// escaped quote and, if `backslash`, `\` escapes the next byte.
fn scan_quoted(
    bytes: &[u8],
    mut j: usize,
    quote: u8,
    backslash: bool,
    kind: NonCode,
) -> (NonCode, usize, bool) {
    let n = bytes.len();
    while j < n {
        let c = bytes[j];
        if backslash && c == b'\\' {
            j += 2;
            continue;
        }
        if c == quote {
            if bytes.get(j + 1) == Some(&quote) {
                j += 2;
                continue;
            }
            return (kind, j + 1, true);
        }
        j += 1;
    }
    (kind, n, false)
}

/// Index of the first byte in `i..end` that is neither ASCII whitespace nor
/// part of a comment; `end` if there is none.
fn skip_trivia(bytes: &[u8], mut i: usize, end: usize) -> usize {
    let end = end.min(bytes.len());
    while i < end {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match skip_non_code(bytes, i) {
            Some((kind, lexeme_end, _)) if kind.is_comment() => i = lexeme_end,
            _ => return i,
        }
    }
    end
}

/// Whether the ASCII keyword `kw` starts at `i` (case-insensitively) and is
/// not followed by an identifier byte. Callers only ask at token starts.
fn keyword_at(bytes: &[u8], i: usize, kw: &[u8]) -> bool {
    bytes
        .get(i..i + kw.len())
        .is_some_and(|w| w.eq_ignore_ascii_case(kw))
        && !bytes.get(i + kw.len()).is_some_and(|&b| is_ident_byte(b))
}

/// Index of the `)` that closes the `(` at `open`, skipping literals, quoted
/// identifiers and comments (unlike [`find_matching_paren`], which only knows
/// `'…'`). `None` if `open` is not `(`, the group never closes, or something
/// inside it is unterminated.
fn find_group_close(bytes: &[u8], open: usize) -> Option<usize> {
    if bytes.get(open) != Some(&b'(') {
        return None;
    }
    let mut depth = 0usize;
    let mut j = open;
    while j < bytes.len() {
        if let Some((_, end, terminated)) = skip_non_code(bytes, j) {
            if !terminated {
                return None;
            }
            j = end;
            continue;
        }
        match bytes[j] {
            b'(' => depth += 1,
            b')' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(j);
                }
            }
            _ => {}
        }
        j += 1;
    }
    None
}

/// Hoists the CTE lists of nested `( WITH … SELECT … )` sub-queries into one
/// top-level `WITH`: `SELECT * FROM (WITH c AS (…) SELECT x FROM c) i`
/// becomes `WITH c AS (…) SELECT * FROM (SELECT x FROM c) i`; with an outer
/// `WITH`, the lifted CTEs go in front of the outer ones, after any leading
/// whitespace/comments, which are kept.
///
/// It was added for a nested-WITH parse failure that no longer reproduces on
/// the pinned `sqlparser`/DataFusion (see the doc comment on
/// `RustrinoHandlers` in main.rs): the engine handles the un-lifted text
/// itself. Lifting is therefore optional, and the pass **fails closed** — it
/// returns the input unchanged whenever it cannot show the lifted statement
/// means the same thing ([`LiftRefusal`] lists the cases):
///
/// * a lifted CTE name equal (case-insensitively, quoted or not) to another
///   CTE name of the statement (R04-b: `WITH query name "t" specified more
///   than once`), or appearing anywhere outside its own `( WITH … )` group,
///   where hoisting it would capture that reference (a table or another
///   scope's name);
/// * a lifted CTE body that names an outer CTE — every outer CTE ends up
///   after it, out of its sight (R04-c);
/// * `WITH RECURSIVE` in the outer or a lifted list;
/// * anything that is not a single SELECT/WITH/VALUES/`(…)` query, a CTE list
///   that is not plain `name [(cols)] AS [[NOT] MATERIALIZED] (…)`, unbalanced
///   parentheses, and lexical forms this scanner does not model (`E'…'`,
///   `$tag$…$tag$`, backquoted identifiers, nested `/* /* */ */`).
pub fn lift_nested_ctes(sql: &str) -> Cow<'_, str> {
    match lift_nested_ctes_checked(sql) {
        Ok(Some(lifted)) => Cow::Owned(lifted),
        Ok(None) | Err(_) => Cow::Borrowed(sql),
    }
}

/// Why [`lift_nested_ctes`] returned its input unchanged (fail closed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LiftRefusal {
    /// A literal/identifier/comment form the scanner does not model (`E'…'`,
    /// `$tag$…$tag$`, `` `…` ``, a nested block comment) or an unterminated one.
    UnmodelledLexeme,
    /// Unbalanced parentheses.
    Unbalanced,
    /// More SQL after a top-level `;`.
    MultiStatement,
    /// Not a query a `WITH` can be put in front of (`EXPLAIN …`, `COPY (…)`,
    /// `CREATE VIEW … AS …`, a WITH list followed by something else).
    NotAQuery,
    /// An outer or nested WITH list that is not a plain CTE list.
    MalformedCteList,
    /// `WITH RECURSIVE` in the outer or a lifted position.
    Recursive,
    /// R04-b: two CTEs of the statement (outer or lifted) share a name.
    NameCollision,
    /// R04-c: a lifted CTE body names an outer CTE, which would follow it.
    ForwardReference,
    /// A lifted CTE name also occurs outside its own `( WITH … )` group.
    Capture,
    /// An internal consistency check failed (not expected to happen).
    Internal,
}

/// One `( WITH … SELECT … )` group found by the scanner: the index of its
/// `(`, of the first byte after `WITH`, and of its top-level `SELECT`.
struct NestedWith {
    open: usize,
    defs_start: usize,
    select_idx: usize,
}

/// `Ok(None)`: nothing to lift. `Ok(Some(text))`: the lifted statement.
/// `Err(reason)`: refused, the caller keeps the input.
fn lift_nested_ctes_checked(sql: &str) -> Result<Option<String>, LiftRefusal> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;

    let mut lifts: Vec<NestedWith> = Vec::new();
    let mut new_sql = Vec::with_capacity(n);
    let mut paren_level = 0isize;

    while i < n {
        if bytes[i] == b'\'' {
            new_sql.push(b'\'');
            i += 1;
            while i < n {
                let b = bytes[i];
                new_sql.push(b);
                i += 1;
                if b == b'\'' {
                    if i < n && bytes[i] == b'\'' {
                        new_sql.push(b'\'');
                        i += 1;
                        continue;
                    }
                    break;
                }
            }
            continue;
        }

        if bytes[i] == b'"' {
            new_sql.push(b'"');
            i += 1;
            while i < n {
                let b = bytes[i];
                new_sql.push(b);
                i += 1;
                if b == b'"' {
                    if i < n && bytes[i] == b'"' {
                        new_sql.push(b'"');
                        i += 1;
                        continue;
                    }
                    break;
                }
            }
            continue;
        }

        if bytes[i] == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            new_sql.extend_from_slice(b"/*");
            i += 2;
            while i + 1 < n {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    new_sql.extend_from_slice(b"*/");
                    i += 2;
                    break;
                }
                new_sql.push(bytes[i]);
                i += 1;
            }
            continue;
        }

        if bytes[i] == b'-' && i + 1 < n && bytes[i + 1] == b'-' {
            new_sql.extend_from_slice(b"--");
            i += 2;
            while i < n {
                let b = bytes[i];
                new_sql.push(b);
                i += 1;
                if b == b'\n' {
                    break;
                }
            }
            continue;
        }

        if bytes[i] == b'(' && paren_level >= 0 {
            let mut j = i + 1;
            while j < n {
                let bj = bytes[j];
                if bj.is_ascii_whitespace() {
                    j += 1;
                } else if bj == b'/' && j + 1 < n && bytes[j + 1] == b'*' {
                    j += 2;
                    while j + 1 < n {
                        if bytes[j] == b'*' && bytes[j + 1] == b'/' {
                            j += 2;
                            break;
                        }
                        j += 1;
                    }
                } else if bj == b'-' && j + 1 < n && bytes[j + 1] == b'-' {
                    j += 2;
                    while j < n {
                        if bytes[j] == b'\n' {
                            j += 1;
                            break;
                        }
                        j += 1;
                    }
                } else {
                    break;
                }
            }

            if j + 4 <= n && bytes[j..j + 4].eq_ignore_ascii_case(b"with") {
                let is_boundary =
                    j + 4 == n || !bytes[j + 4].is_ascii_alphanumeric() && bytes[j + 4] != b'_';
                if is_boundary {
                    let start_cte = j;
                    let target_level = paren_level + 1;
                    let mut curr_level = target_level;
                    let mut k = j + 4;
                    let mut found_select_idx = None;

                    while k < n {
                        let bk = bytes[k];
                        if bk == b'\'' {
                            k += 1;
                            while k < n && bytes[k] != b'\'' {
                                k += 1;
                            }
                            if k < n {
                                k += 1;
                            }
                        } else if bk == b'"' {
                            k += 1;
                            while k < n && bytes[k] != b'"' {
                                k += 1;
                            }
                            if k < n {
                                k += 1;
                            }
                        } else if bk == b'/' && k + 1 < n && bytes[k + 1] == b'*' {
                            k += 2;
                            while k + 1 < n && !(bytes[k] == b'*' && bytes[k + 1] == b'/') {
                                k += 1;
                            }
                            if k + 1 < n {
                                k += 2;
                            }
                        } else if bk == b'-' && k + 1 < n && bytes[k + 1] == b'-' {
                            k += 2;
                            while k < n && bytes[k] != b'\n' {
                                k += 1;
                            }
                        } else if bk == b'(' {
                            curr_level += 1;
                            k += 1;
                        } else if bk == b')' {
                            curr_level -= 1;
                            k += 1;
                            if curr_level < target_level {
                                break;
                            }
                        } else if curr_level == target_level
                            && k + 6 <= n
                            && bytes[k..k + 6].eq_ignore_ascii_case(b"select")
                            // whole word on both sides: `preselect`, `select_x`,
                            // `selectö` are CTE names, not the keyword (k >= j + 4)
                            && !is_ident_byte(bytes[k - 1])
                            && !bytes.get(k + 6).is_some_and(|&b| is_ident_byte(b))
                        {
                            found_select_idx = Some(k);
                            break;
                        } else {
                            k += 1;
                        }
                    }

                    if let Some(select_idx) = found_select_idx {
                        lifts.push(NestedWith {
                            open: i,
                            defs_start: start_cte + 4,
                            select_idx,
                        });
                        new_sql.push(b'(');
                        i = select_idx;
                        paren_level += 1;
                        continue;
                    }
                }
            }
        }

        let b = bytes[i];
        if b == b'(' {
            paren_level += 1;
        } else if b == b')' {
            paren_level -= 1;
        }
        new_sql.push(b);
        i += 1;
    }

    if lifts.is_empty() {
        return Ok(None);
    }

    // ── Fail-closed checks, all on the original text (linear passes) ──
    let closes = check_statement_shape(bytes, &lifts)?;
    let outer = outer_with(sql)?;
    let outer_names: &[String] = outer.as_ref().map_or(&[], |(_, names)| names);
    // Every CTE name of the statement, with the lift defining it (`None`:
    // the outer list). R04-b: no two may share a name.
    let mut owner: HashMap<String, Option<usize>> = HashMap::new();
    for name in outer_names {
        if owner.insert(name.clone(), None).is_some() {
            return Err(LiftRefusal::NameCollision);
        }
    }
    let mut lifted_texts: Vec<String> = Vec::with_capacity(lifts.len());
    for (idx, l) in lifts.iter().enumerate() {
        let (names, list_end) = parse_cte_list(sql, l.defs_start, l.select_idx)?;
        if skip_trivia(bytes, list_end, l.select_idx) != l.select_idx {
            return Err(LiftRefusal::MalformedCteList);
        }
        for name in names {
            if owner.insert(name, Some(idx)).is_some() {
                return Err(LiftRefusal::NameCollision);
            }
        }
        let mut text = sql[l.defs_start..l.select_idx].trim().to_string();
        // A trailing `-- comment` lost its newline to `trim()`; without it the
        // `, …` / ` SELECT …` appended after the lifted text is commented out.
        if ends_in_line_comment(text.as_bytes()) {
            text.push('\n');
        }
        lifted_texts.push(text);
    }
    // R04-c: every outer CTE ends up after every lifted one, so a lifted
    // definition list must not name one. And a lifted name used outside its
    // own `( … )` group would start resolving to the hoisted CTE (capture).
    // `lifts` is in text order and the definition lists do not overlap.
    let in_lifted_defs = |pos: usize| {
        let k = lifts.partition_point(|l| l.defs_start <= pos);
        k > 0 && pos < lifts[k - 1].select_idx
    };
    // Cheap pre-filter on the first byte before hashing a word.
    let mut first_bytes = [false; 256];
    for name in owner.keys() {
        if let Some(&b) = name.as_bytes().first() {
            first_bytes[usize::from(b)] = true;
        }
    }
    let (mut forward_reference, mut capture) = (false, false);
    for_each_identifier(sql, |pos, name| {
        if name
            .as_bytes()
            .first()
            .is_some_and(|&b| !first_bytes[usize::from(b)])
        {
            return;
        }
        match owner.get(name) {
            Some(None) => forward_reference |= in_lifted_defs(pos),
            Some(Some(idx)) => capture |= pos < lifts[*idx].open || pos > closes[*idx],
            None => {}
        }
    });
    if forward_reference {
        return Err(LiftRefusal::ForwardReference);
    }
    if capture {
        return Err(LiftRefusal::Capture);
    }

    // ── Assemble ──
    let new_sql = String::from_utf8(new_sql).map_err(|_| LiftRefusal::Internal)?;
    let joined = lifted_texts.join(", ");
    let mut final_sql = String::with_capacity(new_sql.len() + joined.len() + 8);
    match outer {
        Some((with_kw, _)) => {
            // The scanner copies everything before the first `(` verbatim, so
            // the outer `WITH` sits at the same offset in `new_sql`. Keep the
            // leading whitespace/comments in front of it (R04-a: they used to
            // make this branch emit `WITH <lifted>, WITH <outer>`).
            let nb = new_sql.as_bytes();
            if !nb
                .get(with_kw..with_kw + 4)
                .is_some_and(|w| w.eq_ignore_ascii_case(b"with"))
            {
                return Err(LiftRefusal::Internal);
            }
            let mut rest = with_kw + 4;
            while rest < nb.len() && nb[rest].is_ascii_whitespace() {
                rest += 1;
            }
            let (Some(prefix), Some(tail)) = (new_sql.get(..with_kw), new_sql.get(rest..)) else {
                return Err(LiftRefusal::Internal);
            };
            final_sql.push_str(prefix);
            final_sql.push_str("WITH ");
            final_sql.push_str(&joined);
            final_sql.push_str(", ");
            final_sql.push_str(tail);
        }
        None => {
            final_sql.push_str("WITH ");
            final_sql.push_str(&joined);
            final_sql.push(' ');
            final_sql.push_str(&new_sql);
        }
    }
    Ok(Some(final_sql))
}

/// Statement-level preconditions for lifting: every literal, quoted
/// identifier and comment is one the scanner above models and is terminated,
/// parentheses balance, and nothing but comments follows a top-level `;`.
/// Returns the index of the `)` closing each of `lifts`' groups.
fn check_statement_shape(bytes: &[u8], lifts: &[NestedWith]) -> Result<Vec<usize>, LiftRefusal> {
    let n = bytes.len();
    let mut open_parens: Vec<usize> = Vec::new();
    let mut closes: Vec<Option<usize>> = vec![None; lifts.len()];
    let mut ended = false;
    let mut i = 0usize;
    while i < n {
        if let Some((kind, end, terminated)) = skip_non_code(bytes, i) {
            let modelled = matches!(
                kind,
                NonCode::Str
                    | NonCode::QuotedIdent
                    | NonCode::LineComment
                    | NonCode::BlockComment { nested: false }
            );
            if !terminated || !modelled {
                return Err(LiftRefusal::UnmodelledLexeme);
            }
            if ended && !kind.is_comment() {
                return Err(LiftRefusal::MultiStatement);
            }
            i = end;
            continue;
        }
        let b = bytes[i];
        if ended && b != b';' && !b.is_ascii_whitespace() {
            return Err(LiftRefusal::MultiStatement);
        }
        match b {
            b'(' => open_parens.push(i),
            b')' => {
                let open = open_parens.pop().ok_or(LiftRefusal::Unbalanced)?;
                if let Ok(idx) = lifts.binary_search_by_key(&open, |l| l.open) {
                    closes[idx] = Some(i);
                }
            }
            b';' if open_parens.is_empty() => ended = true,
            _ => {}
        }
        i += 1;
    }
    if !open_parens.is_empty() {
        return Err(LiftRefusal::Unbalanced);
    }
    closes
        .into_iter()
        .collect::<Option<Vec<usize>>>()
        .ok_or(LiftRefusal::Internal)
}

/// `Some((index of WITH, outer CTE names))` when the statement opens with a
/// WITH list that is followed by a query body, `None` when it opens with
/// SELECT / VALUES / `(`; anything else cannot take a leading `WITH`.
fn outer_with(sql: &str) -> Result<Option<(usize, Vec<String>)>, LiftRefusal> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let starts_query = |p: usize| {
        keyword_at(bytes, p, b"select")
            || keyword_at(bytes, p, b"values")
            || bytes.get(p) == Some(&b'(')
    };
    let first = skip_trivia(bytes, 0, n);
    if keyword_at(bytes, first, b"with") {
        let (names, list_end) = parse_cte_list(sql, first + 4, n)?;
        if !starts_query(skip_trivia(bytes, list_end, n)) {
            return Err(LiftRefusal::NotAQuery);
        }
        return Ok(Some((first, names)));
    }
    if starts_query(first) {
        Ok(None)
    } else {
        Err(LiftRefusal::NotAQuery)
    }
}

/// Parse `name [(cols)] AS [[NOT] MATERIALIZED] (body) [, …]` in
/// `sql[start..limit)`. Returns the names (lower-cased; a quoted name keeps
/// its spelling, lower-cased too so that `"T"` and `t` count as equal — the
/// comparison only needs to be conservative) and the index just past the last
/// body's `)`.
fn parse_cte_list(
    sql: &str,
    start: usize,
    limit: usize,
) -> Result<(Vec<String>, usize), LiftRefusal> {
    use LiftRefusal::MalformedCteList as Malformed;
    let bytes = sql.as_bytes();
    let at = |p: usize, kw: &[u8]| p < limit && keyword_at(bytes, p, kw);
    let group_end = |p: usize| {
        find_group_close(bytes, p)
            .filter(|&c| c < limit)
            .ok_or(Malformed)
    };
    let mut names = Vec::new();
    let mut pos = skip_trivia(bytes, start, limit);
    loop {
        let (name, quoted, after_name) = read_cte_name(sql, pos, limit).ok_or(Malformed)?;
        if names.is_empty() && !quoted && name == "recursive" {
            return Err(LiftRefusal::Recursive);
        }
        names.push(name);
        pos = skip_trivia(bytes, after_name, limit);
        if pos < limit && bytes[pos] == b'(' {
            pos = skip_trivia(bytes, group_end(pos)? + 1, limit);
        }
        if !at(pos, b"as") {
            return Err(Malformed);
        }
        pos = skip_trivia(bytes, pos + 2, limit);
        if at(pos, b"not") {
            pos = skip_trivia(bytes, pos + 3, limit);
            if !at(pos, b"materialized") {
                return Err(Malformed);
            }
        }
        if at(pos, b"materialized") {
            pos = skip_trivia(bytes, pos + 12, limit);
        }
        if !(pos < limit && bytes[pos] == b'(') {
            return Err(Malformed);
        }
        let after_body = group_end(pos)? + 1;
        let next = skip_trivia(bytes, after_body, limit);
        if next < limit && bytes[next] == b',' {
            pos = skip_trivia(bytes, next + 1, limit);
            continue;
        }
        return Ok((names, after_body));
    }
}

/// A CTE name at `pos`: a `"quoted"` identifier, or a word of
/// [`is_name_char`]s starting with a letter or `_`. Returns the lower-cased
/// name, whether it was quoted, and the index just past it.
fn read_cte_name(sql: &str, pos: usize, limit: usize) -> Option<(String, bool, usize)> {
    let bytes = sql.as_bytes();
    if pos >= limit {
        return None;
    }
    if bytes[pos] == b'"' {
        let (_, end, terminated) = skip_non_code(bytes, pos)?;
        if !terminated || end > limit {
            return None;
        }
        let inner = sql.get(pos + 1..end - 1)?;
        return Some((inner.replace("\"\"", "\"").to_lowercase(), true, end));
    }
    let word = sql.get(pos..limit)?;
    let first = word.chars().next()?;
    if !(first.is_alphabetic() || first == '_') {
        return None;
    }
    // A word cut short by a byte either dialect would still read as part of
    // the identifier (`$`, a non-alphabetic non-ASCII char) is followed by
    // neither `(` nor `AS`, so the caller rejects the list.
    let len: usize = word
        .chars()
        .take_while(|&c| is_name_char(c))
        .map(char::len_utf8)
        .sum();
    Some((word[..len].to_lowercase(), false, pos + len))
}

/// Characters this module treats as part of an identifier when it compares
/// names: alphabetic, ASCII digit, `_`. Both ingress dialects accept at least
/// these (and some more, e.g. `$`), so splitting on anything else can only
/// add matches — a spurious refusal — never hide a real one.
fn is_name_char(c: char) -> bool {
    c.is_alphabetic() || c.is_ascii_digit() || c == '_'
}

/// Calls `f(position, lower-cased name)` for every identifier token of
/// `sql` — each unquoted word of [`is_name_char`]s and the content of each
/// `"quoted"` identifier — skipping string literals and comments.
fn for_each_identifier(sql: &str, mut f: impl FnMut(usize, &str)) {
    let bytes = sql.as_bytes();
    let mut lower = String::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some((kind, end, terminated)) = skip_non_code(bytes, i) {
            if kind == NonCode::QuotedIdent {
                let inner_end = if terminated { end - 1 } else { end };
                if let Some(inner) = sql.get(i + 1..inner_end) {
                    f(i, &inner.replace("\"\"", "\"").to_lowercase());
                }
            }
            i = end;
            continue;
        }
        let Some(c) = sql.get(i..).and_then(|s| s.chars().next()) else {
            i += 1;
            continue;
        };
        if !is_name_char(c) {
            i += c.len_utf8();
            continue;
        }
        let len: usize = sql[i..]
            .chars()
            .take_while(|&c| is_name_char(c))
            .map(char::len_utf8)
            .sum();
        let word = &sql[i..i + len];
        lower.clear();
        if word.is_ascii() {
            lower.push_str(word);
            lower.make_ascii_lowercase();
        } else {
            // `str::to_lowercase` (context-sensitive, e.g. a final `Σ`), as
            // used for the names themselves and by DataFusion's normaliser.
            lower.push_str(&word.to_lowercase());
        }
        f(i, &lower);
        i += len;
    }
}

/// Whether `text` ends inside a `--` comment, so that anything appended to it
/// would be commented out.
fn ends_in_line_comment(text: &[u8]) -> bool {
    let mut i = 0usize;
    while i < text.len() {
        if let Some((kind, end, _)) = skip_non_code(text, i) {
            if kind == NonCode::LineComment && end == text.len() && text.last() != Some(&b'\n') {
                return true;
            }
            i = end;
            continue;
        }
        i += 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Pass 1: IN(-) / IN() → IN(NULL) ──────────────────────────────────

    #[test]
    fn rewrites_dash_sentinel() {
        let sql = r#"WHERE "host_uuid" IN (-)"#;
        assert_eq!(normalize_grafana_sql(sql), r#"WHERE "host_uuid" IN (NULL)"#);
    }

    #[test]
    fn rewrites_empty_list() {
        assert_eq!(normalize_grafana_sql("x IN ()"), "x IN (NULL)");
    }

    #[test]
    fn rewrites_with_inner_whitespace() {
        assert_eq!(normalize_grafana_sql("x IN ( - )"), "x IN (NULL)");
        assert_eq!(normalize_grafana_sql("x IN(  )"), "x IN (NULL)");
        assert_eq!(normalize_grafana_sql("x IN (-  )"), "x IN (NULL)");
    }

    #[test]
    fn preserves_lowercase_in() {
        assert_eq!(normalize_grafana_sql("x in (-)"), "x in (NULL)");
    }

    #[test]
    fn handles_multiple_artifacts() {
        let sql = "a IN (-) AND b IN ()";
        assert_eq!(normalize_grafana_sql(sql), "a IN (NULL) AND b IN (NULL)");
    }

    #[test]
    fn borrows_when_unchanged() {
        let sql = "SELECT 1";
        assert!(matches!(normalize_grafana_sql(sql), Cow::Borrowed(_)));
    }

    #[test]
    fn leaves_populated_list_alone() {
        let sql = "x IN (1, 2, 3)";
        assert!(matches!(normalize_grafana_sql(sql), Cow::Borrowed(_)));
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    #[test]
    fn leaves_negative_literal_alone() {
        let sql = "x IN (-5)";
        assert_eq!(normalize_grafana_sql(sql), "x IN (-5)");
        let sql2 = "x IN (-5, -6)";
        assert_eq!(normalize_grafana_sql(sql2), "x IN (-5, -6)");
    }

    #[test]
    fn does_not_match_inside_identifiers() {
        assert_eq!(normalize_grafana_sql("MIN (-)"), "MIN (-)");
        assert_eq!(normalize_grafana_sql("a JOIN (-)"), "a JOIN (-)");
        let iv = "date_bin(INTERVAL '600' SECOND, t)";
        assert_eq!(normalize_grafana_sql(iv), iv);
    }

    #[test]
    fn does_not_touch_string_literals() {
        let sql = "x = 'foo IN (-) bar'";
        assert_eq!(normalize_grafana_sql(sql), sql);
        let sql2 = "x = 'a''b IN (-)' AND y IN (-)";
        let want2 = "x = 'a''b IN (-)' AND y IN (NULL)";
        assert_eq!(normalize_grafana_sql(sql2), want2);
    }

    #[test]
    fn preserves_utf8_around_artifact() {
        let sql = "name = 'İstanbul-Şube' AND id IN (-)";
        let want = "name = 'İstanbul-Şube' AND id IN (NULL)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn leaves_double_dash_comment_list_alone() {
        let sql = "x IN (--)";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    // ── Pass 2: always-true guard group → (1=1) ──────────────────────────

    #[test]
    fn rewrites_guard_group_to_constant() {
        // The full guard pattern after Pass 1 has converted IN(-) → IN(NULL).
        let sql = r#"AND ('-' = '-' OR '-' = '' OR "host_uuid" IN (NULL))"#;
        let want = r#"AND (1=1)"#;
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn rewrites_guard_from_raw_dash_sentinel() {
        // Guard with the original IN(-) — both passes combine correctly.
        let sql = r#"AND ('-' = '-' OR '-' = '' OR "host_uuid" IN (-))"#;
        let want = r#"AND (1=1)"#;
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn rewrites_guard_inside_complex_where() {
        // Overlay dashboard pattern: two guard groups OR'd inside an outer AND.
        let sql = "WHERE ts >= 0 AND p = 'x' AND (cond1 OR ('-' = '-' OR '-' = '' OR h IN (NULL))) AND pi != 'y'";
        let want = "WHERE ts >= 0 AND p = 'x' AND (cond1 OR (1=1)) AND pi != 'y'";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn does_not_rewrite_non_guard_paren() {
        // A paren group that does NOT start with '-' = '-' must be left alone.
        let sql = "WHERE (a = 1 OR b = 2)";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    #[test]
    fn guard_pattern_not_triggered_for_non_empty_variable() {
        let sql = r#"AND ('abc-123' = '-' OR 'abc-123' = '' OR "h" IN ('abc-123'))"#;
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    // ── Pass 3: regexp_match(expr, '-') IS NOT NULL → (1=1) ──────────────

    #[test]
    fn rewrites_regexp_match_dash_simple() {
        let sql = "WHERE regexp_match(m1.host, '-') IS NOT NULL";
        let want = "WHERE (1=1)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn rewrites_regexp_match_dash_with_spaces() {
        // Grafana sometimes emits a space before the closing paren.
        let sql = "WHERE regexp_match(m1.host , '-') IS NOT NULL";
        let want = "WHERE (1=1)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn rewrites_regexp_match_dash_nested_arg() {
        // First arg contains a nested function call with parens.
        let sql =
            r#"WHERE regexp_match(qw_terms("span_attributes.h",'size=9999'), '-') IS NOT NULL"#;
        let want = "WHERE (1=1)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn rewrites_regexp_match_dash_inside_and() {
        let sql = "WHERE m2.endpoint IS NOT NULL AND regexp_match(m1.host, '-') IS NOT NULL";
        let want = "WHERE m2.endpoint IS NOT NULL AND (1=1)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn does_not_rewrite_regexp_match_real_pattern() {
        // A real non-sentinel pattern must be left alone.
        let sql = "WHERE regexp_match(m1.host, 'abc-123') IS NOT NULL";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    #[test]
    fn does_not_rewrite_regexp_match_is_null() {
        // IS NULL (without NOT) must not be rewritten.
        let sql = "WHERE regexp_match(m1.host, '-') IS NULL";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    #[test]
    fn regexp_match_case_insensitive_func() {
        let sql = "WHERE REGEXP_MATCH(col, '-') IS NOT NULL";
        let want = "WHERE (1=1)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    // ── Pass 4: REGEXP_LIKE(expr, '-') → (1=1) ───────────────────────────

    #[test]
    fn rewrites_regexp_like_dash_simple() {
        let sql = "WHERE REGEXP_LIKE(m1.host, '-')";
        let want = "WHERE (1=1)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn rewrites_regexp_like_dash_lowercase() {
        let sql = "WHERE regexp_like(col, '-')";
        let want = "WHERE (1=1)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn rewrites_regexp_like_dash_in_and_chain() {
        let sql = "WHERE REGEXP_LIKE(m1.host, '-') AND REGEXP_LIKE(m2.host, '-')";
        let want = "WHERE (1=1) AND (1=1)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn does_not_rewrite_regexp_like_real_pattern() {
        let sql = "WHERE REGEXP_LIKE(col, 'abc-123')";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    #[test]
    fn does_not_confuse_regexp_like_with_regexp_match() {
        // REGEXP_LIKE sentinel → (1=1), regexp_match sentinel IS NOT NULL → (1=1) both work.
        let sql = "WHERE REGEXP_LIKE(a, '-') AND regexp_match(b, '-') IS NOT NULL";
        let want = "WHERE (1=1) AND (1=1)";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn test_lift_nested_ctes() {
        let sql = "SELECT * FROM (WITH cte AS (SELECT 1 AS x) SELECT x FROM cte) i";
        let want = "WITH cte AS (SELECT 1 AS x) SELECT * FROM (SELECT x FROM cte) i";
        assert_eq!(lift_nested_ctes(sql), want);

        let sql_with_out = "WITH outer_c AS (SELECT 2 AS y) SELECT * FROM (WITH cte AS (SELECT 1 AS x) SELECT x FROM cte) i";
        let want_with_out = "WITH cte AS (SELECT 1 AS x), outer_c AS (SELECT 2 AS y) SELECT * FROM (SELECT x FROM cte) i";
        assert_eq!(lift_nested_ctes(sql_with_out), want_with_out);
    }

    #[test]
    fn test_rewrite_quickwit_queries() {
        let sql = "SELECT * FROM qw_raw('otel-logs-v0_7', 'attributes.dst_port: OR attributes.dst_port:* AND ip_address:**')";
        let want = "SELECT * FROM qw_raw('otel-logs-v0_7', 'attributes.dst_port:* OR attributes.dst_port:* AND attributes.ip_address:**')";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    /// TBD-38 grok #3 (confirmed live as a Quickwit 400): a quoted PHRASE right
    /// after the colon (`field:"x"`) is a value, not an empty artifact. The
    /// `"` case of the empty-value check used to turn it into `field:*"x"`
    /// (two real corpus queries, #409/#410, failed at HEAD) and corrupted every
    /// JSON aggregation text (`"field":"host"`) passed through a qw call.
    #[test]
    fn phrase_value_after_colon_is_left_alone() {
        for sql in [
            "SELECT * FROM qw_raw('idx', 'proto:\"tcp\"')",
            "SELECT * FROM qw_raw('idx', 'resource_attributes.k8s.namespace.name:\"monitoring\" AND body.message:error')",
            "SELECT * FROM qw_raw('idx', 'host: \"a b\"')",
            "SELECT * FROM qw_agg('idx', '[terms(field=host,id=1)]', 0, 10, 'span_attributes.h:\"nonexistent-host\"')",
            "SELECT * FROM qw_agg('idx', '{\"h\":{\"terms\":{\"field\":\"host\"}}}', 0, 10)",
            "SELECT * FROM qw_raw('idx', '*', 10, 0, 100, false, false, '{\"h\":{\"terms\":{\"field\": \"host\"}}}')",
        ] {
            assert_eq!(normalize_grafana_sql(sql), sql, "must be byte-identical: {sql}");
        }
    }

    /// TBD-38 grok #3 / N4: `ip_address:` is the bare field only when it is not
    /// already part of a longer or qualified name; it used to be prefixed with
    /// no word-boundary check (`attributes.ip_address:` -> `attributes.attributes.ip_address:`).
    #[test]
    fn ip_address_prefix_is_applied_to_the_bare_field_only() {
        for sql in [
            "SELECT * FROM qw_raw('idx', 'attributes.ip_address:1.2.3.4')",
            "SELECT * FROM qw_raw('idx', 'src_ip_address:1.2.3.4')",
            "SELECT * FROM qw_raw('idx', 'resource.ip_address:1.2.3.4')",
            "SELECT * FROM qw_raw('idx', 'x9ip_address:1')",
        ] {
            assert_eq!(
                normalize_grafana_sql(sql),
                sql,
                "already qualified or longer name: {sql}"
            );
        }
        for (sql, want) in [
            ("SELECT * FROM qw_raw('idx', 'ip_address:1.2.3.4')", "SELECT * FROM qw_raw('idx', 'attributes.ip_address:1.2.3.4')"),
            ("SELECT * FROM qw_raw('idx', 'a:b AND ip_address:1')", "SELECT * FROM qw_raw('idx', 'a:b AND attributes.ip_address:1')"),
            ("SELECT * FROM qw_raw('idx', '(ip_address:1 OR ip_address:2)')", "SELECT * FROM qw_raw('idx', '(attributes.ip_address:1 OR attributes.ip_address:2)')"),
            ("SELECT * FROM qw_raw('idx', 'NOT ip_address:1')", "SELECT * FROM qw_raw('idx', 'NOT attributes.ip_address:1')"),
            ("SELECT * FROM qw_raw('idx', '-ip_address:1')", "SELECT * FROM qw_raw('idx', '-attributes.ip_address:1')"),
            ("SELECT * FROM qw_raw('idx', 'IP_ADDRESS:1')", "SELECT * FROM qw_raw('idx', 'attributes.ip_address:1')"),
        ] {
            assert_eq!(normalize_grafana_sql(sql), want, "bare field at a token boundary: {sql}");
        }
    }

    /// TBD-38 grok #3 / N5: whitespace between the function name and `(` must not
    /// bypass the qw-call detection (neither the empty-value fix nor the
    /// `ip_address` prefix ran for `qw_raw ('..', 'f:')`).
    #[test]
    fn qw_call_detection_tolerates_whitespace_before_paren() {
        let sql = "SELECT * FROM qw_raw ('idx', 'host: AND ip_address:1')";
        let want = "SELECT * FROM qw_raw ('idx', 'host:* AND attributes.ip_address:1')";
        assert_eq!(normalize_grafana_sql(sql), want);
        let sql2 = "SELECT * FROM QW_AGG\n('idx', '[terms(field=host,id=1)]', 0, 10, 'host:')";
        let want2 = "SELECT * FROM QW_AGG\n('idx', '[terms(field=host,id=1)]', 0, 10, 'host:*')";
        assert_eq!(normalize_grafana_sql(sql2), want2);
        // a different function with a space before its parenthesis stays untouched
        let other = "SELECT concat ('a:', 'ip_address:') AS x";
        assert_eq!(normalize_grafana_sql(other), other);
    }

    /// Regression for a real corruption found in production: a colon inside
    /// a string literal that has nothing to do with Quickwit — outside any
    /// qw_raw/qw_agg call — must be left completely untouched. Before the
    /// call-scoping fix, `rewrite_quickwit_queries` ran on the whole SQL
    /// text and turned a bare `'foo:'` into `'foo:*'`.
    #[test]
    fn does_not_touch_colon_outside_qw_call() {
        let sql = "SELECT 'foo:' AS a";
        assert_eq!(normalize_grafana_sql(sql), sql);

        let sql2 = "SELECT 'span_attributes.h:' || host AS b FROM t";
        assert_eq!(normalize_grafana_sql(sql2), sql2);

        let sql3 = "SELECT case when '${x}' = '-' then 'span_attributes.h:*' else '(' || 'span_attributes.h:' || replace('${x}', '|', ' OR span_attributes.h:') || ')' end";
        assert_eq!(normalize_grafana_sql(sql3), sql3);
    }

    /// Regression for a real corruption found in production (internal notes /
    /// TBD-31 #2): a real opening quote right after the colon — a quoted
    /// single-word DSL term, `field:'value'`, written as the SQL-escaped
    /// `''` pair inside the surrounding string literal — was misclassified
    /// as the "empty value" heuristic and got a `*` spliced in right after
    /// the colon, corrupting `field:'value'` into `field:*'value'`.
    #[test]
    fn does_not_corrupt_single_quoted_term_after_colon() {
        // DSL text (after SQL-unescaping the doubled `''`) is: field:'value'
        let sql = "SELECT * FROM qw_raw('idx', 'field:''value''', 10, 1, 2, false, true, 'h')";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    /// Companion to the above: a colon that genuinely IS at the end of the
    /// DSL string (nothing after it but the closing SQL quote) must still be
    /// treated as empty and get the `*` inserted — the fix must only skip
    /// the doubled-quote (escaped literal apostrophe) case, not quotes in
    /// general.
    #[test]
    fn still_treats_colon_at_end_of_string_as_empty() {
        let sql = "SELECT * FROM qw_raw('idx', 'field:', 10, 1, 2, false, true, 'h')";
        let want = "SELECT * FROM qw_raw('idx', 'field:*', 10, 1, 2, false, true, 'h')";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    /// A colon-terminated literal used elsewhere in the SAME query as a real
    /// qw_raw call must still only be rewritten inside that call, not in the
    /// unrelated literal.
    #[test]
    fn rewrites_only_inside_qw_call_not_sibling_literals() {
        let sql = "SELECT 'foo:' AS a, (SELECT * FROM qw_raw('idx', 'field: OR field:*', 10, 1, 2, false, true, 'h,v')) AS b";
        let want = "SELECT 'foo:' AS a, (SELECT * FROM qw_raw('idx', 'field:* OR field:*', 10, 1, 2, false, true, 'h,v')) AS b";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn rewrites_inside_qw_agg_call_too() {
        let sql = "SELECT * FROM qw_agg('idx', '[terms(id=1, field=h, size=10)]', 1, 2, 'span_attributes.p:uptime AND span_attributes.h:')";
        let want = "SELECT * FROM qw_agg('idx', '[terms(id=1, field=h, size=10)]', 1, 2, 'span_attributes.p:uptime AND span_attributes.h:*')";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    // ── Pass 5: trim(str, chars) → TRIM(chars FROM str) ──────────────────

    #[test]
    fn rewrites_trim_two_arg() {
        assert_eq!(
            normalize_grafana_sql("select trim('abc-', '-')"),
            "select trim('-' FROM 'abc-')"
        );
    }

    #[test]
    fn rewrites_trim_two_arg_case_insensitive() {
        assert_eq!(
            normalize_grafana_sql("select TRIM(x, y) from t"),
            "select TRIM(y FROM x) from t"
        );
    }

    #[test]
    fn rewrites_trim_with_nested_call_in_first_arg() {
        let sql = "trim(string_agg(coalesce(ip_address,''), ' - '),',')";
        let want = "trim(',' FROM string_agg(coalesce(ip_address,''), ' - '))";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    #[test]
    fn does_not_touch_single_arg_trim() {
        let sql = "select trim(x) from t";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    #[test]
    fn does_not_touch_standard_from_form() {
        let sql = "select trim(both '\"' from x) from t";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    #[test]
    fn does_not_touch_ltrim_rtrim_btrim() {
        let sql = "select ltrim(x, y), rtrim(x, y), btrim(x, y) from t";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    #[test]
    fn does_not_touch_trim_with_more_than_two_args() {
        let sql = "select trim(x, y, z) from t";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    #[test]
    fn rewrites_multiple_trim_calls() {
        let sql = "select trim(a, b), trim(c, d) from t";
        let want = "select trim(b FROM a), trim(d FROM c) from t";
        assert_eq!(normalize_grafana_sql(sql), want);
    }

    // ── UTF-8 robustness (TBD-39 R01) ────────────────────────────────────
    //
    // The scanners in this file walk the SQL byte by byte, so an index can
    // land inside a multi-byte character. Slicing the `&str` there panics,
    // and the release profile is `panic = "abort"`, so one unauthenticated
    // query such as `SELECT ('öö')` aborted the whole process (SIGABRT).
    // Keyword checks must compare bytes, never `&str` slices cut at
    // scanner-derived offsets.

    /// The reviewer's exact repro: `j + 4` lands inside the second `ö`.
    #[test]
    fn multibyte_after_open_paren_does_not_panic() {
        let sql = "SELECT ('öö') AS result;";
        assert_eq!(normalize_grafana_sql(sql), sql);
    }

    /// A non-ASCII CTE name at the top level of a nested `WITH`: the
    /// `select`-keyword scan stepped onto a continuation byte.
    #[test]
    fn lift_nested_ctes_with_non_ascii_cte_name() {
        let sql = "SELECT * FROM (WITH şehir AS (SELECT 1 AS x) SELECT x FROM şehir) i";
        let want = "WITH şehir AS (SELECT 1 AS x) SELECT * FROM (SELECT x FROM şehir) i";
        assert_eq!(lift_nested_ctes(sql), want);
    }

    /// Same scan, but the multi-byte character sits right before the
    /// six-byte `select` window so only the window's end is mid-character.
    #[test]
    fn lift_nested_ctes_multibyte_ends_inside_select_window() {
        let sql =
            "SELECT * FROM (WITH c AS (SELECT 1 AS x), ü AS (SELECT 2 AS y) SELECT x FROM c) i";
        let got = lift_nested_ctes(sql);
        assert!(
            got.starts_with("WITH c AS (SELECT 1 AS x), ü AS (SELECT 2 AS y)"),
            "{got}"
        );
    }

    /// The post-processing step looked for a leading `with` via
    /// `trimmed[..4]`; a multi-byte character straddling byte 4 panicked.
    /// (`aaaö SELECT …` is not a query, so the fail-closed lift now returns
    /// it unchanged; a statement whose leading comment puts the same
    /// straddle at byte 4 is still lifted.)
    #[test]
    fn lift_nested_ctes_multibyte_straddling_leading_keyword_window() {
        let sql = "aaaö SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i";
        assert_eq!(lift_nested_ctes(sql), sql);
        let sql = "/*aö*/ SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i";
        assert_eq!(
            lift_nested_ctes(sql),
            "WITH c AS (SELECT 1 AS x) /*aö*/ SELECT * FROM (SELECT x FROM c) i"
        );
    }

    /// Same post-processing step, other branch: a statement whose first four
    /// bytes read `with` but is followed by a multi-byte character (the
    /// keyword-end walk stepped one byte at a time into the middle of it).
    #[test]
    fn lift_nested_ctes_leading_with_followed_by_multibyte() {
        let sql = "withö FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i";
        let _ = lift_nested_ctes(sql);
    }

    /// Property sweep: inserting a multi-byte character (2-, 3- and 4-byte
    /// widths, so every alignment of the 4- and 6-byte keyword windows) at
    /// every char boundary of a seed statement must never panic anywhere in
    /// the normaliser. Seeds cover every rewrite pass.
    #[test]
    fn multibyte_insertion_sweep_never_panics() {
        const SEEDS: &[&str] = &[
            r#"WHERE "host_uuid" IN (-)"#,
            "x IN ( - ) AND y IN ()",
            "name = 'İstanbul-Şube' AND id IN (-)",
            r#"AND ('-' = '-' OR '-' = '' OR "host_uuid" IN (-))"#,
            "WHERE ts >= 0 AND p = 'x' AND (cond1 OR ('-' = '-' OR '-' = '' OR h IN (NULL))) AND pi != 'y'",
            "WHERE regexp_match(m1.host , '-') IS NOT NULL AND REGEXP_LIKE(m2.host, '-')",
            r#"WHERE regexp_match(qw_terms("span_attributes.h",'size=9999'), '-') IS NOT NULL"#,
            "select trim(a, b), trim(c, d) from t",
            "SELECT * FROM (WITH cte AS (SELECT 1 AS x) SELECT x FROM cte) i",
            "WITH outer_c AS (SELECT 2 AS y) SELECT * FROM (WITH cte AS (SELECT 1 AS x) SELECT x FROM cte) i",
            "SELECT * FROM (WITH a AS (SELECT 1 AS x), b AS (SELECT x FROM a) SELECT x FROM b) i WHERE x IN (-)",
            "with a as (select 1) select * from (with b as (select 2) select * from b) z",
            "SELECT /* note */ (WITH t AS (SELECT 1) SELECT * FROM t) x -- tail\n",
            "SELECT * FROM qw_raw('idx', 'field: OR field:*', 10, 1, 2, false, true, 'h,v')",
            "SELECT * FROM qw_agg('idx', '[terms(id=1, field=h, size=10)]', 1, 2, 'span_attributes.h:')",
            "SELECT 'foo:' AS a, ('öö') AS b",
        ];
        const INSERTS: &[&str] = &["ö", "日", "😀"];

        let mut panicked: Vec<String> = Vec::new();
        for seed in SEEDS {
            let boundaries = seed
                .char_indices()
                .map(|(i, _)| i)
                .chain(std::iter::once(seed.len()));
            for at in boundaries {
                for ins in INSERTS {
                    let mut s = String::with_capacity(seed.len() + ins.len());
                    s.push_str(&seed[..at]);
                    s.push_str(ins);
                    s.push_str(&seed[at..]);
                    let outcome = std::panic::catch_unwind(|| {
                        let _ = normalize_grafana_sql(&s).len();
                        let _ = lift_nested_ctes(&s).len();
                    });
                    if outcome.is_err() {
                        panicked.push(s);
                    }
                }
            }
        }
        assert!(
            panicked.is_empty(),
            "{} inputs panicked, first few: {:#?}",
            panicked.len(),
            &panicked[..panicked.len().min(5)]
        );
    }

    // ── Nested-CTE lift: characterisation (pinned before the R04 fix) ─────
    //
    // Outputs of the pre-fix `lift_nested_ctes` for inputs it handled
    // correctly; they passed on the unfixed code and must keep passing.

    #[test]
    fn lift_characterisation_pins_unchanged_behaviour() {
        let cases: &[(&str, &str)] = &[
            (
                "WITH o AS (SELECT 2 AS y) SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i, o",
                "WITH c AS (SELECT 1 AS x), o AS (SELECT 2 AS y) SELECT * FROM (SELECT x FROM c) i, o",
            ),
            (
                "WITH x AS (SELECT * FROM (WITH y AS (SELECT 1 AS v) SELECT v FROM y) q) SELECT * FROM x",
                "WITH y AS (SELECT 1 AS v), x AS (SELECT * FROM (SELECT v FROM y) q) SELECT * FROM x",
            ),
            (
                "SELECT * FROM (WITH a AS (SELECT 1 AS x), b AS (SELECT x + 1 AS x FROM a) SELECT x FROM b) i",
                "WITH a AS (SELECT 1 AS x), b AS (SELECT x + 1 AS x FROM a) SELECT * FROM (SELECT x FROM b) i",
            ),
            (
                "SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) p, (WITH b AS (SELECT 2 AS y) SELECT y FROM b) q",
                "WITH a AS (SELECT 1 AS x), b AS (SELECT 2 AS y) SELECT * FROM (SELECT x FROM a) p, (SELECT y FROM b) q",
            ),
            (
                "SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT * FROM (WITH b AS (SELECT x FROM a) SELECT x FROM b) r) i",
                "WITH a AS (SELECT 1 AS x), b AS (SELECT x FROM a) SELECT * FROM (SELECT * FROM (SELECT x FROM b) r) i",
            ),
            (
                "SELECT * FROM (WITH a AS (SELECT * FROM (WITH b AS (SELECT 1 AS x) SELECT x FROM b) z) SELECT x FROM a) i",
                "WITH a AS (SELECT * FROM (WITH b AS (SELECT 1 AS x) SELECT x FROM b) z) SELECT * FROM (SELECT x FROM a) i",
            ),
            (
                "select *\nfrom (\n  with c as (\n    select 1 as x\n  )\n  select x from c\n) i",
                "WITH c as (\n    select 1 as x\n  ) select *\nfrom (select x from c\n) i",
            ),
            (
                "SELECT * FROM ( /* nested */ WITH c AS (SELECT 1 AS x) SELECT x FROM c) i",
                "WITH c AS (SELECT 1 AS x) SELECT * FROM (SELECT x FROM c) i",
            ),
            (
                "-- panel 7\nSELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i",
                "WITH c AS (SELECT 1 AS x) -- panel 7\nSELECT * FROM (SELECT x FROM c) i",
            ),
            (
                "\n  SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i",
                "WITH c AS (SELECT 1 AS x) \n  SELECT * FROM (SELECT x FROM c) i",
            ),
            (
                "(WITH c AS (SELECT 1 AS x) SELECT x FROM c)",
                "WITH c AS (SELECT 1 AS x) (SELECT x FROM c)",
            ),
            (
                "SELECT * FROM (WITH c(x) AS (SELECT 1) SELECT x FROM c) i",
                "WITH c(x) AS (SELECT 1) SELECT * FROM (SELECT x FROM c) i",
            ),
            (
                "SELECT * FROM (WITH c(x) AS MATERIALIZED (SELECT 1) SELECT x FROM c) i",
                "WITH c(x) AS MATERIALIZED (SELECT 1) SELECT * FROM (SELECT x FROM c) i",
            ),
            (
                "SELECT * FROM (WITH \"My Cte\" AS (SELECT 1 AS x) SELECT x FROM \"My Cte\") i",
                "WITH \"My Cte\" AS (SELECT 1 AS x) SELECT * FROM (SELECT x FROM \"My Cte\") i",
            ),
            (
                "SELECT * FROM (WITH c AS (SELECT 1 AS x) /* c */ SELECT x FROM c) i",
                "WITH c AS (SELECT 1 AS x) /* c */ SELECT * FROM (SELECT x FROM c) i",
            ),
            (
                "WITH\n  o AS (SELECT 2 AS y)\nSELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i, o",
                "WITH c AS (SELECT 1 AS x), o AS (SELECT 2 AS y)\nSELECT * FROM (SELECT x FROM c) i, o",
            ),
            (
                "SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i;",
                "WITH c AS (SELECT 1 AS x) SELECT * FROM (SELECT x FROM c) i;",
            ),
            // the `WITH labels …` alarm views, interpolated inside `( … )`
            (
                "select * from (\nWITH labels AS (\n  SELECT ai.rule_uid, list_element(regexp_match(ai.labels, '\"host\",\"([^\"]+)\"'), 1) AS host\n  FROM alert_instance ai\n),\nlast_anno AS (\n  SELECT alert_id, ROW_NUMBER() OVER (PARTITION BY alert_id ORDER BY id DESC) AS rn FROM annotation\n)\nSELECT l.host FROM labels l LEFT JOIN last_anno la ON la.rn = 1\n) a where a.host is not null",
                "WITH labels AS (\n  SELECT ai.rule_uid, list_element(regexp_match(ai.labels, '\"host\",\"([^\"]+)\"'), 1) AS host\n  FROM alert_instance ai\n),\nlast_anno AS (\n  SELECT alert_id, ROW_NUMBER() OVER (PARTITION BY alert_id ORDER BY id DESC) AS rn FROM annotation\n) select * from (SELECT l.host FROM labels l LEFT JOIN last_anno la ON la.rn = 1\n) a where a.host is not null",
            ),
        ];
        for (input, want) in cases {
            assert_eq!(lift_nested_ctes(input), *want, "input: {input:?}");
        }
        for untouched in [
            "SELECT '(WITH c AS (SELECT 1) SELECT 2)' AS s",
            "SELECT 1 AS \"(WITH c AS (SELECT 1) SELECT 2)\"",
            "SELECT 1 -- (WITH c AS (SELECT 1) SELECT 2)\n",
        ] {
            assert!(
                matches!(lift_nested_ctes(untouched), Cow::Borrowed(_)),
                "{untouched:?}"
            );
        }
    }

    // ── Nested-CTE lift: fixes (each of these failed on the unfixed code) ─

    /// R04-a: pgwire hands `normalize_grafana_sql` the untrimmed text, and
    /// whitespace or a comment before the outer `WITH` made the lifter emit
    /// `WITH <lifted>, WITH <outer> …` (or `WITH <lifted> -- c\nWITH …`).
    #[test]
    fn lift_after_leading_whitespace_or_comment_keeps_one_with() {
        let tail = "WITH a AS (SELECT 1 AS x) SELECT * FROM (WITH b AS (SELECT 2 AS y) SELECT y FROM b) q, a";
        let lifted_tail =
            "WITH b AS (SELECT 2 AS y), a AS (SELECT 1 AS x) SELECT * FROM (SELECT y FROM b) q, a";
        for prefix in ["\n  ", "-- panel 7\n", "/* p */ ", "\t-- a\n/* b */\n"] {
            let sql = format!("{prefix}{tail}");
            assert_eq!(
                lift_nested_ctes(&sql),
                format!("{prefix}{lifted_tail}"),
                "{sql:?}"
            );
        }
    }

    /// R04-b: a nested CTE named like another CTE of the statement belongs to
    /// a different scope; hoisting both into one list fails with `WITH query
    /// name "t" specified more than once`. Names compare case-insensitively,
    /// quoted or not.
    #[test]
    fn lift_refuses_cte_name_collisions() {
        for sql in [
            "WITH t AS (SELECT 1 AS x), s AS (WITH t AS (SELECT 2 AS x) SELECT x FROM t) SELECT * FROM s",
            "WITH T AS (SELECT 1 AS x), s AS (WITH t AS (SELECT 2 AS x) SELECT x FROM t) SELECT * FROM s",
            "WITH \"t\" AS (SELECT 1 AS x), s AS (WITH t AS (SELECT 2 AS x) SELECT x FROM t) SELECT * FROM s",
            "SELECT * FROM (WITH t AS (SELECT 1 AS x) SELECT x FROM t) p, (WITH t AS (SELECT 2 AS x) SELECT x FROM t) q",
        ] {
            assert_eq!(lift_nested_ctes(sql), sql);
        }
    }

    /// R04-c: lifted CTEs go in front of every outer CTE, so a lifted body
    /// that names an outer CTE would no longer see it (`table 'a' not found`,
    /// or silently a real table `a`).
    #[test]
    fn lift_refuses_lifted_body_naming_an_outer_cte() {
        for sql in [
            "WITH a AS (SELECT 1 AS x), b AS (SELECT * FROM (WITH c AS (SELECT * FROM a) SELECT * FROM c) q) SELECT * FROM b",
            "WITH a AS (SELECT 1 AS x) SELECT * FROM (WITH c AS (SELECT x FROM a) SELECT x FROM c) q",
            "WITH a AS (SELECT 1 AS x) SELECT * FROM (WITH c AS (SELECT x FROM \"A\") SELECT x FROM c) q",
        ] {
            assert_eq!(lift_nested_ctes(sql), sql);
        }
    }

    /// `WITH RECURSIVE` in a lifted or the outer position is left alone
    /// (`WITH a, RECURSIVE r …` is not SQL, and RECURSIVE would extend to
    /// every hoisted CTE).
    #[test]
    fn lift_refuses_with_recursive() {
        for sql in [
            "WITH o AS (SELECT 1 AS y) SELECT * FROM (WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r) q, o",
            "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q, r",
            "SELECT * FROM (WITH recursive r AS (SELECT 1 AS n) SELECT n FROM r) q",
        ] {
            assert_eq!(lift_nested_ctes(sql), sql);
        }
    }

    /// A hoisted CTE is visible to the whole statement: a reference to a table
    /// (or another group's CTE) of the same name outside its own group would
    /// silently start reading the CTE.
    #[test]
    fn lift_refuses_names_used_outside_their_group() {
        for sql in [
            "SELECT * FROM (WITH t AS (SELECT 1 AS x) SELECT x FROM t) q JOIN t ON q.x = t.x",
            "SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) p, (WITH b AS (SELECT * FROM a) SELECT x FROM b) q",
            "SELECT (SELECT count(*) FROM t) AS n, * FROM (WITH t AS (SELECT 1 AS x) SELECT x FROM t) q",
        ] {
            assert_eq!(lift_nested_ctes(sql), sql);
        }
    }

    /// The group's `SELECT` keyword must be a whole word: `preselect` was cut
    /// into `pre` + `select AS (…)`, and `selectö` was taken for the keyword.
    #[test]
    fn lift_select_keyword_must_be_a_whole_word() {
        assert_eq!(
            lift_nested_ctes(
                "SELECT * FROM (WITH preselect AS (SELECT 1 AS x) SELECT x FROM preselect) q"
            ),
            "WITH preselect AS (SELECT 1 AS x) SELECT * FROM (SELECT x FROM preselect) q"
        );
        assert_eq!(
            lift_nested_ctes(
                "SELECT * FROM (WITH selectö AS (SELECT 1 AS x) SELECT x FROM selectö) q"
            ),
            "WITH selectö AS (SELECT 1 AS x) SELECT * FROM (SELECT x FROM selectö) q"
        );
    }

    /// `trim()` dropped the newline ending a `--` comment at the end of the
    /// lifted definitions, commenting out the rest of the statement's line.
    #[test]
    fn lift_keeps_the_newline_that_ends_a_trailing_line_comment() {
        assert_eq!(
            lift_nested_ctes(
                "SELECT * FROM (WITH a AS (SELECT 1 AS x) -- note\n SELECT x FROM a) q"
            ),
            "WITH a AS (SELECT 1 AS x) -- note\n SELECT * FROM (SELECT x FROM a) q"
        );
        assert_eq!(
            lift_nested_ctes(
                "WITH o AS (SELECT 1 AS y) SELECT * FROM (WITH a AS (SELECT 1 AS x) -- note\n SELECT x FROM a) q, o"
            ),
            "WITH a AS (SELECT 1 AS x) -- note\n, o AS (SELECT 1 AS y) SELECT * FROM (SELECT x FROM a) q, o"
        );
    }

    /// Only a query can take a leading `WITH`; prefixing `EXPLAIN`, `COPY`,
    /// `CREATE VIEW` or a non-statement produced an unparsable text.
    #[test]
    fn lift_refuses_statements_that_cannot_take_a_leading_with() {
        for sql in [
            "EXPLAIN SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q",
            "COPY (SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q) TO 'out.csv'",
            "CREATE VIEW v AS SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q",
            "aaaö SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i",
        ] {
            assert_eq!(lift_nested_ctes(sql), sql);
        }
    }

    /// The lifted CTE was put in front of the first statement, out of the
    /// second one's reach.
    #[test]
    fn lift_refuses_multiple_statements() {
        let sql = "SELECT 1; SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q";
        assert_eq!(lift_nested_ctes(sql), sql);
    }

    /// Lifting assumed `( WITH <cte list> SELECT … )`; other shapes were cut at
    /// the first top-level `SELECT` (or, invalid input, "repaired" into a
    /// different valid query).
    #[test]
    fn lift_refuses_groups_that_are_not_a_cte_list_and_a_select() {
        for sql in [
            "SELECT * FROM (WITH a AS (SELECT 1 AS x) (SELECT x FROM a) UNION SELECT 2) q",
            "SELECT * FROM (WITH SELECT 1) p, (WITH b AS (SELECT 2 AS y) SELECT y FROM b) q",
            "SELECT * FROM (WITH a AS (SELECT 1 AS x), SELECT x FROM a) q",
            "SELECT * FROM (WITH a XX (SELECT 1 AS x) SELECT x FROM a) q",
        ] {
            assert_eq!(lift_nested_ctes(sql), sql);
        }
    }

    /// A quoted outer CTE name right after `WITH` was swallowed as part of the
    /// keyword (`WITH <lifted>, AS (…)`).
    #[test]
    fn lift_handles_a_quoted_name_glued_to_the_outer_with() {
        assert_eq!(
            lift_nested_ctes(
                "WITH\"o\" AS (SELECT 1 AS y) SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q, \"o\""
            ),
            "WITH a AS (SELECT 1 AS x), \"o\" AS (SELECT 1 AS y) SELECT * FROM (SELECT x FROM a) q, \"o\""
        );
    }

    /// Text inside literal forms the lifter's scanner does not model was taken
    /// for code and lifted out, changing a string's value.
    #[test]
    fn lift_refuses_text_it_cannot_lex() {
        for sql in [
            "SELECT E'\\'(WITH c AS (SELECT 1) SELECT 2)' AS s",
            "SELECT $$ (WITH c AS (SELECT 1) SELECT 2) $$ AS s",
            "SELECT $q$ (WITH c AS (SELECT 1) SELECT 2) $q$ AS s",
            "SELECT 1 AS `(WITH c AS (SELECT 1) SELECT 2)`",
            "SELECT 1 /* a /* b */ (WITH c AS (SELECT 1) SELECT 2) */",
        ] {
            assert_eq!(lift_nested_ctes(sql), sql);
        }
    }

    #[test]
    fn lift_refuses_unbalanced_parentheses() {
        for sql in [
            "SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c",
            "SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c) i)",
        ] {
            assert_eq!(lift_nested_ctes(sql), sql);
        }
    }

    /// A refusal costs nothing: the caller gets its own text back.
    #[test]
    fn lift_refusal_returns_the_input_borrowed() {
        let sql = "WITH t AS (SELECT 1 AS x), s AS (WITH t AS (SELECT 2 AS x) SELECT x FROM t) SELECT * FROM s";
        assert!(matches!(lift_nested_ctes(sql), Cow::Borrowed(_)));
    }

    // ── Pass 2: characterisation (pinned before the R02 fix) ──────────────

    /// Guard shapes from the corpus/dashboards rendered with the empty
    /// selection `-` (these dashboards' `allValue`) at the sentinel positions,
    /// plus shapes Pass 2 must keep ignoring.
    #[test]
    fn guard_characterisation_rendered_corpus_shapes() {
        let cases: &[(&str, &str)] = &[
            ("WHERE ('-' = '-' OR \"span_attributes.h\" = '-')", "WHERE (1=1)"),
            ("AND ('-' = '-' OR '-' = '' OR \"span_attributes.m_name\" IN (-))", "AND (1=1)"),
            (
                "THEN ('-' = '-' OR '-' = '' OR (\"span_attributes.m_site_id\" IS NULL AND \"span_attributes.h\" IN (-))) END",
                "THEN (1=1) END",
            ),
            ("AND ('-' = '-' OR \"span_attributes.i\" LIKE '-%')", "AND (1=1)"),
            ("where ('-' = '-' or regexp_match(host, '^-$') IS NOT NULL)", "where (1=1)"),
            (
                "and ('-' = '-' or '-' = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa' or cast(host as text) ~ '-')",
                "and (1=1)",
            ),
            (
                "WHERE ('-' = '-' OR operational_status  ~ '^-$') AND ('-' = '-' OR administrative_status  ~ '^-$')",
                "WHERE (1=1) AND (1=1)",
            ),
            ("WHERE ('-' = '-') AND x = 1", "WHERE (1=1) AND x = 1"),
            ("WHERE NOT ('-' = '-' OR x = 1)", "WHERE NOT (1=1)"),
            ("WHERE ('-' = '-' OR a = 1 AND b = 2)", "WHERE (1=1)"),
            ("WHERE ('-' = '-' /* c */ OR a = 1)", "WHERE (1=1)"),
        ];
        for (input, want) in cases {
            assert_eq!(rewrite_empty_guards(input), *want, "input: {input:?}");
        }
        for untouched in [
            // a space after `(`: not the byte-exact Grafana marker (2 of the
            // 173 rendered dashboard guards look like this; kept as before)
            "AND ( '-' = '-' OR regexp_like(CAST(site_aud.id AS varchar), '^-$') )",
            "select case when '-' = '-' then 'host_uuid:*' else 'x' end",
            "where host is not null and '-' = '-' or regexp_match(host, '-') IS NOT NULL",
            "AND ('abc-123' = '-' OR 'abc-123' = '' OR \"h\" IN ('abc-123'))",
        ] {
            assert!(
                matches!(rewrite_empty_guards(untouched), Cow::Borrowed(_)),
                "{untouched:?}"
            );
        }
    }

    // ── Pass 2: fixes (each of these failed on the unfixed code) ──────────

    /// R02: `('-' = '-' AND false)` is FALSE, and replacing the whole group by
    /// `(1=1)` made it TRUE. After `AND` only the tautology is replaced.
    #[test]
    fn guard_followed_by_and_keeps_the_rest_of_the_group() {
        assert_eq!(
            rewrite_empty_guards("SELECT ('-' = '-' AND false) AS guarded"),
            "SELECT (1=1 AND false) AS guarded"
        );
        // AND binds tighter than OR: `(T AND a = 1) OR b = 2`, not TRUE
        assert_eq!(
            rewrite_empty_guards("WHERE ('-' = '-' AND a = 1 OR b = 2)"),
            "WHERE (1=1 AND a = 1 OR b = 2)"
        );
        // connectives inside a string literal are not connectives
        assert_eq!(
            rewrite_empty_guards("WHERE ('-' = '-' AND 'x OR y' = c)"),
            "WHERE (1=1 AND 'x OR y' = c)"
        );
        // the inner OR group is still a whole-group guard
        assert_eq!(
            rewrite_empty_guards("WHERE ('-' = '-' AND ('-' = '-' OR x = 1))"),
            "WHERE (1=1 AND (1=1))"
        );
    }

    /// In an argument or element list a whole-group replacement changed the
    /// arity (`nullif(1=1)` does not plan), swallowed syntax (`CAST(… AS t)`)
    /// or dropped list elements; only the tautology may be replaced there.
    #[test]
    fn guard_in_argument_or_element_lists_replaces_only_the_tautology() {
        for (input, want) in [
            (
                "SELECT nullif('-' = '-' OR false, true)",
                "SELECT nullif(1=1 OR false, true)",
            ),
            (
                "SELECT coalesce('-' = '-' OR a, b) FROM t",
                "SELECT coalesce(1=1 OR a, b) FROM t",
            ),
            (
                "SELECT CAST('-' = '-' OR a AS int) FROM t",
                "SELECT CAST(1=1 OR a AS int) FROM t",
            ),
            ("WHERE x IN ('-' = '-' OR y, z)", "WHERE x IN (1=1 OR y, z)"),
            ("SELECT \"f\"('-' = '-' OR a)", "SELECT \"f\"(1=1 OR a)"),
        ] {
            assert_eq!(rewrite_empty_guards(input), want, "input: {input:?}");
        }
    }

    /// When the tautology is not a complete operand the group is left alone:
    /// `'-' = '-' || 'x'` is `'-' = ('-' || 'x')` (FALSE), and in
    /// `'-' = '-''x'` the second literal is `-'x`.
    #[test]
    fn guard_tautology_that_is_not_a_complete_operand_is_untouched() {
        for sql in ["WHERE ('-' = '-' || 'x')", "WHERE ('-' = '-''x' OR a = 1)"] {
            assert_eq!(rewrite_empty_guards(sql), sql);
        }
    }

    /// The closing paren is found by a lexer that knows quoted identifiers and
    /// comments, and guards inside comments are not code.
    #[test]
    fn guard_close_paren_is_found_outside_comments_and_identifiers() {
        assert_eq!(
            rewrite_empty_guards("WHERE ('-' = '-' OR \"c)\" = 1) AND d = 2"),
            "WHERE (1=1) AND d = 2"
        );
        assert_eq!(
            rewrite_empty_guards("WHERE ('-' = '-' -- )\n OR a = 1)"),
            "WHERE (1=1)"
        );
        let commented = "WHERE (a = 1 -- ('-' = '-' OR\n AND b = 2)";
        assert_eq!(rewrite_empty_guards(commented), commented);
    }

    /// Both ingress parsers read `E'…'` (backslash escapes), `$$…$$` and
    /// `` `…` ``: a guard after `E'it\'s'` is code, one inside `$$ … $$` or
    /// backquotes is part of a string / identifier and must stay as written.
    #[test]
    fn guard_lexer_knows_escape_strings_dollar_quotes_and_backquotes() {
        assert_eq!(
            rewrite_empty_guards("SELECT E'it\\'s' AS a WHERE ('-' = '-' AND x = 1)"),
            "SELECT E'it\\'s' AS a WHERE (1=1 AND x = 1)"
        );
        for sql in [
            "SELECT $$ ('-' = '-' OR x) $$ AS s",
            "SELECT 1 AS `('-' = '-' OR x)`",
        ] {
            assert_eq!(rewrite_empty_guards(sql), sql);
        }
    }

    // ── Passes 3/4: the `:regexp` sentinel (accepted limitation R03) ──────

    /// `regexp_like(x, '-')` / `regexp_match(x, '-') IS NOT NULL` always mean
    /// "match all" (the empty-`:regexp` sentinel), even where a hand-written
    /// query meant "contains a hyphen"; that has to be spelled `'[-]'` or
    /// `chr(45)`, which is left alone, like any other pattern.
    #[test]
    fn regexp_dash_is_the_match_all_sentinel_and_bracketed_hyphen_is_kept() {
        assert_eq!(
            normalize_grafana_sql("WHERE regexp_like(host, '-')"),
            "WHERE (1=1)"
        );
        assert_eq!(
            normalize_grafana_sql("WHERE regexp_match(host, '-') IS NOT NULL"),
            "WHERE (1=1)"
        );
        for kept in [
            "WHERE regexp_like(host, '[-]')",
            "WHERE regexp_match(host, '[-]') IS NOT NULL",
            "WHERE regexp_like(host, chr(45))",
            "WHERE regexp_like(host, '^-$')",
            "WHERE regexp_match(location, '\"latitude\":\\s*\"([0-9.\\-]+)\"') IS NOT NULL",
        ] {
            assert_eq!(normalize_grafana_sql(kept), kept);
        }
    }

    // ── Mutation sweep over every text pass (panic = abort) ───────────────

    /// Shape of `s` according to a small lexer written for this test (not the
    /// one under test): whether its parentheses balance, and how many `WITH`
    /// keywords sit at parenthesis depth 0.
    fn oracle_shape(s: &str) -> (bool, usize) {
        let b = s.as_bytes();
        let n = b.len();
        let ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80;
        let (mut depth, mut balanced, mut withs, mut i) = (0i64, true, 0usize, 0usize);
        let skip_quoted = |mut j: usize, q: u8, backslash: bool| {
            while j < n {
                // a backslash escape (E'…' only) or a doubled quote
                if (backslash && b[j] == b'\\') || (b[j] == q && j + 1 < n && b[j + 1] == q) {
                    j += 2;
                } else if b[j] == q {
                    return j + 1;
                } else {
                    j += 1;
                }
            }
            n
        };
        while i < n {
            let start = i == 0 || !ident(b[i - 1]);
            match b[i] {
                b'\'' => i = skip_quoted(i + 1, b'\'', false),
                b'"' => i = skip_quoted(i + 1, b'"', false),
                b'`' => i = skip_quoted(i + 1, b'`', false),
                b'E' | b'e' if start && b.get(i + 1) == Some(&b'\'') => {
                    i = skip_quoted(i + 2, b'\'', true)
                }
                b'-' if b.get(i + 1) == Some(&b'-') => {
                    i = b[i..]
                        .iter()
                        .position(|&c| c == b'\n')
                        .map_or(n, |p| i + p + 1)
                }
                b'/' if b.get(i + 1) == Some(&b'*') => {
                    let mut d = 0;
                    while i < n {
                        if b[i..].starts_with(b"/*") {
                            d += 1;
                            i += 2;
                        } else if b[i..].starts_with(b"*/") {
                            d -= 1;
                            i += 2;
                            if d == 0 {
                                break;
                            }
                        } else {
                            i += 1;
                        }
                    }
                }
                b'$' if start => {
                    let tag_end = i
                        + 1
                        + b[i + 1..]
                            .iter()
                            .take_while(|&&c| c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80)
                            .count();
                    if b.get(tag_end) == Some(&b'$') {
                        let delim = &b[i..=tag_end];
                        i = b[tag_end + 1..]
                            .windows(delim.len())
                            .position(|w| w == delim)
                            .map_or(n, |p| tag_end + 1 + p + delim.len());
                    } else {
                        i += 1;
                    }
                }
                b'(' => {
                    depth += 1;
                    i += 1;
                }
                b')' => {
                    depth -= 1;
                    balanced &= depth >= 0;
                    i += 1;
                }
                _ if start
                    && depth == 0
                    && b[i..].len() >= 4
                    && b[i..i + 4].eq_ignore_ascii_case(b"with")
                    && !b.get(i + 4).is_some_and(|&c| ident(c)) =>
                {
                    withs += 1;
                    i += 4;
                }
                _ => i += 1,
            }
        }
        (balanced && depth == 0, withs)
    }

    /// Each refusal above, for the reason it was written for: reverting any
    /// single check is caught by name, not only as "output unchanged".
    #[test]
    fn lift_refusal_reasons() {
        use LiftRefusal::*;
        let cases: &[(&str, LiftRefusal)] = &[
            ("WITH t AS (SELECT 1 AS x), s AS (WITH t AS (SELECT 2 AS x) SELECT x FROM t) SELECT * FROM s", NameCollision),
            ("SELECT * FROM (WITH t AS (SELECT 1 AS x) SELECT x FROM t) p, (WITH T AS (SELECT 2 AS x) SELECT x FROM T) q", NameCollision),
            ("WITH a AS (SELECT 1 AS x), b AS (SELECT * FROM (WITH c AS (SELECT * FROM a) SELECT * FROM c) q) SELECT * FROM b", ForwardReference),
            ("WITH a AS (SELECT 1 AS x) SELECT * FROM (WITH c AS (SELECT x FROM \"A\") SELECT x FROM c) q", ForwardReference),
            ("WITH o AS (SELECT 1 AS y) SELECT * FROM (WITH RECURSIVE r AS (SELECT 1 AS n) SELECT n FROM r) q, o", Recursive),
            ("WITH RECURSIVE r AS (SELECT 1 AS n) SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q, r", Recursive),
            ("SELECT * FROM (WITH t AS (SELECT 1 AS x) SELECT x FROM t) q JOIN t ON q.x = t.x", Capture),
            ("SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) p, (WITH b AS (SELECT * FROM a) SELECT x FROM b) q", Capture),
            ("EXPLAIN SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q", NotAQuery),
            ("WITH o AS (SELECT 1) INSERT INTO t SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q", NotAQuery),
            ("SELECT 1; SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT x FROM a) q", MultiStatement),
            ("SELECT * FROM (WITH a AS (SELECT 1 AS x) (SELECT x FROM a) UNION SELECT 2) q", MalformedCteList),
            ("SELECT * FROM (WITH SELECT 1) p, (WITH b AS (SELECT 2 AS y) SELECT y FROM b) q", MalformedCteList),
            ("SELECT * FROM (WITH a AS (SELECT 1 AS x), SELECT x FROM a) q", MalformedCteList),
            ("SELECT * FROM (WITH a$b AS (SELECT 1 AS x) SELECT x FROM a$b) q", MalformedCteList),
            ("SELECT E'\\'(WITH c AS (SELECT 1) SELECT 2)' AS s", UnmodelledLexeme),
            ("SELECT $q$ (WITH c AS (SELECT 1) SELECT 2) $q$ AS s", UnmodelledLexeme),
            ("SELECT 1 AS `(WITH c AS (SELECT 1) SELECT 2)`", UnmodelledLexeme),
            ("SELECT 1 /* a /* b */ (WITH c AS (SELECT 1) SELECT 2) */", UnmodelledLexeme),
            ("SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT x FROM c", Unbalanced),
        ];
        for (sql, want) in cases {
            assert_eq!(lift_nested_ctes_checked(sql), Err(*want), "{sql}");
        }
        assert_eq!(lift_nested_ctes_checked("SELECT 1"), Ok(None));
    }

    /// The guard classifier's three outcomes on the token after the tautology.
    #[test]
    fn guard_classification() {
        let classify = |sql: &str| {
            let open = sql.find("('-' = '-'").unwrap();
            let groups = paren_groups(sql.as_bytes());
            let group = groups.iter().find(|g| g.open == open).unwrap();
            classify_guard(sql.as_bytes(), group, open + 1 + GUARD_TAUTOLOGY.len())
        };
        assert_eq!(
            classify("WHERE ('-' = '-' OR x)"),
            Some(GuardRewrite::WholeGroup { close: 21 })
        );
        assert_eq!(
            classify("WHERE ('-' = '-')"),
            Some(GuardRewrite::WholeGroup { close: 16 })
        );
        assert_eq!(
            classify("WHERE ('-' = '-' AND x)"),
            Some(GuardRewrite::TautologyOnly)
        );
        assert_eq!(
            classify("f('-' = '-' OR x)"),
            Some(GuardRewrite::TautologyOnly)
        );
        assert_eq!(
            classify("WHERE ('-' = '-' OR x, y)"),
            Some(GuardRewrite::TautologyOnly)
        );
        assert_eq!(classify("WHERE ('-' = '-' || 'x')"), None);
        assert_eq!(classify("WHERE ('-' = '-' OR x"), None);
    }
}
