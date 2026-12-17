#!/usr/bin/env python3
"""
Categorize errors from `playwright-dashboards/reports/network-audit.json`
into actionable buckets and produce a fix-priority report.

Reads `network-audit.json`, classifies each error using regex patterns,
groups by category & dashboard, and writes:

  - `reports/audit-categorized.json` (machine-readable per-error category)
  - `reports/audit-categorized.md` (mobile-friendly category-grouped summary)

Categories:
  - `pushdown_regex`           — "syntax error at or near "[""
  - `template_not_resolved`    — rawSql contains ${var} literal after exec
  - `view_missing`             — "No view named 'X'"
  - `schema_field_missing`     — "No field named 'X'"
  - `qw_agg_empty_schema`      — "_empty" sentinel from qw_agg zero rows
  - `jinja_unresolved`         — "{% if" or "{% endif" in executed SQL
  - `type_mismatch`            — "cannot cast" / "Utf8 * Int64"
  - `quickwit_404`             — HTTP 404 from Quickwit (missing index)
  - `quickwit_timeout`         — Quickwit timeout
  - `connection_refused`       — datasource unreachable
  - `unknown`                  — anything that didn't match
"""
import json, re, os, sys, collections

REPORTS_DIR = os.path.join(os.path.dirname(__file__), "..", "..",
                           "playwright-dashboards", "reports")

def _norm_raw_sql(raw):
    """rawSql is either str (panel target) or dict {query, refId} (template var)."""
    if isinstance(raw, dict):
        return raw.get("query") or ""
    return raw or ""


# Patterns matched against (error || HTTP status) + exec sql + raw sql.
# Order matters — more-specific patterns come first.
CATEGORIES = [
    # ───────── Quickwit-layer
    ("quickwit_empty_in_clause",
     re.compile(r"failed to parse query.*?:IN \[-\]", re.I)),
    ("quickwit_parse_error",
     re.compile(r"Quickwit search failed.*?failed to parse query", re.I)),
    ("quickwit_404",
     re.compile(r"index .* (not found|missing)|quickwit.*404|404 Not Found", re.I)),
    ("quickwit_timeout",
     re.compile(r"timeout|deadline exceeded", re.I)),

    # ───────── Rustrino schema / column-path
    ("qw_agg_empty_schema",
     re.compile(r"qw_agg\(\)\._empty|Valid fields are .qw_agg\(\)\._empty", re.I)),
    ("schema_trino_column_path",
     re.compile(r'No field named "(?:/?\w+/)+(?:key|value|key_as_string)"', re.I)),
    ("schema_ambiguous_column",
     re.compile(r"Schema contains qualified field name .* which would be ambiguous", re.I)),
    ("schema_field_missing",
     re.compile(r"No field named|Column .* not found|Unknown column", re.I)),

    # ───────── SQL parser
    ("sql_parser_joined_table",
     re.compile(r"sql parser error: Expected: joined table", re.I)),
    ("sql_parser_paren",
     re.compile(r"sql parser error: Expected: \)", re.I)),
    ("sql_parser_other",
     re.compile(r"sql parser error", re.I)),

    # ───────── Other Rustrino runtime
    ("pushdown_regex",
     re.compile(r'syntax error at or near "\["', re.I)),
    ("type_mismatch",
     re.compile(r"cannot cast|invalid input syntax|Utf8 \* Int64|Cannot cast", re.I)),
    ("view_missing_in_db",
     re.compile(r"relation .* does not exist|view .* not found", re.I)),
    ("connection_refused",
     re.compile(r"connection refused|EHOSTUNREACH|ECONNREFUSED", re.I)),

    # ───────── SQL-content fallbacks (when no specific error)
    ("jinja_unresolved",
     re.compile(r'\{%-?\s*(if|else|endif)\s', re.I)),
    ("non_rustrino_var_ref",
     re.compile(r"\$\{view_[a-z_]+(?<!_rustrino)(:[a-z]+)?\}")),
    ("trino_function_unknown",
     re.compile(r"\b(regexp_count|listagg|format_datetime|from_iso8601_timestamp_nanos|try_cast|date_diff|date_format|array_join|with_timezone|at_timezone)\b", re.I)),
    # Last resort: only if error message says nothing specific
    ("internal_server_error_generic",
     re.compile(r"^Internal Server Error$|^HTTP 500$", re.I)),
]


def _is_template_var_artifact(entry):
    """Identify audit artifacts: Grafana variable refresh + annotation queries.
    These are NOT user-facing errors — headless Playwright sends payloads
    differently than interactive sessions; server returns 500.
    Markers:
    - rawSql is a dict (not str) with refId='StandardVariableQuery'
    - refId looks like a variable name (not panel ref like A/B/C) + 500 generic
    - refId is annotation indicator: 'Anno', 'annotation', or starts with 'original_'
    """
    raw = entry.get("rawSql")
    if isinstance(raw, dict):
        return True
    ref = entry.get("refId") or ""
    msg = (entry.get("error") or "").strip()
    is_generic_500 = entry.get("httpStatus") == 500 and msg == "Internal Server Error"
    # Annotation refs from Grafana annotation panel refresh
    if ref in ("Anno", "annotation") or ref.startswith("original_"):
        if is_generic_500:
            return True
    # Lowercase/multi-char refIds with generic 500 → likely var refresh
    if ref and not re.match(r"^[A-Z][A-Z0-9]?$", ref) and is_generic_500:
        return True
    return False


def categorize(entry):
    if _is_template_var_artifact(entry):
        return "template_var_artifact"
    msg = entry.get("error") or f"HTTP {entry.get('httpStatus', '')}"
    exec_sql = entry.get("executedSql") or ""
    raw_sql = _norm_raw_sql(entry.get("rawSql"))

    # Order: HTTP-only generic errors → use rawSql/exec to disambiguate
    hay_msg = msg
    hay_sql = f"{exec_sql}\n{raw_sql}"
    hay_full = f"{hay_msg}\n{hay_sql}"

    for name, pat in CATEGORIES:
        if pat.search(hay_full):
            return name
    # ${var} literal in exec → outer interpolation didn't replace it
    if "${" in exec_sql:
        return "template_not_resolved"
    if "{%" in (exec_sql + raw_sql):
        return "jinja_unresolved"
    # HTTP 500 with no SQL clue
    if entry.get("httpStatus") == 500:
        return "internal_500_unknown"
    if entry.get("httpStatus") == 400:
        return "bad_request_400_unknown"
    return "unknown"


def main():
    json_path = os.path.join(REPORTS_DIR, "network-audit.json")
    if not os.path.exists(json_path):
        sys.exit(f"audit json not found: {json_path}")
    audit = json.load(open(json_path))
    errors = [e for e in audit if e.get("error") or (e.get("httpStatus") or 0) >= 400]
    print(f"total queries = {len(audit)}, errors = {len(errors)}")

    by_cat = collections.defaultdict(list)
    by_cat_dash = collections.defaultdict(lambda: collections.defaultdict(int))
    for e in errors:
        cat = categorize(e)
        e["_cat"] = cat
        by_cat[cat].append(e)
        by_cat_dash[cat][f"{e['title']} [{e['dashboard_uid']}]"] += 1

    out_json = os.path.join(REPORTS_DIR, "audit-categorized.json")
    with open(out_json, "w") as f:
        json.dump({"categories": {c: errs for c, errs in by_cat.items()},
                   "totals": {c: len(v) for c, v in by_cat.items()}}, f, indent=2)
    print(f"wrote {out_json}")

    n_artifact = len(by_cat.get("template_var_artifact", []))
    n_panel = len(errors) - n_artifact
    md = [
        f"# Audit categorized — {len(errors)} errors / {len(audit)} queries",
        "",
        f"**Real panel errors**: {n_panel}  ",
        f"**Template var artifacts** (audit-only, not user-facing): {n_artifact}  ",
        "",
    ]
    md.append(f"## Totals per category")
    for cat in sorted(by_cat, key=lambda c: -len(by_cat[c])):
        md.append(f"- **{cat}**: {len(by_cat[cat])}")
    md.append("")
    for cat in sorted(by_cat, key=lambda c: -len(by_cat[c])):
        md.append(f"## {cat} ({len(by_cat[cat])})")
        for dash, n in sorted(by_cat_dash[cat].items(), key=lambda kv: -kv[1]):
            md.append(f"  - {n}× {dash}")
        md.append("")
        # 3 example error messages per category
        seen_msgs = set()
        for e in by_cat[cat]:
            msg = (e.get("error") or f"HTTP {e.get('httpStatus')}").replace("\n", " ")[:200]
            if msg in seen_msgs:
                continue
            seen_msgs.add(msg)
            md.append(f"    - {e['title']} P[{e['refId']}] {msg}")
            if len(seen_msgs) >= 3:
                break
        md.append("")
    out_md = os.path.join(REPORTS_DIR, "audit-categorized.md")
    with open(out_md, "w") as f:
        f.write("\n".join(md))
    print(f"wrote {out_md}")


if __name__ == "__main__":
    main()
