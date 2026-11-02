"""Lakeflow Connect SaaS connector catalog: look up a connector, list a category, or rebuild the catalog.

  sources.py show <connector>          # one connector: stage, flags, source_schema, its notes section, docs pages
  sources.py list [--category <name>]  # every connector, or one line of business / subcategory
  sources.py categories                # the categories and their connectors
  sources.py build                     # maintainers: rebuild sources.json (next to this script) from the live docs

The catalog is sources.json next to this script. `build` is for maintainers updating the skill, not for an
agent answering a user: it reads only public pages on docs.databricks.com (the sitemap, then each connector's
overview, connection and pipeline pages, about 3 s) and rewrites sources.json. Each connector's category comes
from CATEGORIES and its notes section from NOTES below. `build` prints the connectors in Other, warns about
CATEGORIES or NOTES keys the docs no longer list, and stops if a notes file or heading is missing (the same
check runs offline in tests/lakeflow_connect_saas_sources_test.py).
"""
import argparse
import html
import json
import re
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

DOCS = "https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/"
SITEMAP = "https://docs.databricks.com/aws/en/sitemap.xml"
LINK = "https://docs.databricks.com/ingestion/lakeflow-connect/"  # cloud-neutral, for the catalog and output
CATALOG = Path(__file__).resolve().parent / "sources.json"
BLOG_C360 = "https://www.databricks.com/blog/unify-your-marketing-data-lakeflow-connect"
BLOG_PROD = "https://www.databricks.com/blog/unify-your-productivity-and-ai-data-lakeflow-connect"

# Database connectors belong to the databricks-lakeflow-connect skill.
DATABASES = {"mysql", "postgresql", "sql-server", "oracle-integrated"}
STANDARD_PAGES = ("", "overview", "source-setup", "connection", "pipeline", "reference", "limits", "faq", "troubleshoot")  # in reading order

# Categories, for `list --category` only (notes are found by NOTES below, not by category).
# "blog": listed in the blog posts above (Customer 360, Productivity). "series": a line of business the blog series
# names, whose post isn't published yet. Every other connector is "Other" ("none").
CATEGORIES = {
    ("Customer 360", "Acquisition", "blog"): "google-ads meta-ads tiktok-ads reddit-ads linkedin-ads google-analytics google-search-console",
    ("Customer 360", "Engagement", "blog"): "sfmc sendgrid marketo",
    ("Customer 360", "Relationship", "blog"): "salesforce hubspot d365",
    ("Customer 360", "Experience", "blog"): "zendesk-support amplitude pendo",
    ("Productivity", "Collaboration", "blog"): "jira monday-com smartsheet aha github",
    ("Productivity", "Enterprise knowledge", "blog"): "confluence notion glean sharepoint google-drive",
    ("Productivity", "Email", "blog"): "outlook gmail",
    ("Productivity", "AI", "blog"): "openai anthropic",
    ("Finance", None, "series"): "anaplan workiva netsuite zoho-books square zip",
    ("Operations", "IT", "series"): "servicenow pagerduty celigo",
    ("Operations", "Security", "series"): "anysphere-audit-logs anysphere-organization verkada netskope-logs wiz-audit-logs strac atlassian-audit-logs",
    ("Operations", "HR", "series"): "workday-hcm workday-reports",
}
# connector -> the reference section with its notes (path relative to the skill folder). build() checks each exists.
AUDIT = ("1password-event-logs akamai-waf anysphere-audit-logs anysphere-organization atlassian-audit-logs box-audit-logs "
         "crowdstrike-falcon-event-stream google-workspace microsoft-365 microsoft-entra-id netskope-logs okta-system-logs "
         "strac verkada vimeo wiz-audit-logs workday-activity-logging")
NOTES = {
    **{k: "references/ads.md" for k in ("linkedin-ads", "reddit-ads", "tiktok-ads")},
    "google-ads": "references/ads.md#google-ads", "meta-ads": "references/ads.md#meta-ads",
    **{k: "references/file-connectors.md" for k in ("sharepoint", "google-drive", "onedrive")},
    **{k: "references/streaming.md" for k in ("kafka", "rabbitmq")},
    **{k: "references/connector-notes.md#security-and-audit-log-connectors" for k in AUDIT.split()},
    **{k: f"references/connector-notes.md#{a}" for k, a in {
        "anaplan": "anaplan", "anthropic": "anthropic", "gmail": "gmail", "google-analytics-aggregated": "google-analytics-aggregated",
        "google-analytics": "google-analytics-raw-data-ga4", "hubspot": "hubspot", "jira": "jira", "d365": "microsoft-dynamics-365",
        "netsuite": "netsuite", "openai": "openai", "outlook": "outlook", "salesforce": "salesforce",
        "sfmc": "salesforce-marketing-cloud", "servicenow": "servicenow", "veeva-vault": "veeva-vault",
        "workday-hcm": "workday-hcm", "workday-reports": "workday-reports", "workiva": "workiva", "zendesk-support": "zendesk-support",
    }.items()},
}
SKILL_DIR = Path(__file__).resolve().parent.parent
STAGES = ("Private Preview", "Public Preview", "Beta", "Preview")
FAILED = []  # URLs that couldn't be fetched; build() writes nothing if any


def category_of(key):
    for (lob, sub, src), names in CATEGORIES.items():
        if key in names.split():
            return {"line_of_business": lob, "subcategory": sub, "category_source": src}
    return {"line_of_business": "Other", "subcategory": None, "category_source": "none"}


def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": "lakeflow-connect-saas-skill"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read().decode("utf-8", "ignore")
        except Exception as e:  # noqa: BLE001 - retried, then reported
            if attempt == 2:
                print(f"error: {url}: {e}", file=sys.stderr)
                FAILED.append(url)
    return ""


def page_text(raw):
    m = re.search(r"(?is)<article.*?</article>", raw)
    s = m.group(0) if m else raw
    s = re.sub(r"(?is)<(script|style|nav)[^>]*>.*?</\1>", "", s)
    s = re.sub(r"(?i)<h1[^>]*>", "\n# ", s)
    s = re.sub(r"(?i)<(p|br|li|div|tr|pre)[^>]*>", "\n", s)
    s = html.unescape(re.sub(r"<[^>]+>", "", s))
    return "\n".join(line.strip() for line in s.splitlines() if line.strip())


def one(key, slugs):
    base = next((p for p in (key, f"{key}-overview", f"{key}-pipeline") if p in slugs), f"{key}-pipeline")
    overview, conn, pipe = (page_text(fetch(DOCS + p)) for p in (base, f"{key}-connection", f"{key}-pipeline"))
    lines = overview.splitlines()
    title = next((ln[2:] for ln in lines if ln.startswith("# ")), key)
    i = lines.index("# " + title) if "# " + title in lines else len(lines)
    after, note = (lines[i + 1:i + 3] + ["", ""])[:2]
    stage = next((s for s in STAGES if after.startswith(s)), "GA")
    # The banner's sentence, kept when it says more than "This feature is in <stage>." (a part in Beta, an admin toggle).
    stage_note = note if stage != "GA" and not re.fullmatch(r"This feature is in [A-Za-z ]+\.", note) else ""
    if stage_note and not stage_note.startswith("This feature"):
        stage += " (part)"  # e.g. HubSpot: only CRM Hub ingestion is in Beta
    longer = [k for k in slugs_conn(slugs) if k.startswith(key + "-")]  # google-analytics vs -aggregated
    pages = sorted(s[len(key) + 1:] for s in slugs if s.startswith(key + "-")
                   and not any(s == k or s.startswith(k + "-") for k in longer))
    # "/" is in the class so Kafka's "N/A" stays whole and is dropped, instead of becoming "N".
    schemas, tables = (sorted({v for v in re.findall(f'{f}"?\\s*[:=]\\s*"?([A-Za-z0-9_<>./-]+)', pipe) if v != "N/A"})
                       for f in ("source_schema", "source_table"))
    tables = tables[:5]
    return {
        "key": key,
        "name": re.sub(r"^(Ingest data from|Create an?) (.+?)( ingestion)?( pipeline)?$", r"\2",
                       re.sub(r"\s+connector$", "", title)),
        **category_of(key),
        "stage": stage,
        "stage_note": stage_note,
        "admin_enables_preview": any(re.search(r"(?i)from the Previews page", t) for t in (overview, conn, pipe)),
        "browser_sign_in": bool(re.search(r"(?i)\bsign in with\b", conn)),
        "preview_channel_in_docs": bool(re.search(r'channel"?\s*[:=]\s*"?PREVIEW', pipe)),
        "max_tables_per_pipeline": int(m.group(1)) if (m := re.search(
            r"Maximum number of tables per pipeline[\s|]*(\d+)", overview)) else None,
        "source_schema_examples": schemas,
        "source_table_examples": tables,
        "extra_pages": [p for p in pages if p not in STANDARD_PAGES],
        "pages": [base] + [f"{key}-{p}" for p in STANDARD_PAGES if p in pages and f"{key}-{p}" != base],  # only pages that exist
        "notes": NOTES.get(key),
        "docs": LINK + base,
    }


def slugs_conn(slugs):
    return sorted(s[: -len("-connection")] for s in slugs if s.endswith("-connection"))


def build():
    sm = fetch(SITEMAP)
    slugs = {u.rstrip("/") for u in re.findall(re.escape(DOCS) + r"([a-z0-9-]+)/?<", sm)}
    keys = [k for k in slugs_conn(slugs) if k not in DATABASES]
    if not keys:
        sys.exit("error: no connectors found in the sitemap; the docs layout may have changed")
    with ThreadPoolExecutor(8) as ex:
        rows = list(ex.map(lambda k: one(k, slugs), keys))
    if FAILED:
        # A missing page reads as "no banner", i.e. GA with no flags: keep the old catalog instead.
        sys.exit(f"error: {len(FAILED)} page(s) failed to load; {CATALOG.name} not changed. Rerun build.")
    bad = [n for n in sorted(set(NOTES.values())) if not note_exists(n)]
    if bad:
        sys.exit("error: notes target missing (file or heading): " + " ".join(bad))
    for name, table in (("CATEGORIES", " ".join(CATEGORIES.values()).split()), ("NOTES", NOTES)):
        stale = sorted(set(table) - set(keys))
        if stale:
            print(f"warning: {name} keys not in the docs sitemap (renamed or removed?): " + " ".join(stale), file=sys.stderr)
    data = {"source": SITEMAP, "category_sources": [BLOG_C360, BLOG_PROD], "connectors": rows}
    CATALOG.write_text(json.dumps(data, indent=1) + "\n")
    print(f"{len(rows)} connectors -> {CATALOG}")
    other = [r["key"] for r in rows if r["line_of_business"] == "Other"]
    print(f"Other ({len(other)}): " + " ".join(other))


def note_exists(target):
    """The file exists and, with an #anchor, has a heading with that GitHub-style anchor."""
    path, _, anchor = target.partition("#")
    f = SKILL_DIR / path
    if not f.is_file():
        return False
    if not anchor:
        return True
    heads = re.findall(r"^#{1,6} (.*)$", f.read_text(), re.MULTILINE)
    slug = lambda h: re.sub(r"[^\w\- ]", "", re.sub(r"[`*_~]", "", h.strip().lower())).replace(" ", "-")
    return anchor in {slug(h) for h in heads}


def load():
    return json.loads(CATALOG.read_text())["connectors"]


def find(name):
    rows = load()
    n = re.sub(r"[^a-z0-9]", "", name.lower())
    hits = [r for r in rows if n in (re.sub(r"[^a-z0-9]", "", r["key"]), re.sub(r"[^a-z0-9]", "", r["name"].lower()))]
    hits = hits or [r for r in rows if n in re.sub(r"[^a-z0-9]", "", r["key"] + r["name"].lower())]
    return hits


def show(name):
    hits = find(name)
    if not hits:
        sys.exit(f"no connector matches {name!r} in the catalog; it may be newer than the catalog: "
                 f"look for it in {LINK} (the docs win), or run `sources.py list`")
    for r in hits:
        print(json.dumps(r, indent=1))
        print("pages:", " ".join(LINK + p for p in r["pages"] + [f'{r["key"]}-{e}' for e in r["extra_pages"]]))


def listing(category):
    for r in load():
        cat = " / ".join(x for x in (r["line_of_business"], r["subcategory"]) if x)
        names = {(r["line_of_business"] or "").lower(), (r["subcategory"] or "").lower(), cat.lower()}
        if category and category.lower() not in names:
            continue
        flags = " ".join(f for f, on in (("sign-in", r["browser_sign_in"]), ("admin-toggle", r["admin_enables_preview"]),
                                         ("notes", r.get("notes"))) if on)
        print(f'{r["key"]:32} {r["stage"]:15} {cat:40} {flags}')


def categories():
    rows = load()
    seen = {}
    for r in rows:
        seen.setdefault((r["line_of_business"], r["subcategory"]), []).append(r["key"])
    for (lob, sub), keys in seen.items():
        print(f"{' / '.join(x for x in (lob, sub) if x)}: {' '.join(keys)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("show").add_argument("connector")
    sub.add_parser("list").add_argument("--category")
    sub.add_parser("categories")
    sub.add_parser("build")
    a = ap.parse_args()
    {"show": lambda: show(a.connector), "list": lambda: listing(a.category),
     "categories": categories, "build": build}[a.cmd]()


if __name__ == "__main__":
    main()
