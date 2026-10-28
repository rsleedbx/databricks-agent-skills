"""Lakeflow Connect SaaS connector catalog: look up a connector, list a category, or rebuild the catalog.

  sources.py show <connector>          # one connector: stage, auth hints, source_schema, docs pages
  sources.py list [--category <name>]  # every connector, or one line of business / subcategory
  sources.py categories                # the categories and their connectors
  sources.py build                     # rebuild sources.json (next to this script) from the live docs

The catalog is sources.json next to this script. `build` reads only public pages on
docs.databricks.com (the sitemap, then each connector's overview, connection and pipeline pages); the
category of each connector is kept from CATEGORIES below.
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
STANDARD_PAGES = {"", "overview", "connection", "source-setup", "pipeline", "limits", "reference", "faq", "troubleshoot"}

# line of business -> subcategory -> connectors. "blog" rows come from the blog posts above; "ours" rows
# are this skill's own placement for connectors the posts don't list.
CATEGORIES = {
    ("Customer 360", "Acquisition", "blog"): "google-ads meta-ads tiktok-ads reddit-ads linkedin-ads google-analytics google-search-console",
    ("Customer 360", "Acquisition", "ours"): "google-analytics-aggregated",
    ("Customer 360", "Engagement", "blog"): "sfmc sendgrid marketo",
    ("Customer 360", "Engagement", "ours"): "oracle-eloqua",
    ("Customer 360", "Relationship", "blog"): "salesforce hubspot d365",
    ("Customer 360", "Relationship", "ours"): "zoho-crm shopify",
    ("Customer 360", "Experience", "blog"): "zendesk-support amplitude pendo",
    ("Customer 360", "Experience", "ours"): "surveymonkey",
    ("Productivity", "Collaboration", "blog"): "jira monday-com smartsheet aha github",
    ("Productivity", "Collaboration", "ours"): "asana azure-devops gitlab productboard",
    ("Productivity", "Enterprise knowledge", "blog"): "confluence notion glean sharepoint google-drive",
    ("Productivity", "Enterprise knowledge", "ours"): "onedrive veeva-vault",
    ("Productivity", "Email", "blog"): "outlook gmail",
    ("Productivity", "AI", "blog"): "openai anthropic",
    ("Finance", None, "ours"): "anaplan workiva netsuite zoho-books square zip paypal quickbooks",
    ("Operations", "IT", "ours"): "servicenow pagerduty celigo cribl",
    ("Operations", "Security", "ours"): (
        "1password-event-logs akamai-waf anysphere-audit-logs anysphere-organization atlassian-audit-logs "
        "box-audit-logs crowdstrike-falcon-event-stream google-workspace microsoft-365 microsoft-entra-id "
        "netskope-logs okta-system-logs strac verkada vimeo wiz-audit-logs workday-activity-logging"
    ),
    ("Operations", "HR", "ours"): "workday-hcm workday-reports",
    ("Streaming", "Message bus", "ours"): "kafka rabbitmq",
}
STAGES = ("Private Preview", "Public Preview", "Beta", "Preview")
FAILED = []  # URLs that couldn't be fetched; build() writes nothing if any


def category_of(key):
    for (lob, sub, src), names in CATEGORIES.items():
        if key in names.split():
            return {"line_of_business": lob, "subcategory": sub, "category_source": src}
    return {"line_of_business": None, "subcategory": None, "category_source": None}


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
    schemas = sorted(set(re.findall(r'source_schema"?\s*[:=]\s*"?([A-Za-z0-9_<>.-]+)', pipe)))
    tables = sorted(set(re.findall(r'source_table"?\s*[:=]\s*"?([A-Za-z0-9_<>.-]+)', pipe)))[:5]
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
    missing = [r["key"] for r in rows if not r["line_of_business"]]
    data = {"source": SITEMAP, "category_sources": [BLOG_C360, BLOG_PROD], "connectors": rows}
    CATALOG.write_text(json.dumps(data, indent=1) + "\n")
    print(f"{len(rows)} connectors -> {CATALOG}")
    if missing:
        print("no category yet (add to CATEGORIES): " + " ".join(missing))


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
        sys.exit(f"no connector matches {name!r}; run `sources.py list`")
    for r in hits:
        print(json.dumps(r, indent=1))
        k = r["key"]
        print("pages:", " ".join(LINK + f"{k}-{p}" for p in ("source-setup", "connection", "pipeline", "reference", "limits")))


def listing(category):
    for r in load():
        cat = " / ".join(x for x in (r["line_of_business"], r["subcategory"]) if x)
        if category and category.lower() not in cat.lower():
            continue
        flags = " ".join(f for f, on in (("sign-in", r["browser_sign_in"]), ("admin-toggle", r["admin_enables_preview"])) if on)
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
