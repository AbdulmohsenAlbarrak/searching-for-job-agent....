#!/usr/bin/env python3
"""Job search agent: job openings in Saudi Arabia from company job boards.

It reads the public job boards of companies that hire in Saudi Arabia and keeps the openings there
in jobs.db, with when each one was first seen and when it closed.

    ./venv/bin/python jobs.py           # one run
    ./venv/bin/python jobs.py --top 25  # print the newest open jobs without fetching anything
"""
from __future__ import annotations

import argparse
import html
import re
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import requests

# ---- Settings ----------------------------------------------------------------------------------

# Company job boards: (board type, board name, company). The board name is the last part of the
# company's careers address, e.g. boards.greenhouse.io/tamara or apply.workable.com/salla.
COMPANIES = [
    ("greenhouse", "lucidmotors", "Lucid Motors"),
    ("greenhouse", "tamara", "Tamara"),
    ("greenhouse", "careem", "Careem"),
    ("greenhouse", "scaleai", "Scale AI"),
    ("greenhouse", "datadog", "Datadog"),
    ("greenhouse", "binance", "Binance"),
    ("greenhouse", "gitlab", "GitLab"),
    ("greenhouse", "databricks", "Databricks"),
    ("workable", "lucidya", "Lucidya"),
    ("workable", "salla", "Salla"),
    ("workable", "foodics", "Foodics"),
    ("smartrecruiters", "almosafer", "Almosafer"),
    ("smartrecruiters", "seera", "Seera Group"),
    ("smartrecruiters", "jisr", "Jisr"),
    ("ashby", "leantech", "Lean Technologies"),
    ("ashby", "thndr", "Thndr"),
    ("ashby", "cohere", "Cohere"),
    ("ashby", "elevenlabs", "ElevenLabs"),
    ("ashby", "uipath", "UiPath"),
    ("recruitee", "unifonic", "Unifonic"),
    ("bamboohr", "toyou", "ToYou"),
    ("bamboohr", "intelmatix", "Intelmatix"),
]


HERE = Path(__file__).resolve().parent
JOBS_DB = HERE / "jobs.db"

# ---- Helpers -----------------------------------------------------------------------------------

UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) job-search-agent/1.0"}
KSA = re.compile(r"saudi|\bksa\b|riyadh|jedd?ah?\b|dammam|khobar|dhahran|makkah|mecca|madinah|medina|"
                 r"\bneom\b|tabuk|jubail|yanbu|\bkaec\b|king abdullah economic|\babha\b|qassim|buraidah|\btaif\b", re.I)
GENERIC = re.compile(r"open application|future (job )?openings?|general application|talent pool|spontaneous", re.I)


class BoardError(Exception):
    pass


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def plain(markup: str | None, limit: int = 6000) -> str:
    """HTML to plain text. Greenhouse sends its HTML escaped, so unescape before and after."""
    if not markup:
        return ""
    s = html.unescape(markup)
    s = re.sub(r"(?i)<br\s*/?>|</(p|div|li|h\d|tr)>", "\n", s)
    s = re.sub(r"<[^>]+>", " ", s)
    s = html.unescape(s)
    s = re.sub(r"[ \t\r\f\v\xa0]+", " ", s)
    return re.sub(r"\s*\n\s*", "\n", s).strip()[:limit]


def short(s: str, n: int) -> str:
    s = (s or "").strip()
    return s if len(s) <= n else s[: n - 1].rstrip(" ,;") + "…"


def get_json(url: str, **params):
    for attempt in range(2):
        try:
            r = requests.get(url, params=params or None, headers=UA, timeout=40)
            if r.status_code == 404:
                raise BoardError("board not found (404)")
            r.raise_for_status()
            return r.json()
        except (requests.RequestException, ValueError) as e:
            if attempt:
                raise BoardError(short(str(e), 160)) from e
            time.sleep(3)


def job(key, company, title, location, url, posted="", description=None, remote=False, level="") -> dict:
    location = re.sub(r"\s*(,\s*)+", ", ", location or "").strip(" ,;")  # "Riyadh, , Saudi Arabia"
    return {"key": str(key), "company": company or "", "title": (title or "").strip(), "location": location,
            "url": url or "", "posted": posted or "", "description": description, "remote": bool(remote),
            "level": level or ""}


# ---- Job boards --------------------------------------------------------------------------------
# Each reader returns every job on one board.

def read_greenhouse(slug, company):
    data = get_json(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs")
    return [job(j["id"], company, j.get("title"), (j.get("location") or {}).get("name", ""), j.get("absolute_url"),
                j.get("first_published") or j.get("updated_at")) for j in data.get("jobs", [])]


def read_ashby(slug, company):
    data = get_json(f"https://api.ashbyhq.com/posting-api/job-board/{slug}")
    out = []
    for j in data.get("jobs", []):
        if j.get("isListed") is False:
            continue
        locs = [j.get("location") or ""] + [x.get("location", "") for x in j.get("secondaryLocations") or []]
        out.append(job(j["id"], company, j.get("title"), ", ".join(filter(None, locs)), j.get("jobUrl"),
                       j.get("publishedAt"), (j.get("descriptionPlain") or "")[:6000],
                       bool(j.get("isRemote")) or str(j.get("workplaceType") or "").lower() == "remote"))
    return out


def read_workable(slug, company):
    data = get_json(f"https://apply.workable.com/api/v1/widget/accounts/{slug}", details="true")
    out = []
    for j in data.get("jobs", []):
        locs = [", ".join(filter(None, [l.get("city"), l.get("country")])) for l in j.get("locations") or []
                if not l.get("hidden")] or [", ".join(filter(None, [j.get("city"), j.get("country")]))]
        out.append(job(j["shortcode"], company, j.get("title"), "; ".join(dict.fromkeys(filter(None, locs))),
                       j.get("url") or j.get("shortlink"), j.get("published_on") or j.get("created_at"),
                       plain(j.get("description")), j.get("telecommuting"), j.get("experience")))
    return out


def read_smartrecruiters(slug, company):
    out, offset = [], 0
    while True:
        data = get_json(f"https://api.smartrecruiters.com/v1/companies/{slug}/postings", limit=100, offset=offset)
        page = data.get("content", [])
        for j in page:
            loc = j.get("location") or {}
            ident = (j.get("company") or {}).get("identifier") or slug
            out.append(job(j["id"], company, j.get("name"),
                           loc.get("fullLocation") or ", ".join(filter(None, [loc.get("city"), loc.get("country")])),
                           f"https://jobs.smartrecruiters.com/{ident}/{j['id']}", j.get("releasedDate"), None,
                           loc.get("remote"), (j.get("experienceLevel") or {}).get("label")))
        offset += len(page)
        if not page or offset >= min(data.get("totalFound", 0), 500):
            return out


def read_recruitee(slug, company):
    data = get_json(f"https://{slug}.recruitee.com/api/offers/")
    out = []
    for j in data.get("offers", []):
        locs = [l.get("name", "") for l in j.get("locations") or []] or [j.get("location", "")]
        out.append(job(j["id"], company, j.get("title") or j.get("sharing_title"), "; ".join(filter(None, locs)),
                       j.get("careers_url") or f"https://{slug}.recruitee.com/o/{j.get('slug', '')}",
                       j.get("published_at") or j.get("created_at"),
                       plain((j.get("description") or "") + "\n" + (j.get("requirements") or "")),
                       j.get("remote"), (j.get("experience_code") or "").replace("_", " ")))
    return out


def read_bamboohr(slug, company):
    data = get_json(f"https://{slug}.bamboohr.com/careers/list")
    out = []
    for j in data.get("result", []):
        loc, ats = j.get("location") or {}, j.get("atsLocation") or {}
        where = ", ".join(dict.fromkeys(filter(None, [loc.get("city"), loc.get("state"), ats.get("city"),
                                                      ats.get("country")])))
        out.append(job(j["id"], company, j.get("jobOpeningName"), where,
                       f"https://{slug}.bamboohr.com/careers/{j['id']}", remote=j.get("isRemote")))
    return out


READERS = {"greenhouse": read_greenhouse, "ashby": read_ashby, "workable": read_workable,
           "smartrecruiters": read_smartrecruiters, "recruitee": read_recruitee, "bamboohr": read_bamboohr}

# ---- Which jobs to keep ------------------------------------------------------------------------


def keep(j: dict) -> bool:
    return bool(j["title"]) and not GENERIC.search(j["title"]) and is_saudi(j)


def is_saudi(j: dict) -> bool:
    return bool(KSA.search(j["location"]) or KSA.search(j["title"]))


# ---- Storage -----------------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    uid TEXT PRIMARY KEY,
    board TEXT NOT NULL,
    company TEXT NOT NULL,
    title TEXT NOT NULL,
    location TEXT NOT NULL DEFAULT '',
    url TEXT NOT NULL DEFAULT '',
    posted TEXT NOT NULL DEFAULT '',
    level TEXT NOT NULL DEFAULT '',
    remote INTEGER NOT NULL DEFAULT 0,
    description TEXT,
    first_seen TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    closed TEXT,
    points REAL NOT NULL DEFAULT 0,
    why TEXT NOT NULL DEFAULT '',
    note TEXT,
    note_tries INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_jobs_board ON jobs(board, closed);
CREATE TABLE IF NOT EXISTS boards (
    board TEXT PRIMARY KEY,
    last_try TEXT,
    last_ok TEXT,
    kept INTEGER NOT NULL DEFAULT 0,
    error TEXT
);
"""


def jobs_db() -> sqlite3.Connection:
    con = sqlite3.connect(JOBS_DB, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript(SCHEMA)
    return con


# ---- One run -----------------------------------------------------------------------------------


def due_boards() -> list:
    """(board id, type, name, company) for every board to read this run."""
    return [(f"{kind}/{slug}", kind, slug, company) for kind, slug, company in COMPANIES]


def read_board(b):
    board, kind, slug, company = b
    try:
        return READERS[kind](slug, company), None
    except BoardError as e:
        return None, str(e)
    except Exception as e:  # a board changed its format: report it, keep the other boards going
        return None, f"{type(e).__name__}: {short(str(e), 120)}"


def store(con, board: str, found: list, now: str) -> None:
    """Save the kept jobs of one board, close the ones that are gone."""
    seen = set()
    for j in found:
        uid = f"{board}/{j['key']}"
        seen.add(uid)
        cur = con.execute(
            "UPDATE jobs SET company=?, title=?, location=?, url=?, posted=?, level=?, remote=?, last_seen=?, "
            "closed=NULL, description=COALESCE(?, description) WHERE uid=?",
            (j["company"], j["title"], j["location"], j["url"], j["posted"], j["level"], int(j["remote"]), now,
             j["description"], uid))
        if cur.rowcount == 0:
            con.execute(
                "INSERT INTO jobs(uid, board, company, title, location, url, posted, level, remote, description, "
                "first_seen, last_seen) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (uid, board, j["company"], j["title"], j["location"], j["url"], j["posted"], j["level"],
                 int(j["remote"]), j["description"], now, now))
    for r in con.execute("SELECT uid FROM jobs WHERE board=? AND closed IS NULL", (board,)).fetchall():
        if r["uid"] not in seen:
            con.execute("UPDATE jobs SET closed=? WHERE uid=?", (now, r["uid"]))
    con.commit()


def run() -> int:
    con = jobs_db()
    started = time.time()
    boards = due_boards()
    with ThreadPoolExecutor(6) as ex:
        results = list(ex.map(read_board, boards))
    now, failed = iso(now_utc()), []
    for (board, kind, slug, company), (found, err) in zip(boards, results):
        if err is not None:
            failed.append(f"{slug or kind}: {err}")
            con.execute("INSERT INTO boards(board, last_try, error) VALUES (?, ?, ?) ON CONFLICT(board) DO UPDATE "
                        "SET last_try=excluded.last_try, error=excluded.error", (board, now, err))
            continue
        kept = [j for j in found if keep(j)]
        store(con, board, kept, now)
        con.execute("INSERT INTO boards(board, last_try, last_ok, kept, error) VALUES (?, ?, ?, ?, NULL) "
                    "ON CONFLICT(board) DO UPDATE SET last_try=excluded.last_try, last_ok=excluded.last_ok, "
                    "kept=excluded.kept, error=NULL", (board, now, now, len(kept)))
    con.commit()
    count = lambda sql, *a: con.execute(sql, a).fetchone()[0]
    message = (f"{count('SELECT COUNT(*) FROM jobs WHERE closed IS NULL')} open jobs in Saudi Arabia, "
               f"{count('SELECT COUNT(*) FROM jobs WHERE first_seen >= ?', now)} new")
    if failed:
        message += f". {len(failed)} board(s) failed: " + "; ".join(failed)
    print(f"{message} ({time.time() - started:.0f}s)")
    return 1 if boards and len(failed) == len(boards) else 0


def show_top(n: int) -> None:
    con = jobs_db()
    for r in con.execute("SELECT first_seen, title, company, location FROM jobs WHERE closed IS NULL "
                         "ORDER BY first_seen DESC, title LIMIT ?", (n,)):
        print(f"{r['first_seen'][:10]}  {short(r['title'], 55):55}  {short(r['company'], 16):16}  "
              f"{short(r['location'], 28)}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--top", type=int, metavar="N", help="print the N newest open jobs and stop")
    args = ap.parse_args()
    if args.top:
        show_top(args.top)
    else:
        sys.exit(run())
