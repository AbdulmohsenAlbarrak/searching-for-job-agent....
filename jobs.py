#!/usr/bin/env python3
"""Job search agent: openings in Saudi Arabia (and remote ones open to it), ranked for you.

It reads the public job boards of companies that hire in Saudi Arabia, plus two remote-job boards,
keeps the openings in jobs.db and ranks them with the settings below.

    ./venv/bin/python jobs.py           # one run
    ./venv/bin/python jobs.py --top 25  # print the current ranking without fetching anything
"""
from __future__ import annotations

import argparse
import html
import re
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

# ---- Settings ----------------------------------------------------------------------------------

# What a good match looks like: tuned for an AI engineer (computer vision and NLP) at the start of
# their career, based in Riyadh.
LIKE = {  # words in the job title that make it a better match (they add up to at most 5.5)
    "ai": 3, "artificial intelligence": 3, "machine learning": 3, "ml": 3, "mlops": 2.5,
    "deep learning": 3, "vision": 3, "perception": 2.5, "nlp": 3, "natural language": 3, "llm": 3,
    "genai": 3, "generative": 2.5, "scientist": 2.5, "research": 1.5, "data": 1.5, "python": 2,
    "engineer": 1, "engineering": 0.5, "developer": 1, "software": 1, "backend": 0.5,
    "analytics": 0.5, "analyst": 0.5, "automation": 0.5, "autonomous": 1, "robotics": 1,
    "linux": 0.5, "cloud": 0.5, "flutter": 0.5,
}
SKILLS = {  # words in the job ad that match the CV (they add up to at most 1.5)
    "pytorch": 0.5, "tensorflow": 0.5, "computer vision": 0.5, "object detection": 0.5, "yolo": 0.5,
    "deep learning": 0.4, "nlp": 0.3, "llm": 0.3, "transformers": 0.3, "scikit-learn": 0.3,
    "python": 0.2,
}
AVOID = {  # words in the job title that make it a worse match
    "sales": -2, "account executive": -2, "account manager": -1.5, "business development": -1.5,
    "collections": -2, "driver": -3, "technician": -1.5, "nurse": -3, "accountant": -1.5,
    "recruiter": -1.5, "talent acquisition": -1.5, "customer service": -1.5, "call center": -2,
    "warehouse": -2, "cashier": -3, "marketing": -1, "legal": -1.5, "lawyer": -2, "counsel": -1.5,
    "logistics": -1, "maintenance": -1, "procurement": -1, "treasury": -1, "hr": -1.5,
    "human resources": -1.5, "payroll": -1.5, "chef": -3, "cook": -3,
}
LEVEL = {  # career stage: graduate and junior titles move up, senior ones down
    "graduate": 3, "fresh": 3, "junior": 2.5, "jr": 2.5, "entry": 2.5, "development program": 2.5,
    "trainee": 2, "associate": 1.5, "intern": 1.5, "internship": 1.5, "co-op": 0.5, "coop": 0.5,
    "senior": -1.5, "sr": -1.5, "lead": -2, "staff": -2, "principal": -2.5, "manager": -2,
    "head": -3, "director": -3, "vp": -3, "vice president": -3, "chief": -3,
}
CITY_BONUS = {"riyadh": 3}   # extra points for jobs in these cities
SAUDI_BONUS = 1              # anywhere else in Saudi Arabia
REMOTE_BONUS = 1             # remote jobs open to Saudi Arabia, the Middle East or the whole world
SAUDI_NATIONAL_BONUS = 1     # jobs reserved for Saudi nationals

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
    ("greenhouse", "canonical", "Canonical"),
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
    ("ashby", "supabase", "Supabase"),
    ("recruitee", "unifonic", "Unifonic"),
    ("bamboohr", "toyou", "ToYou"),
    ("bamboohr", "intelmatix", "Intelmatix"),
]
REMOTE_BOARDS = ["remotive", "remoteok"]  # only jobs open to the region are kept
REMOTE_EVERY_HOURS = 6                     # these boards ask for only a few requests a day


HERE = Path(__file__).resolve().parent
JOBS_DB = HERE / "jobs.db"

# ---- Helpers -----------------------------------------------------------------------------------

UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) job-search-agent/1.0"}
KSA = re.compile(r"saudi|\bksa\b|riyadh|jedd?ah?\b|dammam|khobar|dhahran|makkah|mecca|madinah|medina|"
                 r"\bneom\b|tabuk|jubail|yanbu|\bkaec\b|king abdullah economic|\babha\b|qassim|buraidah|\btaif\b", re.I)
OPEN_REGION = re.compile(r"worldwide|anywhere|global|middle east|\bmena\b|\bgcc\b|gulf|saudi|\bksa\b", re.I)
EMEA = re.compile(r"\bemea\b", re.I)
REMOTE = re.compile(r"remote|home[- ]based|work from home", re.I)
GENERIC = re.compile(r"open application|future (job )?openings?|general application|talent pool|spontaneous", re.I)
SAUDI_NATIONAL = re.compile(r"saudi (nationals?|only)\b|saudis only", re.I)


class BoardError(Exception):
    pass


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_time(value) -> datetime | None:
    """Read the date formats the boards use ('2026-08-26', '...T04:48:17-04:00', '... UTC')."""
    if not value:
        return None
    text_ = str(value).strip().replace(" UTC", "+00:00").replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(text_)
    except ValueError:
        return None
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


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


def read_remotive(_slug, _company):
    data = get_json("https://remotive.com/api/remote-jobs")
    return [job(j["id"], j.get("company_name"), j.get("title"), j.get("candidate_required_location"), j.get("url"),
                j.get("publication_date"), plain(j.get("description")), True) for j in data.get("jobs", [])]


def read_remoteok(_slug, _company):
    data = get_json("https://remoteok.com/api")
    return [job(j["id"], j.get("company"), j.get("position"), j.get("location"), j.get("url"), j.get("date"),
                plain(j.get("description")), True) for j in data[1:] if isinstance(j, dict) and j.get("id")]


READERS = {"greenhouse": read_greenhouse, "ashby": read_ashby, "workable": read_workable,
           "smartrecruiters": read_smartrecruiters, "recruitee": read_recruitee, "bamboohr": read_bamboohr,
           "remotive": read_remotive, "remoteok": read_remoteok}

# ---- Ranking -----------------------------------------------------------------------------------


def patterns(table: dict) -> list:
    return [(w, v, re.compile(rf"(?<![a-z0-9]){re.escape(w)}(?![a-z0-9])")) for w, v in table.items()]


LIKE_P, AVOID_P, LEVEL_P, SKILLS_P = patterns(LIKE), patterns(AVOID), patterns(LEVEL), patterns(SKILLS)


def hits(pats, text_: str) -> list:
    return [(w, v) for w, v, p in pats if p.search(text_)]


def place(j: dict) -> tuple[float, bool]:
    """(location points, keep it?). Kept: in Saudi Arabia, or remote and open to the region."""
    loc = j["location"]
    if KSA.search(loc) or KSA.search(j["title"]):
        low = loc.lower()
        return next((v for c, v in CITY_BONUS.items() if c in low), SAUDI_BONUS), True
    remote = j["remote"] or bool(REMOTE.search(loc))
    if remote and OPEN_REGION.search(loc):
        return REMOTE_BONUS, True
    if remote and EMEA.search(loc):
        return REMOTE_BONUS / 2, True
    return 0, False


def keep(j: dict) -> bool:
    return bool(j["title"]) and not GENERIC.search(j["title"]) and place(j)[1]


def is_saudi(j: dict) -> bool:
    return bool(KSA.search(j["location"]) or KSA.search(j["title"]))


def board_level(label: str) -> float:
    """Experience level some boards give (Workable, SmartRecruiters, Recruitee) when the title has none."""
    s = label.lower()
    if "intern" in s:
        return LEVEL["internship"]
    if "entry" in s or "graduate" in s:
        return LEVEL["entry"]
    if "associate" in s:
        return LEVEL["associate"]
    if "director" in s or "executive" in s:
        return LEVEL["director"]
    if "senior" in s:
        return LEVEL["senior"] / 2
    return 0


def rank(j: dict) -> tuple[float, str]:
    title = j["title"].lower()
    loc_pts, _ = place(j)
    likes, avoid, level = hits(LIKE_P, title), hits(AVOID_P, title), hits(LEVEL_P, title)
    skills = hits(SKILLS_P, (j["description"] or "").lower())
    s_level = sum(v for _, v in level) if level else board_level(j["level"])
    nat = SAUDI_NATIONAL_BONUS if SAUDI_NATIONAL.search(j["title"] + " " + (j["description"] or "")) else 0
    total = (loc_pts + min(5.5, sum(v for _, v in likes)) + max(-4.0, sum(v for _, v in avoid))
             + max(-3.0, min(3.0, s_level)) + min(1.5, sum(v for _, v in skills)) + nat)
    why = []
    if likes:
        why.append(", ".join(w for w, _ in sorted(likes, key=lambda x: -x[1])[:3]))
    if level:
        why.append(" ".join(w for w, _ in level))
    elif j["level"] and board_level(j["level"]):
        why.append(j["level"].lower())
    if skills:
        why.append("ad mentions " + ", ".join(w for w, _ in sorted(skills, key=lambda x: -x[1])[:3]))
    if nat:
        why.append("Saudi nationals")
    return round(total, 2), " · ".join(why)


def bucket(points: float) -> int:
    """Match level: 3 top match, 2 good match, 1 maybe, 0 weak."""
    return 3 if points >= 7 else 2 if points >= 5 else 1 if points >= 3 else 0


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


def as_dict(r: sqlite3.Row) -> dict:
    d = dict(r)
    d["remote"] = bool(d["remote"])
    return d


# ---- One run -----------------------------------------------------------------------------------


def due_boards(con) -> list:
    """(board id, type, name, company) for every board to read this run."""
    out = [(f"{kind}/{slug}", kind, slug, company) for kind, slug, company in COMPANIES]
    for name in REMOTE_BOARDS:
        row = con.execute("SELECT last_ok FROM boards WHERE board=?", (name,)).fetchone()
        last = parse_time(row["last_ok"]) if row else None
        if not last or now_utc() - last >= timedelta(hours=REMOTE_EVERY_HOURS) - timedelta(minutes=10):
            out.append((name, name, "", ""))
    return out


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


def rescore(con) -> None:
    for r in con.execute("SELECT * FROM jobs WHERE closed IS NULL").fetchall():
        points, why = rank(as_dict(r))
        con.execute("UPDATE jobs SET points=?, why=? WHERE uid=?", (points, why, r["uid"]))
    con.commit()


def run() -> int:
    con = jobs_db()
    started = time.time()
    boards = due_boards(con)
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
    rescore(con)
    rows = [as_dict(r) for r in con.execute("SELECT * FROM jobs WHERE closed IS NULL")]
    message = (f"{len(rows)} open jobs ({sum(1 for j in rows if is_saudi(j))} in Saudi Arabia, "
               f"{sum(1 for j in rows if bucket(j['points']) == 3)} top matches), "
               f"{sum(1 for j in rows if j['first_seen'] >= now)} new")
    if failed:
        message += f". {len(failed)} board(s) failed: " + "; ".join(failed)
    print(f"{message} ({time.time() - started:.0f}s)")
    return 1 if boards and len(failed) == len(boards) else 0


def show_top(n: int) -> None:
    con = jobs_db()
    for r in con.execute("SELECT points, title, company, location, why FROM jobs WHERE closed IS NULL "
                         "ORDER BY points DESC LIMIT ?", (n,)):
        print(f"{r['points']:5.1f}  {short(r['title'], 55):55}  {short(r['company'], 16):16}  "
              f"{short(r['location'], 28):28}  {r['why']}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--top", type=int, metavar="N", help="print the N best open jobs and stop")
    args = ap.parse_args()
    if args.top:
        show_top(args.top)
    else:
        sys.exit(run())
