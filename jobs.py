#!/usr/bin/env python3
"""Job search agent: openings in Saudi Arabia (and remote ones open to it), ranked for you.

Every few hours it reads the public job boards of companies that hire in Saudi Arabia, plus two
remote-job boards, keeps the openings in jobs.db and ranks them with the settings below. The
results go to the Jobs tab of the personal feed (http://SERVER_IP:8080). Tapping 👍 Save or
👎 Hide there moves similar jobs up or down in later runs. At night the local LLM (Ollama)
writes a one-line summary for the best matches.

    ./venv/bin/python jobs.py           # one run (the job-search.timer does this every 3 hours)
    ./venv/bin/python jobs.py --top 25  # print the current ranking without fetching anything
"""
from __future__ import annotations

import argparse
import html
import json
import math
import re
import sqlite3
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

# ---- Settings ----------------------------------------------------------------------------------

# What a good match looks like: tuned for an AI engineer (computer vision and NLP) at the start of
# their career, based in Riyadh. 👍 and 👎 in the Jobs tab adjust the ranking on top of this.
LOOKING_FOR = ("AI and machine learning engineering (computer vision, NLP) · graduate and junior roles "
               "first · Riyadh first, then the rest of Saudi Arabia and remote")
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
AUTO_SAVE_RIYADH_AI = True   # 👍 every Riyadh job with an AI engineering title, once (an undo sticks)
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
REMOTE_PER_COMPANY = 15                    # most remote jobs shown per company, so one big employer
                                           # can't fill the list (every Saudi job is always shown)

# Night-time summaries by the local LLM. This CPU writes about one word a second, so it only
# runs in these hours (Riyadh time), on a few jobs per run, using half the CPU threads.
OLLAMA_URL = "http://localhost:11434"
LLM_MODEL = "llama3.2:3b"
LLM_HOURS = range(1, 7)
LLM_PER_RUN = 2
LLM_THREADS = 2

HERE = Path(__file__).resolve().parent
JOBS_DB = HERE / "jobs.db"
FEED_DB = Path.home() / "personal-feed" / "feed.db"  # the personal feed this writes into
TZ = ZoneInfo("Asia/Riyadh")

# ---- Helpers -----------------------------------------------------------------------------------

UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) job-search-agent/1.0"}
KSA = re.compile(r"saudi|\bksa\b|riyadh|jedd?ah?\b|dammam|khobar|dhahran|makkah|mecca|madinah|medina|"
                 r"\bneom\b|tabuk|jubail|yanbu|\bkaec\b|king abdullah economic|\babha\b|qassim|buraidah|\btaif\b", re.I)
OPEN_REGION = re.compile(r"worldwide|anywhere|global|middle east|\bmena\b|\bgcc\b|gulf|saudi|\bksa\b", re.I)
EMEA = re.compile(r"\bemea\b", re.I)
REMOTE = re.compile(r"remote|home[- ]based|work from home", re.I)
GENERIC = re.compile(r"open application|future (job )?openings?|general application|talent pool|spontaneous", re.I)
SAUDI_NATIONAL = re.compile(r"saudi (nationals?|only)\b|saudis only", re.I)
AI_TITLE = re.compile(r"(?<![a-z])(ai|artificial intelligence|machine learning|ml|mlops|deep learning|computer vision|"
                      r"vision|nlp|natural language|llms?|genai|generative|agentic|data scien\w*)(?![a-z])", re.I)
ENG_TITLE = re.compile(r"engineer|developer|scientist|research|architect|tech lead|specialist", re.I)
FOCUS = re.compile(r"responsibilit|what you.?ll do|the role|role overview|job description|key duties|"
                   r"requirements|qualifications|what we.?re looking for|about the job", re.I)
STOP = {"and", "the", "of", "for", "in", "at", "to", "a", "an", "with", "on", "or", "-", "&", "/"}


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
# Each reader returns every job on one board. description=None means "fetch it later if kept".

def read_greenhouse(slug, company):
    data = get_json(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs")
    return [job(j["id"], company, j.get("title"), (j.get("location") or {}).get("name", ""), j.get("absolute_url"),
                j.get("first_published") or j.get("updated_at")) for j in data.get("jobs", [])]


def detail_greenhouse(slug, key):
    return plain(get_json(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs/{key}").get("content")), None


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


def detail_smartrecruiters(slug, key):
    d = get_json(f"https://api.smartrecruiters.com/v1/companies/{slug}/postings/{key}")
    sections = (d.get("jobAd") or {}).get("sections") or {}
    body = "\n".join((sections.get(k) or {}).get("text", "") for k in ("jobDescription", "qualifications",
                                                                       "additionalInformation"))
    return plain(body), d.get("postingUrl")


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


def detail_bamboohr(slug, key):
    opening = (get_json(f"https://{slug}.bamboohr.com/careers/{key}/detail").get("result") or {}).get("jobOpening") or {}
    return plain(opening.get("description")), opening.get("jobOpeningShareUrl")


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
DETAILS = {"greenhouse": detail_greenhouse, "smartrecruiters": detail_smartrecruiters, "bamboohr": detail_bamboohr}
VIA = {"remotive": "via Remotive", "remoteok": "via Remote OK"}  # both ask to be named as the source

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


def tokens(title: str, company: str) -> set:
    return (set(re.findall(r"[a-z][a-z0-9+#.]*", title.lower())) - STOP) | {"@" + company.lower()}


def learn(votes: dict, rows: dict) -> dict:
    """Word weights from your 👍 / 👎. A title word (or company) counts up when it is more common in
    the jobs you saved than in all open jobs, and down when it is more common in the ones you hid.
    Words almost every job has, like "engineer", barely move."""
    open_rows = [r for r in rows.values() if r["closed"] is None]
    df = Counter(t for r in open_rows for t in tokens(r["title"], r["company"]))
    n, weights = len(open_rows), Counter()
    for sign in (1, -1):
        group = [rows[u] for u, v in votes.items() if u in rows and v * sign > 0]
        counts = Counter(t for r in group for t in tokens(r["title"], r["company"]))
        for t, k in counts.items():
            lift = ((k + 0.5) / (len(group) + 1)) / ((df.get(t, 0) + 0.5) / (n + 1))
            weights[t] += sign * math.log(lift) * k / (k + 2)  # few votes: smaller steps
    return dict(weights)


def rank(j: dict, learned: dict) -> tuple[float, str]:
    title = j["title"].lower()
    loc_pts, _ = place(j)
    likes, avoid, level = hits(LIKE_P, title), hits(AVOID_P, title), hits(LEVEL_P, title)
    skills = hits(SKILLS_P, (j["description"] or "").lower())
    s_level = sum(v for _, v in level) if level else board_level(j["level"])
    nat = SAUDI_NATIONAL_BONUS if SAUDI_NATIONAL.search(j["title"] + " " + (j["description"] or "")) else 0
    s_learn = max(-3.0, min(3.0, sum(learned.get(t, 0) for t in tokens(j["title"], j["company"]))))
    total = (loc_pts + min(5.5, sum(v for _, v in likes)) + max(-4.0, sum(v for _, v in avoid))
             + max(-3.0, min(3.0, s_level)) + min(1.5, sum(v for _, v in skills)) + nat + s_learn)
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
    if s_learn >= 0.75:
        why.append("like jobs you saved")
    elif s_learn <= -0.75:
        why.append("like jobs you hid")
    return round(total, 2), " · ".join(why)


def bucket(points: float) -> int:
    """Feed score: 3 top match, 2 good match, 1 maybe, 0 weak (shown only in the Jobs tab)."""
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
CREATE TABLE IF NOT EXISTS auto_saved (uid TEXT PRIMARY KEY, ts TEXT NOT NULL);
"""
VOTES_SCHEMA = "CREATE TABLE IF NOT EXISTS job_votes (uid TEXT PRIMARY KEY, vote INTEGER NOT NULL, ts TEXT NOT NULL)"


def jobs_db() -> sqlite3.Connection:
    con = sqlite3.connect(JOBS_DB, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript(SCHEMA)
    return con


def feed_db() -> sqlite3.Connection | None:
    if not FEED_DB.exists():
        return None
    con = sqlite3.connect(FEED_DB, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute(VOTES_SCHEMA)
    con.commit()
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


def fill_details(con, limit: int = 80) -> int:
    """Fetch the ad text, best matches first, on boards whose job list leaves it out."""
    rows = [r for r in con.execute("SELECT uid, board FROM jobs WHERE closed IS NULL AND description IS NULL "
                                   "AND points >= 2 ORDER BY points DESC")
            if r["board"].split("/")[0] in DETAILS][:limit]

    def one(r):
        kind, slug, key = r["uid"].split("/", 2)
        try:
            return r["uid"], DETAILS[kind](slug, key)
        except Exception:
            return r["uid"], ("", None)  # no text: rank on the title alone

    with ThreadPoolExecutor(4) as ex:
        for uid, (desc, url) in ex.map(one, rows):
            con.execute("UPDATE jobs SET description=?, url=COALESCE(?, url) WHERE uid=?", (desc, url, uid))
    con.commit()
    return len(rows)


def votes_from(feed) -> dict:
    if feed is None:
        return {}
    return {r["uid"][5:]: r["vote"] for r in feed.execute("SELECT uid, vote FROM job_votes WHERE uid LIKE 'jobs:%'")}


def auto_save(con, feed, votes: dict) -> int:
    """👍 Riyadh jobs whose title is AI engineering. Each job only once, so taking it back sticks."""
    if feed is None or not AUTO_SAVE_RIYADH_AI:
        return 0
    done, now, n = {r["uid"] for r in con.execute("SELECT uid FROM auto_saved")}, iso(now_utc()), 0
    for r in con.execute("SELECT uid, title, location FROM jobs WHERE closed IS NULL").fetchall():
        title = r["title"]
        if (r["uid"] in done or r["uid"] in votes or "riyadh" not in r["location"].lower()
                or not (AI_TITLE.search(title) and ENG_TITLE.search(title)) or hits(AVOID_P, title.lower())):
            continue
        feed.execute("INSERT OR IGNORE INTO job_votes(uid, vote, ts) VALUES (?, 1, ?)", ("jobs:" + r["uid"], now))
        con.execute("INSERT OR IGNORE INTO auto_saved(uid, ts) VALUES (?, ?)", (r["uid"], now))
        votes[r["uid"]] = 1
        n += 1
    feed.commit()
    con.commit()
    return n


def rescore(con, votes: dict) -> None:
    rows = {r["uid"]: as_dict(r) for r in con.execute("SELECT * FROM jobs")}
    learned = learn(votes, rows)
    for uid, j in rows.items():
        if j["closed"] is None:
            points, why = rank(j, learned)
            con.execute("UPDATE jobs SET points=?, why=? WHERE uid=?", (points, why, uid))
    con.commit()


def detail_line(j: dict, now: datetime) -> str:
    parts = [short(j["location"], 60)] if j["location"] else []
    if j["why"]:
        parts.append(j["why"])
    posted = parse_time(j["posted"])
    if posted and now - posted > timedelta(days=45):
        parts.append("posted " + posted.strftime("%b %Y"))
    if j["board"] in VIA:
        parts.append(VIA[j["board"]])
    line = " · ".join(parts)
    return line + (" — " + j["note"] if j["note"] else "")


def shown_jobs(con, votes: dict) -> list:
    """Open jobs for the feed: every Saudi one, the better remote ones (a few per company), and
    anything you saved. Reposts of the same title at the same place are shown once."""
    out, seen, per_company = [], set(), Counter()
    for r in con.execute("SELECT * FROM jobs WHERE closed IS NULL ORDER BY points DESC, first_seen"):
        j = as_dict(r)
        same = (j["company"].lower(), j["title"].lower(), j["location"].lower())
        if same in seen:
            continue
        if not is_saudi(j) and votes.get(j["uid"], 0) <= 0:
            if bucket(j["points"]) < 1 or per_company[j["company"]] >= REMOTE_PER_COMPANY:
                continue
            per_company[j["company"]] += 1
        seen.add(same)
        out.append(j)
    return out


def sync_feed(feed, shown: list, votes: dict) -> None:
    """Make the feed's 'jobs' events match the shown jobs: add or update those, remove the rest."""
    now, keep_uids = now_utc(), set()
    for j in shown:
        posted, first = parse_time(j["posted"]), parse_time(j["first_seen"])
        ts = posted if posted and posted <= now + timedelta(hours=1) else first
        score = 3 if votes.get(j["uid"], 0) > 0 else bucket(j["points"])
        uid = "jobs:" + j["uid"]
        keep_uids.add(uid)
        feed.execute(
            "INSERT INTO events(uid, source, type, subject, title, detail, url, score, ts, created) "
            "VALUES (?, 'jobs', 'job', ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(uid) DO UPDATE SET subject=excluded.subject, "
            "title=excluded.title, detail=excluded.detail, url=excluded.url, score=excluded.score, ts=excluded.ts",
            (uid, j["company"], j["title"], detail_line(j, now), j["url"], score, iso(ts), iso(now)))
    for r in feed.execute("SELECT uid FROM events WHERE source='jobs'").fetchall():
        if r["uid"] not in keep_uids:
            feed.execute("DELETE FROM events WHERE uid=?", (r["uid"],))
    feed.commit()


def set_state(feed, key: str, value) -> None:
    feed.execute("INSERT INTO state(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                 (key, json.dumps(value, ensure_ascii=False)))
    feed.commit()


def record(feed, status: str, message: str) -> None:
    """Same row format the collector uses, so the feed's Sources list shows the job search too."""
    now = iso(now_utc())
    feed.execute("INSERT INTO runs(source, last_run, status, message, last_ok) VALUES ('jobs', ?, ?, ?, ?) "
                 "ON CONFLICT(source) DO UPDATE SET last_run=excluded.last_run, status=excluded.status, "
                 "message=excluded.message, last_ok=COALESCE(excluded.last_ok, runs.last_ok)",
                 (now, status, message[:300], now if status == "ok" else None))
    feed.commit()


def summary(shown: list, votes: dict) -> dict:
    day_ago = iso(now_utc() - timedelta(days=1))
    return {
        "open": len(shown),
        "saudi": sum(1 for j in shown if is_saudi(j)),
        "companies": len({j["company"] for j in shown}),
        "new_today": sum(1 for j in shown if j["first_seen"] >= day_ago),
        "top": sum(1 for j in shown if bucket(j["points"]) == 3),
        "saved": sum(1 for v in votes.values() if v > 0),
        "hidden": sum(1 for v in votes.values() if v < 0),
        "looking_for": LOOKING_FOR,
        "updated": iso(now_utc()),
    }


# ---- Night-time LLM summaries ------------------------------------------------------------------


def mem_available_gb() -> float:
    try:
        for line in open("/proc/meminfo"):
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) / 1048576
    except OSError:
        pass
    return 0.0


def model_loaded() -> bool:
    try:
        return any(m.get("name") == LLM_MODEL for m in requests.get(f"{OLLAMA_URL}/api/ps", timeout=10).json()
                   .get("models", []))
    except (requests.RequestException, ValueError):
        return False


def summarize(j: dict) -> str:
    ad = j["description"]
    m = FOCUS.search(ad)
    if m and m.start() < len(ad) - 200:
        ad = ad[m.start():]  # skip the "about us" part most ads open with
    prompt = ("Summarize this job ad in one sentence of at most 25 words for a job seeker: what the job is, the "
              "must-have skills, and the years of experience if stated. Reply with the sentence only.\n\n"
              f"Title: {j['title']}\nCompany: {j['company']}\nLocation: {j['location']}\nAd: {ad[:900]}")
    r = requests.post(f"{OLLAMA_URL}/api/generate", timeout=1500, json={
        "model": LLM_MODEL, "prompt": prompt, "stream": False, "keep_alive": "2m",
        "options": {"num_predict": 60, "temperature": 0.2, "num_thread": LLM_THREADS, "num_ctx": 1024}})
    r.raise_for_status()
    lines = [s.strip().strip('"') for s in r.json().get("response", "").splitlines() if s.strip()]
    return short(lines[0], 220) if lines else ""


def llm_notes(con, shown: list) -> int:
    """Summarize the best shown jobs that have no summary yet. Returns how many were done."""
    if datetime.now(TZ).hour not in LLM_HOURS:
        return 0
    rows = [j for j in shown if j["note"] is None and j["note_tries"] < 2 and j["description"]
            and bucket(j["points"]) >= 2][:LLM_PER_RUN]
    if not rows or (not model_loaded() and mem_available_gb() < 2.4):
        return 0  # loading the model needs about 2.3 GB; skip rather than push the laptop into swap
    done = 0
    for j in rows:
        con.execute("UPDATE jobs SET note_tries = note_tries + 1 WHERE uid=?", (j["uid"],))
        con.commit()
        try:
            note = summarize(j)
        except (requests.RequestException, ValueError) as e:
            print(f"LLM summary failed for {j['title']}: {e}", file=sys.stderr)
            break  # Ollama is down or too slow: try again next run
        if note:
            con.execute("UPDATE jobs SET note=? WHERE uid=?", (note, j["uid"]))
            con.commit()
            j["note"] = note
            done += 1
    return done


def run() -> int:
    con, feed = jobs_db(), feed_db()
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
    votes = votes_from(feed)
    saved = auto_save(con, feed, votes)
    rescore(con, votes)
    if fill_details(con):  # ad texts add the skill and "Saudi nationals" points
        rescore(con, votes)
    shown = shown_jobs(con, votes)
    if feed is not None:
        sync_feed(feed, shown, votes)
    notes = llm_notes(con, shown)
    if notes and feed is not None:
        sync_feed(feed, shown, votes)
    s = summary(shown, votes)
    new = sum(1 for j in shown if j["first_seen"] >= now)
    message = f"{s['open']} jobs shown ({s['saudi']} in Saudi Arabia) from {s['companies']} companies, {new} new"
    if saved:
        message += f", {saved} Riyadh AI jobs saved for you"
    if notes:
        message += f", {notes} summarized"
    if failed:
        message += f". {len(failed)} board(s) failed: " + "; ".join(failed)
    status = "error" if boards and len(failed) == len(boards) else "ok"
    if feed is not None:
        set_state(feed, "jobs:summary", s)
        record(feed, status, message)
    print(f"{message} ({time.time() - started:.0f}s)")
    return 0 if status == "ok" else 1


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
