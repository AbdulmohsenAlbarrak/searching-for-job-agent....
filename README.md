# Job search agent

Finds job openings in Saudi Arabia, plus remote jobs open to the region, ranks them for you, and puts
them in the **Jobs** tab of the personal feed (`http://SERVER_IP:8080`).

- **Where the jobs come from:** the public job boards that companies use for their own careers pages
  (Greenhouse, Workable, SmartRecruiters, Ashby, Recruitee, BambooHR), for about 25 companies that
  hire in Saudi Arabia: Lucid Motors, Lucidya, Salla, Foodics, Tamara, Almosafer, Lean, Unifonic,
  Thndr, Scale AI and others. It also reads two remote-job boards (Remotive and Remote OK). No
  sign-up or API key is needed.
- **Ranking:** tuned for an AI engineer (computer vision, NLP) early in their career, based in
  Riyadh. Points come from the city (Riyadh first, then the rest of Saudi Arabia, then remote),
  words in the title (AI, machine learning, vision, NLP, LLM, data scientist…), skills in the ad
  (PyTorch, TensorFlow, YOLO, object detection…), and career stage (graduate and junior roles move
  up, senior and director roles move down). Every Saudi job is shown. Remote jobs are shown only
  when they match well, at most 15 per company.
- **Learning:** tap **👍 Save** or **👎 Hide** on a job in the Jobs tab. Saved jobs stay at the top
  and hidden ones disappear. On the next run, title words and companies that are more common in
  your saved jobs than in all jobs move similar jobs up, and the same for hidden jobs moves them
  down.
- **Riyadh AI jobs are saved automatically:** any Riyadh job with an AI engineering title (AI,
  machine learning, vision, NLP, LLM, data scientist…) gets a 👍 once. If you take that 👍 back, it
  stays taken back.
- **Summaries:** between 1 and 6 am the local LLM (`llama3.2:3b` in the `ollama` Docker container)
  writes a one-line summary of each of the best matches. It runs only at night because this laptop's
  CPU produces about one word a second.
- **Where it shows up:** all jobs go in the Jobs tab, with the best matches first. Only top matches
  (and jobs you saved) also appear in the All tab.

## Running

The `job-search.timer` systemd timer runs it every 3 hours, starting 10 minutes after boot.

```bash
./venv/bin/python jobs.py            # one run now
./venv/bin/python jobs.py --top 25   # print the current ranking
journalctl -u job-search.service -n 20
systemctl list-timers job-search.timer
```

## Changing it

The settings are at the top of `jobs.py`:

- `LIKE`, `AVOID`, `LEVEL`: title words and how many points each is worth.
- `SKILLS`: words in the job ad that match your skills.
- `CITY_BONUS`, `SAUDI_BONUS`, `REMOTE_BONUS`: points for location.
- `AUTO_SAVE_RIYADH_AI`: set to `False` to stop the automatic 👍.
- `COMPANIES`: the boards it reads. To add a company, find its careers page. If the address is
  `boards.greenhouse.io/NAME`, `apply.workable.com/NAME`, `jobs.ashbyhq.com/NAME`,
  `jobs.smartrecruiters.com/NAME`, `NAME.recruitee.com` or `NAME.bamboohr.com`, add
  `("greenhouse", "NAME", "Company")` (or the matching board type).

## Files

| File | What it is |
|---|---|
| `jobs.py` | The agent |
| `jobs.db` | Every job seen, with its points and summary. It can be deleted, and the next run rebuilds it. |
| `job-search.service`, `job-search.timer` | Copies of the systemd units in `/etc/systemd/system/` |
| `~/personal-feed/feed.db` | The feed: jobs are events with source `jobs`, and your 👍/👎 are in the `job_votes` table |

The Jobs tab is in `~/personal-feed/web.py`. Installing a newer personal-feed version replaces that
file, so the tab would need to be added again.

## Jooble

The Jooble key in `.env` is not used. It only returns US jobs: searches for Riyadh or Saudi Arabia
come back empty.
