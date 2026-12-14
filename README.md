# CompSense

**Learning team composition identity in League of Legends with machine learning.**

Most draft tools rate a team by adding up champion win rates and lane matchups. This project takes a different angle: it tries to learn whether a team composition is *coherent*, meaning whether the five champions look like they were drafted to work together, and then tests whether coherence actually relates to winning.

For example, Kalista + Renata is a well-known bot lane pairing and should score as coherent. A Vayne top in an otherwise full-engage, tank-heavy comp should stand out as the pick that doesn't fit.

The project grew out of my data mining coursework. It applies ideas from those classes (co-occurrence analysis, clustering, and representation learning) to a domain I know well as a player.

> Status: early research. This is a personal portfolio project, not a public product.

## Approach

1. **Coherence model (self-supervised).** Champions are represented as learned embeddings. The model is trained on a "fill in the blank" task: hide one champion from a real team and predict it from the other four plus the hidden role. No hand labels are needed; every real team is its own training example. At inference time, each champion's predicted probability (adjusted for overall popularity) measures how well it fits the team, and the team average gives a coherence score.
2. **Comp archetypes.** Team embeddings are clustered into interpretable identities (engage, poke, protect-the-carry, split push, etc.).
3. **Solo queue vs. pro.** The model is pretrained on high-elo ranked games and fine-tuned on professional games, then used to compare where pro and solo queue ideas of "coherent" disagree.
4. **Matchup model.** A win-probability model compares two drafts using both teams' embeddings, coherence scores, and lane matchup features, and is evaluated against simple win-rate baselines.

## Data

| Source | Used for | Notes |
|---|---|---|
| Riot Games API (League-V4, Match-V5) | Ranked solo queue matches, Master+ | Only draft-level fields are stored: champions, roles, patch, outcome. Collected offline and rate-limited to personal-key limits. |
| Oracle's Elixir | Professional match data | Downloadable CSVs. |
| Leaguepedia (Cargo API) | Pro draft order, gaps in other data | CC-BY-SA, attributed where used. |
| Data Dragon | Champion metadata (names, IDs, class tags) | Updated per patch. |

No API calls are made by any public-facing component. Any demo will use trained models and precomputed data only.

## Evaluation

- **Coherence model:** top-k accuracy at predicting the hidden champion on held-out games; a hand-made test set of known good and bad combinations; correlation between coherence and win rate.
- **Matchup model:** log loss and calibration, compared against a champion-win-rate baseline. Draft alone is expected to explain only a small part of match outcomes, and results will be reported honestly with that in mind.

## Roadmap

- [ ] Explore pro data from Oracle's Elixir (games per patch, champion pair counts)
- [ ] PMI co-occurrence baseline for champion synergy
- [x] Solo queue crawler (Riot API, Master+, current patch)
- [ ] Collect ~100k ranked matches
- [ ] Coherence model v1: averaged embeddings + linear layer + softmax
- [ ] Popularity-adjusted coherence scores and sanity checks on known combos
- [ ] Archetype clustering of team embeddings
- [ ] Fine-tune on pro games; analyze pro vs. solo queue differences
- [ ] Matchup / win-probability model with ablations
- [ ] Demo app (offline, precomputed)
- [ ] Write-up

## Setup

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env             # then put your Riot API key in .env
```

API keys are read from the local `.env` file, which is git-ignored and never committed.

## Collecting ranked data

```bash
python -m collect.riot_crawler --check                     # test the key
python -m collect.riot_crawler --platform na1 --days 14    # start crawling
```

The crawler pulls Master, Grandmaster, and Challenger players, collects their recent ranked solo queue match IDs, and fetches each match once. It stores only draft-level fields (champions, positions, bans, patch, duration, winner) in `data/raw/ranked.db`. Remakes are skipped.

- **Resumable:** stop with Ctrl+C at any time; running the same command picks up where it left off.
- **Rate limited** to personal-key limits (about 2,500–3,000 matches per hour per region).
- **Useful options:** `--patch 15.21` keeps one patch only, `--max-matches 500` for a short test run, `--platform euw1` to crawl another region (regions can run in parallel in separate terminals).

Run the tests with `pytest`.

### Notes from the first crawl (October 2026)

- 4 regions (`kr`, `euw1`, `na1`, `vn2`) with `--days 42` ran for about 24 hours and collected 155k+ usable matches. That's more than needed.
- Patch coverage: 16.21 ≈ 76k, 16.20 ≈ 68k, 16.19 ≈ 11k, 16.18 ≈ 0.3k. The oldest patches barely filled in because players' most recent games come first.
- **Next time:** aim for the last 3 patches only (about `--days 28`), and cap each region with `--max-matches 30000` so the crawl finishes overnight.
- Long runs hit occasional dropped connections; the crawler now retries these automatically.

## Linking matches to players

The first crawl stored draft fields only. `collect/player_refetch.py` fetches those matches again to link each pick to a player, then gets each player's champion mastery and solo queue rank. Results go into new tables in `data/raw/ranked.db` (`participants`, `mastery`, `player_rank`, plus bookkeeping tables).

Players are identified in analysis tables by `player_key`, a salted hash of their Riot ID (puuid). Raw puuids are kept only in the local `player_ids` table, because the mastery and rank calls need them. Like the rest of `data/raw/`, none of this is committed.

One-time setup: add a salt to `.env` (any long random string; keep it the same for every run, or keys won't match across runs):

```bash
python -c "import secrets; print('PLAYER_ID_SALT=' + secrets.token_hex(16))" >> .env
```

Each region runs as two processes with separate rate limits, so start both, in two terminals:

```bash
python -m collect.player_refetch --platform na1 --patch 16.21 --phase matches
python -m collect.player_refetch --platform na1 --phase players
```

The players process keeps picking up new players while the matches process runs, and stops about 10 minutes after the matches process finishes. Repeat for `kr`, `euw1` and `vn2` (8 terminals for all four regions).

- **Resumable:** Ctrl+C at any time; the same command continues where it stopped.
- **Time:** about 7 hours per region for the 16.21 matches (16–21k each). The players process makes 2 calls per player (~1,400 players/hour); `--no-rank` halves that.
- **Test run first:** add `--max-matches 50` (matches) or `--max-players 20` (players).

## Notebooks

| Notebook | Status | What it covers |
|---|---|---|
| [`01_eda.ipynb`](notebooks/01_eda.ipynb) | Frozen (Dec 2026) | EDA of the first crawl: data quality, regions and patches, champions, roles, synergy, draft-only baselines. Kept for reference and not updated; later notebooks build on it instead of repeating it. |
| [`02_refetch_data_check.ipynb`](notebooks/02_refetch_data_check.ipynb) | Current | Checks that `ranked.db` is intact after the player re-fetch and that the new tables are complete and consistent with the original picks. |

## Disclaimer

CompSense isn't endorsed by Riot Games and doesn't reflect the views or opinions of Riot Games or anyone officially involved in producing or managing Riot Games properties. Riot Games and all associated properties are trademarks or registered trademarks of Riot Games, Inc.
