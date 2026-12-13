"""Re-fetch already-crawled matches to link each pick to a player, then fetch
each player's champion mastery and ranked standing.

The first crawl stored draft fields only. This script reads match IDs from
data/raw/ranked.db, fetches them again, and fills new tables in the same file:

  participants   one row per pick: hashed player key + per-game stats
  player_ids     player key -> puuid (needed for the mastery/rank calls)
  mastery        champion mastery per player and champion
  player_rank    ranked solo queue tier, LP, wins and losses per player
  refetch_status which matches have been re-fetched
  player_status  which players have had mastery/rank fetched

Analysis tables only use `player_key`, a salted hash of the puuid. The salt
lives in .env (PLAYER_ID_SALT) so keys stay stable between runs and never
appear in code. Raw puuids are kept only in `player_ids`, for the API calls.

Two phases, which use separate rate limits, so run them side by side:
    python -m collect.player_refetch --platform na1 --patch 16.21 --phase matches
    python -m collect.player_refetch --platform na1 --phase players

Both are resumable: stop with Ctrl+C and run the same command again.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import sys
import time

from collect.riot_crawler import (
    PLATFORM_TO_REGION, ApiKeyError, RiotClient, load_api_key, open_db,
)

REFETCH_SCHEMA = """
CREATE TABLE IF NOT EXISTS refetch_status (
    match_id   TEXT PRIMARY KEY,
    status     TEXT NOT NULL,      -- 'ok' or 'missing'
    fetched_at INTEGER
);
CREATE TABLE IF NOT EXISTS participants (
    match_id           TEXT NOT NULL,
    slot               INTEGER NOT NULL,  -- same slot numbering as picks
    player_key         TEXT NOT NULL,     -- salted hash of the puuid
    team_id            INTEGER,
    position           TEXT,
    champion_id        INTEGER,
    win                INTEGER,
    kills              INTEGER,
    deaths             INTEGER,
    assists            INTEGER,
    gold_earned        INTEGER,
    cs                 INTEGER,           -- lane minions + jungle monsters
    damage_to_champs   INTEGER,
    vision_score       INTEGER,
    kill_participation REAL,
    gold_per_min       REAL,
    damage_per_min     REAL,
    PRIMARY KEY (match_id, slot)
);
CREATE INDEX IF NOT EXISTS idx_participants_player ON participants(player_key);
CREATE TABLE IF NOT EXISTS player_ids (
    player_key TEXT PRIMARY KEY,
    puuid      TEXT NOT NULL,
    platform   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS player_status (
    player_key TEXT PRIMARY KEY,
    status     TEXT NOT NULL,      -- 'ok' or 'missing'
    fetched_at INTEGER
);
CREATE TABLE IF NOT EXISTS mastery (
    player_key      TEXT NOT NULL,
    champion_id     INTEGER NOT NULL,
    champion_level  INTEGER,
    champion_points INTEGER,
    last_play_time  INTEGER,           -- epoch ms
    fetched_at      INTEGER,
    PRIMARY KEY (player_key, champion_id)
);
CREATE TABLE IF NOT EXISTS player_rank (
    player_key TEXT PRIMARY KEY,
    tier       TEXT,                   -- NULL if unranked in solo queue
    division   TEXT,
    lp         INTEGER,
    wins       INTEGER,
    losses     INTEGER,
    fetched_at INTEGER
);
"""


def open_refetch_db(path):
    conn = open_db(path)
    conn.executescript(REFETCH_SCHEMA)
    return conn


def load_salt() -> str:
    salt = os.environ.get("PLAYER_ID_SALT", "").strip()
    if not salt or salt == "your-salt-here":
        sys.exit(
            "PLAYER_ID_SALT is not set. Add a line like this to your .env file\n"
            "(any long random string; keep it the same for every run):\n"
            "  PLAYER_ID_SALT=<output of: python -c \"import secrets; print(secrets.token_hex(16))\">"
        )
    return salt


def player_key(puuid: str, salt: str) -> str:
    return hashlib.sha256(f"{salt}:{puuid}".encode()).hexdigest()[:20]


def parse_participants(data: dict, salt: str) -> list[dict]:
    """Per-player rows from a Match-V5 response. puuid is returned separately."""
    rows = []
    for slot, p in enumerate(data["info"]["participants"]):
        ch = p.get("challenges") or {}
        rows.append({
            "slot": slot,
            "puuid": p["puuid"],
            "player_key": player_key(p["puuid"], salt),
            "team_id": p.get("teamId"),
            "position": p.get("teamPosition") or "",
            "champion_id": p.get("championId"),
            "win": int(bool(p.get("win"))),
            "kills": p.get("kills"),
            "deaths": p.get("deaths"),
            "assists": p.get("assists"),
            "gold_earned": p.get("goldEarned"),
            "cs": (p.get("totalMinionsKilled") or 0) + (p.get("neutralMinionsKilled") or 0),
            "damage_to_champs": p.get("totalDamageDealtToChampions"),
            "vision_score": p.get("visionScore"),
            "kill_participation": ch.get("killParticipation"),
            "gold_per_min": ch.get("goldPerMinute"),
            "damage_per_min": ch.get("damagePerMinute"),
        })
    return rows


PARTICIPANT_COLS = ["slot", "player_key", "team_id", "position", "champion_id", "win",
                    "kills", "deaths", "assists", "gold_earned", "cs", "damage_to_champs",
                    "vision_score", "kill_participation", "gold_per_min", "damage_per_min"]


def save_refetch(conn, match_id: str, platform: str, rows: list[dict] | None, now: int) -> str:
    status = "ok" if rows else "missing"
    with conn:
        if rows:
            placeholders = ",".join("?" * (len(PARTICIPANT_COLS) + 1))
            conn.executemany(
                f"INSERT OR REPLACE INTO participants (match_id, {', '.join(PARTICIPANT_COLS)}) "
                f"VALUES ({placeholders})",
                [(match_id, *[r[c] for c in PARTICIPANT_COLS]) for r in rows],
            )
            conn.executemany(
                "INSERT OR IGNORE INTO player_ids (player_key, puuid, platform) VALUES (?,?,?)",
                [(r["player_key"], r["puuid"], platform) for r in rows],
            )
        conn.execute("INSERT OR REPLACE INTO refetch_status VALUES (?,?,?)", (match_id, status, now))
    return status


def pending_matches(conn, platform: str, patch: str | None) -> list[str]:
    sql = ("SELECT m.match_id FROM matches m LEFT JOIN refetch_status r USING (match_id) "
           "WHERE m.status='ok' AND m.platform=? AND r.match_id IS NULL")
    args = [platform]
    if patch:
        sql += " AND m.patch=?"
        args.append(patch)
    return [row[0] for row in conn.execute(sql + " ORDER BY m.game_creation DESC", args)]


def refetch_matches(client, conn, platform, *, patch, salt, max_matches=None, clock=time.time):
    region = PLATFORM_TO_REGION[platform]
    todo = pending_matches(conn, platform, patch)
    if max_matches:
        todo = todo[:max_matches]
    print(f"{len(todo)} matches left to re-fetch on {platform}" + (f" (patch {patch})" if patch else ""))
    stats = {"ok": 0, "missing": 0}
    started = clock()
    for i, match_id in enumerate(todo, 1):
        data = client.get(region, f"/lol/match/v5/matches/{match_id}")
        rows = parse_participants(data, salt) if data else None
        stats[save_refetch(conn, match_id, platform, rows, int(clock()))] += 1
        if i % 100 == 0:
            rate = i / max(clock() - started, 1) * 3600
            print(f"  {i}/{len(todo)} matches ({rate:.0f}/hour)")
    return stats


def save_player(conn, key: str, mastery: list | None, entries: list | None, now: int,
                with_rank: bool) -> str:
    status = "missing" if mastery is None else "ok"
    with conn:
        if mastery:
            conn.executemany(
                "INSERT OR REPLACE INTO mastery VALUES (?,?,?,?,?,?)",
                [(key, m["championId"], m.get("championLevel"), m.get("championPoints"),
                  m.get("lastPlayTime"), now) for m in mastery],
            )
        if with_rank:
            solo = next((e for e in (entries or []) if e.get("queueType") == "RANKED_SOLO_5x5"), None)
            conn.execute(
                "INSERT OR REPLACE INTO player_rank VALUES (?,?,?,?,?,?,?)",
                (key, solo and solo.get("tier"), solo and solo.get("rank"),
                 solo and solo.get("leaguePoints"), solo and solo.get("wins"),
                 solo and solo.get("losses"), now),
            )
        conn.execute("INSERT OR REPLACE INTO player_status VALUES (?,?,?)", (key, status, now))
    return status


def pending_players(conn, platform: str) -> list[tuple[str, str]]:
    return conn.execute(
        "SELECT i.player_key, i.puuid FROM player_ids i LEFT JOIN player_status s USING (player_key) "
        "WHERE i.platform=? AND s.player_key IS NULL ORDER BY i.rowid", (platform,)).fetchall()


def fetch_players(client, conn, platform, *, with_rank=True, follow=True, poll_seconds=60,
                  max_players=None, clock=time.time, sleep=time.sleep):
    """Fetch mastery (and rank) for players found by the matches phase.

    With follow=True, keeps waiting for new players while the matches phase
    still has matches left on this platform.
    """
    stats = {"ok": 0, "missing": 0}
    started = clock()
    done = 0
    while True:
        todo = pending_players(conn, platform)
        if not todo:
            # keep waiting while the matches phase is still finding new players
            # (or for a grace period at start, in case it hasn't saved anything yet)
            if follow and (_matches_phase_active(conn, platform, clock)
                           or clock() - started < IDLE_SECONDS):
                sleep(poll_seconds)
                continue
            break
        print(f"{len(todo)} players waiting on {platform}")
        for key, puuid in todo:
            mastery = client.get(platform, f"/lol/champion-mastery/v4/champion-masteries/by-puuid/{puuid}")
            entries = client.get(platform, f"/lol/league/v4/entries/by-puuid/{puuid}") if with_rank else None
            stats[save_player(conn, key, mastery, entries, int(clock()), with_rank)] += 1
            done += 1
            if done % 100 == 0:
                rate = done / max(clock() - started, 1) * 3600
                print(f"  {done} players ({rate:.0f}/hour)")
            if max_players and done >= max_players:
                return stats
    return stats


IDLE_SECONDS = 600


def _matches_phase_active(conn, platform, clock, idle_seconds=IDLE_SECONDS) -> bool:
    """True if the matches phase saved something on this platform recently."""
    row = conn.execute(
        "SELECT MAX(r.fetched_at) FROM refetch_status r JOIN matches m USING (match_id) "
        "WHERE m.platform=?", (platform,)).fetchone()
    return bool(row and row[0] and clock() - row[0] < idle_seconds)


def summary(conn) -> str:
    def count(sql):
        return conn.execute(sql).fetchone()[0]
    missing = count("SELECT COUNT(*) FROM refetch_status WHERE status='missing'")
    return (
        f"Re-fetched matches: {count('SELECT COUNT(*) FROM refetch_status')} "
        f"({missing} no longer available)\n"
        f"Players seen: {count('SELECT COUNT(*) FROM player_ids')}, "
        f"mastery/rank fetched: {count('SELECT COUNT(*) FROM player_status')}"
    )


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="Link crawled matches to players; fetch mastery and rank.")
    ap.add_argument("--platform", required=True, choices=sorted(PLATFORM_TO_REGION))
    ap.add_argument("--phase", required=True, choices=["matches", "players"])
    ap.add_argument("--patch", help="matches phase: only re-fetch this patch, e.g. 16.21")
    ap.add_argument("--no-rank", action="store_true", help="players phase: skip the rank call (halves its time)")
    ap.add_argument("--no-follow", action="store_true",
                    help="players phase: stop when caught up instead of waiting for the matches phase")
    ap.add_argument("--max-matches", type=int, help="stop after this many matches (for a test run)")
    ap.add_argument("--max-players", type=int, help="stop after this many players (for a test run)")
    ap.add_argument("--db", default="data/raw/ranked.db")
    args = ap.parse_args(argv)

    api_key = load_api_key()  # also loads .env
    salt = load_salt()
    client = RiotClient(api_key)
    conn = open_refetch_db(args.db)
    try:
        if args.phase == "matches":
            stats = refetch_matches(client, conn, args.platform, patch=args.patch, salt=salt,
                                    max_matches=args.max_matches)
            print(f"Done: {stats['ok']} matches re-fetched, {stats['missing']} no longer available.")
        else:
            stats = fetch_players(client, conn, args.platform, with_rank=not args.no_rank,
                                  follow=not args.no_follow, max_players=args.max_players)
            print(f"Done: {stats['ok']} players fetched, {stats['missing']} not found.")
    except KeyboardInterrupt:
        print("\nStopped. Progress is saved; run the same command to resume.")
    except ApiKeyError as e:
        print(f"\n{e}")
    finally:
        print(summary(conn))
        print(f"API requests this run: {client.request_count}")
        conn.close()


if __name__ == "__main__":
    main()
