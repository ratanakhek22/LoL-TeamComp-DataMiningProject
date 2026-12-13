"""Tests for the player re-fetch using a fake Riot API (no network, no key needed)."""

from collect.player_refetch import (
    fetch_players, open_refetch_db, parse_participants, player_key, refetch_matches,
)
from collect.riot_crawler import save_match, parse_match
from test_riot_crawler import FakeClock, FakeResponse, client_for, make_match

SALT = "test-salt"


class RefetchSession:
    """Serves matches, mastery and league entries; records every request."""

    def __init__(self, matches, unknown_players=()):
        self.matches, self.unknown = matches, set(unknown_players)
        self.calls = []

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append(url)
        if "/champion-mastery/" in url:
            puuid = url.rsplit("/", 1)[1]
            if puuid in self.unknown:
                return FakeResponse(404)
            return FakeResponse(200, [{"championId": 7, "championLevel": 12,
                                       "championPoints": 250000, "lastPlayTime": 5}])
        if "/league/v4/entries/by-puuid/" in url:
            return FakeResponse(200, [
                {"queueType": "RANKED_FLEX_SR", "tier": "GOLD", "rank": "I", "leaguePoints": 1,
                 "wins": 1, "losses": 1},
                {"queueType": "RANKED_SOLO_5x5", "tier": "MASTER", "rank": "I", "leaguePoints": 312,
                 "wins": 140, "losses": 120},
            ])
        match_id = url.rsplit("/", 1)[1]
        if match_id in self.matches:
            return FakeResponse(200, self.matches[match_id])
        return FakeResponse(404)


def seeded_db(tmp_path, match_ids, version="16.21.1.1"):
    conn = open_refetch_db(tmp_path / "t.db")
    matches = {}
    for mid in match_ids:
        matches[mid] = make_match(mid, version=version)
        save_match(conn, mid, "na1", parse_match(matches[mid]), None)
    return conn, matches


def test_player_key_is_stable_salted_and_not_the_puuid():
    assert player_key("abc", SALT) == player_key("abc", SALT)
    assert player_key("abc", SALT) != player_key("abc", "other-salt")
    assert "abc" not in player_key("abc", SALT)


def test_parse_participants_reads_stats():
    match = make_match("NA1_1")
    p = match["info"]["participants"][0]
    p.update({"kills": 5, "deaths": 2, "assists": 9, "totalMinionsKilled": 200,
              "neutralMinionsKilled": 12, "challenges": {"goldPerMinute": 410.5}})
    rows = parse_participants(match, SALT)
    assert len(rows) == 10
    assert rows[0]["cs"] == 212
    assert rows[0]["gold_per_min"] == 410.5
    assert rows[0]["player_key"] == player_key("secret-0", SALT)
    assert rows[4]["position"] == "UTILITY"


def test_refetch_matches_links_picks_and_resumes(tmp_path):
    clock = FakeClock()
    conn, matches = seeded_db(tmp_path, ["NA1_1", "NA1_2", "NA1_3"])
    del matches["NA1_3"]  # no longer available from the API
    session = RefetchSession(matches)

    refetch_matches(client_for(session, clock), conn, "na1", patch="16.21", salt=SALT,
                    max_matches=1, clock=clock)
    stats = refetch_matches(client_for(session, clock), conn, "na1", patch="16.21", salt=SALT,
                            clock=clock)
    assert stats == {"ok": 1, "missing": 1}
    assert len(session.calls) == 3  # each match fetched once across both runs
    assert conn.execute("SELECT COUNT(*) FROM participants").fetchone()[0] == 20
    # make_match reuses the same 10 puuids, so 10 distinct players
    assert conn.execute("SELECT COUNT(*) FROM player_ids").fetchone()[0] == 10
    # analysis table holds no raw puuids
    assert not conn.execute("SELECT 1 FROM participants WHERE player_key LIKE 'secret%'").fetchone()
    # participant slots line up with picks
    joined = conn.execute(
        "SELECT COUNT(*) FROM participants pa JOIN picks pi USING (match_id, slot) "
        "WHERE pa.champion_id = pi.champion_id").fetchone()[0]
    assert joined == 20


def test_refetch_respects_patch_filter(tmp_path):
    clock = FakeClock()
    conn, matches = seeded_db(tmp_path, ["NA1_1"], version="16.20.1.1")
    stats = refetch_matches(client_for(RefetchSession(matches), clock), conn, "na1",
                            patch="16.21", salt=SALT, clock=clock)
    assert stats == {"ok": 0, "missing": 0}


def test_fetch_players_saves_mastery_and_solo_rank(tmp_path):
    clock = FakeClock()
    conn, matches = seeded_db(tmp_path, ["NA1_1"])
    session = RefetchSession(matches, unknown_players={"secret-3"})
    refetch_matches(client_for(session, clock), conn, "na1", patch=None, salt=SALT, clock=clock)

    stats = fetch_players(client_for(session, clock), conn, "na1", follow=False, clock=clock)
    assert stats == {"ok": 9, "missing": 1}
    key = player_key("secret-0", SALT)
    assert conn.execute("SELECT champion_points FROM mastery WHERE player_key=?", (key,)).fetchone()[0] == 250000
    assert conn.execute("SELECT tier, lp FROM player_rank WHERE player_key=?", (key,)).fetchone() == ("MASTER", 312)

    # a second run has nothing left to do
    calls = len(session.calls)
    assert fetch_players(client_for(session, clock), conn, "na1", follow=False, clock=clock) == {"ok": 0, "missing": 0}
    assert len(session.calls) == calls


def test_fetch_players_waits_for_matches_phase(tmp_path):
    clock = FakeClock()
    conn, matches = seeded_db(tmp_path, ["NA1_1"])
    session = RefetchSession(matches)

    # the players phase starts first, finds nothing, waits; the "matches phase" runs meanwhile
    def sleep_and_refetch(seconds):
        clock.sleep(seconds)
        if not conn.execute("SELECT 1 FROM refetch_status").fetchone():
            refetch_matches(client_for(session, clock), conn, "na1", patch=None, salt=SALT, clock=clock)

    stats = fetch_players(client_for(session, clock), conn, "na1", with_rank=False,
                          clock=clock, sleep=sleep_and_refetch)
    assert stats == {"ok": 10, "missing": 0}
    assert conn.execute("SELECT COUNT(*) FROM player_rank").fetchone()[0] == 0
