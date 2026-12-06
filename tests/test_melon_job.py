from datetime import date

import pytest

import crawl
from tests.test_melon_fetch import Fake
from tests.test_melon_load import add

TODAY = date(2026, 12, 6)


def table(conn):
    conn.execute(crawl.MELON_SEARCH_DDL.replace("CREATE TABLE IF NOT EXISTS", "CREATE TEMP TABLE", 1))


def songs(conn):
    return {r[0]: r[1:] for r in conn.execute("select song_info_id, melon_song_id, album from song_info")}


def stored(conn):
    return {r[0]: r[1:] for r in conn.execute(
        "select search_key, found, melon_song_id, album_id, image, rows from melon_search")}


def seed(conn):
    table(conn)
    for row in [(1, "가시", "버즈"), (2, "가시 (MR)", "버즈"), (3, "없는곡", "버즈")]:
        add(conn, *row)
    conn.commit()


def test_found_group_updates_songs_and_records_in_one_commit(conn):
    seed(conn)
    http = Fake(searches={"가시 버즈": "search"})
    s = crawl.run_melon_job(conn, http, TODAY)
    assert (s["searched"], s["found"], s["not_found"], s["details"], s["updated"]) == (2, 1, 1, 1, 2)
    d = songs(conn)
    assert d[1][0] == d[2][0] == "732519" and d[1][1] and d[2][1] and d[3] == (None, None)
    r = stored(conn)
    assert r["가시\t버즈"][:2] == (True, "732519") and r["가시\t버즈"][2] == "300646" and r["가시\t버즈"][3]
    assert r["없는곡\t버즈"][0] is False and r["없는곡\t버즈"][4] == []


def test_song_update_rolls_back_when_record_write_fails(conn):
    seed(conn)

    class Wrap:
        def __init__(self, c):
            self.c = c

        def __getattr__(self, name):
            return getattr(self.c, name)

        def execute(self, sql, *a, **kw):
            if "INSERT INTO melon_search" in sql:
                raise RuntimeError("boom")
            return self.c.execute(sql, *a, **kw)

    with pytest.raises(RuntimeError):
        crawl.run_melon_job(Wrap(conn), Fake(searches={"가시 버즈": "search"}), TODAY)
    conn.rollback()
    assert songs(conn)[1] == (None, None) and songs(conn)[2] == (None, None)


def test_not_found_group_is_not_searched_again(conn):
    seed(conn)
    http = Fake()
    assert crawl.run_melon_job(conn, http, TODAY)["searched"] == 2
    assert crawl.run_melon_job(conn, http, TODAY)["searched"] == 0
    assert http.count(crawl.MELON_SEARCH_URL) == 2


def test_stored_found_group_fills_new_song_without_request(conn):
    table(conn)
    conn.execute("insert into melon_search (search_key, found, melon_song_id, album_id, image, rows) values "
                 "('가시\t버즈', true, '732519', '1', 'U', '[[\"732519\",\"가시\",\"버즈\",\"1\"]]')")
    add(conn, 7, "가시", "버즈")
    http = Fake()
    s = crawl.run_melon_job(conn, http, TODAY)
    assert http.calls == [] and songs(conn)[7] == ("732519", "U") and s["stored"] == 1


def test_rematch_stored_rows_without_search(conn):
    table(conn)
    conn.execute("insert into melon_search (search_key, found, rows) values "
                 "('가시\t버즈', false, '[[\"732519\",\"가시\",\"버즈\",\"300646\"]]')")
    add(conn, 1, "가시", "버즈")
    http = Fake()
    s = crawl.run_melon_job(conn, http, TODAY)
    assert http.count(crawl.MELON_SEARCH_URL) == 0 and s["rematched"] == 1 and s["searched"] == 0 and s["not_found"] == 0
    assert songs(conn)[1][0] == "732519"
    assert stored(conn)["가시\t버즈"][:2] == (True, "732519")


def test_limit_counts_searches(conn):
    table(conn)
    for i in range(5):
        add(conn, i + 1, f"곡{i}", "가수")
    http = Fake()
    assert crawl.run_melon_job(conn, http, TODAY, limit=2)["searched"] == 2
    assert http.count(crawl.MELON_SEARCH_URL) == 2


def test_never_overwrites_existing_album(conn):
    table(conn)
    add(conn, 1, "가시", "버즈", album="old.jpg")
    crawl.run_melon_job(conn, Fake(searches={"가시 버즈": "search"}), TODAY)
    assert songs(conn)[1] == ("732519", "old.jpg")


class BlockedHttp(Fake):
    def request(self, *a, **kw):
        self.calls.append(a)
        raise crawl.Blocked("406")


def test_block_is_recorded_and_same_day_run_sends_nothing(conn):
    seed(conn)
    with pytest.raises(crawl.Blocked):
        crawl.run_melon_job(conn, BlockedHttp(), TODAY)
    conn.rollback()  # 막힘 줄이 커밋됐는지 확인
    assert stored(conn)[crawl.MELON_BLOCK_KEY][0] is False
    assert songs(conn)[1] == (None, None)
    http = Fake(searches={"가시 버즈": "search"})
    s = crawl.run_melon_job(conn, http, crawl.datetime.now(crawl.KST).date())
    assert http.calls == [] and set(s.values()) == {0}


def test_yesterdays_block_does_not_stop_today(conn):
    seed(conn)
    conn.execute("insert into melon_search (search_key, found, searched_at) values (%s, false, now() - interval '1 day')",
                 (crawl.MELON_BLOCK_KEY,))
    http = Fake()
    crawl.run_melon_job(conn, http, crawl.datetime.now(crawl.KST).date())
    assert http.count(crawl.MELON_SEARCH_URL) == 2


def test_thirty_empty_searches_in_a_row_stop(conn):
    table(conn)
    for i in range(35):
        add(conn, i + 1, f"곡{i}", "가수")
    with pytest.raises(crawl.CrawlError):
        crawl.run_melon_job(conn, Fake(), TODAY)
    assert len(stored(conn)) >= 29


def test_crawl_error_group_is_recorded_and_skipped_next_run(conn):
    seed(conn)
    http = Fake(searches={"가시 버즈": "<html>점검 중</html>", "없는곡 버즈": "search"})
    with pytest.raises(crawl.CrawlError):
        crawl.run_melon_job(conn, http, TODAY)
    conn.rollback()
    assert stored(conn)["가시\t버즈"][0] is False and stored(conn)["가시\t버즈"][4] == []
    http2 = Fake()
    crawl.run_melon_job(conn, http2, TODAY)
    assert [p["q"] for u, p in http2.calls if u == crawl.MELON_SEARCH_URL] == ["없는곡 버즈"]


def test_ensure_melon_search_is_idempotent(conn):
    try:
        crawl.ensure_melon_search(conn)
        crawl.ensure_melon_search(conn)
    finally:
        conn.execute("drop table if exists melon_search")
        conn.commit()


def test_cli_melon_parses_limit(monkeypatch):
    seen = {}
    monkeypatch.setattr(crawl, "connect", lambda: __import__("contextlib").nullcontext("C"))
    monkeypatch.setattr(crawl, "ensure_melon_search", lambda c: seen.update(ensured=c))
    monkeypatch.setattr(crawl, "run_melon_job",
                        lambda c, http, today, limit: seen.update(today=today, limit=limit, http=http))
    assert crawl.main(["melon", "--limit", "5"]) == 0
    http = seen.pop("http")
    assert (http.pause, http.retry_waits, http.follow_redirects) == (6, (30,), True)
    assert seen == {"ensured": "C", "today": crawl.datetime.now(crawl.KST).date(), "limit": 5}
    assert crawl.main(["melon"]) == 0 and seen["limit"] == 250
