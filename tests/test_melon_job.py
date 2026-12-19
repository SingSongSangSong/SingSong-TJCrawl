from datetime import date

import pytest

import crawl
from tests.test_melon_fetch import Fake, read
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
    s = crawl.run_melon_job(conn, http, TODAY)
    assert (s["searched"], s["retried"]) == (2, 2)  # 처음 검색 둘 + 제목만 검색 둘
    s = crawl.run_melon_job(conn, http, TODAY)
    assert (s["searched"], s["retried"]) == (0, 0)
    assert http.count(crawl.MELON_SEARCH_URL) == 4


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


def raw(conn):
    return {r[0]: r[1:] for r in conn.execute(
        "select song_info_id, melon_song_id, genre, year, lyrics from raw_song_info")}


def meta(conn):
    return {r[0]: r[1:] for r in conn.execute("select song_info_id, genre, year from song_info")}


def test_found_song_gets_genre_year_and_raw_lyrics(conn):
    seed(conn)
    s = crawl.run_melon_job(conn, Fake(searches={"가시 버즈": "search"}), TODAY)
    assert s["meta"] == 2 and s["details"] == 1
    assert meta(conn)[1] == meta(conn)[2] == ("록/메탈, 발라드", 2003) and meta(conn)[3] == (None, None)
    assert raw(conn)[1] == ("732519", "록/메탈, 발라드", "2003.05.24", "가짜 첫 줄\n가짜 둘째 줄") and 3 not in raw(conn)


def test_existing_genre_year_and_raw_row_are_kept(conn):
    table(conn)
    add(conn, 1, "가시", "버즈")
    conn.execute("update song_info set genre = '옛장르', year = 1999 where song_info_id = 1")
    conn.execute("insert into raw_song_info (song_number, song_name, artist_name, lyrics, song_info_id) values (1, '가시', '버즈', '옛가사', 1)")
    crawl.run_melon_job(conn, Fake(searches={"가시 버즈": "search"}), TODAY)
    assert meta(conn)[1] == ("옛장르", 1999)
    assert conn.execute("select count(*), max(lyrics) from raw_song_info").fetchone() == (1, "옛가사")


def test_limit_counts_all_melon_requests(conn):
    seed(conn)  # 가시 묶음(찾음 → 검색 + 곡 쪽), 없는곡 묶음(못 찾음)
    http = Fake(searches={"가시 버즈": "search"})
    s = crawl.run_melon_job(conn, http, TODAY, limit=3)
    assert len(http.calls) == 2 and s["searched"] == 1  # 남은 한도 1 → 다음 검색은 안 한다
    http = Fake()
    crawl.run_melon_job(conn, http, TODAY, limit=3)
    assert http.count(crawl.MELON_SEARCH_URL) == 2  # 이제 한도 3 안에서 없는곡 검색 + 제목만 검색


def test_rematch_song_page_requests_respect_limit(conn):
    table(conn)
    for i, (t, sid) in enumerate([("가시", "732519"), ("다른곡", "111")], 1):
        conn.execute("insert into melon_search (search_key, found, rows) values (%s, false, %s)",
                     (f"{t}\t버즈", f'[["{sid}","{t}","버즈","1"]]'))
        add(conn, i, t, "버즈")
    http = Fake()
    s = crawl.run_melon_job(conn, http, TODAY, limit=1)
    assert len(http.calls) <= 1 and s["details"] == 1 and s["rematched"] == 1
    assert crawl.run_melon_job(conn, Fake(), TODAY, limit=1)["rematched"] == 1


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
    assert crawl.run_melon_job(conn, http, crawl.datetime.now(crawl.KST).date())["searched"] == 2


def test_thirty_empty_searches_in_a_row_stop(conn):
    table(conn)
    for i in range(35):
        add(conn, i + 1, f"곡{i}", "가수")
    with pytest.raises(crawl.CrawlError):
        crawl.run_melon_job(conn, Fake(), TODAY)
    assert len(stored(conn)) >= 29


def test_thirty_real_misses_go_on_when_known_song_is_found(conn):
    table(conn)
    for i in range(35):
        add(conn, i + 1, f"곡{i}", "가수")
    http = Fake(searches={crawl.MELON_CANARY_Q: "search"})
    s = crawl.run_melon_job(conn, http, TODAY)
    st = stored(conn)  # 메들리처럼 멜론에 정말 없는 곡이 이어져도 멈추지 않고 끝까지 돈다
    assert all(f"곡{i}\t가수" in st for i in range(35)) and s["searched"] == 35 and s["checked"] >= 1
    assert [p["q"] for u, p in http.calls].count(crawl.MELON_CANARY_Q) == s["checked"]


def test_crawl_error_group_is_recorded_and_skipped_next_run(conn):
    seed(conn)
    http = Fake(searches={"가시 버즈": "<html>점검 중</html>", "없는곡 버즈": "search"})
    with pytest.raises(crawl.CrawlError):
        crawl.run_melon_job(conn, http, TODAY)
    conn.rollback()
    assert stored(conn)["가시\t버즈"][0] is False and stored(conn)["가시\t버즈"][4] == []
    http2 = Fake()
    crawl.run_melon_job(conn, http2, TODAY)
    qs = [p["q"] for u, p in http2.calls if u == crawl.MELON_SEARCH_URL]
    assert qs[0] == "없는곡 버즈" and "가시 버즈" not in qs  # 실패로 적힌 묶음은 같은 검색을 다시 하지 않는다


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
    assert crawl.main(["melon"]) == 0 and seen["limit"] == 450


def test_matched_song_without_raw_row_gets_detail_only(conn):
    table(conn)
    add(conn, 1, "가시", "버즈", song_id="732519")
    add(conn, 2, "가시 (MR)", "버즈", song_id="732519")
    http = Fake()
    crawl.run_melon_job(conn, http, TODAY)
    assert http.count(crawl.MELON_DETAIL_URL) == 1 and http.count(crawl.MELON_SEARCH_URL) == 0
    assert set(raw(conn)) == {1, 2} and meta(conn)[1] == ("록/메탈, 발라드", 2003)
    assert crawl.run_melon_job(conn, http, TODAY)["details"] == 0


def test_detail_only_runs_before_searches_and_counts_toward_limit(conn):
    table(conn)
    add(conn, 1, "가시", "버즈", song_id="732519")
    add(conn, 2, "없는곡", "버즈")
    http = Fake()
    crawl.run_melon_job(conn, http, TODAY, limit=2)
    assert [u for u, _ in http.calls] == [crawl.MELON_DETAIL_URL]  # 남은 한도 1 → 검색 안 함


class Broken(Fake):
    """songId가 bad에 들어 있으면 곡 쪽이 아닌 HTML을 돌려준다."""

    def __init__(self, bad):
        super().__init__()
        self.bad = bad

    def request(self, method, url, params=None, **kw):
        if params.get("songId") in self.bad:
            self.calls.append((url, params))
            return "<html>점검 중</html>"
        return super().request(method, url, params, **kw)


def test_detail_only_crawl_error_is_recorded_and_skipped(conn):
    table(conn)
    add(conn, 1, "가시", "버즈", song_id="732519")
    s = crawl.run_melon_job(conn, Broken({"732519"}), TODAY)
    assert s["detail_failed"] == 1
    conn.rollback()
    assert raw(conn)[1] == ("732519", None, None, None)
    http = Fake()
    crawl.run_melon_job(conn, http, TODAY)
    assert http.count(crawl.MELON_DETAIL_URL) == 0


def test_detail_only_five_failures_in_a_row_stop_the_job(conn):
    table(conn)
    ids = [str(100 + i) for i in range(5)]
    for i, sid in enumerate(ids, 1):
        add(conn, i, f"곡{i}", "버즈", song_id=sid)
    with pytest.raises(crawl.CrawlError):
        crawl.run_melon_job(conn, Broken(set(ids)), TODAY)
    conn.rollback()
    assert len(raw(conn)) == 5 and all(v[1:] == (None, None, None) for v in raw(conn).values())


def test_detail_only_one_failure_does_not_stop_next_song(conn):
    table(conn)
    add(conn, 1, "곡1", "버즈", song_id="100")
    add(conn, 2, "가시", "버즈", song_id="732519")
    s = crawl.run_melon_job(conn, Broken({"100"}), TODAY)
    assert s["detail_failed"] == 1 and s["meta"] == 1
    assert raw(conn)[1] == ("100", None, None, None) and meta(conn)[2] == ("록/메탈, 발라드", 2003)


def test_detail_only_block_is_recorded_and_same_day_run_sends_nothing(conn):
    table(conn)
    add(conn, 1, "가시", "버즈", song_id="732519")
    with pytest.raises(crawl.Blocked):
        crawl.run_melon_job(conn, BlockedHttp(), TODAY)
    conn.rollback()
    assert stored(conn)[crawl.MELON_BLOCK_KEY][0] is False and raw(conn) == {}
    http = Fake()
    crawl.run_melon_job(conn, http, crawl.datetime.now(crawl.KST).date())
    assert http.calls == []


def test_detail_only_failed_requests_count_toward_limit(conn):
    table(conn)
    ids = ["100", "732519"] * 3  # 실패·성공이 번갈아
    for i, sid in enumerate(ids, 1):
        add(conn, i, f"곡{i}", "버즈", song_id=f"{sid}{i}" if sid == "100" else sid)
    # 같은 melon_song_id는 한 묶음이라 곡 id를 서로 다르게 만든다
    conn.execute("update song_info set melon_song_id = '732519' || song_info_id where melon_song_id = '732519'")
    http = Broken({f"100{i}" for i in range(1, 7)})
    crawl.run_melon_job(conn, http, TODAY, limit=4)
    assert len(http.calls) <= 4


def test_learned_alias_rematches_stored_rows_without_search(conn):
    table(conn)
    for i in range(3):
        conn.execute("insert into melon_search (search_key, found, rows) values (%s, false, %s)",
                     (f"곡{i}\tiu", f'[["{700 + i}","곡{i}","아이유","9"]]'))
        add(conn, i + 1, f"곡{i}", "IU")
    http = Fake()
    s = crawl.run_melon_job(conn, http, TODAY)
    assert http.count(crawl.MELON_SEARCH_URL) == 0 and s["rematched"] == 3
    assert [songs(conn)[i][0] for i in (1, 2, 3)] == ["700", "701", "702"]


def test_missed_group_gets_one_title_only_search(conn):
    table(conn)
    conn.execute("insert into melon_search (search_key, found, rows) values ('가시\tbuzz', false, '[]')")
    add(conn, 1, "가시", "Buzz(버즈)")
    http = Fake(searches={"가시": "search"})
    s = crawl.run_melon_job(conn, http, TODAY)
    assert http.calls[0] == (crawl.MELON_SEARCH_URL, {"q": "가시"}) and s["retried"] == 1 and s["searched"] == 0
    assert songs(conn)[1][0] == "732519"
    assert stored(conn)["가시\tbuzz\tt"][:2] == (True, "732519")
    assert crawl.run_melon_job(conn, Fake(), TODAY)["retried"] == 0


def test_title_only_searches_come_after_first_pass(conn):
    seed(conn)
    http = Fake()
    crawl.run_melon_job(conn, http, TODAY)
    assert [p["q"] for u, p in http.calls if u == crawl.MELON_SEARCH_URL] == ["가시 버즈", "없는곡 버즈", "가시", "없는곡"]



class Gone(Fake):
    """songId가 gone에 들어 있으면 멜론이 지운 곡 쪽을 돌려준다."""

    def __init__(self, gone, **kw):
        super().__init__(**kw)
        self.gone = gone

    def request(self, method, url, params=None, **kw):
        if url == crawl.MELON_DETAIL_URL and params.get("songId") in self.gone:
            self.calls.append((url, params))
            return read("melon_gone.html")
        return super().request(method, url, params, **kw)


def test_rematch_to_deleted_song_is_skipped_and_job_goes_on(conn):
    table(conn)
    conn.execute("insert into melon_search (search_key, found, rows) values "
                 "('가시\t버즈', false, '[[\"999\",\"가시\",\"버즈\",\"1\"],[\"5\",\"다른곡\",\"남\",\"2\"]]'), "
                 "('사랑\t버즈', false, '[[\"732519\",\"사랑\",\"버즈\",\"300646\"]]')")
    add(conn, 1, "가시", "버즈")
    add(conn, 2, "사랑", "버즈")
    s = crawl.run_melon_job(conn, Gone({"999"}), TODAY)  # 전에는 여기서 CrawlError로 하루 실행이 멈췄다
    assert s["gone"] == 1 and s["rematched"] == 2
    assert stored(conn)["가시\t버즈"][0] is False
    assert stored(conn)["가시\t버즈"][4] == [["5", "다른곡", "남", "2"]]  # 지운 곡은 후보에서 뺀다
    assert songs(conn)[1][0] is None and songs(conn)[2][0] == "732519"
    http = Gone({"999"})
    crawl.run_melon_job(conn, http, TODAY)
    assert {"songId": "999"} not in [p for u, p in http.calls if u == crawl.MELON_DETAIL_URL]


def test_search_hit_on_deleted_song_counts_as_not_found(conn):
    seed(conn)
    s = crawl.run_melon_job(conn, Gone({"732519"}, searches={"가시 버즈": "search"}), TODAY)
    assert s["gone"] == 1 and s["found"] == 0
    assert stored(conn)["가시\t버즈"][0] is False
    assert all(r[0] != "732519" for r in stored(conn)["가시\t버즈"][4])
    assert songs(conn)[1][0] is None


def test_detail_only_deleted_songs_do_not_stop_the_job(conn):
    table(conn)
    ids = [str(100 + i) for i in range(5)]
    for i, sid in enumerate(ids, 1):
        add(conn, i, f"곡{i}", "버즈", song_id=sid)
    s = crawl.run_melon_job(conn, Gone(set(ids)), TODAY)  # 깨진 쪽 5곡이면 멈추지만 지운 곡은 아니다
    assert s["detail_failed"] == 5 and s["gone"] == 5
