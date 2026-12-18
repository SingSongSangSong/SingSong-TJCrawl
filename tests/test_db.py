from datetime import date, datetime

import pytest

import crawl

D2000 = datetime(2000, 1, 1, tzinfo=crawl.KST)


def rows(conn, cols):
    return conn.execute(f"select {cols} from song_info order by song_number, song_info_id").fetchall()


def test_insert_writes_expected_columns(conn):
    song = crawl.Song(62485, '사랑', '임재범', is_mr=True, country='KOR', published=date(2011, 6, 1))
    assert crawl.insert_songs(conn, [song]) == 1
    cols = ("song_number, song_name, artist_name, is_mr, is_live, country, "
            "song_name_chosung, artist_name_chosung, created_at, tj_score")
    assert rows(conn, cols) == [
        (62485, '사랑', '임재범', True, False, 'KOR', 'ㅅㄹ', 'ㅇㅈㅂ', datetime(2011, 6, 1, tzinfo=crawl.KST), None)]


def test_unknown_date_is_2000(conn):
    crawl.insert_songs(conn, [crawl.Song(1, 'a', 'b')])
    assert rows(conn, "created_at") == [(D2000,)]


def test_same_number_never_twice(conn):
    assert crawl.insert_songs(conn, [crawl.Song(1, '옛 제목', '가수'), crawl.Song(1, '새 제목', '가수')]) == 1
    assert crawl.insert_songs(conn, [crawl.Song(1, '새 제목', '가수', is_mr=True), crawl.Song(2, 'x', 'y')]) == 1
    assert rows(conn, "song_number, song_name, is_mr") == [(1, '옛 제목', False), (2, 'x', False)]


def test_chart_sets_scores_and_zeroes_dropped(conn):
    crawl.insert_songs(conn, [crawl.Song(1, 'a', 'b'), crawl.Song(2, 'c', 'd')])
    crawl.apply_chart(conn, [(1, crawl.Song(1, 'a', 'b')), (100, crawl.Song(2, 'c', 'd'))])
    inserted = crawl.apply_chart(conn, [(1, crawl.Song(2, 'c', 'd')), (2, crawl.Song(3, 'e', 'f', country='KOR'))])
    assert inserted == 1
    assert [(n, round(s, 2)) for n, s in rows(conn, "song_number, tj_score")] == [(1, 0.0), (2, 1.0), (3, 0.99)]
    assert rows(conn, "country, created_at")[2] == ('KOR', D2000)


def test_chart_accumulates_popularity(conn):
    crawl.insert_songs(conn, [crawl.Song(n, 'a', 'b') for n in (1, 2, 3)])
    conn.execute("UPDATE song_info SET popularity = CASE song_number WHEN 1 THEN 0.5 WHEN 2 THEN 0.2 ELSE 0 END")
    crawl.apply_chart(conn, [(1, crawl.Song(1, 'a', 'b')), (100, crawl.Song(3, 'a', 'b'))])
    got = [p for (p,) in rows(conn, "popularity")]
    assert got == pytest.approx([0.5 * 0.98 + 0.1, 0.2 * 0.98, 0.001], rel=1e-5)


def test_chart_popularity_capped_at_1(conn):
    crawl.insert_songs(conn, [crawl.Song(1, 'a', 'b')])
    conn.execute("UPDATE song_info SET popularity = 0.95")
    crawl.apply_chart(conn, [(1, crawl.Song(1, 'a', 'b'))])
    assert rows(conn, "popularity") == [(1.0,)]


def test_chart_rank_out_of_range_fails(conn):
    with pytest.raises(crawl.CrawlError):
        crawl.apply_chart(conn, [(101, crawl.Song(1, 'a', 'b'))])


def test_connect_names_missing_env(monkeypatch):
    for k in ("DB_HOST", "DB_USER", "DB_PASSWORD", "DB_NAME"):
        monkeypatch.delenv(k, raising=False)
    with pytest.raises(crawl.CrawlError, match="DB_HOST"):
        crawl.connect()
