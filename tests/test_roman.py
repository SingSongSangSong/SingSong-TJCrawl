import psycopg
import pytest

import crawl


@pytest.mark.parametrize("ko, roman", [
    ("봄날", "bomnal"), ("좋은 날", "joeun nal"), ("밤편지", "bampyeonji"),
    ("사랑했지만", "saranghaetjiman"), ("신라", "silla"), ("독립문", "dongnimmun"),
    ("종로", "jongno"), ("같이", "gachi"), ("좋고", "joko"), ("축하", "chukha"),
    ("앉아", "anja"), ("읽어", "ilgeo"), ("없는", "eomneun"), ("꽃길", "kkotgil"),
    ("너의 의미", "neoui uimi"), ("벚꽃 엔딩", "beotkkot ending"),
    ("싫어", "sireo"), ("많이", "mani"), ("안녕", "annyeong"), ("별나라", "byeollara"), ("몰라", "molla"),
    ("잊혀진", "ichyeojin"), ("닫히면", "dachimyeon"), ("갇혀", "gachyeo"), ("앉히다", "anchida"),
    ("Love Dive", "Love Dive"), ("2002년 (Feat. 민수)", "2002nyeon (Feat. minsu)"), ("夜に駆ける", "夜に駆ける"),
])
def test_romanize(ko, roman):
    assert crawl.romanize(ko) == roman


def test_fill_roman_adds_only_what_is_missing(conn):
    conn.execute(crawl.FOREIGN_NAME_DDL.replace("create table if not exists", "create temp table"))
    ids = [conn.execute("insert into song_info (song_number, song_name, artist_name, deleted_at)"
                        " values (%s, %s, 'a', %s) returning song_info_id", row).fetchone()[0]
           for row in [(1, "봄날", None), (2, "좋은 날", None), (3, "Love Dive", None), (4, "지운 곡", "2026-01-01")]]
    conn.execute("insert into song_foreign_name (song_info_id, name_en) values (%s, 'Spring Day')", (ids[0],))

    assert crawl.fill_roman(conn) == 2
    got = conn.execute("select song_info_id, name_en, name_roman from song_foreign_name order by 1").fetchall()
    assert got == [(ids[0], "Spring Day", "bomnal"), (ids[1], "", "joeun nal")]
    assert crawl.fill_roman(conn) == 0


def test_fill_artist_en_copies_only_a_single_name(conn):
    conn.execute(crawl.FOREIGN_NAME_DDL.replace("create table if not exists", "create temp table"))
    names = {}
    for number, artist, deleted, name in [
        (1, "あいみょん", None, "Aimyon"), (2, "あいみょん", None, None),
        (3, "가수A", None, "A"), (4, "가수A", None, "B"), (5, "가수A", None, ""),
        (6, "방탄소년단", None, "BTS"), (7, "방탄소년단", None, ""),
        (8, "あいみょん", "2026-01-01", None), (9, "모르는 가수", None, None),
        (10, "지운 가수", "2026-01-01", "Gone"), (11, "지운 가수", None, None),
    ]:
        i = conn.execute("insert into song_info (song_number, song_name, artist_name, deleted_at)"
                         " values (%s, 'x', %s, %s) returning song_info_id", (number, artist, deleted)).fetchone()[0]
        names[i] = number
        if name is not None:
            conn.execute("insert into song_foreign_name (song_info_id, name_roman, artist_en) values (%s, 'r', %s)", (i, name))

    assert crawl.fill_artist_en(conn) == 3
    got = {names[i]: (roman, en) for i, roman, en in
           conn.execute("select song_info_id, name_roman, artist_en from song_foreign_name")}
    assert got == {1: ("r", "Aimyon"), 2: ("", "Aimyon"), 3: ("r", "A"), 4: ("r", "B"), 5: ("r", ""),
                   6: ("r", "BTS"), 7: ("r", "BTS"), 10: ("r", "Gone"), 11: ("", "Gone")}
    assert crawl.fill_artist_en(conn) == 0


@pytest.mark.parametrize("mode", ["new", "chart", "roman"])
def test_artist_names_follow_roman(monkeypatch, mode):
    log = []

    class FakeConn:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def commit(self): pass

    monkeypatch.setattr(crawl, "connect", FakeConn)
    monkeypatch.setattr(crawl, "TJ", lambda: None)
    monkeypatch.setattr(crawl, "run_new", lambda *a: None)
    monkeypatch.setattr(crawl, "run_chart", lambda *a: None)
    monkeypatch.setattr(crawl, "ensure_foreign_name", lambda conn: None)
    monkeypatch.setattr(crawl, "fill_roman", lambda conn: log.append("roman"))
    monkeypatch.setattr(crawl, "fill_artist_en", lambda conn: log.append("artist"))
    assert crawl.main([mode]) == 0
    assert log == ["roman", "artist"]  # 발음은 이름 행이 있어도 채우지만 순서를 지켜 둔다


def test_new_songs_are_committed_before_roman_fails(monkeypatch, capsys):
    log = []

    class FakeConn:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def commit(self): log.append("commit")

    def broken(conn):
        log.append("roman")
        raise psycopg.OperationalError("표가 없다")

    monkeypatch.setattr(crawl, "connect", FakeConn)
    monkeypatch.setattr(crawl, "TJ", lambda: None)
    monkeypatch.setattr(crawl, "run_new", lambda *a: log.append("new"))
    monkeypatch.setattr(crawl, "ensure_foreign_name", lambda conn: None)
    monkeypatch.setattr(crawl, "fill_roman", broken)
    monkeypatch.setattr(crawl, "fill_artist_en", lambda conn: log.append("artist"))
    assert crawl.main(["new"]) == 1
    assert log == ["new", "commit", "roman"]
    # 차트를 다시 돌리면 점수가 두 번 바뀌니 무엇을 돌려야 하는지 적는다
    assert "crawl.py roman" in capsys.readouterr().err
