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
    assert crawl.main(["new"]) == 1
    assert log == ["new", "commit", "roman"]
    # 차트를 다시 돌리면 점수가 두 번 바뀌니 무엇을 돌려야 하는지 적는다
    assert "crawl.py roman" in capsys.readouterr().err
