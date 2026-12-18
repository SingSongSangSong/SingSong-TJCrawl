from datetime import date, datetime
from pathlib import Path

import pytest

import crawl

FIX = Path(__file__).parent / "fixtures"


def read(name):
    return (FIX / name).read_text(encoding="utf-8")


class FakeTJ:
    def __init__(self, body):
        self.body, self.calls = body, []

    def request(self, method, url, *, params=None, data=None):
        self.calls.append((method, url, data))
        return self.body


def rows(conn, cols):
    return conn.execute(f"select {cols} from song_info order by song_number").fetchall()


def test_new_asks_for_last_month_and_inserts(conn):
    tj = FakeTJ(read("newsong.json"))
    assert crawl.run_new(conn, tj, date(2027, 1, 15)) == 3
    assert tj.calls == [("POST", crawl.NEW_URL, {"searchYm": "202612"})]
    assert rows(conn, "song_number, country, created_at")[0] == (
        71627, None, datetime(2026, 12, 1, tzinfo=crawl.KST))


def test_new_fails_on_bad_response_and_writes_nothing(conn):
    with pytest.raises(crawl.CrawlError):
        crawl.run_new(conn, FakeTJ('<html>서비스 점검중입니다</html>'), date(2026, 12, 3))
    assert rows(conn, "song_number") == []


def test_chart_request_and_scores(conn):
    tj = FakeTJ(read("chart.json"))
    assert crawl.run_chart(conn, tj, date(2026, 12, 3)) == 3
    assert tj.calls == [("POST", crawl.CHART_URL, {
        "chartType": "TOP", "searchStartDate": "2026-11-03", "searchEndDate": "2026-12-03", "strType": "1"})]
    got = [(n, round(s, 2), mr, c) for n, s, mr, c in rows(conn, "song_number, tj_score, is_mr, country")]
    assert got == [(9256, 0.01, False, 'KOR'), (62438, 0.17, True, 'KOR'), (71127, 1.0, False, 'KOR')]


def test_chart_fails_on_bad_response_and_keeps_scores(conn):
    crawl.run_chart(conn, FakeTJ(read("chart.json")), date(2026, 12, 3))
    pop = rows(conn, "popularity")
    with pytest.raises(crawl.CrawlError):
        crawl.run_chart(conn, FakeTJ('{"resultCode":"99","resultData":{"items":[]}}'), date(2026, 12, 10))
    assert rows(conn, "popularity") == pop
    assert [round(s, 2) for (s,) in rows(conn, "tj_score")] == [0.01, 0.17, 1.0]


def test_unknown_icongubun_is_warned_not_fatal(conn, capsys):
    body = '{"resultCode":"99","resultData":{"items":[{"pro":5,"indexTitle":"a","indexSong":"b","icongubun":"NEW","publishdate":"2026-12-01"}]}}'
    assert crawl.run_new(conn, FakeTJ(body), date(2026, 12, 3)) == 1
    assert "NEW" in capsys.readouterr().out


def test_main_fails_before_any_request_when_db_env_missing(monkeypatch):
    for k in ("DB_HOST", "DB_USER", "DB_PASSWORD", "DB_NAME"):
        monkeypatch.delenv(k, raising=False)

    class NoTJ:
        def __init__(self, *a, **k):
            raise AssertionError("TJ에 요청하면 안 된다")

    monkeypatch.setattr(crawl, "TJ", NoTJ)
    assert crawl.main(["new"]) == 1
    assert crawl.main(["chart"]) == 1


def chart_body(item):
    return '{"resultCode":"99","resultData":{"items":[%s]}}' % item


@pytest.mark.parametrize("item", [
    '{"rank":"1","pro":5,"indexTitle":"\\u200b","indexSong":"b","icongubun":""}',
    '{"rank":"abc","pro":5,"indexTitle":"a","indexSong":"b","icongubun":""}',
])
def test_chart_unusable_response_fails_and_keeps_scores(conn, item):
    crawl.run_chart(conn, FakeTJ(read("chart.json")), date(2026, 12, 3))
    with pytest.raises(crawl.CrawlError):
        crawl.run_chart(conn, FakeTJ(chart_body(item)), date(2026, 12, 10))
    assert [round(s, 2) for (s,) in rows(conn, "tj_score")] == [0.01, 0.17, 1.0]


def test_new_fails_when_every_item_is_dropped(conn):
    body = '{"resultCode":"99","resultData":{"items":[{"pro":5,"indexTitle":"\\u200b","indexSong":"b","icongubun":"","publishdate":"2026-12-01"}]}}'
    with pytest.raises(crawl.CrawlError):
        crawl.run_new(conn, FakeTJ(body), date(2026, 12, 3))
    assert rows(conn, "song_number") == []


def test_melon_fetch_pause_defaults_slow_and_can_be_set(monkeypatch, tmp_path):
    class FakeConn:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, *a): return self
        def fetchall(self): return []
    pauses = []
    monkeypatch.setattr(crawl, "connect", lambda: FakeConn())
    monkeypatch.setattr(crawl, "TJ", lambda **kw: pauses.append(kw["pause"]))
    monkeypatch.setattr(crawl, "run_melon_fetch", lambda *a, **kw: {})
    assert crawl.main(["melon-fetch", "--out", str(tmp_path / "r.jsonl")]) == 0
    assert crawl.main(["melon-fetch", "--out", str(tmp_path / "r.jsonl"), "--pause", "10"]) == 0
    assert pauses == [6, 10]
