import json

import pytest

import crawl
from tests.test_melon_load import add


class FakeLikes:
    """contsIds 요청을 기록하고 likes에 있는 id만 돌려주는 통로. block_at번째 요청에서 막힌다."""

    def __init__(self, likes, block_at=None):
        self.likes, self.block_at, self.calls = likes, block_at, []

    def request(self, method, url, params=None, **kw):
        self.calls.append(url)
        if self.block_at == len(self.calls):
            raise crawl.Blocked("HTTP 406 " + url)
        ids = url.split("contsIds=")[1].split(",")
        return json.dumps({"contsLike": [{"CONTSID": int(i), "LIKEYN": "N", "SUMMCNT": self.likes[i]}
                                         for i in ids if i in self.likes]})


def likes(conn):
    return {r[0]: r[1] for r in conn.execute("select song_info_id, melon_likes from song_info")}


def put(conn, n, sid, cnt=None, deleted=False):
    add(conn, n, f"곡{n}", "가수", song_id=sid)
    conn.execute("update song_info set melon_likes=%s, deleted_at=case when %s then now() end where song_info_id=%s",
                 (cnt, deleted, n))


def ids(http):
    return [c.split("contsIds=")[1].split(",") for c in http.calls]


def test_shared_melon_song_id_updates_all_rows_and_refreshes_stale(conn):
    put(conn, 1, "100", None)
    put(conn, 2, "100", 5)  # MR 판: 같은 id
    put(conn, 3, "200", 430)
    conn.commit()
    s = crawl.run_melon_likes(conn, FakeLikes({"100": 7, "200": 450}))
    assert likes(conn) == {1: 7, 2: 7, 3: 450}
    assert s == {"requests": 1, "ids": 2, "updated": 3}


def test_empties_first_batched_and_unreturned_left_alone(conn):
    put(conn, 1, "10", 99)
    put(conn, 2, "20", 0)
    put(conn, 3, "30", None)
    put(conn, 4, "40", 50)
    put(conn, 5, "abc", None)  # 숫자가 아님
    put(conn, 6, None, None)
    put(conn, 7, "50", None, deleted=True)
    conn.commit()
    http = FakeLikes({"20": 1, "30": 2, "10": 11})  # 40은 멜론이 안 돌려준다
    s = crawl.run_melon_likes(conn, http, batch=2)
    assert ids(http) == [["20", "30"], ["10", "40"]]
    assert likes(conn) == {1: 11, 2: 1, 3: 2, 4: 50, 5: None, 6: None, 7: None}
    assert (s["requests"], s["ids"], s["updated"]) == (2, 3, 3)  # ids는 멜론이 돌려준 수


def test_block_stops_run_but_keeps_finished_batches(conn):
    for n in (1, 2, 3):
        put(conn, n, str(n * 10), None)
    conn.commit()
    http = FakeLikes({"10": 1, "20": 2, "30": 3}, block_at=2)
    with pytest.raises(crawl.Blocked):
        crawl.run_melon_likes(conn, http, batch=2)
    conn.rollback()
    assert likes(conn) == {1: 1, 2: 2, 3: None} and len(http.calls) == 2


def test_limit_caps_requests(conn):
    for n in (1, 2, 3):
        put(conn, n, str(n * 10), None)
    conn.commit()
    http = FakeLikes({"10": 1, "20": 2, "30": 3})
    s = crawl.run_melon_likes(conn, http, batch=1, limit=2)
    assert len(http.calls) == 2 and s["requests"] == 2 and list(likes(conn).values()).count(None) == 1


def test_bad_json_is_a_crawl_error(conn):
    put(conn, 1, "10", None)
    conn.commit()
    http = FakeLikes({})
    http.request = lambda *a, **k: "<html>"
    with pytest.raises(crawl.CrawlError):
        crawl.run_melon_likes(conn, http)


def test_main_wires_mode(monkeypatch):
    seen = {}
    monkeypatch.setattr(crawl, "connect", lambda: __import__("contextlib").nullcontext("c"))
    monkeypatch.setattr(crawl, "run_melon_likes",
                        lambda conn, http, **kw: seen.update(kw, pause=http.pause) or {})
    assert crawl.main(["melon-likes"]) == 0
    assert seen == {"batch": 100, "limit": None, "pause": crawl.MELON_PAUSE}
    assert crawl.main(["melon-likes", "--batch", "50", "--limit", "3", "--pause", "1"]) == 0
    assert seen == {"batch": 50, "limit": 3, "pause": 1}
