import json
from pathlib import Path

import pytest

import crawl

FIX = Path(__file__).parent / "fixtures"
read = lambda name: (FIX / name).read_text(encoding="utf-8")


class Fake:
    """요청을 기록하고 URL별로 준비한 HTML을 돌려주는 통로. 검색은 q별로 지정할 수 있다."""

    def __init__(self, searches=None, default_search="empty"):
        self.calls = []
        self.searches = searches or {}
        self.default_search = default_search

    def request(self, method, url, params=None, **kw):
        self.calls.append((url, params))
        if url == crawl.MELON_DETAIL_URL:
            return read("melon_song.html")
        name = self.searches.get(params["q"], self.default_search)
        return read(f"melon_{name}.html") if name in ("search", "empty") else name

    def count(self, url):
        return sum(1 for u, _ in self.calls if u == url)


def lines(path):
    return [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines()]


def test_groups_same_key_and_reuses_album_image(tmp_path):
    out = tmp_path / "r.jsonl"
    http = Fake(searches={"가시 버즈": "search"})
    s = crawl.run_melon_fetch(http, [(1, "가시", "버즈"), (2, "가시 (MR)", "버즈"), (3, "없는곡", "버즈")], out)
    assert [p["q"] for u, p in http.calls if u == crawl.MELON_SEARCH_URL] == ["가시 버즈", "없는곡 버즈"]
    assert http.count(crawl.MELON_DETAIL_URL) == 1
    assert s == {"groups": 2, "searched": 2, "found": 1, "not_found": 1, "rematched": 0, "details": 1, "skipped_empty": 0}
    a, b = lines(out)
    assert a["found"] is True and a["melon_song_id"] == "732519" and a["album_id"] == "300646" and a["image"]
    assert a["rows"][0] == ["732519", "가시", "버즈", "300646"]
    assert b["found"] is False and b["rows"] == [] and b["image"] is None and b["melon_song_id"] is None


def test_album_cache_skips_detail(tmp_path):
    out = tmp_path / "r.jsonl"
    out.write_text(json.dumps({"key": "다른\t가수", "found": True, "album_id": "300646",
                               "image": "https://cdnimg.melon.co.kr/x"}, ensure_ascii=False) + "\n", encoding="utf-8")
    http = Fake(searches={"가시 버즈": "search"})
    crawl.run_melon_fetch(http, [(1, "가시", "버즈")], out)
    assert http.count(crawl.MELON_SEARCH_URL) == 1 and http.count(crawl.MELON_DETAIL_URL) == 0
    assert lines(out)[-1]["image"] == "https://cdnimg.melon.co.kr/x"


def test_resume_skips_done_keys_and_tolerates_truncated_last_line(tmp_path):
    out = tmp_path / "r.jsonl"
    targets = [(1, "가시", "버즈")]
    crawl.run_melon_fetch(Fake(searches={"가시 버즈": "search"}), targets, out)
    with out.open("a", encoding="utf-8") as f:
        f.write('{"key": "잘린')
    http = Fake()
    crawl.run_melon_fetch(http, targets, out)
    assert http.calls == []
    crawl.run_melon_fetch(http, targets + [(2, "다음", "버즈")], out)  # 끊긴 줄을 지우고 이어 쓴다
    assert [l["key"] for l in lines(out)] == ["가시\t버즈", "다음\t버즈"]


def test_limit_counts_searches(tmp_path):
    out = tmp_path / "r.jsonl"
    http = Fake()
    crawl.run_melon_fetch(http, [(1, "가", "x"), (2, "나", "x"), (3, "다", "x")], out, limit=2)
    assert http.count(crawl.MELON_SEARCH_URL) == 2 and len(lines(out)) == 2


def test_rematch_from_stored_rows_without_search(tmp_path):
    out = tmp_path / "r.jsonl"
    out.write_text(json.dumps({"key": "가시\t버즈", "found": False,
                               "rows": [["732519", "가시", "버즈", "300646"]]}, ensure_ascii=False) + "\n", encoding="utf-8")
    http = Fake()
    s = crawl.run_melon_fetch(http, [(1, "가시", "버즈")], out)
    assert http.count(crawl.MELON_SEARCH_URL) == 0 and http.count(crawl.MELON_DETAIL_URL) == 1
    assert s["rematched"] == 1 and s["searched"] == 0
    assert len(lines(out)) == 2 and lines(out)[-1]["found"] is True
    assert crawl.read_results(out)["가시\t버즈"]["found"] is True


def test_empty_title_key_not_searched(tmp_path):
    out = tmp_path / "r.jsonl"
    http = Fake()
    s = crawl.run_melon_fetch(http, [(1, "(MR)", "버즈")], out)
    assert http.calls == [] and s["skipped_empty"] == 1
    assert not out.exists() or out.read_text() == ""


def test_unknown_page_stops_and_keeps_written_lines(tmp_path):
    out = tmp_path / "r.jsonl"
    http = Fake(searches={"가시 버즈": "search", "다음 버즈": "<html>차단</html>"})
    with pytest.raises(crawl.CrawlError):
        crawl.run_melon_fetch(http, [(1, "가시", "버즈"), (2, "다음", "버즈")], out)
    assert len(lines(out)) == 1


def test_broken_middle_line_fails(tmp_path):
    out = tmp_path / "r.jsonl"
    out.write_text('{"key": "a\\tb"}\n{깨짐\n{"key": "c\\td"}\n', encoding="utf-8")
    with pytest.raises(crawl.CrawlError):
        crawl.read_results(out)


def test_read_results_missing_file(tmp_path):
    assert crawl.read_results(tmp_path / "none.jsonl") == {}


def test_targets_order_and_filters(conn):
    q = "insert into song_info (song_name, artist_name, song_number, country, melon_song_id, deleted_at) values (%s,%s,%s,%s,%s,%s)"
    for row in [("k5", "a", 5, "KOR", None, None), ("k3", "a", 3, "KOR", None, None), ("e", "a", 1, "ENG", None, None),
                ("j", "a", 2, "JPN", None, None), ("n", "a", 4, None, None, None),
                ("has", "a", 6, "KOR", "123", None), ("del", "a", 7, "KOR", None, "2026-01-01")]:
        conn.execute(q, row)
    assert [t[1] for t in crawl.melon_targets(conn)] == ["k3", "k5", "e", "j", "n"]


def test_line_separator_char_in_title_does_not_break_resume(tmp_path):
    out = tmp_path / "r.jsonl"
    rows = [["1", "가 시 \x85", "버즈", None]]
    mid = json.dumps({"key": "a\tb", "found": False, "rows": rows}, ensure_ascii=False)
    out.write_text(mid + '\n{"key": "c\\td"}\n', encoding="utf-8", newline="\n")
    assert set(crawl.read_results(out)) == {"a\tb", "c\td"}
    http = Fake()
    crawl.run_melon_fetch(http, [(1, "다", "라")], out)  # 이어 쓰기도 같은 파일에서 성공
    assert len(crawl.read_results(out)) == 3


def test_failing_group_is_named(tmp_path, capsys):
    class Boom(Fake):
        def request(self, method, url, params=None, **kw):
            if len(self.calls) == 1:
                raise crawl.Blocked("HTTP 406")
            return super().request(method, url, params=params, **kw)

    out = tmp_path / "r.jsonl"
    with pytest.raises(crawl.Blocked):
        crawl.run_melon_fetch(Boom(), [(1, "가", "x"), (2, "나", "x")], out)
    assert "멈춘 묶음: '나\\tx' q='나 x'" in capsys.readouterr().out
    assert len(lines(out)) == 1


def test_thirty_empty_searches_in_a_row_stop(tmp_path):
    out = tmp_path / "r.jsonl"
    http = Fake()
    targets = [(n, f"곡{n}", "x") for n in range(40)]
    with pytest.raises(crawl.CrawlError, match="30번"):
        crawl.run_melon_fetch(http, targets, out)
    assert crawl.MELON_EMPTY_LIMIT == 30
    assert http.count(crawl.MELON_SEARCH_URL) == 30 and len(lines(out)) == 30


def test_a_search_with_rows_resets_the_empty_count(tmp_path):
    out = tmp_path / "r.jsonl"
    names = [f"곡{n}" for n in range(60)]
    http = Fake(searches={"곡29 x": "search"})
    s = crawl.run_melon_fetch(http, [(i, n, "x") for i, n in enumerate(names)], out, limit=59)
    assert s["searched"] == 59  # 29번 빈 쪽, 결과 있는 쪽 1번, 다시 29번 빈 쪽: 30번 연속이 없다


def test_rematch_does_not_touch_the_empty_count(tmp_path):
    out = tmp_path / "r.jsonl"
    stale = [{"key": f"곡{n}\tx", "found": False, "rows": [["1", "아무", "누구", None]]} for n in range(10)]
    out.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in stale), encoding="utf-8")
    http = Fake()
    targets = [(n, f"곡{n}", "x") for n in range(10)] + [(n, f"새{n}", "x") for n in range(29)]
    s = crawl.run_melon_fetch(http, targets, out)
    assert s["searched"] == 29 and s["rematched"] == 0
