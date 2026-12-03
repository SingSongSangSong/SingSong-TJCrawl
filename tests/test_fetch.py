import pytest

import crawl
from conftest import search_html


class FakeTJ:
    def __init__(self, pages):
        self.pages, self.calls = pages, []

    def request(self, method, url, *, params=None, data=None):
        self.calls.append((method, url, params))
        return self.pages[int(params["pageNo"])]


def full(start):
    return list(range(start, start + 100))


def three_pages():
    return {1: search_html(full(1000), 3), 2: search_html(full(2000), 3), 3: search_html([3000, 3001])}


def names(tmp_path):
    return sorted(p.name for p in (tmp_path / "KOR" / "1").iterdir())


def test_fetch_saves_every_page(tmp_path):
    tj = FakeTJ(three_pages())
    assert crawl.fetch_unit(tj, "KOR", "1", tmp_path) == 3
    assert names(tmp_path) == ["0001.html", "0002.html", "0003.html"]
    assert tj.calls[0] == ("GET", crawl.SEARCH_URL, {
        "pageNo": "1", "pageRowCnt": "100", "strSotrGubun": "ASC", "strSortType": "",
        "nationType": "KOR", "strType": "16", "searchTxt": "1"})


def test_fetch_skips_saved_pages(tmp_path):
    crawl.fetch_unit(FakeTJ(three_pages()), "KOR", "1", tmp_path)
    assert crawl.fetch_unit(FakeTJ({}), "KOR", "1", tmp_path) == 0


def test_fetch_resumes_only_missing_page(tmp_path):
    crawl.fetch_unit(FakeTJ(three_pages()), "KOR", "1", tmp_path)
    (tmp_path / "KOR" / "1" / "0002.html").unlink()
    tj = FakeTJ(three_pages())
    assert crawl.fetch_unit(tj, "KOR", "1", tmp_path) == 1
    assert [c[2]["pageNo"] for c in tj.calls] == ["2"]


def test_fetch_single_short_page_is_fine(tmp_path):
    assert crawl.fetch_unit(FakeTJ({1: search_html([1, 2, 3])}), "JPN", "0", tmp_path) == 1


def test_fetch_fails_on_empty_page_without_saving(tmp_path):
    tj = FakeTJ({1: search_html(full(1000), 2), 2: search_html([])})
    with pytest.raises(crawl.CrawlError):
        crawl.fetch_unit(tj, "KOR", "1", tmp_path)
    assert names(tmp_path) == ["0001.html"]


def test_fetch_fails_when_page_size_is_ignored(tmp_path):
    tj = FakeTJ({1: search_html(list(range(100, 115)), 20)})  # 100개를 달라 했는데 15개
    with pytest.raises(crawl.CrawlError, match="15"):
        crawl.fetch_unit(tj, "KOR", "1", tmp_path)
    assert not (tmp_path / "KOR" / "1" / "0001.html").exists()


def test_fetch_leaves_no_partial_file(tmp_path):
    crawl.fetch_unit(FakeTJ(three_pages()), "KOR", "1", tmp_path)
    assert all(n.endswith(".html") for n in names(tmp_path))


def test_main_rejects_unknown_nation():
    with pytest.raises(SystemExit):
        crawl.main(["backfill-fetch", "--nation", "CHN", "--digit", "1"])


def test_fetch_sends_nothing_after_mid_unit_failure(tmp_path):
    class Failing(FakeTJ):
        def request(self, method, url, *, params=None, data=None):
            if params["pageNo"] == "2":
                self.calls.append((method, url, params))
                raise crawl.Blocked("HTTP 429")
            return super().request(method, url, params=params, data=data)

    tj = Failing(three_pages())
    with pytest.raises(crawl.Blocked):
        crawl.fetch_unit(tj, "KOR", "1", tmp_path)
    assert len(tj.calls) == 2
    assert names(tmp_path) == ["0001.html"]
