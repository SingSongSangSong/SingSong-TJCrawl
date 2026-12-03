from datetime import date
from pathlib import Path

import pytest

import crawl

FIX = Path(__file__).parent / "fixtures"


def read(name):
    return (FIX / name).read_text(encoding="utf-8")


def test_search_page_mr_row():
    rows, last = crawl.parse_search_page(read("search_one_mr.html"))
    assert rows == [crawl.Row(62485, '사랑(시티헌터OST)', '​임재범​', frozenset({'mr'}))]
    assert last is None


def test_search_page_numbers_icons_last_page():
    rows, last = crawl.parse_search_page(read("search_first.html"))
    assert [r.number for r in rows] == [86248, 76248, 62488]  # 강조 태그가 벗겨진다
    assert rows[0].icons == frozenset() and rows[2].icons == frozenset({'mr'})
    assert last == 2


def test_search_page_maintenance_fails():
    with pytest.raises(crawl.CrawlError):
        crawl.parse_search_page(read("maintenance.html"))


def test_search_page_with_no_songs_is_empty_list():
    assert crawl.parse_search_page('<ul class="chart-list-area"></ul>') == ([], None)


def test_api_new_songs():
    songs = [crawl.song_from_item(i) for i in crawl.parse_api(read("newsong.json"))]
    assert songs[0] == crawl.Song(91185, '대운이 온다', '미소 린', published=date(2026, 12, 3))
    assert songs[-1] == crawl.Song(71627, '몰래 웁니다', '오승근', published=date(2026, 12, 1))
    assert all(type(s.number) is int for s in songs)


def test_api_chart_item():
    items = crawl.parse_api(read("chart.json"))
    assert [i["rank"] for i in items] == ["1", "84", "100"]
    s = crawl.song_from_item(items[1], country="KOR")
    assert s == crawl.Song(62438, 'Tears', '소찬휘', is_mr=True, country="KOR")


def test_api_live_flag():
    item = {"pro": 1, "indexTitle": "a", "indexSong": "b", "icongubun": "LV"}
    assert crawl.song_from_item(item).is_live


@pytest.mark.parametrize("body", [
    '{"resultCode":"00","resultData":{"items":[{"pro":1}]}}',
    '{"resultCode":"99","resultData":{"items":[]}}',
    '{"resultCode":"99"}',
    '<html><title>서비스 점검중입니다</title></html>',
    '',
])
def test_api_failure_raises(body):
    with pytest.raises(crawl.CrawlError):
        crawl.parse_api(body)


def test_unknown_counts_only_values_outside_known():
    assert crawl.unknown(["", "MR", "NEW", "NEW"], crawl.KNOWN_ICONGUBUN) == {"NEW": 2}


@pytest.mark.parametrize("d", ["2026-13-40", 20261203])
def test_api_bad_publishdate_raises(d):
    item = {"pro": 1, "indexTitle": "a", "indexSong": "b", "publishdate": d}
    with pytest.raises(crawl.CrawlError):
        crawl.song_from_item(item)


def test_search_row_non_numeric_number_raises():
    html = read("search_one_mr.html").replace("62485", "abc")
    with pytest.raises(crawl.CrawlError):
        crawl.parse_search_page(html)


@pytest.mark.parametrize("field,value", [("indexTitle", None), ("indexSong", 5)])
def test_api_non_string_title_or_artist_raises(field, value):
    item = {"pro": 1, "indexTitle": "a", "indexSong": "b", field: value}
    with pytest.raises(crawl.CrawlError):
        crawl.song_from_item(item)
