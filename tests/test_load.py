import json
from datetime import date

import pytest

import crawl
from conftest import search_html


def write(root, nation, digit, numbers, icons=()):
    path = root / nation / digit / "0001.html"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(search_html(numbers, icons=icons), encoding="utf-8")


def item(n, d, title=None):
    return {"pro": n, "indexTitle": title or f"제목{n}", "indexSong": "가수", "icongubun": "", "publishdate": d}


def dates_file(tmp_path, items):
    p = tmp_path / "dates.json"
    p.write_text(json.dumps({"resultCode": "99", "resultData": {"items": items}}), encoding="utf-8")
    return p


@pytest.fixture
def sample(tmp_path):
    root = tmp_path / "pages"
    write(root, "KOR", "1", [10, 11])
    write(root, "KOR", "0", [10])        # 같은 나라 안에서 겹침
    write(root, "ENG", "1", [11, 12])    # 11은 두 나라에 나온다 → KOR이 이긴다
    dates = dates_file(tmp_path, [item(10, "2024-05-01"), item(99, "2020-01-02"), item(98, "2020-01-02", "​")])
    return root, dates


def test_build_load_merges(sample):
    songs, summary = crawl.build_load(*sample)
    by = {s.number: s for s in songs}
    assert sorted(by) == [10, 11, 12, 99]
    assert (by[10].country, by[10].published) == ("KOR", date(2024, 5, 1))
    assert (by[11].country, by[11].published) == ("KOR", None)
    assert by[12].country == "ENG"
    assert (by[99].country, by[99].published, by[99].is_mr) == (None, date(2020, 1, 2), False)
    assert summary["files"] == 3 and summary["rows"] == 5 and summary["songs"] == 4
    assert summary["by_country"] == {"KOR": 2, "ENG": 1, None: 1}
    assert summary["nation_conflicts"] == 1
    assert summary["dated"] == 2 and summary["date_only"] == 1 and summary["dropped"] == 1


def test_build_load_icons(tmp_path):
    root = tmp_path / "pages"
    write(root, "KOR", "1", [1], icons=("mr",))
    write(root, "KOR", "2", [2], icons=("live", "zzz"))
    songs, summary = crawl.build_load(root, dates_file(tmp_path, [item(1, "2024-01-01")]))
    by = {s.number: s for s in songs}
    assert by[1].is_mr and by[2].is_live
    assert summary["mr"] == 1 and summary["live"] == 1 and summary["unknown_icons"] == {"zzz": 1}


def test_build_load_fails_on_file_with_no_songs(sample):
    root, dates = sample
    bad = root / "JPN" / "3" / "0001.html"
    bad.parent.mkdir(parents=True)
    bad.write_text(search_html([]), encoding="utf-8")
    with pytest.raises(crawl.CrawlError, match="0001.html"):
        crawl.build_load(root, dates)


def test_build_load_fails_without_dates_file(sample, tmp_path):
    with pytest.raises(crawl.CrawlError):
        crawl.build_load(sample[0], tmp_path / "missing.json")


def test_build_load_fails_with_no_pages(tmp_path):
    with pytest.raises(crawl.CrawlError):
        crawl.build_load(tmp_path / "pages", dates_file(tmp_path, [item(1, "2024-01-01")]))


def test_build_load_fails_on_unknown_nation_folder(sample):
    root, dates = sample
    write(root, "CHN", "1", [50])
    with pytest.raises(crawl.CrawlError, match="CHN"):
        crawl.build_load(root, dates)


def count(conn):
    return conn.execute("select count(*) from song_info").fetchone()[0]


def test_dry_run_writes_nothing(conn, sample):
    summary = crawl.run_load(conn, *sample, dry_run=True)
    assert count(conn) == 0 and "inserted" not in summary


def test_load_twice_gives_same_result(conn, sample):
    assert crawl.run_load(conn, *sample, dry_run=False)["inserted"] == 4
    again = crawl.run_load(conn, *sample, dry_run=False)
    assert (again["inserted"], again["skipped"]) == (0, 4) and count(conn) == 4


def test_main_dry_run_needs_no_db(sample, monkeypatch, capsys):
    for k in ("DB_HOST", "DB_USER", "DB_PASSWORD", "DB_NAME"):
        monkeypatch.delenv(k, raising=False)
    root, dates = sample
    assert crawl.main(["backfill-load", "--dry-run", "--pages", str(root), "--dates", str(dates)]) == 0
    assert "date_only" in capsys.readouterr().out


def test_nation_conflicts_count_songs_not_rows(tmp_path):
    root = tmp_path / "pages"
    write(root, "KOR", "1", [10])
    write(root, "ENG", "1", [10])
    write(root, "ENG", "2", [10])
    _, summary = crawl.build_load(root, dates_file(tmp_path, [item(1, "2024-01-01")]))
    assert summary["nation_conflicts"] == 1


def test_dropped_counts_songs_not_rows(tmp_path):
    root = tmp_path / "pages"
    for digit in "12":
        path = root / "KOR" / digit / "0001.html"
        path.parent.mkdir(parents=True)
        path.write_text(search_html([20]).replace("제목20", "​"), encoding="utf-8")
    write(root, "KOR", "3", [21])
    _, summary = crawl.build_load(root, dates_file(tmp_path, [item(20, "2024-01-01", "​")]))
    assert summary["dropped"] == 1


def test_units_and_clean_run_has_no_duplicates(sample):
    _, summary = crawl.build_load(*sample)
    assert summary["units"] == 3 and summary["dup_in_unit"] == {}


def test_dup_in_unit_counts_repeats_within_one_unit(tmp_path):
    root = tmp_path / "pages"
    for page in ("0001", "0002"):
        path = root / "KOR" / "1" / f"{page}.html"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(search_html([10, 11] if page == "0001" else [11, 12]), encoding="utf-8")
    write(root, "ENG", "1", [11])  # 다른 단위에 같은 번호가 나오는 것은 중복이 아니다
    _, summary = crawl.build_load(root, dates_file(tmp_path, [item(1, "2024-01-01")]))
    assert summary["units"] == 2 and summary["dup_in_unit"] == {"KOR/1": 1}
