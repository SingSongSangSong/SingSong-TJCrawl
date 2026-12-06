import json

import pytest

import crawl


def add(conn, n, title, artist, country="KOR", song_id=None, album=None):
    conn.execute(
        "insert into song_info (song_info_id, song_name, artist_name, country, song_number, melon_song_id, album) "
        "overriding system value values (%s,%s,%s,%s,%s,%s,%s)", (n, title, artist, country, n, song_id, album))


def result(path, *rows):
    path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def found(key, song_id="732519", image="U", rows="same"):
    rows = [[song_id, "가시", "버즈", "1"]] if rows == "same" else rows
    return {"key": key, "found": True, "melon_song_id": song_id, "album_id": "1", "image": image, "rows": rows}


def state(conn):
    return {r[0]: r[1:] for r in conn.execute("select song_info_id, melon_song_id, album from song_info")}


def seed(conn, tmp_path):
    for row in [(1, "가시", "버즈"), (2, "가시 (MR)", "버즈"), (3, "없는곡", "버즈", "ENG"), (4, "안찾은곡", "x", "JPN"),
                (5, "가시", "버즈", "KOR", "OLD", "old.jpg")]:
        add(conn, *row)
    out = tmp_path / "r.jsonl"
    result(out, found("가시\t버즈"), {"key": "없는곡\t버즈", "found": False})
    return out


def test_fills_only_empty_songs_and_groups(conn, tmp_path):
    out = seed(conn, tmp_path)
    s = crawl.run_melon_load(conn, out, False)
    assert (s["to_fill"], s["to_fill_by_country"], s["not_found"], s["not_searched"], s["updated"]) == (2, {"KOR": 2}, 1, 1, 2)
    assert state(conn) == {1: ("732519", "U"), 2: ("732519", "U"), 3: (None, None), 4: (None, None), 5: ("OLD", "old.jpg")}


def test_dry_run_writes_nothing(conn, tmp_path, monkeypatch):
    out = seed(conn, tmp_path)
    before = state(conn)
    commits = []
    monkeypatch.setattr(type(conn), "commit", lambda self: commits.append(1), raising=False)
    s = crawl.run_melon_load(conn, out, True)
    assert "updated" not in s and s["to_fill"] == 2
    assert state(conn) == before and not commits


def test_second_run_updates_nothing(conn, tmp_path):
    out = seed(conn, tmp_path)
    crawl.run_melon_load(conn, out, False)
    s = crawl.run_melon_load(conn, out, False)
    assert (s["updated"], s["to_fill"]) == (0, 0)


def test_found_without_image_sets_only_song_id(conn, tmp_path):
    add(conn, 1, "가시", "버즈")
    out = tmp_path / "r.jsonl"
    result(out, found("가시\t버즈", image=None))
    s = crawl.run_melon_load(conn, out, False)
    assert s["no_image"] == 1 and state(conn)[1] == ("732519", None)


def test_batches_of_1000(conn, tmp_path, monkeypatch):
    for n in range(1, 2501):
        add(conn, n, "가시", "버즈")
    out = tmp_path / "r.jsonl"
    result(out, found("가시\t버즈"))
    commits = []
    monkeypatch.setattr(type(conn), "commit", lambda self: commits.append(1), raising=False)
    s = crawl.run_melon_load(conn, out, False)
    assert s["updated"] == 2500 and len(commits) == 3


def test_empty_results_fail(conn, tmp_path):
    with pytest.raises(crawl.CrawlError):
        crawl.run_melon_load(conn, tmp_path / "none.jsonl", False)


@pytest.mark.parametrize("image, album, want", [("U", "old.jpg", "old.jpg"), (None, "old.jpg", "old.jpg"), ("U", "", "U"),
                                                (None, "", "")])
def test_never_overwrites_existing_album(conn, tmp_path, image, album, want):
    add(conn, 1, "가시", "버즈", album=album)
    out = tmp_path / "r.jsonl"
    result(out, found("가시\t버즈", image=image))
    crawl.run_melon_load(conn, out, False)
    assert state(conn)[1] == ("732519", want)


@pytest.mark.parametrize("rows", [[["732519", "가시", "다른가수", "1"]], [["999", "가시", "버즈", "1"]], [], None])
def test_found_line_rechecked_with_current_rules(conn, tmp_path, rows):
    add(conn, 1, "가시", "버즈")
    out = tmp_path / "r.jsonl"
    line = found("가시\t버즈")
    if rows is None:
        del line["rows"]
    else:
        line["rows"] = rows
    result(out, line)
    s = crawl.run_melon_load(conn, out, False)
    assert (s["rejected"], s["to_fill"], s["updated"]) == (1, 0, 0)
    assert state(conn)[1] == (None, None)


def test_normal_found_line_has_no_rejects(conn, tmp_path):
    out = seed(conn, tmp_path)
    assert crawl.run_melon_load(conn, out, True)["rejected"] == 0
