import crawl


def test_clean_removes_invisible_and_collapses_spaces():
    assert crawl.clean('​사랑​') == '사랑'
    assert crawl.clean('﻿ a  b\t c ') == 'a b c'


def test_chosung():
    assert crawl.get_chosung('사랑 Love') == 'ㅅㄹ'


def test_make_song_cleans():
    s = crawl.make_song(62485, '사랑(시티헌터OST)', '​임재범​', is_mr=True)
    assert s == crawl.Song(62485, '사랑(시티헌터OST)', '임재범', is_mr=True)


def test_make_song_rejects_empty_and_long():
    assert crawl.make_song(1, '​', '가수') is None
    assert crawl.make_song(1, '제목', ' ') is None
    assert crawl.make_song(1, 'a' * 256, '가수') is None
    assert crawl.make_song(1, 'a' * 255, '가수') is not None
