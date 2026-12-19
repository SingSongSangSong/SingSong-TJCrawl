import re
from pathlib import Path
import pytest
import crawl

FIX = Path(__file__).parent / "fixtures"
read = lambda name: (FIX / name).read_text(encoding="utf-8")

@pytest.mark.parametrize("text,key", [
    ("가시", "가시"), ("Love Story (Feat. A)", "lovestory"), ("사랑 ((a)b) 했다", "사랑했다"),
    ("ＡＢＣ　（라이브）", "abc"), ("I'm OK!", "imok"), ("(전부 괄호)", ""), ("", ""),
])
def test_melon_key(text, key):
    assert crawl.melon_key(text) == key

def test_melon_query():
    assert crawl.melon_query("가시 ('드라마' OST)", "버즈 (Buzz)") == "가시 버즈"
    assert crawl.melon_query("(괄호뿐)", "가수") is None

@pytest.mark.parametrize("t,a,mt,ma,same", [
    ("가시", "버즈", "가시", "버즈 (Buzz)", True),
    ("가시(MR)", "버즈", "가시", "버즈", True),
    ("사랑", "다비치,씨야", "사랑", "다비치, 씨야, 지연", True),   # 이름 묶음 규칙
    ("가시", "버즈", "가시", "다른가수", False),
    ("가시", "버즈", "가시나무", "버즈", False),
    ("우산", "비", "우산", "비와이", False),                      # 한 글자는 같아야만
    ("우산", "비", "우산", "비", True),
    ("(MR)", "버즈", "", "버즈", False),                          # 빈 제목 키
    ("인디안 인형처럼", "나미", "인디안 인형처럼", "Nami (나미)", True),   # 괄호 안 별칭
    ("향수", "박인수,이동원", "향수", "이동원, 박인수", True),            # 순서 무관
    ("사랑의 대화", "조갑경,이정석", "사랑의 대화", "이정석, 조갑경", True),
    ("가시", "Buzz", "가시", "버즈 (Buzz)", True),
    ("빙글빙글", "나미", "빙글빙글 (나미)", "YB (윤도현 밴드)", False),
    ("아리랑", "경기도민요", "아리랑", "이수정", False),
    ("그리운 금강산", "가곡", "그리운 금강산", "임선혜, 유채훈", False),
    ("듀엣", "A,B", "듀엣", "A, C", False),                       # 짧은 쪽 이름이 빠짐
    ("노래", "다비치", "노래", "다비치, 씨야, 지연", True),
    ("집시여인", "이치현과벗님들", "집시여인", "이치현과 벗님들", True),
    # TJ 쪽 괄호는 별칭이 아니다: 멤버 곡에 그룹 표지가 붙으면 안 된다
    ("사랑", "태연(소녀시대)", "사랑", "소녀시대 (GIRLS' GENERATION)", False),
    ("X", "A(B)", "X", "C(B)", False),
    ("X", "싹쓰리(유두래곤, 린다G, 비룡)", "X", "비룡", False),
    # 글 일부가 겹친다고 같은 가수가 아니다
    ("사랑", "이수", "사랑", "이수영", False),
    ("Hello", "Eve", "Hello", "Steve Wonder", False),
    ("Home", "Ali", "Home", "Alicia Keys", False),
    ("X", "Various Artists", "X", "Various", False),
    ("X", "Earth, Wind & Fire", "X", "Fire", False),
])
def test_same_song(t, a, mt, ma, same):
    assert crawl.same_song(t, a, mt, ma) is same

def test_parse_search():
    rows = crawl.parse_melon_search(read("melon_search.html"))
    assert rows == [crawl.MelonRow("732519", "가시", "버즈", "300646"),
                    crawl.MelonRow("111", "가시", "다른가수, 둘째", "222"),
                    crawl.MelonRow("4105569", "가로수 그늘 아래 서면", "문명진", "2184016"),  # 실제 제목은 NBSP로 이어져 있다
                    crawl.MelonRow("1981442", "(MR 반주곡) 목로주점 (이연실)", "Various Artists", "101422")]  # 가수가 링크 없는 글

def test_parse_search_empty_and_unknown():
    assert crawl.parse_melon_search(read("melon_empty.html")) == []
    with pytest.raises(crawl.CrawlError):
        crawl.parse_melon_search("<html><body>접근이 차단되었습니다</body></html>")
    with pytest.raises(crawl.CrawlError):
        crawl.parse_melon_search(read("maintenance.html"))

def test_parse_detail():
    assert crawl.parse_melon_detail(read("melon_song.html")) == (
        "https://cdnimg.melon.co.kr/cm2/album/images/003/00/646/300646_20230306155609_500.jpg"
        "?fd4a2cf833b8c2db3192613021e50adb")
    og = '<meta property="og:title" content="a - b"/>'
    assert crawl.parse_melon_detail(og) is None
    assert crawl.parse_melon_detail(og + '<meta property="og:image" content="https://cdnimg.melon.co.kr/resource/image/web/default/noAlbum_500.jpg"/>') is None
    long = "https://cdnimg.melon.co.kr/cm2/album/images/" + "a" * 250
    assert crawl.parse_melon_detail(og + f'<meta property="og:image" content="{long}"/>') is None
    with pytest.raises(crawl.CrawlError):
        crawl.parse_melon_detail("<html>로그인</html>")

def test_parse_song_meta_and_lyrics():
    s = crawl.parse_melon_song(read("melon_song.html"))
    assert s.image.startswith("https://cdnimg.melon.co.kr/cm2/album/images/003/00/646/")
    assert (s.genre, s.released, s.year) == ("록/메탈, 발라드", "2003.05.24", 2003)
    assert s.lyrics == "가짜 첫 줄\n가짜 둘째 줄"

@pytest.mark.parametrize("released, year", [("2003.05", 2003), ("-", None), ("", None), ("0000.00.00", None)])
def test_parse_song_year(released, year):
    og = '<meta property="og:title" content="a - b"/>'
    html = og + f'<div class="section_info"><div class="meta"><dl class="list"><dt>발매일</dt><dd>{released}</dd></dl></div></div>'
    assert crawl.parse_melon_song(html).year == year

def test_parse_song_without_meta_or_lyrics():
    og = '<meta property="og:title" content="a - b"/>'
    other = '<div class="meta"><dl class="list"><dt>장르</dt><dd>플레이리스트</dd></dl></div>'
    assert crawl.parse_melon_song(og + other + '<div class="lyric" id="d_video_summary">  </div>') == (None, None, None, None, None)

def test_parse_song_not_a_song_page():
    with pytest.raises(crawl.CrawlError):
        crawl.parse_melon_song("<html>로그인</html>")

def test_pick_first_match_within_top5():
    R = crawl.MelonRow
    rows = [R("1", "가시", "다른가수", None), R("2", "가시", "버즈", "9"), R("3", "가시", "버즈", "8")]
    assert crawl.pick("가시", "버즈", rows).song_id == "2"
    assert crawl.pick("가시", "없는가수", rows) is None
    six = [R(str(i), "x", "y", None) for i in range(5)] + [R("6", "가시", "버즈", None)]
    assert crawl.pick("가시", "버즈", six) is None

def test_melon_query_normalizes_fullwidth_parens():
    assert crawl.melon_query("가시（MR）", "버즈") == "가시 버즈"

def test_same_song_empty_artist_keys_do_not_match():
    assert crawl.same_song("가시", "???", "가시", "!!!") is False

def _page(*trs):
    return '<form id="frm_defaultList"><table><tbody>' + "".join(trs) + "</tbody></table></form>"

def _trs():
    return [str(tr) for tr in crawl.BeautifulSoup(read("melon_search.html"), "html.parser").select("tbody tr")]

def test_parse_search_skips_unreadable_rows():
    good, bad_id, bad_title = _trs()[0], _trs()[1], _trs()[1]
    bad_id = bad_id.replace('value="111"', 'value="x"')
    bad_title = bad_title.replace('title="가시">가시', ">가시")
    rows = crawl.parse_melon_search(_page(bad_id, good, bad_title))
    assert [r.song_id for r in rows] == ["732519"]

def test_parse_search_fails_when_no_row_readable_or_no_rows():
    bad = _trs()[1].replace('title="가시">가시', ">가시")
    with pytest.raises(crawl.CrawlError):
        crawl.parse_melon_search(_page(bad))
    with pytest.raises(crawl.CrawlError):
        crawl.parse_melon_search(_page())


def test_parse_song_strips_nul():
    html = ('<meta property="og:title" content="a - b"/><div class="section_info"><div class="meta"><dl class="list">'
            '<dt>장르</dt><dd>록\x00</dd></dl></div></div><div id="d_video_summary">가\x00짜</div>')
    s = crawl.parse_melon_song(html)
    assert "\x00" not in (s.genre + s.lyrics) and s.genre == "록" and s.lyrics == "가짜"


@pytest.mark.parametrize("a, ma, same", [
    ("피원하모니(P1Harmony)", "P1Harmony", True),           # TJ 괄호 안 별칭
    ("서리(Seori)(Feat.기리보이)", "Seori", True),
    ("에스파(aespa)(Feat.Ty Dolla $ign)", "aespa, Ty Dolla $ign", True),
    ("크러쉬(Feat.IU)", "IU", False),                        # 객원은 별칭이 아니다
    ("빅나티(서동현)(Prod.그루비룸)", "그루비룸", False),
])
def test_same_song_uses_tj_bracket_alias(a, ma, same):
    assert crawl.same_song("노래", a, "노래", ma) is same


def R(title, artist, sid="1"):
    return crawl.MelonRow(sid, title, artist, "9")


def test_learn_aliases_needs_three_songs_and_skips_generic():
    items = [(f"곡{i}", "IU", [R(f"곡{i}", "아이유")]) for i in range(3)]
    items += [(f"둘{i}", "세븐", [R(f"둘{i}", "SE7EN")]) for i in range(2)]          # 두 곡뿐
    items += [(f"동{i}", "동요", [R(f"동{i}", "김봉학")]) for i in range(3)]          # 뭉뚱그린 가수
    items += [(f"학{i}", "3학년", [R(f"학{i}", "Dr. Cantabile")]) for i in range(3)]
    items += [(f"오{i}", "김선아", [R(f"오{i}", "Various Artists")]) for i in range(3)]
    items += [(f"반{i}", "CCR", [R(f"반{i}", "Hit Tunes Karaoke")]) for i in range(3)]
    items += [(f"다{i}", "박효신", [R(f"다른{i}", "아무개")]) for i in range(3)]        # 제목이 다르면 안 센다
    assert crawl.learn_aliases(items) == {("iu", "아이유")}


def test_pick_uses_learned_alias_only_on_same_title():
    rows = [R("다른 곡", "아이유", "1"), R("이 별로부터", "아이유", "2")]
    assert crawl.pick("이 별로부터", "IU", rows) is None
    assert crawl.pick("이 별로부터", "IU", rows, {("iu", "아이유")}).song_id == "2"
    assert crawl.pick("없는 곡", "IU", rows, {("iu", "아이유")}) is None


def test_same_hangul_bracket_is_group_not_alias():
    assert crawl.same_song("노래", "태연(소녀시대)", "노래", "소녀시대") is False

def test_parse_song_deleted_song_page():
    # 멜론 검색엔 남았지만 지운 곡: 곡 쪽 대신 "존재하지 않는 곡 정보" 알림만 오는 쪽(2026-12-19 安室奈美恵 곡들)
    html = (FIX / "melon_gone.html").read_text(encoding="utf-8")
    with pytest.raises(crawl.MelonGone):
        crawl.parse_melon_song(html)
    with pytest.raises(crawl.CrawlError) as e:  # 다른 이상한 쪽은 지운 곡으로 보지 않는다
        crawl.parse_melon_song("<html>로그인</html>")
    assert not isinstance(e.value, crawl.MelonGone)
