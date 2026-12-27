"""TJ 노래방 곡 목록을 PostgreSQL에 넣는 크롤러."""
import argparse
import json
import os
import re
import sys
import time
import unicodedata
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from datetime import time as dtime
from pathlib import Path
from typing import NamedTuple
from urllib.parse import unquote
from zoneinfo import ZoneInfo

import psycopg
from psycopg.types.json import Jsonb
import requests
from bs4 import BeautifulSoup
from pyproj import Transformer

KST = ZoneInfo("Asia/Seoul")
UNKNOWN_DATE = date(2000, 1, 1)
NATIONS = ("KOR", "ENG", "JPN")
KNOWN_ICONS = {"mr", "live", "mv", "exclusive"}
KNOWN_ICONGUBUN = {"", "MR", "LV", "60", "MEDLEY"}


class CrawlError(Exception):
    """실패로 끝나는 모든 경우."""


class Blocked(CrawlError):
    """403·429."""


class MelonGone(CrawlError):
    """멜론 검색엔 남았지만 지운 곡: 곡 쪽 대신 "존재하지 않는 곡 정보" 알림만 오는 쪽."""


@dataclass(frozen=True)
class Song:
    number: int
    title: str
    artist: str
    is_mr: bool = False
    is_live: bool = False
    country: str | None = None
    published: date | None = None


def clean(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub("[\u200b\ufeff]", "", text)).strip()


def get_chosung(text):
    CHOSUNG_LIST = ['ㄱ','ㄲ','ㄴ','ㄷ','ㄸ','ㄹ','ㅁ','ㅂ','ㅃ',
                    'ㅅ','ㅆ','ㅇ','ㅈ','ㅉ','ㅊ','ㅋ','ㅌ','ㅍ','ㅎ']
    result = []

    for char in text:
        if '가' <= char <= '힣':
            code = ord(char) - ord('가')
            chosung_index = code // 588
            result.append(CHOSUNG_LIST[chosung_index])
        else:
            result.append('')  # 비한글은 초성 생략 (또는 ' '도 가능)

    return ''.join(result)


# ── 로마자 발음(국립국어원 로마자 표기법) ─────────────────────

CHO = "ㄱㄲㄴㄷㄸㄹㅁㅂㅃㅅㅆㅇㅈㅉㅊㅋㅌㅍㅎ"
JONG = " ㄱㄲㄳㄴㄵㄶㄷㄹㄺㄻㄼㄽㄾㄿㅀㅁㅂㅄㅅㅆㅇㅈㅊㅋㅌㅍㅎ"  # 빈칸은 받침 없음
CHO_ROMAN = dict(zip(CHO, "g kk n d tt r m b pp s ss _ j jj ch k t p h".split())) | {"ㅇ": ""}
JUNG_ROMAN = "a ae ya yae eo e yeo ye o wa wae oe yo u wo we wi yu eu ui i".split()
JONG_ROMAN = {" ": "", "ㄱ": "k", "ㄴ": "n", "ㄷ": "t", "ㄹ": "l", "ㅁ": "m", "ㅂ": "p", "ㅇ": "ng"}
JONG_SPLIT = {"ㄳ": "ㄱㅅ", "ㄵ": "ㄴㅈ", "ㄶ": "ㄴㅎ", "ㄺ": "ㄹㄱ", "ㄻ": "ㄹㅁ", "ㄼ": "ㄹㅂ", "ㄽ": "ㄹㅅ",
              "ㄾ": "ㄹㅌ", "ㄿ": "ㄹㅍ", "ㅀ": "ㄹㅎ", "ㅄ": "ㅂㅅ"}
JONG_SOUND = dict(zip("ㄲㅋㄳㄺㅅㅆㅈㅊㅌㅎㅍㄿㅄㄵㄶㄻㄼㄽㄾㅀ", "ㄱㄱㄱㄱㄷㄷㄷㄷㄷㄷㅂㅂㅂㄴㄴㅁㄹㄹㄹㄹ"))
NASAL = {"ㄱ": "ㅇ", "ㄷ": "ㄴ", "ㅂ": "ㅁ"}
I_VOWEL, YEO_VOWEL = 20, 6


def _join(jong: str, cho: str, jung: int) -> tuple[str, str]:
    """앞 글자의 받침과 뒤 글자의 첫소리가 만나 바뀐 (받침, 첫소리)."""
    stay, move = JONG_SPLIT.get(jong, " " + jong)
    if move == "ㅎ" and cho in "ㄱㄷㅈㅅㅇ":  # 좋고 → 조코, 좋은 → 조은, 많이 → 마니
        if cho == "ㅇ":
            return (" ", stay) if stay != " " else (" ", "ㅇ")
        return stay, {"ㄱ": "ㅋ", "ㄷ": "ㅌ", "ㅈ": "ㅊ", "ㅅ": "ㅅ"}[cho]
    if cho == "ㅎ" and (move == "ㅈ" or move == "ㄷ" and jung in (I_VOWEL, YEO_VOWEL)):  # 잊혀 → 이쳐, 닫히 → 다치
        return stay, "ㅊ"
    if cho == "ㅇ" and jong not in " ㅇ":
        if jung == I_VOWEL and move in "ㄷㅌ":  # 같이 → 가치
            move = {"ㄷ": "ㅈ", "ㅌ": "ㅊ"}[move]
        return stay, move
    jong = JONG_SOUND.get(jong, jong)
    if cho == "ㄹ" and jong in "ㄱㄷㅂㅁㅇ":  # 종로 → 종노
        cho = "ㄴ"
    if cho in "ㄴㅁ":
        jong = NASAL.get(jong, jong)
    if (jong, cho) in {("ㄴ", "ㄹ"), ("ㄹ", "ㄴ")}:  # 신라 → 실라
        return "ㄹ", "ㄹ"
    return jong, cho


def _romanize_word(m: re.Match) -> str:
    codes = [ord(c) - ord("가") for c in m.group()]
    cho, jung, jong = [CHO[c // 588] for c in codes], [c // 28 % 21 for c in codes], [JONG[c % 28] for c in codes]
    out = ""
    for i in range(len(codes)):
        first = "l" if cho[i] == "ㄹ" and i and jong[i - 1] == "ㄹ" else CHO_ROMAN[cho[i]]
        if i + 1 < len(codes):
            jong[i], cho[i + 1] = _join(jong[i], cho[i + 1], jung[i + 1])
        out += first + JUNG_ROMAN[jung[i]] + JONG_ROMAN[JONG_SOUND.get(jong[i], jong[i])]
    return out


def romanize(text: str) -> str:
    """한글만 소리 나는 대로 로마자로, 나머지 글자는 그대로."""
    # shortcut: ㄴ이 덧나는 낱말(꽃잎 → kkonnip)은 못 맞힌다, 틀린 발음이 신고되면 예외 표를 둔다
    return re.sub("[가-힣]+", _romanize_word, text)


def make_song(number: int, title: str, artist: str, **rest) -> Song | None:
    title, artist = clean(title), clean(artist)
    if not title or not artist or len(title) > 255 or len(artist) > 255:
        return None
    return Song(number, title, artist, **rest)


# ── 응답 읽기 ──────────────────────────────────────────────

class Row(NamedTuple):
    number: int
    title: str  # 제목·가수는 정리 전 원문
    artist: str
    icons: frozenset[str]


def parse_search_page(html: str) -> tuple[list[Row], int | None]:
    """검색 쪽 HTML → (곡 행, 마지막 쪽 번호). 이 쪽이 마지막이면 None."""
    soup = BeautifulSoup(html, "html.parser")
    if soup.select_one("ul.chart-list-area") is None:
        raise CrawlError("검색 결과 틀(ul.chart-list-area)이 없다: 점검 페이지이거나 모양이 바뀌었다")
    rows = []
    for ul in soup.select("ul.chart-list-area ul.grid-container.list"):
        num = ul.select_one(".num2")
        title = ul.select_one("li.title3 .flex-box > p")
        artist = ul.select_one("li.title4 p")
        number = num.get_text(strip=True) if num else ""
        if not (number.isdecimal() and title and artist):
            raise CrawlError(f"곡 행에서 번호·제목·가수를 못 찾았다: {str(ul)[:200]}")
        icons = frozenset(c for p in ul.select("p.ico") for c in p.get("class", []) if c != "ico")
        rows.append(Row(int(number), title.get_text(), artist.get_text(), icons))
    link = soup.select_one("li.last-page a")
    m = re.search(r"goList\('(\d+)'\)", link.get("onclick", "")) if link else None
    return rows, int(m.group(1)) if m else None


def parse_api(body: str) -> list[dict]:
    try:
        data = json.loads(body)
        code, msg = data.get("resultCode"), data.get("resultMsg")
        items = (data.get("resultData") or {}).get("items")
    except (ValueError, AttributeError):
        raise CrawlError(f"JSON이 아닌 응답: {body[:200]!r}") from None
    if code != "99" or not items:
        raise CrawlError(f"API 실패: resultCode={code!r} resultMsg={msg!r}")
    return items


def song_from_item(item: dict, country: str | None = None) -> Song | None:
    try:
        number = int(item["pro"])
        title, artist = item["indexTitle"], item["indexSong"]
        if not (isinstance(title, str) and isinstance(artist, str)):
            raise TypeError("제목·가수가 문자열이 아니다")
    except (KeyError, TypeError, ValueError) as e:
        raise CrawlError(f"API 항목을 읽을 수 없다: {item!r}") from e
    d = item.get("publishdate")
    try:
        published = date.fromisoformat(d) if d else None
    except (TypeError, ValueError):
        raise CrawlError(f"publishdate를 읽을 수 없다: {d!r}") from None
    return make_song(number, title, artist, is_mr=item.get("icongubun") == "MR",
                     is_live=item.get("icongubun") == "LV", country=country,
                     published=published)


def unknown(values: Iterable[str], known: set[str]) -> dict[str, int]:
    return dict(Counter(v for v in values if v not in known))


USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
TIMEOUT = (10, 120)
RETRY_WAITS = (10, 30)


class TJ:
    """외부 사이트에 보내는 유일한 통로: 기본은 TJ용(응답마다 2초, 오류는 10·30초 뒤 두 번만 다시)이고,
    멜론은 TJ(pause=MELON_PAUSE, retry_waits=(30,), follow_redirects=True)로 쓴다."""

    def __init__(self, session=None, sleep=time.sleep, *, pause=2, retry_waits=RETRY_WAITS,
                 follow_redirects=False):
        self.session = session or requests.Session()
        self.sleep = sleep
        self.pause, self.retry_waits, self.follow_redirects = pause, retry_waits, follow_redirects

    def request(self, method: str, url: str, *, params: dict | None = None,
                data: dict | None = None) -> str:
        for attempt in range(len(self.retry_waits) + 1):
            try:
                r = self.session.request(
                    method, url, params=params, data=data, timeout=TIMEOUT,
                    allow_redirects=self.follow_redirects, headers={"User-Agent": USER_AGENT})
                status = r.status_code
            except requests.RequestException as e:
                status, err = None, repr(e)
            else:
                err = f"HTTP {status}"
                if 200 <= status < 300:
                    self.sleep(self.pause)
                    return r.text
                if status in (403, 406, 429):
                    raise Blocked(f"{err} {url}")
                if status < 500:
                    raise CrawlError(f"{err} {url}")
            if attempt == len(self.retry_waits):
                raise CrawlError(f"{err} {url}")
            self.sleep(self.retry_waits[attempt])


def _strip_paren(text: str) -> str:
    while (out := re.sub(r"\([^()]*\)", "", text)) != text:  # 겹친 괄호는 바깥까지 벗겨질 때까지
        text = out
    return text


def melon_key(text: str) -> str:
    """멜론 비교용 키: 정규화·소문자·괄호 제거·글자와 숫자만."""
    text = _strip_paren(unicodedata.normalize("NFKC", text).lower())
    return "".join(c for c in text if c.isalnum())


def melon_query(title: str, artist: str) -> str | None:
    if not melon_key(title):
        return None
    nfkc = lambda t: _strip_paren(unicodedata.normalize("NFKC", t))
    return " ".join(f"{nfkc(title)} {nfkc(artist)}".split())


def _artist_names(artist: str, aliases: bool = False) -> list[set[str]]:
    """가수 글 → 이름마다 키 집합. 이름은 괄호 밖의 쉼표·&로만 나눈다. aliases(멜론 쪽만)면 괄호 안 글도 별칭 키로 넣는다."""
    names = []
    for name in re.split(r"[,&](?![^()]*\))", unicodedata.normalize("NFKC", artist)):
        keys = {melon_key(name)}
        if aliases:
            keys |= {melon_key(p) for p in re.findall(r"\(([^()]*)\)", name)}
        if keys - {""}:
            names.append(keys - {""})
    return names


def same_song(title: str, artist: str, m_title: str, m_artist: str) -> bool:
    tk = melon_key(title)
    if not tk or tk != melon_key(m_title):
        return False
    a = melon_key(artist)
    if a and a == melon_key(m_artist):
        return True
    # 이름별로 나눠, TJ 쪽 이름이 전부 멜론 쪽에 있으면 같은 가수 (순서 무관, 멜론이 객원을 더 적는 건 허용).
    # 반대 방향은 안 본다: "Earth, Wind & Fire"를 쪼갠 "Fire"가 맞는 줄로 보이면 안 된다
    na, nb = _artist_names(artist), _artist_names(m_artist, aliases=True)
    if na and all(any(x & y for y in nb) for x in na):
        return True
    # TJ 쪽 괄호 안 별칭("피원하모니(P1Harmony)")으로도 본다. 객원·프로듀서 괄호는 별칭이 아니다
    return any(same_song(title, al, m_title, m_artist) for al in _tj_aliases(artist))


def _tj_aliases(artist: str) -> list[str]:
    """괄호 안이 바깥 이름의 다른 글자 표기일 때만 별칭: "피원하모니(P1Harmony)"는 맞고,
    "태연(소녀시대)"처럼 같은 한글이면 소속 그룹일 수 있어 뺀다."""
    text = unicodedata.normalize("NFKC", artist)
    hangul = lambda t: bool(re.search(r"[가-힣]", t))
    outside = _strip_paren(text)
    return [p for p in re.findall(r"\(([^()]*)\)", text)
            if not re.match(r"(?i)\s*(feat|prod|with)\b", p) and hangul(p) != hangul(outside)]


_GENERIC_ARTIST = re.compile(r"(동요|주제가|가곡|민요|찬송가|캐롤|\d+학년)")


def learn_aliases(items, min_songs: int = 3) -> set[tuple[str, str]]:
    """못 찾은 곡의 멜론 후보에서 제목은 같고 가수 글자만 다른 짝(IU ↔ 아이유)을 모은다.
    다른 제목 min_songs곡 이상에서 같은 짝이 나와야 별칭으로 본다(한두 곡은 다른 가수의 리메이크일 수 있다).
    items: (TJ 제목, TJ 가수, 멜론 후보 줄들)"""
    seen: dict[tuple[str, str], set[str]] = {}
    for title, artist, rows in items:
        tk, ak = melon_key(title), melon_key(artist)
        if not tk or not ak or _GENERIC_ARTIST.fullmatch(ak):
            continue
        for r in rows[:5]:
            mk = melon_key(r.artist)
            if melon_key(r.title) == tk and mk and "variousartists" not in mk and "karaoke" not in mk:
                seen.setdefault((ak, mk), set()).add(tk)
    return {pair for pair, titles in seen.items() if len(titles) >= min_songs}


class MelonRow(NamedTuple):
    song_id: str
    title: str
    artist: str  # 가수가 여럿이면 ", "로 이어 붙인다
    album_id: str | None


def _squash(text: str) -> str:
    return " ".join(text.split())  # NBSP 포함 공백을 하나로


def parse_melon_search(html: str) -> list[MelonRow]:
    """멜론 곡 검색 쪽 → 위에서부터 곡 줄. 결과 없음은 [], 다른 쪽이면 CrawlError."""
    soup = BeautifulSoup(html, "html.parser")
    form = soup.select_one("form#frm_defaultList")
    if form is None:
        if soup.select_one("div.section_no_data"):
            return []
        raise CrawlError(f"멜론 검색 쪽이 아니다: 차단·점검이거나 모양이 바뀌었다 ({soup.get_text(' ', strip=True)[:80]})")
    trs = form.select("tbody tr")
    if not trs:
        raise CrawlError("멜론 검색 쪽에 곡 줄이 하나도 없다: 모양이 바뀌었다")
    rows = []
    for tr in trs:
        box = tr.select_one("input.input_check")
        cell = tr.select_one("td.t_left")  # 제목 칸: 가수·앨범 칸은 뒤따르는 td
        title = cell and (cell.select_one("a.fc_gray[title]")
                          or cell.select_one("div.ellipsis > span[title]"))  # 서비스 종료 줄(no_result)은 a가 없다
        names = [a.get_text() for a in tr.select("div#artistName > a.fc_mgray")]
        if not any(n.strip() for n in names):  # 링크 없이 글만 있는 가수 칸 (숨은 span은 빼고 바로 아래 글만)
            box_a = tr.select_one("div#artistName")
            names = box_a.find_all(string=True, recursive=False) if box_a else []
        artist = ", ".join(n for n in map(_squash, names) if n)
        song_id = box.get("value", "") if box else ""
        name = _squash(title["title"]) if title else ""
        if not (song_id.isdecimal() and name and artist):
            continue  # 한 줄이 이상해도 쪽 전체를 멈추지 않는다
        m = re.search(r"goAlbumDetail\('(\d+)'\)", str(tr))
        rows.append(MelonRow(song_id, name, artist, m.group(1) if m else None))
    if not rows:
        raise CrawlError(f"멜론 검색 쪽에서 읽을 수 있는 곡 줄이 하나도 없다: {str(trs[0])[:200]}")
    return rows


class MelonSong(NamedTuple):
    image: str | None
    genre: str | None
    released: str | None
    year: int | None
    lyrics: str | None


def parse_melon_song(html: str) -> MelonSong:
    """멜론 곡 쪽 → 표지·장르·발매일·연도·가사. 없는 값은 None, 곡 쪽이 아니면 CrawlError."""
    soup = BeautifulSoup(html, "html.parser")
    if soup.select_one('meta[property="og:title"]') is None:
        if soup.select_one("input#targetId"):  # 지운 곡·권리침해 임시조치: 경고창만 띄우고 뒤로 가는 쪽
            raise MelonGone("멜론이 지운 곡이다")
        raise CrawlError(f"멜론 곡 쪽이 아니다: 차단·점검이거나 모양이 바뀌었다 ({soup.get_text(' ', strip=True)[:80]})")
    img = soup.select_one('meta[property="og:image"]')
    url = img.get("content", "") if img else ""
    ok = url.startswith("https://cdnimg.melon.co.kr/") and "/album/images/" in url and len(url) <= 255
    # 쪽 아래쪽 플레이리스트 div.meta와 섞이지 않게 section_info 안에서만
    info = {_squash(dt.get_text()): _squash(dd.get_text()) or None
            for dt in soup.select("div.section_info div.meta dl.list dt") if (dd := dt.find_next_sibling("dd"))}
    info = {k: v and v.replace("\x00", "") or None for k, v in info.items()}
    released = info.get("발매일")
    year = int(released[:4]) if released and released[:4].isdecimal() and 1900 <= int(released[:4]) <= 2100 else None
    lyric = soup.select_one("#d_video_summary")
    for br in lyric.find_all("br") if lyric else []:
        br.replace_with("\n")
    lines = [ln.strip() for ln in lyric.get_text().split("\n")] if lyric else []  # get_text는 HTML 주석을 뺀다
    text = "\n".join(ln for ln in lines if ln).replace("\x00", "") or None  # psycopg는 NUL을 받지 않는다
    return MelonSong(url if ok else None, info.get("장르"), released, year, text)


def parse_melon_detail(html: str) -> str | None:
    """멜론 곡 쪽 → 앨범 표지 주소. 기본 그림이거나 모양이 다르면 None, 곡 쪽이 아니면 CrawlError."""
    return parse_melon_song(html).image


def pick(title: str, artist: str, rows: list[MelonRow], aliases: set[tuple[str, str]] = frozenset()) -> MelonRow | None:
    tk, ak = melon_key(title), melon_key(artist)
    return next((r for r in rows[:5] if same_song(title, artist, r.title, r.artist)
                 or (tk and tk == melon_key(r.title) and (ak, melon_key(r.artist)) in aliases)), None)


# ── DB ────────────────────────────────────────────────────

# 공공데이터포털 노래연습장 인허가 API(apis.data.go.kr/1741000/karaoke_rooms/info) 칸:
# MNG_NO 관리번호, BPLC_NM 사업장명, SALS_STTS_CD 영업상태("01"=영업/정상, 그 외는 폐업 등),
# ROAD_NM_ADDR 도로명주소, LOTNO_ADDR 지번주소, CRD_INFO_X/Y 좌표(EPSG:5174, 문자열, 없으면 ""),
# DAT_UPDT_PNT 갱신시점("YYYY-MM-DD HH:MM:SS")
KONO_OPEN = "01"
KONO_COIN = re.compile("코인|코노|동전")
# 중부원점(TM) 좌표 -> 위경도. 만드는 비용이 커서 한 번만 만든다.
_TO_WGS84 = Transformer.from_crs("EPSG:5174", "EPSG:4326", always_xy=True)


@dataclass(frozen=True)
class Kono:
    source_key: str
    name: str
    address: str | None
    lat: float
    lng: float
    open: bool
    name_coin: bool


def to_wgs84(x: float, y: float) -> tuple[float, float]:
    lng, lat = _TO_WGS84.transform(x, y)
    return lat, lng


def kono_key(item: dict) -> str:
    """MNG_NO는 지자체(OPN_ATMY_GRP_CD)마다 1부터 다시 매겨져 겹친다(픽스처에서 확인): 둘을 합쳐야 유일하다."""
    return f"{item['OPN_ATMY_GRP_CD']}-{item['MNG_NO']}"


def kono_from_item(item: dict) -> Kono | None:
    """좌표가 없는 행은 지도에 못 그리니 None."""
    try:
        lat, lng = to_wgs84(float(item.get("CRD_INFO_X")), float(item.get("CRD_INFO_Y")))
    except (TypeError, ValueError):  # 없음("", None)·공백·숫자가 아닌 글자
        return None
    name = clean(item["BPLC_NM"])
    return Kono(kono_key(item), name, item.get("ROAD_NM_ADDR") or item.get("LOTNO_ADDR") or None,
                lat, lng, item.get("SALS_STTS_CD") == KONO_OPEN, bool(KONO_COIN.search(name)))


# 백엔드 schema.sql의 kono와 글자까지 같게 둔다(kono_rating은 백엔드 몫)
KONO_DDL = """create table if not exists kono (
    kono_id bigint generated by default as identity primary key,
    source_key varchar(64) not null unique,   -- 공공데이터 관리번호
    name varchar(255) not null,
    address varchar(512),
    lat double precision not null,
    lng double precision not null,
    open boolean not null default true,
    name_coin boolean not null default false, -- 이름으로 판단한 코인
    updated_at timestamptz not null default now()
);
create index if not exists kono_lat_lng on kono (lat, lng) where open;"""
KONO_URL = "https://apis.data.go.kr/1741000/karaoke_rooms/info"
KONO_PAGE_ROWS = 100  # 이 API의 numOfRows 최대
KONO_DELTA_DAYS = 3


def ensure_kono(conn) -> None:
    conn.execute(KONO_DDL)
    conn.commit()


def upsert_konos(conn, konos: Iterable[Kono]) -> dict:
    """source_key가 같으면 갱신. updated_at은 트리거가 없어 직접 now()."""
    out = {"inserted": 0, "updated": 0}
    for k in konos:
        inserted = conn.execute(
            "INSERT INTO kono (source_key, name, address, lat, lng, open, name_coin) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (source_key) DO UPDATE SET "
            "name = EXCLUDED.name, address = EXCLUDED.address, lat = EXCLUDED.lat, lng = EXCLUDED.lng, "
            "open = EXCLUDED.open, name_coin = EXCLUDED.name_coin, updated_at = now() "
            "RETURNING (xmax = 0)",
            (k.source_key, k.name, k.address, k.lat, k.lng, k.open, k.name_coin)).fetchone()[0]
        out["inserted" if inserted else "updated"] += 1
    return out


def parse_kono_page(body: str) -> tuple[list[dict], int]:
    """(행들, totalCount). 게이트웨이 오류(OpenAPI_ServiceResponse)나 resultCode != 0이면 CrawlError."""
    try:
        data = json.loads(body)
        if "OpenAPI_ServiceResponse" in data:
            raise CrawlError(f"공공데이터 게이트웨이 오류: {data['OpenAPI_ServiceResponse'].get('cmmMsgHeader')}")
        r = data["response"]
        code, msg = r["header"]["resultCode"], r["header"].get("resultMsg")
        if code != "0":
            raise CrawlError(f"공공데이터 API 실패: resultCode={code!r} resultMsg={msg!r}")
        items = (r["body"].get("items") or {}).get("item") or []
        return ([items] if isinstance(items, dict) else items), int(r["body"]["totalCount"])
    except (ValueError, KeyError, TypeError, AttributeError):
        raise CrawlError(f"공공데이터 응답을 읽을 수 없다: {body[:200]!r}") from None


def redact_key(text: str, key: str) -> str:
    """요청 오류 글(requests의 repr 등)에 URL이 통째로 들어오므로 serviceKey를 가린다."""
    text = re.sub(r"serviceKey=[^&\s'\"]*", "serviceKey=***", text)
    return text.replace(key, "***") if key else text


def run_kono_job(conn, http, key: str, now: datetime) -> dict:
    """표가 비었으면 영업 중인 곳 전부, 아니면 최근 3일 안에 바뀐 곳만(폐업은 있는 행만 open=false).
    전체 적재는 끝에서 한 번만 커밋한다: 중간에 죽으면 표가 비어 있어 다음 실행이 전체부터 다시 한다."""
    full = not conn.execute("SELECT EXISTS (SELECT 1 FROM kono)").fetchone()[0]
    cond = ({"cond[SALS_STTS_CD::EQ]": KONO_OPEN} if full else
            {"cond[DAT_UPDT_PNT::GTE]": (now.astimezone(KST) - timedelta(days=KONO_DELTA_DAYS)).strftime("%Y%m%d%H%M%S")})
    s = {"pages": 0, "rows": 0, "no_coord": 0, "bad_rows": 0, "inserted": 0, "updated": 0}
    page = 0
    try:
        while True:
            page += 1
            try:
                body = http.request("GET", KONO_URL, params={
                    "serviceKey": key, "pageNo": page, "numOfRows": KONO_PAGE_ROWS, "returnType": "json", **cond})
            except (CrawlError, requests.RequestException) as e:
                raise CrawlError(redact_key(str(e), key)) from None
            items, total = parse_kono_page(body)
            s["pages"] += 1
            s["rows"] += len(items)
            konos = []
            for it in items:
                try:
                    if it.get("SALS_STTS_CD") != KONO_OPEN:
                        s["updated"] += conn.execute(
                            "UPDATE kono SET open = false, updated_at = now() WHERE source_key = %s",
                            (kono_key(it),)).rowcount
                    elif (k := kono_from_item(it)) is None:
                        s["no_coord"] += 1
                    else:
                        konos.append(k)
                except (KeyError, TypeError, AttributeError):  # 관리번호·이름이 없는 행
                    s["bad_rows"] += 1
            for field, n in upsert_konos(conn, konos).items():
                s[field] += n
            if not full:
                conn.commit()
            if page * KONO_PAGE_ROWS >= total or not items:
                break
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    print(json.dumps(s))
    return s

def connect() -> psycopg.Connection:
    """서버(conf/config.go)와 같은 환경변수 이름. 커밋은 부르는 쪽이 한다."""
    env = os.environ
    missing = [k for k in ("DB_HOST", "DB_USER", "DB_PASSWORD", "DB_NAME") if not env.get(k)]
    if missing:
        raise CrawlError(f"환경변수가 없다: {', '.join(missing)}")
    return psycopg.connect(
        host=env["DB_HOST"], port=env.get("DB_PORT") or "5432", user=env["DB_USER"],
        password=env["DB_PASSWORD"], dbname=env["DB_NAME"],
        sslmode=env.get("DB_SSLMODE") or "disable")


def insert_songs(conn, songs: Iterable[Song]) -> int:
    """곡번호가 아직 없는 곡만 넣는다(입력 안에서는 먼저 나온 것). 넣은 행 수."""
    unique = {}
    for s in songs:
        unique.setdefault(s.number, s)
    if not unique:
        return 0
    have = {r[0] for r in conn.execute("SELECT song_number FROM song_info WHERE song_number = ANY(%s)",
                                       (list(unique),)).fetchall()}
    new = [s for n, s in unique.items() if n not in have]
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO song_info (song_number, song_name, artist_name, is_mr, is_live, country,"
            " song_name_chosung, artist_name_chosung, created_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            [(s.number, s.title, s.artist, s.is_mr, s.is_live, s.country,
              get_chosung(s.title), get_chosung(s.artist),
              datetime.combine(s.published or UNKNOWN_DATE, dtime.min, tzinfo=KST)) for s in new])
        return cur.rowcount if new else 0


# 서버도 읽는 표. 색인까지 든 원본은 SingSong-Backend schema.sql
FOREIGN_NAME_DDL = """create table if not exists song_foreign_name (
    song_info_id bigint primary key,
    name_en text not null default '',     -- 확인된 공식 영어 제목만
    name_roman text not null default '',  -- 크롤러가 계산
    artist_en text not null default '',   -- 확인된 공식 영어 표기만
    updated_at timestamptz not null default now()
);"""


def ensure_foreign_name(conn) -> None:
    conn.execute(FOREIGN_NAME_DDL)
    conn.commit()


def fill_roman(conn) -> int:
    """한글 제목인데 발음이 빈 곡을 채운다. 영어 이름은 건드리지 않는다. 커밋은 하지 않는다. 채운 수."""
    todo = conn.execute(
        "select s.song_info_id, s.song_name from song_info s left join song_foreign_name f using (song_info_id)"
        " where s.deleted_at is null and s.song_name ~ '[가-힣]' and coalesce(f.name_roman, '') = ''").fetchall()
    with conn.cursor() as cur:
        cur.executemany(
            "insert into song_foreign_name (song_info_id, name_roman) values (%s, %s)"
            " on conflict (song_info_id) do update set name_roman = excluded.name_roman, updated_at = now()",
            [(i, romanize(name)) for i, name in todo])
    print(f"발음을 채운 곡 {len(todo)}")
    return len(todo)


def fill_artist_en(conn) -> int:
    """가수 영어 이름이 빈 곡에, 가수가 똑같은 다른 곡의 이름을 옮긴다. 이름이 여러 가지면 두고, 커밋은 하지 않는다. 채운 수."""
    n = conn.execute(
        "with known as (select s.artist_name, min(f.artist_en) as artist_en"
        " from song_info s join song_foreign_name f using (song_info_id) where f.artist_en <> ''"
        " group by 1 having count(distinct f.artist_en) = 1)"
        " insert into song_foreign_name (song_info_id, artist_en)"
        " select s.song_info_id, k.artist_en from song_info s join known k using (artist_name)"
        " left join song_foreign_name f using (song_info_id)"
        " where s.deleted_at is null and coalesce(f.artist_en, '') = ''"
        " on conflict (song_info_id) do update set artist_en = excluded.artist_en, updated_at = now()").rowcount
    print(f"가수 영어 이름을 옮긴 곡 {n}")
    return n


def apply_chart(conn, ranked: list[tuple[int, Song]]) -> int:
    """차트 순위 → tj_score(빠진 곡은 0)와 popularity(감쇠 후 누적). 새로 넣은 행 수."""
    for rank, _ in ranked:
        if not 1 <= rank <= 100:
            raise CrawlError(f"차트 순위가 1~100이 아니다: {rank}")
    inserted = insert_songs(conn, (s for _, s in ranked))
    conn.execute("UPDATE song_info SET tj_score = 0 WHERE tj_score <> 0")
    with conn.cursor() as cur:
        cur.executemany("UPDATE song_info SET tj_score = (101 - %s) / 100.0 WHERE song_number = %s",
                        [(rank, s.number) for rank, s in ranked])
        cur.execute("UPDATE song_info SET popularity = popularity * 0.98 WHERE popularity > 0")
        cur.executemany("UPDATE song_info SET popularity = least(1, popularity + 0.1 * (101 - %s) / 100.0)"
                        " WHERE song_number = %s", [(rank, s.number) for rank, s in ranked])
    return inserted


# ── 모드 ──────────────────────────────────────────────────────

SEARCH_URL = "https://www.tjmedia.com/song/accompaniment_search"
PAGE_SIZE = 100


def fetch_unit(tj, nation: str, digit: str, root: Path) -> int:
    """(나라, 숫자) 하나의 검색 결과 쪽을 모두 파일로 저장한다. 받아 둔 쪽은 건너뛴다. 보낸 요청 수."""
    folder = root / nation / digit
    folder.mkdir(parents=True, exist_ok=True)
    sent, page, last = 0, 1, None
    while last is None or page <= last:
        path = folder / f"{page:04d}.html"
        if path.exists():
            html = path.read_text(encoding="utf-8")
        else:
            html = tj.request("GET", SEARCH_URL, params={
                "pageNo": str(page), "pageRowCnt": str(PAGE_SIZE), "strSotrGubun": "ASC",
                "strSortType": "", "nationType": nation, "strType": "16", "searchTxt": digit})
            sent += 1
        rows, last_page = parse_search_page(html)
        if page == 1:
            last = last_page or 1
            print(f"{nation} {digit}: 총 {last}쪽")
        if not path.exists():
            if not rows:
                raise CrawlError(f"{nation} {digit} {page}쪽: 곡이 없다")
            if page < last and len(rows) != PAGE_SIZE:
                raise CrawlError(f"{nation} {digit} {page}쪽: 곡 {len(rows)}개 (기대 {PAGE_SIZE}개)")
            tmp = path.with_suffix(".html.tmp")
            tmp.write_text(html, encoding="utf-8")
            tmp.replace(path)
        page += 1
    return sent


def build_load(root: Path, dates: Path) -> tuple[list[Song], dict]:
    """저장된 쪽 파일 + 등록일 목록 → (곡, 요약). DB는 쓰지 않는다."""
    files = sorted(root.glob("*/*/*.html"))
    if not files:
        raise CrawlError(f"쪽 파일이 없다: {root}")
    for p in files:
        if p.parent.parent.name not in NATIONS:
            raise CrawlError(f"알 수 없는 나라 폴더: {p}")
    files.sort(key=lambda p: (NATIONS.index(p.parent.parent.name), p))
    songs: dict[int, Song] = {}
    rows_total = 0
    dropped: set[int] = set()  # 곡번호 기준으로 센다
    conflicted: set[int] = set()
    icons: list[str] = []
    seen: set[tuple[Path, int]] = set()  # (단위 폴더, 곡번호)
    dup_in_unit: Counter[str] = Counter()
    for p in files:
        rows, _ = parse_search_page(p.read_text(encoding="utf-8"))
        if not rows:
            raise CrawlError(f"곡이 없는 쪽 파일: {p}")
        nation = p.parent.parent.name
        for r in rows:
            rows_total += 1
            icons.extend(r.icons)
            if (p.parent, r.number) in seen:
                dup_in_unit[f"{nation}/{p.parent.name}"] += 1
            seen.add((p.parent, r.number))
            s = make_song(r.number, r.title, r.artist, is_mr="mr" in r.icons,
                          is_live="live" in r.icons, country=nation)
            if s is None:
                dropped.add(r.number)
            elif r.number not in songs:
                songs[r.number] = s
            elif songs[r.number].country != nation:
                conflicted.add(r.number)
    if not dates.is_file():
        raise CrawlError(f"등록일 파일이 없다: {dates}")
    date_only = 0
    for item in parse_api(dates.read_text(encoding="utf-8")):
        s = song_from_item(item)
        if s is None:
            dropped.add(int(item["pro"]))
        elif s.number in songs:
            songs[s.number] = replace(songs[s.number], published=s.published)
        else:
            songs[s.number] = s
            date_only += 1
    out = list(songs.values())
    summary = {
        "files": len(files), "units": len({p.parent for p in files}), "rows": rows_total, "songs": len(out),
        "by_country": dict(Counter(s.country for s in out)),
        "mr": sum(s.is_mr for s in out), "live": sum(s.is_live for s in out),
        "dated": sum(s.published is not None for s in out), "date_only": date_only,
        "nation_conflicts": len(conflicted), "dropped": len(dropped),
        "unknown_icons": unknown(icons, KNOWN_ICONS), "dup_in_unit": dict(dup_in_unit),
    }
    return out, summary


def run_load(conn, root: Path, dates: Path, dry_run: bool) -> dict:
    """커밋은 하지 않는다. 요약을 출력하고 돌려준다."""
    songs, summary = build_load(root, dates)
    for k, v in summary.items():
        print(f"{k}: {v}")
    if not dry_run:
        summary["inserted"] = insert_songs(conn, songs)
        summary["skipped"] = len(songs) - summary["inserted"]
        print(f"inserted: {summary['inserted']}\nskipped: {summary['skipped']}")
    return summary


MELON_SEARCH_URL = "https://www.melon.com/search/song/index.htm"
MELON_DETAIL_URL = "https://www.melon.com/song/detail.htm"
MELON_PAUSE = 6  # 2026-12-04에 1초 간격으로 약 465번 만에 406으로 막혀 느리게 바꿨다
MELON_EMPTY_LIMIT = 30  # 결과 없음이 이만큼 이어지면 차단이거나 쪽 모양이 바뀐 것으로 보고 멈춘다
MELON_CANARY_Q = "가시 버즈"  # 멜론에 꼭 있는 곡: 결과 없음이 이어질 때 이 검색도 비면 그때 멈춘다
MELON_COUNTRY_ORDER = "case country when 'KOR' then 0 when 'ENG' then 1 when 'JPN' then 2 else 3 end"


def melon_targets(conn) -> list[tuple[int, str, str]]:
    return conn.execute(
        "select song_info_id, song_name, artist_name from song_info "
        f"where melon_song_id is null and deleted_at is null order by {MELON_COUNTRY_ORDER}, "
        "song_number, song_info_id").fetchall()


def read_results(path: Path) -> dict[str, dict]:
    """결과 파일 → {키: 마지막 줄}. 마지막 줄이 깨졌으면(쓰다 끊김) 버리고, 가운데 줄이 깨졌으면 CrawlError."""
    if not path.exists():
        return {}
    with path.open(encoding="utf-8", newline="\n") as f:  # U+2028 같은 글자를 줄 끝으로 보지 않도록 "\n"으로만 나눈다
        texts = f.read().split("\n")
    if texts[-1] == "":
        texts.pop()
    out = {}
    for i, text in enumerate(texts):
        try:
            row = json.loads(text)
            out[row["key"]] = row
        except (ValueError, KeyError, TypeError):
            if i < len(texts) - 1:
                raise CrawlError(f"{path} {i + 1}번째 줄을 읽을 수 없다")
    return out


def run_melon_fetch(http, targets, out: Path, limit: int | None = None) -> dict:
    groups: dict[str, tuple[str, str, str]] = {}  # 키 → (검색어, 제목, 가수)
    stat = dict.fromkeys(("groups", "searched", "found", "not_found", "rematched", "details", "skipped_empty"), 0)
    for _, title, artist in targets:
        q = melon_query(title, artist)
        if q is None:
            stat["skipped_empty"] += 1
        else:
            groups.setdefault(f"{melon_key(title)}\t{melon_key(artist)}", (q, title, artist))
    stat["groups"] = len(groups)
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.exists():  # 쓰다 끊긴 마지막 줄은 지워서, 이어 쓴 줄이 거기에 붙지 않게 한다
        data = out.read_bytes()
        if data and not data.endswith(b"\n"):
            out.write_bytes(data[:data.rfind(b"\n") + 1])
    done = read_results(out)
    images = {r["album_id"]: r["image"] for r in done.values() if r.get("image") and r.get("album_id")}
    empty = 0  # 이어서 결과 없음이던 실제 검색 수 (다시 맞춰 보기는 세지 않는다)
    with out.open("a", encoding="utf-8", newline="\n") as f:
        for n, (key, (q, title, artist)) in enumerate(groups.items(), 1):
            try:
                old = done.get(key)
                if old is None:
                    if limit is not None and stat["searched"] >= limit:
                        break
                    rows = parse_melon_search(http.request("GET", MELON_SEARCH_URL, params={"q": q}))[:5]
                    stat["searched"] += 1
                    empty = 0 if rows else empty + 1
                elif old.get("found") is False and old.get("rows"):
                    rows = [MelonRow(*r) for r in old["rows"]]
                else:
                    continue
                hit = pick(title, artist, rows)
                if old is not None:
                    if hit is None:
                        continue
                    stat["rematched"] += 1
                line = {"key": key, "q": q, "found": hit is not None, "melon_song_id": None, "album_id": None,
                        "image": None, "melon_title": None, "melon_artist": None, "rows": [list(r) for r in rows]}
                if hit:
                    image = images.get(hit.album_id) if hit.album_id else None
                    if image is None:
                        image = parse_melon_detail(http.request("GET", MELON_DETAIL_URL, params={"songId": hit.song_id}))
                        stat["details"] += 1
                        if image and hit.album_id:
                            images[hit.album_id] = image
                    line.update(melon_song_id=hit.song_id, album_id=hit.album_id, image=image,
                                melon_title=hit.title, melon_artist=hit.artist)
                stat["found" if hit else "not_found"] += 1
                f.write(json.dumps(line, ensure_ascii=False) + "\n")
                f.flush()
                if empty >= MELON_EMPTY_LIMIT:
                    raise CrawlError(f"검색 결과 없음이 {MELON_EMPTY_LIMIT}번 이어졌다: 차단이거나 쪽 모양이 바뀌었을 수 있다")
                if n % 100 == 0:
                    print(f"{n}/{len(groups)}묶음 확인, 검색 {stat['searched']}회")
            except CrawlError:
                print(f"멈춘 묶음: {key!r} q={q!r}")
                raise
    print(", ".join(f"{k} {v}" for k, v in stat.items()))
    return stat


def run_melon_load(conn, results: Path, dry_run: bool) -> dict:
    """결과 파일로 song_info의 비어 있는 album·melon_song_id만 채운다. 이미 채워진 곡은 건드리지 않는다."""
    done = read_results(results)
    if not done:
        raise CrawlError(f"{results}에 결과가 없다. melon-fetch를 먼저 돌린다")
    songs = conn.execute("select song_info_id, song_name, artist_name, country from song_info "
                         "where melon_song_id is null and deleted_at is null").fetchall()
    stat = {"result_keys": len(done), "result_found": sum(1 for r in done.values() if r.get("found")),
            "songs_empty": 0, "to_fill": 0, "to_fill_by_country": Counter(), "no_image": 0,
            "not_found": 0, "not_searched": 0, "rejected": 0}
    rows = []
    for song_id, title, artist, country in songs:
        tk, ak = melon_key(title), melon_key(artist)
        if not tk:
            stat["songs_empty"] += 1
        elif (r := done.get(f"{tk}\t{ak}")) is None:
            stat["not_searched"] += 1
        elif not r.get("found"):
            stat["not_found"] += 1
        elif not ((hit := pick(title, artist, [MelonRow(*x) for x in r.get("rows") or []]))
                  and hit.song_id == str(r["melon_song_id"])):  # 지금 규칙으로 다시 확인: 규칙이 바뀌면 받아 둔 결과에도 적용된다
            stat["rejected"] += 1
        else:
            stat["to_fill"] += 1
            stat["to_fill_by_country"][country] += 1
            stat["no_image"] += r.get("image") is None
            rows.append((r.get("image"), str(r["melon_song_id"]), song_id))
    stat["to_fill_by_country"] = dict(stat["to_fill_by_country"])
    if not dry_run:
        stat["updated"] = 0
        for i in range(0, len(rows), 1000):
            with conn.cursor() as cur:
                cur.executemany("UPDATE song_info SET album = COALESCE(NULLIF(album, ''), %s, album), melon_song_id = %s "
                                "WHERE song_info_id = %s AND melon_song_id IS NULL", rows[i:i + 1000])
                stat["updated"] += cur.rowcount
            conn.commit()
    print(", ".join(f"{k} {v}" for k, v in stat.items()))
    return stat


MELON_SEARCH_DDL = """CREATE TABLE IF NOT EXISTS melon_search (
  search_key   text PRIMARY KEY,      -- "정리한 제목\t정리한 가수", 막힘은 '!blocked'
  found        boolean NOT NULL,
  melon_song_id text,
  album_id     text,
  image        text,
  rows         jsonb NOT NULL DEFAULT '[]',  -- 검색 결과 앞 5줄 (규칙 바꾸면 다시 맞춤)
  searched_at  timestamptz NOT NULL DEFAULT now()
)"""
MELON_BLOCK_KEY = "!blocked"
MELON_RETRY_SUFFIX = "\tt"  # 제목만으로 다시 찾은 결과의 search_key 꼬리
MELON_DETAIL_FAIL_LIMIT = 5  # 2024년에 지워진 멜론 id 하나가 한 시간을 멈추게 하지 않되, 쪽 모양이 바뀌면 5곡 안에 멈춘다
MELON_JOB_LIMIT = 450  # 검색+곡 쪽 요청을 합친 한도: 450번 x 6초 = 약 2700초, Job 제한 3300초 안에 끝난다
_MELON_UPSERT = ("INSERT INTO melon_search (search_key, found, melon_song_id, album_id, image, rows, searched_at) "
                 "VALUES (%s, %s, %s, %s, %s, %s, now()) ON CONFLICT (search_key) DO UPDATE SET "
                 "found = EXCLUDED.found, melon_song_id = EXCLUDED.melon_song_id, album_id = EXCLUDED.album_id, "
                 "image = EXCLUDED.image, rows = EXCLUDED.rows, searched_at = now()")


def ensure_melon_search(conn) -> None:
    conn.execute(MELON_SEARCH_DDL)
    conn.commit()


def melon_detail_targets(conn) -> list[tuple[str, list[int]]]:
    """melon_song_id는 있는데 raw_song_info 줄이 없는 곡을 melon_song_id별로 묶는다(가장 작은 song_info_id 순)."""
    return [(r[0], r[1]) for r in conn.execute(
        "select s.melon_song_id, array_agg(s.song_info_id order by s.song_info_id) from song_info s "
        "where s.melon_song_id is not null and s.deleted_at is null "
        "and not exists (select 1 from raw_song_info r where r.song_info_id = s.song_info_id) "
        "group by s.melon_song_id order by min(s.song_info_id)")]


def run_melon_job(conn, http, today: date, limit: int = MELON_JOB_LIMIT) -> dict:
    """멜론 요청(검색+곡 쪽)을 limit번까지 보내 찾은 곡의 album·melon_song_id·장르·연도·가사를 채우고, 결과는 melon_search에 남긴다."""
    stat = dict.fromkeys(("groups", "searched", "found", "not_found", "rematched", "details", "skipped_empty",
                          "stored", "updated", "meta", "detail_failed", "retried", "retry_found", "gone", "checked"), 0)
    if conn.execute("SELECT 1 FROM melon_search WHERE search_key = %s AND (searched_at AT TIME ZONE 'Asia/Seoul')::date = %s",
                    (MELON_BLOCK_KEY, today)).fetchone():
        print("멜론이 막아서 내일까지 쉰다")
        conn.rollback()
        return stat
    pages: dict[str, MelonSong] = {}  # 이번 실행에서 받은 곡 쪽
    queue = melon_detail_targets(conn)
    conn.commit()
    fails = 0
    for sid, ids in queue:  # 이미 찾은 곡은 검색 없이 곡 쪽만 받는다
        if stat["details"] + 1 > limit:
            break
        try:
            html = http.request("GET", MELON_DETAIL_URL, params={"songId": sid})
            stat["details"] += 1  # 보낸 요청은 읽기에 실패해도 센다
            pages[sid] = parse_melon_song(html)
            stat["meta"] += _melon_meta(conn, ids, sid, pages[sid])
            conn.commit()
            fails = 0
        except Blocked:
            conn.rollback()
            conn.execute(_MELON_UPSERT, (MELON_BLOCK_KEY, False, None, None, None, Jsonb([])))
            conn.commit()
            print(f"멈춘 곡: melon_song_id={sid} (멜론이 막음)")
            raise
        except CrawlError as e:  # 이 곡만 계속 실패해 매시간 같은 곳에서 멈추지 않도록 빈 줄을 남긴다
            conn.rollback()
            _melon_meta(conn, ids, sid, MelonSong(None, None, None, None, None))
            conn.commit()
            stat["detail_failed"] += 1
            if isinstance(e, MelonGone):  # 지운 곡이 이어지는 건 쪽 모양이 바뀐 신호가 아니다
                stat["gone"] += 1
            else:
                fails += 1
            print(f"건너뛴 곡: melon_song_id={sid}")
            if fails >= MELON_DETAIL_FAIL_LIMIT:
                raise CrawlError(f"곡 쪽이 {MELON_DETAIL_FAIL_LIMIT}곡 연달아 실패했다: 쪽 모양이 바뀌었을 수 있다")
    groups: dict[str, tuple[str, str, str, list[int]]] = {}  # 키 → (검색어, 제목, 가수, song_info_id들)
    for song_id, title, artist in melon_targets(conn):
        q = melon_query(title, artist)
        if q is None:
            stat["skipped_empty"] += 1
        else:
            groups.setdefault(f"{melon_key(title)}\t{melon_key(artist)}", (q, title, artist, []))[3].append(song_id)
    stat["groups"] = len(groups)
    done = {r[0]: r for r in conn.execute(  # 이번 묶음 것만 읽는다: 표 전체(rows 포함)는 파드 메모리를 넘을 수 있다
        "SELECT search_key, found, melon_song_id, album_id, image, rows FROM melon_search WHERE search_key = ANY(%s)",
        (list(groups),))}
    conn.commit()
    # 못 찾은 묶음의 후보 줄에서 배운 가수 별칭(IU ↔ 아이유). 요청 없이 다시 맞춰 본다
    aliases = learn_aliases((groups[k][1], groups[k][2], [MelonRow(*r) for r in v[5]])
                            for k, v in done.items() if v[1] is False and v[5])
    used = lambda: stat["searched"] + stat["retried"] + stat["details"] + stat["checked"]
    empty = 0
    hits: set[str] = set()  # 이번 실행에 찾은 묶음
    missed: set[str] = set()  # 처음 검색에서 못 찾은 묶음(전에 못 찾은 것 + 이번에 못 찾은 것)

    def handle(key, q, title, artist, ids, old, counter, base) -> bool:
        """한 묶음을 검색(old가 없을 때)하거나 남은 후보 줄로 다시 맞춘다. 요청 한도가 차면 False."""
        nonlocal empty
        recorded = False
        try:
            if old is None:
                if used() + 2 > limit:  # 검색 + 곡 쪽 두 번이 들어갈 자리가 없다
                    return False
                rows = parse_melon_search(http.request("GET", MELON_SEARCH_URL, params={"q": q}))[:5]
                stat[counter] += 1
                empty = 0 if rows else empty + 1
            elif old[1] is False and old[5]:
                rows = [MelonRow(*r) for r in old[5]]
            elif old[1]:
                hit = pick(title, artist, [MelonRow(*r) for r in old[5] or []])
                if hit and hit.song_id == str(old[2]):
                    stat["stored"] += 1
                    stat["updated"] += _melon_fill(conn, ids, old[4], hit.song_id)
                    conn.commit()
                return True
            else:
                return True
            hit = pick(title, artist, rows, aliases)
            if old is not None:
                if hit is None:
                    return True
                if hit.song_id not in pages and used() + 1 > limit:
                    return False  # 다시 맞춤 길은 요청 자리를 미리 잡지 않았다: 기록하지 않아 다음 실행이 다시 맞춘다
                stat["rematched"] += 1
            image = None
            if hit and hit.song_id not in pages:
                html = http.request("GET", MELON_DETAIL_URL, params={"songId": hit.song_id})
                stat["details"] += 1
                try:
                    pages[hit.song_id] = parse_melon_song(html)
                except MelonGone:  # 지운 곡은 후보에서 빼고 못 찾은 것으로 둔다: 하루 실행을 멈추지 않는다
                    stat["gone"] += 1
                    rows = [r for r in rows if r.song_id != hit.song_id]
                    hit = None
            if hit:
                song = pages[hit.song_id]
                image = song.image
                stat["updated"] += _melon_fill(conn, ids, image, hit.song_id)
                stat["meta"] += _melon_meta(conn, ids, hit.song_id, song)
            if old is None and counter == "searched":
                stat["found" if hit else "not_found"] += 1
            elif old is None and hit:
                stat["retry_found"] += 1
            conn.execute(_MELON_UPSERT, (key, hit is not None, hit and hit.song_id, hit and hit.album_id, image,
                                         Jsonb([list(r) for r in rows])))
            conn.commit()
            recorded = True
            (hits if hit else missed).add(base)
            if empty >= MELON_EMPTY_LIMIT:  # 메들리·중국 곡처럼 멜론에 정말 없는 곡이 이어진 것인지 아는 곡 검색으로 가린다
                stat["checked"] += 1
                if parse_melon_search(http.request("GET", MELON_SEARCH_URL, params={"q": MELON_CANARY_Q})):
                    empty = 0
                    return True
                raise CrawlError(f"검색 결과 없음이 {MELON_EMPTY_LIMIT}번 이어졌다: 차단이거나 쪽 모양이 바뀌었을 수 있다")
            return True
        except Blocked:
            conn.rollback()
            conn.execute(_MELON_UPSERT, (MELON_BLOCK_KEY, False, None, None, None, Jsonb([])))
            conn.commit()
            print(f"멈춘 묶음: {key!r} q={q!r} (멜론이 막음)")
            raise
        except CrawlError:
            if not recorded:  # 이 묶음만 계속 실패해 매시간 같은 곳에서 멈추지 않도록 건너뛸 줄을 남긴다
                conn.rollback()
                conn.execute(_MELON_UPSERT, (key, False, None, None, None, Jsonb([])))
                conn.commit()
            print(f"멈춘 묶음: {key!r} q={q!r}")
            raise

    for n, (key, (q, title, artist, ids)) in enumerate(groups.items(), 1):
        if not handle(key, q, title, artist, ids, done.get(key), "searched", key):
            break
        if n % 100 == 0:
            print(f"{n}/{len(groups)}묶음 확인, 검색 {stat['searched']}회")
    else:
        # 처음 검색을 다 돈 뒤에만: 못 찾은 묶음을 제목만으로 한 번 더 찾는다(가수 표기가 달라 검색이 빗나간 곡)
        missed |= {k for k, v in done.items() if v[1] is False}
        keys = [k for k in groups if k in missed and k not in hits]
        retried = {r[0]: r for r in conn.execute(
            "SELECT search_key, found, melon_song_id, album_id, image, rows FROM melon_search WHERE search_key = ANY(%s)",
            ([k + MELON_RETRY_SUFFIX for k in keys],))}
        conn.commit()
        for key in keys:
            _, title, artist, ids = groups[key]
            rk = key + MELON_RETRY_SUFFIX
            if not handle(rk, melon_query(title, ""), title, artist, ids, retried.get(rk), "retried", key):
                break
    print(", ".join(f"{k} {v}" for k, v in stat.items()))
    return stat


def _melon_fill(conn, ids: list[int], image: str | None, melon_song_id: str) -> int:
    with conn.cursor() as cur:
        cur.executemany("UPDATE song_info SET album = COALESCE(NULLIF(album, ''), %s, album), melon_song_id = %s "
                        "WHERE song_info_id = %s AND melon_song_id IS NULL", [(image, melon_song_id, i) for i in ids])
        return cur.rowcount


def _melon_meta(conn, ids: list[int], melon_song_id: str, song: MelonSong) -> int:
    """빈 장르·연도를 채우고, raw_song_info 줄이 없는 곡엔 가사 줄을 넣는다. 넣은 줄 수. 커밋은 하지 않는다."""
    genre = song.genre and song.genre[:100]
    conn.execute("UPDATE song_info SET album = COALESCE(NULLIF(album, ''), %s, album), genre = COALESCE(genre, %s), "
                 "year = COALESCE(year, %s) WHERE song_info_id = ANY(%s)", (song.image, genre, song.year, ids))
    with conn.cursor() as cur:
        cur.execute("INSERT INTO raw_song_info (song_number, song_name, artist_name, melon_song_id, album, genre, lyrics, "
                    "year, song_info_id) SELECT s.song_number, s.song_name, s.artist_name, %s, %s, %s, %s, %s, s.song_info_id "
                    "FROM song_info s WHERE s.song_info_id = ANY(%s) AND NOT EXISTS "
                    "(SELECT 1 FROM raw_song_info r WHERE r.song_info_id = s.song_info_id)",
                    (melon_song_id, song.image, song.genre, song.lyrics, song.released, ids))
        return cur.rowcount


NEW_URL = "https://www.tjmedia.com/legacy/api/newSongOfMonth"
CHART_URL = "https://www.tjmedia.com/legacy/api/topAndHot100"


def warn_unknown_icongubun(items: list[dict]) -> None:
    odd = unknown((str(i.get("icongubun", "")) for i in items), KNOWN_ICONGUBUN)
    if odd:
        print(f"경고: 처음 보는 icongubun {odd}")


def run_new(conn, tj, today: date) -> int:
    """지난달 신곡을 넣는다. 커밋은 하지 않는다. 새로 넣은 수."""
    last_month = today.replace(day=1) - timedelta(days=1)
    items = parse_api(tj.request("POST", NEW_URL, data={"searchYm": last_month.strftime("%Y%m")}))
    warn_unknown_icongubun(items)
    songs = [s for s in map(song_from_item, items) if s]
    if not songs:
        raise CrawlError("신곡에 쓸 수 있는 곡이 없다")
    inserted = insert_songs(conn, songs)
    print(f"받은 곡 {len(items)}, 넣은 곡 {inserted}, 글자 문제로 뺀 곡 {len(items) - len(songs)}")
    return inserted


def run_chart(conn, tj, today: date) -> int:
    """주간 TOP100을 tj_score로 반영한다. 커밋은 하지 않는다. 새로 넣은 수."""
    items = parse_api(tj.request("POST", CHART_URL, data={
        "chartType": "TOP", "searchStartDate": (today - timedelta(days=30)).isoformat(),
        "searchEndDate": today.isoformat(), "strType": "1"}))
    warn_unknown_icongubun(items)
    ranked = []
    for item in items:
        if song := song_from_item(item, country="KOR"):
            try:
                ranked.append((int(item["rank"]), song))
            except (KeyError, TypeError, ValueError) as e:
                raise CrawlError(f"차트 순위를 읽을 수 없다: {e!r}") from e
    if not ranked:  # apply_chart가 빠진 곡을 전부 0으로 만들기 때문에 빈 차트는 막는다
        raise CrawlError("차트에 쓸 수 있는 곡이 없다")
    inserted = apply_chart(conn, ranked)
    print(f"받은 곡 {len(items)}, 넣은 곡 {inserted}, 글자 문제로 뺀 곡 {len(items) - len(ranked)}")
    return inserted


MELON_LIKE_URL = "https://www.melon.com/commonlike/getSongLike.json"
MELON_LIKE_BATCH = 100  # 2026-12-20에 id 100개를 한 번에 보내 100개가 다 돌아오는 것을 확인했다


def melon_like_ids(conn) -> list[str]:
    """숫자인 melon_song_id를 중복 없이: 좋아요가 비었거나 0인 곡이 있는 id를 먼저."""
    return [r[0] for r in conn.execute(
        "select melon_song_id from song_info where deleted_at is null and melon_song_id ~ '^[0-9]+$' "
        "group by melon_song_id order by bool_or(coalesce(melon_likes, 0) = 0) desc, melon_song_id")]


def run_melon_likes(conn, http, batch: int = MELON_LIKE_BATCH, limit: int | None = None) -> dict:
    """멜론 좋아요 수를 batch개씩 받아 같은 melon_song_id의 song_info.melon_likes를 고친다(묶음마다 커밋).
    멜론이 안 돌려준 id는 그대로 둔다. 막히면(Blocked) 끝난 묶음은 남기고 그대로 던진다."""
    stat = {"requests": 0, "ids": 0, "updated": 0}
    ids = melon_like_ids(conn)
    conn.commit()
    for i in range(0, len(ids), batch):
        if limit is not None and stat["requests"] >= limit:
            break
        chunk = ids[i:i + batch]
        try:
            body = http.request("GET", f"{MELON_LIKE_URL}?contsIds={','.join(chunk)}")
        except Blocked:
            print(f"멈춘 묶음: {chunk[0]}부터 {len(chunk)}개 (멜론이 막음) {stat}")
            raise
        stat["requests"] += 1
        try:
            rows = [(int(r["SUMMCNT"]), str(r["CONTSID"])) for r in json.loads(body)["contsLike"]]
        except (ValueError, KeyError, TypeError) as e:
            raise CrawlError(f"좋아요 응답을 읽을 수 없다: {e!r} {body[:100]!r}")
        stat["ids"] += len(rows)
        for cnt, sid in rows:
            stat["updated"] += conn.execute(
                "update song_info set melon_likes = %s where melon_song_id = %s and melon_likes is distinct from %s",
                (cnt, sid, cnt)).rowcount
        conn.commit()
    print(stat)
    return stat


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="crawl.py")
    sub = ap.add_subparsers(dest="mode", required=True)
    f = sub.add_parser("backfill-fetch", help="검색 결과 쪽을 파일로 받는다")
    f.add_argument("--nation", required=True, choices=NATIONS)
    f.add_argument("--digit", required=True, choices=list("0123456789"))
    f.add_argument("--pages", type=Path, default=Path("data/pages"))
    l = sub.add_parser("backfill-load", help="저장된 쪽 파일을 DB에 넣는다")
    l.add_argument("--dry-run", action="store_true")
    l.add_argument("--pages", type=Path, default=Path("data/pages"))
    l.add_argument("--dates", type=Path, default=Path("data/audit-2026-12-03/newsong_201001.body"))
    m = sub.add_parser("melon-fetch", help="멜론에서 앨범 표지 주소를 찾아 파일에 쌓는다(이어 받기)")
    m.add_argument("--out", type=Path, default=Path("data/melon/results.jsonl"))
    m.add_argument("--limit", type=int)
    m.add_argument("--pause", type=float, default=MELON_PAUSE, help="요청 사이 쉬는 초")
    ml = sub.add_parser("melon-load", help="멜론 결과로 비어 있는 album·melon_song_id를 채운다")
    ml.add_argument("--dry-run", action="store_true")
    ml.add_argument("--results", type=Path, default=Path("data/melon/results.jsonl"))
    mj = sub.add_parser("melon", help="멜론을 한도만큼 검색해 곡을 바로 채운다(CronJob용)")
    mj.add_argument("--limit", type=int, default=MELON_JOB_LIMIT, help="한 번에 보낼 멜론 요청(검색+곡 쪽) 최대 횟수")
    mj.add_argument("--pause", type=float, default=MELON_PAUSE, help="요청 사이 쉬는 초")
    ml2 = sub.add_parser("melon-likes", help="멜론 좋아요 수로 song_info.melon_likes를 채우고 고친다(CronJob용)")
    ml2.add_argument("--batch", type=int, default=MELON_LIKE_BATCH, help="요청 하나에 보낼 id 수")
    ml2.add_argument("--limit", type=int, help="이번에 보낼 요청 최대 횟수")
    ml2.add_argument("--pause", type=float, default=MELON_PAUSE, help="요청 사이 쉬는 초")
    sub.add_parser("kono", help="공공데이터 노래연습장을 kono 표에 넣는다(CronJob용, DATA_GO_KR_KEY 필요)")
    sub.add_parser("new", help="지난달 신곡을 넣는다")
    sub.add_parser("chart", help="주간 TOP100을 tj_score에 반영한다")
    sub.add_parser("roman", help="한글 제목의 로마자 발음과 가수 영어 이름을 채운다(new·chart도 끝에 한다)")
    args = ap.parse_args(argv)
    try:
        if args.mode == "backfill-fetch":
            print(f"요청 {fetch_unit(TJ(), args.nation, args.digit, args.pages)}회")
        elif args.mode == "melon-fetch":
            with connect() as conn:  # 이틀 걸리는 받기 동안 연결을 잡고 있지 않도록 읽고 바로 닫는다
                targets = melon_targets(conn)
            run_melon_fetch(TJ(pause=args.pause, retry_waits=(30,), follow_redirects=True), targets, args.out, args.limit)
        elif args.mode == "melon-load":
            with connect() as conn:
                run_melon_load(conn, args.results, args.dry_run)
        elif args.mode == "melon":
            with connect() as conn:
                ensure_melon_search(conn)
                run_melon_job(conn, TJ(pause=args.pause, retry_waits=(30,), follow_redirects=True),
                              datetime.now(KST).date(), args.limit)
        elif args.mode == "melon-likes":
            with connect() as conn:
                run_melon_likes(conn, TJ(pause=args.pause, retry_waits=(30,), follow_redirects=True),
                                batch=args.batch, limit=args.limit)
        elif args.mode == "kono":
            key = unquote(os.environ.get("DATA_GO_KR_KEY", ""))
            if not key:
                raise CrawlError("환경변수가 없다: DATA_GO_KR_KEY")
            with connect() as conn:
                ensure_kono(conn)
                run_kono_job(conn, TJ(), key, datetime.now(KST))
        elif args.mode in ("new", "chart", "roman"):
            with connect() as conn:  # DB 설정 오류가 TJ 요청보다 먼저 드러나도록 먼저 연결
                if args.mode != "roman":
                    run = run_new if args.mode == "new" else run_chart
                    run(conn, TJ(), datetime.now(KST).date())
                    conn.commit()  # 발음 채우기가 실패해도 곡과 차트는 남긴다
                try:
                    ensure_foreign_name(conn)
                    fill_roman(conn)
                    fill_artist_en(conn)
                except psycopg.Error as e:
                    raise CrawlError(f"발음과 가수 영어 이름을 채우지 못했다. 나머지는 저장했으니 crawl.py roman만 다시 돌린다: {e}") from e
        elif args.dry_run:
            run_load(None, args.pages, args.dates, True)
        else:
            with connect() as conn:  # 정상 종료 시 커밋, 예외 시 되돌림
                run_load(conn, args.pages, args.dates, False)
    except CrawlError as e:
        print(f"오류: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
