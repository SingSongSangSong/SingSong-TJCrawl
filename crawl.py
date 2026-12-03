"""TJ 노래방 곡 목록을 PostgreSQL에 넣는 크롤러."""
import json
import re
import time
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from typing import NamedTuple
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup

KST = ZoneInfo("Asia/Seoul")
UNKNOWN_DATE = date(2000, 1, 1)
NATIONS = ("KOR", "ENG", "JPN")
KNOWN_ICONS = {"mr", "live", "mv", "exclusive"}
KNOWN_ICONGUBUN = {"", "MR", "LV", "60", "MEDLEY"}


class CrawlError(Exception):
    """실패로 끝나는 모든 경우."""


class Blocked(CrawlError):
    """403·429."""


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
    return re.sub(r"\s+", " ", re.sub("[​﻿]", "", text)).strip()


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
    """TJ에 보내는 유일한 통로: 응답마다 2초 쉬고, 오류는 두 번만 다시 보낸다."""

    def __init__(self, session=None, sleep=time.sleep):
        self.session = session or requests.Session()
        self.sleep = sleep

    def request(self, method: str, url: str, *, params: dict | None = None,
                data: dict | None = None) -> str:
        for attempt in range(len(RETRY_WAITS) + 1):
            try:
                r = self.session.request(
                    method, url, params=params, data=data, timeout=TIMEOUT,
                    headers={"User-Agent": USER_AGENT})
                status = r.status_code
            except requests.RequestException as e:
                status, err = None, repr(e)
            else:
                err = f"HTTP {status}"
                if 200 <= status < 300:
                    self.sleep(2)
                    return r.text
                if status in (403, 429):
                    raise Blocked(f"{err} {url}")
                if status < 500:
                    raise CrawlError(f"{err} {url}")
            if attempt == len(RETRY_WAITS):
                raise CrawlError(f"{err} {url}")
            self.sleep(RETRY_WAITS[attempt])
