"""TJ 노래방 곡 목록을 PostgreSQL에 넣는 크롤러."""
import re
from dataclasses import dataclass
from datetime import date
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")
UNKNOWN_DATE = date(2000, 1, 1)
NATIONS = ("KOR", "ENG", "JPN")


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
