# TJ 크롤러 새로 쓰기 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 옛 크롤러를 지우고 `crawl.py` 하나(모드 4개)로 다시 써서, TJ 전체 곡 채우기·매일 신곡·매주 가요 차트를 PostgreSQL `song_info`에 넣을 수 있게 한다.

**Architecture:** 파일 하나(`crawl.py`)에 읽기(HTML·JSON → 곡), 요청(2초 간격·재시도 규칙), DB 쓰기(곡번호 하나에 행 하나), 모드 4개를 둔다. 전체 채우기는 "받아서 파일로 저장"과 "파일을 읽어 DB에 넣기"로 나눠, 읽는 코드를 고쳐도 TJ에 다시 요청하지 않는다. 이 계획은 만들기까지이고, 전체 채우기를 실제로 돌리는 일은 계획 밖이다(설계 8절).

**Tech Stack:** Python 3.13, `requests==2.34.2`, `beautifulsoup4==4.15.0`, `psycopg[binary]==3.3.9`, 테스트 `pytest==9.2.0`, PostgreSQL 18, Docker, GitHub Actions(GHCR), Helm(my-k8s-platform).

**Spec:** `docs/superpowers/specs/2026-12-03-crawler-rewrite-design.md` (이 레포)

## Global Constraints

- **구현 중에는 TJ(`tjmedia.com`)에 요청을 한 번도 보내지 않는다.** 테스트는 가짜 세션·가짜 응답만 쓴다. `python crawl.py new|chart|backfill-fetch`를 실제로 실행하지 않는다.
- **이 레포는 공개다.** `data/` 아래 파일(받은 쪽, 39,282곡 목록)과 비밀 값은 커밋하지 않는다. 커밋 전에 `git status --short`에 `data/`가 없는지 본다. `tests/fixtures/`에는 아래에 적은 곡 몇 개만 둔다.
- TJ 요청 사이 2초 이상, 동시 요청 없음(스레드·비동기 금지), User-Agent는 일반 크롬 값.
- 타임아웃 연결 10초·읽기 120초. 네트워크 오류와 5xx만 10초·30초 뒤 두 번까지 다시 보낸다. 403·429는 바로 끝난다.
- DB에 쓰는 컬럼은 `song_number, song_name, artist_name, is_mr, is_live, country, song_name_chosung, artist_name_chosung, created_at`뿐이고, `tj_score`는 차트 모드만 고친다.
- 곡번호 하나에 행 하나. 이미 있는 곡번호는 값이 달라도 그대로 둔다.
- `country`는 `KOR`·`ENG`·`JPN` 또는 NULL. `created_at`은 TJ 등록일의 한국 시간 0시, 모르면 `2000-01-01`.
- 한 번의 실행은 한 트랜잭션이다. 실패하면 0이 아닌 종료 코드로 끝난다.
- DB 환경변수 이름은 서버와 같다: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `DB_SSLMODE`.
- 라이브러리는 위 세 개만, 버전 고정. 새 의존성을 더하지 않는다.
- 작업 브랜치는 `claude/crawler-rewrite`. 푸시·PR·머지는 이 계획에 없다(사용자가 말할 때 한다).
- DB 테스트는 건너뛰지 않고 실제로 돌린다. 로컬 DB:
  `docker run -d --rm --name tjcrawl-pg -e POSTGRES_PASSWORD=postgres -p 54329:5432 postgres:18`
  `export TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:54329/postgres`
- 테스트 실행: `.venv/bin/pytest -q` (환경: `uv venv --python 3.13 .venv && uv pip install --python .venv/bin/python -r requirements.txt -r requirements-dev.txt`)

## Review Focus

설계가 말하지 않았지만 실제로 만날 입력이다. 각 줄의 테스트는 괄호 안 작업에 들어 있다.

1. TJ가 HTTP 200으로 점검 페이지나 빈 본문을 준다(JSON이 아님) → 실패로 끝나고 DB는 그대로다. (Task 2 `test_api_failure_raises`, Task 7 `test_new_fails_on_bad_response_and_writes_nothing`)
2. 한 응답·한 묶음 안에 같은 곡번호가 두 번 나온다 → 행은 하나다. (Task 4 `test_same_number_never_twice`)
3. 받기가 중간에 죽어 반쯤 쓴 파일이 남는다 → 다음 실행이 그 쪽을 "받았다"고 보지 않는다. (Task 5 `test_fetch_leaves_no_partial_file`, Task 6 `test_build_load_fails_on_file_with_no_songs`)
4. 403·429가 아닌 4xx(404 등) → 다시 보내지 않고 실패한다. (Task 3 `test_other_4xx_fails_without_retry`)
5. DB 환경변수가 빠졌다 → 빠진 이름을 말하고 끝나며, TJ에는 요청하지 않는다. (Task 4 `test_connect_names_missing_env`, Task 7 `test_main_fails_before_any_request_when_db_env_missing`)

## File Structure

| 파일 | 역할 |
|---|---|
| `crawl.py` | 전부. 위에서부터 상수 → 글자·곡 → 읽기 → 요청 → DB → 모드 → `main` |
| `tests/conftest.py` | 가짜 검색 쪽 만들기(`search_html`), DB 연결 픽스처(`conn`) |
| `tests/song_info.sql` | 백엔드 `schema.sql`의 `song_info` 정의 복사본(테스트 전용) |
| `tests/fixtures/` | 실제 응답에서 곡 몇 개만 남긴 조각 5개 |
| `tests/test_*.py` | 작업별 테스트 |
| `requirements.txt`, `requirements-dev.txt` | 고정한 버전 |
| `Dockerfile`, `.dockerignore`, `.github/workflows/image.yml`, `README.md` | 이미지·워크플로·실행 순서 |
| (다른 레포) my-k8s-platform `argocd-apps/charts/singsong/…` | CronJob 두 개, Job 실패 알림 |

지우는 파일: `TJCrawlingService.py`, `run_crawling.py`, `.github/workflows/`의 기존 Docker Hub 워크플로.

---

### Task 1: 뼈대, 글자 정리, 곡 자료형

**Files:**
- Delete: `TJCrawlingService.py`, `run_crawling.py`
- Create: `crawl.py`, `requirements-dev.txt`, `tests/test_text.py`
- Modify: `requirements.txt`, `.gitignore`

**Interfaces:**
- Produces:
  - 상수 `KST = ZoneInfo("Asia/Seoul")`, `UNKNOWN_DATE = date(2000, 1, 1)`, `NATIONS = ("KOR", "ENG", "JPN")`
  - `class CrawlError(Exception)` — "실패로 끝난다"는 전부 이것이다. `class Blocked(CrawlError)` — 403·429.
  - `@dataclass(frozen=True) class Song`: `number: int`, `title: str`, `artist: str`, `is_mr: bool = False`, `is_live: bool = False`, `country: str | None = None`, `published: date | None = None`
  - `clean(text: str) -> str`
  - `get_chosung(text: str) -> str`
  - `make_song(number: int, title: str, artist: str, **rest) -> Song | None`

- [ ] **Step 1: 파일 정리와 환경**

`TJCrawlingService.py`의 `get_chosung`(46~59줄) 본문을 먼저 복사해 둔 뒤 두 파일을 `git rm`한다.
`requirements.txt`를 아래 세 줄로 바꾼다.

```
requests==2.34.2
beautifulsoup4==4.15.0
psycopg[binary]==3.3.9
```

`requirements-dev.txt`: `pytest==9.2.0` 한 줄. `.gitignore`에 `data/`, `.venv`, `.pytest_cache`를 더한다(`data/`는 지금 내 컴퓨터의 `.git/info/exclude`에만 있어서 다른 사람에게는 보호가 없다). Global Constraints의 명령으로 `.venv`를 만든다.

- [ ] **Step 2: 실패하는 테스트 쓰기** — `tests/test_text.py`

```python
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
```

- [ ] **Step 3: 실패 확인** — `.venv/bin/pytest -q tests/test_text.py` → `ModuleNotFoundError: No module named 'crawl'`

- [ ] **Step 4: `crawl.py`에 위 Interfaces를 구현한다**

`clean`: U+200B·U+FEFF를 지우고, 이어진 공백(탭 포함)을 하나로 줄이고, 앞뒤를 자른다. `get_chosung`은 옛 본문을 그대로 옮긴 모듈 함수다(한글이 아닌 글자는 버린다). `make_song`은 제목·가수에 `clean`을 적용하고, 둘 중 하나가 비었거나 255자를 넘으면 `None`을 돌려준다. 건수 세기는 부르는 쪽이 한다.

- [ ] **Step 5: 통과 확인** — `.venv/bin/pytest -q tests/test_text.py` → `4 passed`

- [ ] **Step 6: 커밋**

```bash
git add crawl.py tests requirements.txt requirements-dev.txt .gitignore   # 지운 두 파일은 git rm 때 이미 올라갔다
git status --short   # data/ 가 보이면 멈춘다
git commit -m "refactor: replace old crawler with crawl.py skeleton"
```

---

### Task 2: 응답 읽기 (검색 쪽 HTML, 신곡·차트 JSON)

**Files:**
- Create: `tests/fixtures/search_one_mr.html`, `search_first.html`, `maintenance.html`, `newsong.json`, `chart.json`, `tests/test_parse.py`
- Modify: `crawl.py`

**Interfaces:**
- Consumes: `Song`, `make_song`, `CrawlError`
- Produces:
  - `class Row(NamedTuple)`: `number: int`, `title: str`, `artist: str`, `icons: frozenset[str]` — 제목·가수는 정리 전 원문
  - `parse_search_page(html: str) -> tuple[list[Row], int | None]` — 두 번째 값은 마지막 쪽 번호, 이 쪽이 마지막이면 `None`
  - `parse_api(body: str) -> list[dict]` — `resultData.items`
  - `song_from_item(item: dict, country: str | None = None) -> Song | None`
  - `unknown(values: Iterable[str], known: set[str]) -> dict[str, int]`
  - `KNOWN_ICONS = {"mr", "live", "mv", "exclusive"}`, `KNOWN_ICONGUBUN = {"", "MR", "LV", "60", "MEDLEY"}`

- [ ] **Step 1: 조각 파일 만들기** (원본은 `data/audit-2026-12-03/`, 커밋하지 않는 폴더)

| 조각 | 원본 | 남기는 것 |
|---|---|---|
| `search_one_mr.html` | `search_num62485_b.body` | `<ul class="chart-list-area …">…</ul>` 전체와 `<div class="pagenation">…</div>` 전체. `<html><body>`로 감싼다 |
| `search_first.html` | `search_num6248.body` | 같은 두 덩어리. 단 곡 행은 앞의 3개(86248, 76248, 62488)만 |
| `maintenance.html` | `legacy_search.body` | `<title>서비스 점검중입니다</title>`가 든 `<head>`와 빈 `<body>` |
| `newsong.json` | `newsong.body` | `resultCode`, `resultMsg`, `resultData.items`의 첫 2개와 마지막 1개. 항목에는 `pro, indexTitle, indexSong, icongubun, publishdate`만 |
| `chart.json` | `chart_top_kor.body` | 같은 틀. 항목은 순위 1, 84, 100. 필드는 `rank, pro, indexTitle, indexSong, icongubun` |

원문 글자(U+200B 포함)는 고치지 않는다. JSON은 `ensure_ascii=False`로 쓴다.

- [ ] **Step 2: 실패하는 테스트 쓰기** — `tests/test_parse.py`

```python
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
```

- [ ] **Step 3: 실패 확인** — `.venv/bin/pytest -q tests/test_parse.py` → `AttributeError: module 'crawl' has no attribute 'parse_search_page'` 등

- [ ] **Step 4: 구현** (BeautifulSoup `html.parser`. 아래 선택자는 받아 둔 실제 쪽 7개로 확인했다)

`parse_search_page`:
- 목록 틀 `ul.chart-list-area`가 없으면 `CrawlError`(점검 페이지, 모양 변경).
- 곡 행은 그 안의 `ul.grid-container.list`.
- 곡번호 `.num2`의 글자(`get_text`가 강조 태그를 벗긴다) → `int`. 제목 `li.title3 .flex-box > p`, 가수 `li.title4 p`.
- 표시: 행 안 `p.ico`의 클래스 이름에서 `ico`를 뺀 것들.
- 행에서 번호·제목·가수 중 하나라도 못 찾으면 `CrawlError`(기본값으로 넘어가지 않는다).
- 마지막 쪽: `li.last-page a`의 `onclick`에서 `goList('N')`의 N. 그 링크나 `onclick`이 없으면 `None`.

`parse_api`: JSON이 아니거나, `resultCode != "99"`이거나, `resultData.items`가 없거나 비었으면 `CrawlError`(받은 `resultCode`·`resultMsg`를 메시지에 넣는다).

`song_from_item`: `pro` → 번호(`int`), `indexTitle`, `indexSong`, `icongubun == "MR"` → MR, `== "LV"` → 라이브, `publishdate`(`YYYY-MM-DD`, 없으면 `None`). `make_song`을 거친다.

- [ ] **Step 5: 통과 확인** — `.venv/bin/pytest -q` → 전부 통과

- [ ] **Step 6: 커밋** — `git add crawl.py tests && git status --short && git commit -m "feat: parse TJ search pages and API responses"`

---

### Task 3: TJ 요청 함수

**Files:**
- Modify: `crawl.py`
- Create: `tests/test_request.py`

**Interfaces:**
- Consumes: `CrawlError`, `Blocked`
- Produces:
  - `USER_AGENT` (일반 크롬 문자열)
  - `class TJ`: `__init__(self, session=None, sleep=time.sleep)`, `request(self, method: str, url: str, *, params: dict | None = None, data: dict | None = None) -> str` (응답 본문 글자)

- [ ] **Step 1: 실패하는 테스트 쓰기** — `tests/test_request.py`

```python
import pytest
import requests

import crawl


class Resp:
    def __init__(self, status, text=""):
        self.status_code, self.text = status, text


class Session:
    def __init__(self, *outcomes):
        self.outcomes, self.calls = list(outcomes), []

    def request(self, method, url, **kw):
        self.calls.append((method, url, kw))
        o = self.outcomes.pop(0)
        if isinstance(o, Exception):
            raise o
        return o


def make(*outcomes):
    sleeps, s = [], Session(*outcomes)
    return crawl.TJ(session=s, sleep=sleeps.append), s, sleeps


def test_two_seconds_after_each_response():
    tj, _, sleeps = make(Resp(200, "a"), Resp(200, "b"))
    assert tj.request("GET", "u") == "a" and tj.request("GET", "u") == "b"
    assert sleeps == [2, 2]


def test_sends_browser_ua_and_timeouts():
    tj, s, _ = make(Resp(200))
    tj.request("POST", "u", data={"k": "v"})
    kw = s.calls[0][2]
    assert kw["timeout"] == (10, 120)
    assert "Chrome" in kw["headers"]["User-Agent"]
    assert kw["data"] == {"k": "v"}


@pytest.mark.parametrize("status", [403, 429])
def test_blocked_stops_without_retry(status):
    tj, s, _ = make(Resp(status), Resp(200))
    with pytest.raises(crawl.Blocked):
        tj.request("GET", "u")
    assert len(s.calls) == 1


def test_5xx_and_network_errors_retry_twice_then_fail():
    tj, s, sleeps = make(Resp(503), requests.ConnectionError(), Resp(500))
    with pytest.raises(crawl.CrawlError):
        tj.request("GET", "u")
    assert len(s.calls) == 3 and sleeps == [10, 30]


def test_retry_then_success():
    tj, _, sleeps = make(requests.Timeout(), Resp(200, "ok"))
    assert tj.request("GET", "u") == "ok"
    assert sleeps == [10, 2]


def test_other_4xx_fails_without_retry():
    tj, s, _ = make(Resp(404), Resp(200))
    with pytest.raises(crawl.CrawlError):
        tj.request("GET", "u")
    assert len(s.calls) == 1
```

- [ ] **Step 2: 실패 확인** — `.venv/bin/pytest -q tests/test_request.py` → `AttributeError: … 'TJ'`

- [ ] **Step 3: `TJ`를 구현한다**

`session`이 없으면 `requests.Session()`을 만든다. 한 번의 `request`는 많아야 3번 보낸다. 2xx면 `sleep(2)` 뒤 본문을 돌려준다. 403·429는 `Blocked`. 5xx와 `requests.RequestException`은 `sleep(10)`, `sleep(30)` 뒤 다시 보내고, 세 번째도 실패하면 `CrawlError`. 그 밖의 상태 코드는 바로 `CrawlError`. 메시지에 상태 코드와 주소를 넣는다.

- [ ] **Step 4: 통과 확인** — `.venv/bin/pytest -q` → 전부 통과

- [ ] **Step 5: 커밋** — `git add crawl.py tests && git commit -m "feat: single TJ request function with spacing and retry rules"`

---

### Task 4: DB 쓰기

**Files:**
- Create: `tests/song_info.sql`, `tests/conftest.py`, `tests/test_db.py`
- Modify: `crawl.py`

**Interfaces:**
- Consumes: `Song`, `get_chosung`, `KST`, `UNKNOWN_DATE`, `CrawlError`
- Produces:
  - `connect() -> psycopg.Connection`
  - `insert_songs(conn, songs: Iterable[Song]) -> int` — 새로 넣은 행 수. 커밋하지 않는다
  - `apply_chart(conn, ranked: list[tuple[int, Song]]) -> int` — `(순위, 곡)` 목록. 새로 넣은 행 수. 커밋하지 않는다
  - (테스트) 픽스처 `conn` — 임시 `song_info` 테이블이 있는 연결

- [ ] **Step 1: 테스트용 테이블과 픽스처**

`tests/song_info.sql`: 백엔드 레포 `schema.sql`의 `create table song_info ( … );` 문 하나를 그대로 복사한다(트리거는 빼고). 첫 줄 주석에 출처를 적는다: `-- 출처: SingSong-Backend schema.sql @ a2ce347`. 백엔드 레포 위치: `~/Downloads/프로젝트/SingSong-Backend`.

`tests/conftest.py`:

```python
import os
from pathlib import Path

import psycopg
import pytest


@pytest.fixture
def conn():
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL 없음")
    ddl = (Path(__file__).parent / "song_info.sql").read_text(encoding="utf-8")
    with psycopg.connect(url) as c:
        # 임시 테이블이라 연결이 닫히면 사라진다
        c.execute(ddl.replace("create table", "create temp table", 1))
        yield c
        c.rollback()
```

- [ ] **Step 2: 실패하는 테스트 쓰기** — `tests/test_db.py`

```python
from datetime import date, datetime

import pytest

import crawl

D2000 = datetime(2000, 1, 1, tzinfo=crawl.KST)


def rows(conn, cols):
    return conn.execute(f"select {cols} from song_info order by song_number, song_info_id").fetchall()


def test_insert_writes_expected_columns(conn):
    song = crawl.Song(62485, '사랑', '임재범', is_mr=True, country='KOR', published=date(2011, 6, 1))
    assert crawl.insert_songs(conn, [song]) == 1
    cols = ("song_number, song_name, artist_name, is_mr, is_live, country, "
            "song_name_chosung, artist_name_chosung, created_at, tj_score")
    assert rows(conn, cols) == [
        (62485, '사랑', '임재범', True, False, 'KOR', 'ㅅㄹ', 'ㅇㅈㅂ', datetime(2011, 6, 1, tzinfo=crawl.KST), None)]


def test_unknown_date_is_2000(conn):
    crawl.insert_songs(conn, [crawl.Song(1, 'a', 'b')])
    assert rows(conn, "created_at") == [(D2000,)]


def test_same_number_never_twice(conn):
    assert crawl.insert_songs(conn, [crawl.Song(1, '옛 제목', '가수'), crawl.Song(1, '새 제목', '가수')]) == 1
    assert crawl.insert_songs(conn, [crawl.Song(1, '새 제목', '가수', is_mr=True), crawl.Song(2, 'x', 'y')]) == 1
    assert rows(conn, "song_number, song_name, is_mr") == [(1, '옛 제목', False), (2, 'x', False)]


def test_chart_sets_scores_and_zeroes_dropped(conn):
    crawl.insert_songs(conn, [crawl.Song(1, 'a', 'b'), crawl.Song(2, 'c', 'd')])
    crawl.apply_chart(conn, [(1, crawl.Song(1, 'a', 'b')), (100, crawl.Song(2, 'c', 'd'))])
    inserted = crawl.apply_chart(conn, [(1, crawl.Song(2, 'c', 'd')), (2, crawl.Song(3, 'e', 'f', country='KOR'))])
    assert inserted == 1
    assert [(n, round(s, 2)) for n, s in rows(conn, "song_number, tj_score")] == [(1, 0.0), (2, 1.0), (3, 0.99)]
    assert rows(conn, "country, created_at")[2] == ('KOR', D2000)


def test_chart_rank_out_of_range_fails(conn):
    with pytest.raises(crawl.CrawlError):
        crawl.apply_chart(conn, [(101, crawl.Song(1, 'a', 'b'))])


def test_connect_names_missing_env(monkeypatch):
    for k in ("DB_HOST", "DB_USER", "DB_PASSWORD", "DB_NAME"):
        monkeypatch.delenv(k, raising=False)
    with pytest.raises(crawl.CrawlError, match="DB_HOST"):
        crawl.connect()
```

- [ ] **Step 3: 실패 확인** — Global Constraints의 로컬 DB를 띄우고 `TEST_DATABASE_URL`을 준 뒤 `.venv/bin/pytest -q tests/test_db.py` → `AttributeError`로 6개 실패(건너뜀 0)

- [ ] **Step 4: 구현**

`connect`: `DB_HOST`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`이 없으면 빠진 이름을 전부 적은 `CrawlError`. `DB_PORT` 기본 `5432`, `DB_SSLMODE` 기본 `disable`(서버 `conf/config.go`와 같다. 클러스터 값 파일은 `require`를 준다).

`insert_songs`: 입력을 곡번호로 중복 제거(먼저 나온 것이 남는다) → DB에 이미 있는 곡번호를 뺀다 → 남은 것을 Global Constraints의 9개 컬럼으로 넣는다. `INSERT … ON CONFLICT DO NOTHING`. `created_at`은 `datetime.combine(published or UNKNOWN_DATE, time.min, tzinfo=KST)`. 넣은 행 수를 돌려준다.

`apply_chart`: 순위가 1~100이 아니면 아무것도 쓰기 전에 `CrawlError`. 그 뒤 순서대로 ① `insert_songs(곡들)` ② `UPDATE song_info SET tj_score = 0 WHERE tj_score <> 0` ③ 곡마다 `UPDATE … SET tj_score = (101 - 순위) / 100.0 WHERE song_number = …`. ①의 값을 돌려준다.

- [ ] **Step 5: 통과 확인** — `.venv/bin/pytest -q` → 전부 통과, `skipped` 없음

- [ ] **Step 6: 커밋** — `git add crawl.py tests && git commit -m "feat: song_info writes, one row per song number"`

---

### Task 5: `backfill-fetch` (받아서 파일로 저장)

**Files:**
- Modify: `crawl.py`, `tests/conftest.py`
- Create: `tests/test_fetch.py`

**Interfaces:**
- Consumes: `TJ.request`, `parse_search_page`, `NATIONS`, `CrawlError`
- Produces:
  - `SEARCH_URL = "https://www.tjmedia.com/song/accompaniment_search"`, `PAGE_SIZE = 100`
  - `fetch_unit(tj, nation: str, digit: str, root: Path) -> int` — TJ에 보낸 요청 수
  - `main(argv: list[str] | None = None) -> int` — 이 작업에서는 `backfill-fetch --nation {KOR,ENG,JPN} --digit {0..9} [--pages data/pages]`만
  - (테스트) `conftest.search_html(numbers, last_page=None, icons=()) -> str`

- [ ] **Step 1: 가짜 쪽 만들기** — `tests/conftest.py`에 더한다(실제 쪽과 같은 틀)

```python
def search_html(numbers, last_page=None, icons=()):
    ico = "".join(f'<li><p class="ico {i}">x</p></li>' for i in icons)
    rows = "".join(
        '<li><ul class="grid-container list ico">'
        f'<li><p class="count"><span class="num2"><span class=\'highlight\'>{str(n)[0]}</span>{str(n)[1:]}</span></p></li>'
        f'<li class="grid-item title3"><div class="flex-box ico-flex"><ul>{ico}</ul><p class=""><span>제목{n}</span></p></div></li>'
        '<li class="grid-item title4 singer"><p><span>가수</span></p></li>'
        '</ul></li>' for n in numbers)
    onclick = f' onclick="javascript:goList(\'{last_page}\');"' if last_page else ''
    return (f'<ul class="chart-list-area music">{rows}</ul>'
            f'<div class="pagenation"><ul><li class="last-page"><a href="javascript:void(0);"{onclick}></a></li></ul></div>')
```

- [ ] **Step 2: 실패하는 테스트 쓰기** — `tests/test_fetch.py`

```python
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
```

- [ ] **Step 3: 실패 확인** — `.venv/bin/pytest -q tests/test_fetch.py` → `AttributeError: … 'fetch_unit'`

- [ ] **Step 4: 구현**

`fetch_unit`:
- 쪽 파일은 `root/{nation}/{digit}/{쪽:04d}.html`(UTF-8). 파일이 있으면 요청하지 않고 그 파일을 읽는다.
- 1쪽에서 마지막 쪽 번호를 얻는다(`None`이면 1). `"{nation} {digit}: 총 N쪽"`을 출력한다.
- 받은 쪽은 저장 전에 `parse_search_page`로 읽는다. 곡이 0개면 `CrawlError`. 마지막 쪽이 아닌데 곡 수가 `PAGE_SIZE`가 아니면 `CrawlError`(메시지에 쪽 번호와 읽힌 곡 수).
- 저장은 `….html.tmp`에 쓴 뒤 `replace`로 이름을 바꾼다. 중간에 죽어도 반쯤 쓴 `.html`이 남지 않는다.
- 요청 인자는 테스트에 적힌 7개 그대로(값은 전부 문자열).

`main`: `argparse` 하위 명령. `CrawlError`는 잡아서 표준 오류에 한 줄로 쓰고 `1`을 돌려준다. 파일 끝에 `if __name__ == "__main__": sys.exit(main())`.

- [ ] **Step 5: 통과 확인** — `.venv/bin/pytest -q` → 전부 통과

- [ ] **Step 6: 커밋** — `git add crawl.py tests && git commit -m "feat: backfill-fetch saves search pages to files"`

---

### Task 6: `backfill-load` (파일을 읽어 DB에 넣기)

**Files:**
- Modify: `crawl.py`
- Create: `tests/test_load.py`

**Interfaces:**
- Consumes: `parse_search_page`, `parse_api`, `song_from_item`, `make_song`, `unknown`, `KNOWN_ICONS`, `insert_songs`, `connect`, `NATIONS`
- Produces:
  - `build_load(root: Path, dates: Path) -> tuple[list[Song], dict]` — DB를 쓰지 않는다
  - `run_load(conn, root: Path, dates: Path, dry_run: bool) -> dict` — 요약을 출력하고 돌려준다
  - `main`에 `backfill-load [--dry-run] [--pages data/pages] [--dates data/audit-2026-12-03/newsong_201001.body]`
  - 요약 키: `files`, `rows`(중복 제거 전), `songs`(후), `by_country`, `mr`, `live`, `dated`, `date_only`, `nation_conflicts`, `dropped`, `unknown_icons`, 실제로 넣었을 때만 `inserted`, `skipped`

- [ ] **Step 1: 실패하는 테스트 쓰기** — `tests/test_load.py`

```python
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
```

- [ ] **Step 2: 실패 확인** — `.venv/bin/pytest -q tests/test_load.py` → `AttributeError: … 'build_load'`

- [ ] **Step 3: 구현**

`build_load`:
1. `root/*/*/*.html`을 읽는다. 파일이 하나도 없으면 `CrawlError`. 나라 폴더 이름이 `NATIONS`에 없으면 `CrawlError`. 곡이 0개로 읽히는 파일이 있으면 그 경로를 넣은 `CrawlError`.
2. 나라는 `NATIONS` 순서로 돈다. 곡번호가 이미 다른 나라로 들어와 있으면 앞의 것을 두고 `nation_conflicts`를 올린다. 같은 나라 안의 겹침은 충돌이 아니다.
3. `dates` 파일(없으면 `CrawlError`)을 `parse_api` → `song_from_item`으로 읽는다. 훑은 곡에는 등록일만 붙이고, 훑은 결과에 없는 곡은 그대로 더한다(`date_only`).
4. `make_song`이 `None`을 준 곡은 `dropped`로 센다(쪽·날짜 파일 모두).
5. `unknown_icons`는 `unknown(모든 표시, KNOWN_ICONS)`.

`run_load`: `build_load` → 요약을 `키: 값` 한 줄씩 출력 → `dry_run`이 아니면 `insert_songs` 뒤 `inserted`, `skipped = songs - inserted`를 더해 다시 출력한다.

`main`: `--dry-run`이면 `connect`를 부르지 않고 `run_load(None, …)`. 아니면 `with connect() as conn:` 안에서 부른다(정상 종료 시 커밋, 예외 시 되돌림).

- [ ] **Step 4: 통과 확인** — `.venv/bin/pytest -q` → 전부 통과, `skipped` 없음

- [ ] **Step 5: 커밋** — `git add crawl.py tests && git commit -m "feat: backfill-load merges saved pages with registration dates"`

---

### Task 7: `new`, `chart` 모드

**Files:**
- Modify: `crawl.py`
- Create: `tests/test_modes.py`

**Interfaces:**
- Consumes: `TJ`, `parse_api`, `song_from_item`, `unknown`, `KNOWN_ICONGUBUN`, `insert_songs`, `apply_chart`, `connect`, `KST`
- Produces:
  - `NEW_URL = "https://www.tjmedia.com/legacy/api/newSongOfMonth"`, `CHART_URL = "https://www.tjmedia.com/legacy/api/topAndHot100"`
  - `run_new(conn, tj, today: date) -> int` — 새로 넣은 수
  - `run_chart(conn, tj, today: date) -> int` — 새로 넣은 수
  - `main`에 `new`, `chart`

- [ ] **Step 1: 실패하는 테스트 쓰기** — `tests/test_modes.py`

```python
from datetime import date, datetime
from pathlib import Path

import pytest

import crawl

FIX = Path(__file__).parent / "fixtures"


def read(name):
    return (FIX / name).read_text(encoding="utf-8")


class FakeTJ:
    def __init__(self, body):
        self.body, self.calls = body, []

    def request(self, method, url, *, params=None, data=None):
        self.calls.append((method, url, data))
        return self.body


def rows(conn, cols):
    return conn.execute(f"select {cols} from song_info order by song_number").fetchall()


def test_new_asks_for_last_month_and_inserts(conn):
    tj = FakeTJ(read("newsong.json"))
    assert crawl.run_new(conn, tj, date(2027, 1, 15)) == 3
    assert tj.calls == [("POST", crawl.NEW_URL, {"searchYm": "202612"})]
    assert rows(conn, "song_number, country, created_at")[0] == (
        71627, None, datetime(2026, 12, 1, tzinfo=crawl.KST))


def test_new_fails_on_bad_response_and_writes_nothing(conn):
    with pytest.raises(crawl.CrawlError):
        crawl.run_new(conn, FakeTJ('<html>서비스 점검중입니다</html>'), date(2026, 12, 3))
    assert rows(conn, "song_number") == []


def test_chart_request_and_scores(conn):
    tj = FakeTJ(read("chart.json"))
    assert crawl.run_chart(conn, tj, date(2026, 12, 3)) == 3
    assert tj.calls == [("POST", crawl.CHART_URL, {
        "chartType": "TOP", "searchStartDate": "2026-11-03", "searchEndDate": "2026-12-03", "strType": "1"})]
    got = [(n, round(s, 2), mr, c) for n, s, mr, c in rows(conn, "song_number, tj_score, is_mr, country")]
    assert got == [(9256, 0.01, False, 'KOR'), (62438, 0.17, True, 'KOR'), (71127, 1.0, False, 'KOR')]


def test_chart_fails_on_bad_response_and_keeps_scores(conn):
    crawl.run_chart(conn, FakeTJ(read("chart.json")), date(2026, 12, 3))
    with pytest.raises(crawl.CrawlError):
        crawl.run_chart(conn, FakeTJ('{"resultCode":"99","resultData":{"items":[]}}'), date(2026, 12, 10))
    assert [round(s, 2) for (s,) in rows(conn, "tj_score")] == [0.01, 0.17, 1.0]


def test_unknown_icongubun_is_warned_not_fatal(conn, capsys):
    body = '{"resultCode":"99","resultData":{"items":[{"pro":5,"indexTitle":"a","indexSong":"b","icongubun":"NEW","publishdate":"2026-12-01"}]}}'
    assert crawl.run_new(conn, FakeTJ(body), date(2026, 12, 3)) == 1
    assert "NEW" in capsys.readouterr().out


def test_main_fails_before_any_request_when_db_env_missing(monkeypatch):
    for k in ("DB_HOST", "DB_USER", "DB_PASSWORD", "DB_NAME"):
        monkeypatch.delenv(k, raising=False)

    class NoTJ:
        def __init__(self, *a, **k):
            raise AssertionError("TJ에 요청하면 안 된다")

    monkeypatch.setattr(crawl, "TJ", NoTJ)
    assert crawl.main(["new"]) == 1
    assert crawl.main(["chart"]) == 1
```

- [ ] **Step 2: 실패 확인** — `.venv/bin/pytest -q tests/test_modes.py` → `AttributeError: … 'run_new'`

- [ ] **Step 3: 구현**

`run_new`: 본문 `{"searchYm": 지난달 YYYYMM}`(지난달 = `today`가 속한 달의 1일에서 하루 전)로 `POST` → `parse_api` → 알려지지 않은 `icongubun`이 있으면 `"경고: 처음 보는 icongubun {값: 건수}"` 출력 → `song_from_item`(국가 없음) → `insert_songs`. 받은 수·넣은 수·글자 문제로 뺀 수를 출력한다.

`run_chart`: 본문 `chartType=TOP`, `searchStartDate = today - 30일`, `searchEndDate = today`(둘 다 `YYYY-MM-DD`), `strType=1`. `parse_api` → 같은 경고 → `(int(rank), song_from_item(item, country="KOR"))` 목록(곡이 `None`이면 빼고 센다) → `apply_chart`.

`main`의 `new`·`chart`: `today = datetime.now(KST).date()`. **먼저 `connect()`, 그 다음에 `TJ()`를 만든다.** DB 설정이 틀렸을 때 TJ에 요청이 나가지 않게 하려는 순서다. `with connect() as conn:` 안에서 돈다.

- [ ] **Step 4: 통과 확인** — `.venv/bin/pytest -q` → 전부 통과, `skipped` 없음

- [ ] **Step 5: 커밋** — `git add crawl.py tests && git commit -m "feat: new and chart modes"`

---

### Task 8: 이미지, 워크플로, README

**Files:**
- Modify: `Dockerfile`, `README.md`
- Create: `.dockerignore`, `.github/workflows/image.yml`
- Delete: `.github/workflows/`의 기존 Docker Hub 워크플로 파일

**Interfaces:**
- Consumes: `python crawl.py <모드>`
- Produces: 이미지 `ghcr.io/singsongsangsong/singsong-tjcrawl:<커밋 앞 7자>`, 진입점 `python crawl.py`(CronJob은 `args: ["new"]`, `["chart"]`만 준다), 실행 사용자 `65532`

- [ ] **Step 1: `Dockerfile`과 `.dockerignore`**

```dockerfile
FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY crawl.py .
# 클러스터가 runAsNonRoot를 요구하므로 숫자 UID로 적는다
USER 65532:65532
ENTRYPOINT ["python", "crawl.py"]
```

`.dockerignore`: `data/`, `tests/`, `.env`, `.git`, `.venv`, `docs/`.

- [ ] **Step 2: 이미지 확인**

```bash
docker build -t tjcrawl:test .
docker run --rm tjcrawl:test --help                 # new, chart, backfill-fetch, backfill-load 가 보인다
docker run --rm --entrypoint id tjcrawl:test -u     # 65532
docker run --rm --entrypoint ls tjcrawl:test /app   # crawl.py requirements.txt 뿐
docker run --rm tjcrawl:test new; echo "exit=$?"    # DB 값이 없어 DB_HOST 를 말하고 exit=1 (TJ 요청 없음)
```

- [ ] **Step 3: `.github/workflows/image.yml`** (백엔드 레포 `image.yml`과 같은 모양)

- 트리거: `pull_request`, `push`(`main`), `workflow_dispatch`. 권한 `contents: read`, `packages: write`.
- `test` 작업: 서비스 `postgres:18`(비밀번호 `postgres`, 포트 `5432:5432`, `pg_isready` 상태 확인), `TEST_DATABASE_URL: postgresql://postgres:postgres@localhost:5432/postgres`, `actions/setup-python@v5`(`python-version: "3.13"`), `pip install -r requirements.txt -r requirements-dev.txt`, `pytest -q`.
- `build` 작업: `needs: test`, `if: github.event_name != 'pull_request'`. QEMU·buildx·`docker/login-action@v3`(`ghcr.io`, `github.actor`, `GITHUB_TOKEN`)·`docker/build-push-action@v6`(`linux/amd64,linux/arm64`, `provenance: false`, 태그 `ghcr.io/singsongsangsong/singsong-tjcrawl:${GITHUB_SHA::7}`).
- 기존 Docker Hub 워크플로 파일은 `git rm`한다.

확인: `uv run -q --with pyyaml python -c "import yaml; yaml.safe_load(open('.github/workflows/image.yml'))"`가 오류 없이 끝나고, `grep -ri "docker_username\|docker.io" .github`가 아무것도 내지 않는다.

- [ ] **Step 4: `README.md`** (한국어, 아래 내용을 담는다)

- 모드 4개 표(설계 7.1), 환경변수 6개, 테스트 돌리는 법(Global Constraints의 명령).
- **TJ에 부담을 주지 않는 규칙**: 2초 간격, 동시 실행 금지(두 터미널에서 같이 돌리지 않는다), 403·429가 나오면 그날은 멈춘다.
- **`data/`는 커밋하지 않는다**(공개 레포).
- **전체 채우기 순서**(설계 8절 1~5번 그대로)와 **멈추는 조건**(설계 9절 표): 1쪽이 100곡이 아니면 프로그램이 스스로 멈춘다 / KOR 쪽 수가 전체(약 331쪽)와 같으면 국가 필터가 안 먹는 것 / 쪽 수 합이 4,500을 넘을 것 같으면 멈추고 묻는다 / 요약의 `unknown_icons`, `date_only`가 크면 넣기 전에 본다.
- 맥에서 클러스터 DB로 넣을 때는 `kubectl port-forward`가 필요하고 `DB_SSLMODE=require`를 준다.

- [ ] **Step 5: 전체 확인과 커밋**

```bash
.venv/bin/pytest -q          # 전부 통과, skipped 없음
git add -A Dockerfile .dockerignore .github README.md
git status --short           # data/ 없음
git commit -m "build: python 3.13 nonroot image, GHCR workflow, runbook README"
```

---

### Task 9: CronJob 두 개와 Job 실패 알림 (my-k8s-platform)

다른 레포다. 그 레포에는 `CLAUDE.md`가 없다(확인함). 서버 배포 PR 177(`feat/singsong-deploy`)이 아직 머지되지 않았으면 그 브랜치 위에, 머지됐으면 `origin/main` 위에 만든다.

**Files** (`~/Downloads/프로젝트/my-k8s-platform-wt-crawler`, 브랜치 `feat/singsong-crawler`):
- Create: `argocd-apps/charts/singsong/templates/cronjob-crawler.yaml`
- Modify: `argocd-apps/charts/singsong/values.yaml`, `argocd-apps/environments/dev/values-prometheus.yaml`, `docs/runbooks/singsong-deploy.md`

**Interfaces:**
- Consumes: Task 8의 이미지(`args: ["new"]`, `["chart"]`, UID 65532), Secret `<release>-env`의 `DB_PASSWORD` 키, 값 `env.DB_HOST|DB_PORT|DB_USER|DB_NAME|DB_SSLMODE`
- Produces: CronJob `<release>-crawl-new`, `<release>-crawl-chart`. `crawler.image.tag`가 비어 있으면 만들어지지 않는다(전체 채우기가 끝난 뒤 켜는 스위치)

- [ ] **Step 1: 작업 폴더**

```bash
cd ~/Downloads/프로젝트/my-k8s-platform-wt-singsong && git fetch origin
gh pr view 177 --json state -q .state    # MERGED 면 BASE=origin/main, 아니면 BASE=feat/singsong-deploy
git worktree add ../my-k8s-platform-wt-crawler -b feat/singsong-crawler "$BASE"
```

- [ ] **Step 2: `values.yaml`에 더한다**

```yaml
# TJ 크롤러(SingSong-TJCrawl). tag가 비어 있으면 CronJob을 만들지 않는다.
# 전체 곡 채우기가 끝난 뒤 환경 값 파일에서 sha7을 넣어 켠다
crawler:
  image:
    repository: ghcr.io/singsongsangsong/singsong-tjcrawl
    tag: ""
  jobs:
    new:
      schedule: "10 6 * * *"     # 매일 06:10
    chart:
      schedule: "20 6 * * 1"     # 월요일 06:20
```

- [ ] **Step 3: `cronjob-crawler.yaml`**

`{{- if .Values.crawler.image.tag }}` 안에서 `crawler.jobs`를 돌며 CronJob을 만든다. `cronjob-chart.yaml`과 같은 모양에서 아래만 다르다.

- 이름 `{{ $.Release.Name }}-crawl-{{ $name }}`, `args: [{{ $name | quote }}]`
- `backoffLimit: 0` (프로그램이 이미 두 번 다시 보낸다. Job이 또 돌면 TJ에 요청이 겹친다. 이 이유를 주석으로 적는다)
- `singsong.env`·`singsong.volumes`를 쓰지 않는다. 환경은 `.Values.env`의 `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_NAME`, `DB_SSLMODE` 다섯 개와, `secretKeyRef`(`{{ $.Release.Name }}-env`, 키 `DB_PASSWORD`)로 받는 `DB_PASSWORD`뿐이다. 서버의 다른 비밀은 주지 않는다.
- Pod `securityContext.runAsNonRoot: true`, `automountServiceAccountToken: false`, `imagePullSecrets`는 기존 값 그대로.
- `resources`: 요청 `cpu: 10m`, `memory: 64Mi`, 한도 `memory: 256Mi`.

- [ ] **Step 4: 렌더링 확인**

```bash
cd ~/Downloads/프로젝트/my-k8s-platform-wt-crawler
render() { helm template singsong argocd-apps/charts/singsong -f argocd-apps/environments/dev-avp/values-singsong.yaml "$@"; }
render | grep -c "crawl-"                                              # 0  (꺼진 상태)
render --set crawler.image.tag=abc1234 | grep -c "kind: CronJob"       # 3  (기존 chart + 새 2개)
render --set crawler.image.tag=abc1234 | grep -A45 "name: singsong-crawl-new"
```

마지막 출력에서 눈으로 확인한다: `schedule: "10 6 * * *"`, `timeZone: Asia/Seoul`, `concurrencyPolicy: Forbid`, `backoffLimit: 0`, 이미지 `…singsong-tjcrawl:abc1234`, `args: ["new"]`, 환경변수 이름이 정확히 6개이고 `JWT`·`KAKAO`·`REDIS`가 없다.

- [ ] **Step 5: Job 실패 알림**

지금 클러스터에는 Job 실패 알림이 없다(2026-12-03에 Prometheus 규칙 목록으로 확인. `kube_job_status_failed` 지표는 수집되고 있다). `argocd-apps/environments/dev/values-prometheus.yaml`의 `workload-alerts` 묶음, `ContainerOOMKilled` 뒤에 더한다.

```yaml
            - alert: KubeJobFailed
              expr: kube_job_status_failed > 0
              for: 0m
              labels:
                severity: warning
              annotations:
                summary: "Job {{ $labels.namespace }}/{{ $labels.job_name }} 실패"
                description: "Job이 실패로 끝났습니다. 로그를 확인하세요. 실패한 Job 기록이 지워질 때까지 울립니다."
```

이 규칙은 싱송만이 아니라 클러스터의 모든 Job에 적용된다. PR 설명에 그 사실을 적는다.

- [ ] **Step 6: 런북과 커밋**

`docs/runbooks/singsong-deploy.md` 끝에 "크롤러 CronJob 켜기"를 더한다: 전체 채우기가 끝난 뒤 `values-singsong.yaml`에 `crawler.image.tag: <sha7>`을 넣는다 / GHCR 패키지 `singsong-tjcrawl`도 `ghcr-secret`으로 받을 수 있어야 한다 / 손으로 한 번 돌려 보기 `kubectl -n dev-avp create job --from=cronjob/singsong-crawl-new crawl-new-manual`.

```bash
git add argocd-apps docs && git commit -m "feat(singsong): crawler CronJobs (off until tag set), Job failure alert"
```

푸시와 PR은 하지 않는다.
