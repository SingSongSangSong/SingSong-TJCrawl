# 멜론 앨범 그림 넣기 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `song_info`의 빈 `album`·`melon_song_id`를 멜론 검색으로 채우는 명령 두 개(`melon-fetch`, `melon-load`)를 `crawl.py`에 더한다.

**Architecture:** TJ 받기와 같은 "받아서 파일에 → 미리 보기 → DB" 순서. `melon-fetch`는 DB에서 빈 곡을 읽어 (정리한 제목, 정리한 가수) 묶음마다 검색 1번, 새 앨범일 때만 곡 상세 1번을 보내고 결과를 `data/melon/results.jsonl`에 한 줄씩 덧붙인다. `melon-load`는 그 파일과 DB를 같은 키로 맞춰 빈 칸만 채운다.

**Tech Stack:** Python 3.13, requests, BeautifulSoup(html.parser), psycopg 3, pytest. 새 의존성 없음. 코드는 계속 `crawl.py` 한 파일.

**Spec:** `docs/superpowers/specs/2026-12-04-melon-covers-design.md`

## Global Constraints

- 요청 사이 1초, 동시 요청 없음. 403·429는 바로 멈춤(`Blocked`). 5xx·시간 초과는 30초 쉬고 한 번만 더, 또 실패하면 멈춤. 실패는 0이 아닌 종료 코드.
- User-Agent는 기존 `USER_AGENT`. 멜론 요청은 리다이렉트를 따라간다. TJ 요청의 동작(2초, 재시도 10·30초, 리다이렉트 안 따라감)은 바뀌면 안 된다 — `tests/test_request.py`가 그대로 통과해야 한다.
- 틀린 그림은 빈 그림보다 나쁘다: 맞는 줄이 없으면 "못 찾음". 가장 위 줄을 그냥 쓰지 않는다.
- DB 쓰기는 `UPDATE song_info SET album=%s, melon_song_id=%s WHERE song_info_id=%s AND melon_song_id IS NULL`뿐. 1,000곡마다 커밋. 다른 칸·다른 표는 건드리지 않는다.
- 멜론 원문 전체를 커밋하지 않는다. 테스트 자료는 줄인 것만(`tests/fixtures/melon_*.html`). `data/`는 이미 `.gitignore`에 있다.
- 비밀번호·토큰·로컬 경로·사용자 이름을 코드·문서·커밋·보고서에 쓰지 않는다.
- 로그·오류 문구는 기존처럼 한국어. 커밋 메시지는 기존 형식(`feat: …`, `test: …`).
- DB 테스트는 기존 `conn` 픽스처(`TEST_DATABASE_URL`, 임시 표)만 쓴다. 테스트에서 실제 멜론·TJ에 요청하지 않는다.

## Review Focus

1. 결과도 "결과 없음"도 아닌 쪽(차단·점검·로그인 쪽)이 오면 "못 찾음"으로 적지 말고 `CrawlError`로 멈춘다 → Task 1 파서 테스트.
2. 제목은 같고 가수가 다른 곡이 맨 위에 있으면 못 찾음이다(또는 아래 줄의 맞는 곡을 쓴다) → Task 1 `pick` 테스트.
3. 중간에 죽어 결과 파일 마지막 줄이 잘려 있어도 다시 실행하면 이어 받는다(잘린 줄은 버린다) → Task 2.
4. `melon-load`를 두 번 돌려도, 이미 값이 있는 곡이 있어도 덮어쓰지 않는다 → Task 3.
5. 그림 주소가 255자를 넘거나 앨범 그림이 아니면(`/album/images/` 없음) 그림 없이 곡 번호만 넣는다. 한 글자 가수는 "포함"으로 맞추지 않는다. 정리한 제목이 비면 검색하지 않는다 → Task 1·2.

---

### Task 1: 비교 함수와 멜론 응답 읽기

**Files:**
- Modify: `crawl.py` (`# ── 응답 읽기` 구역 끝에 추가)
- Create: `tests/test_melon_parse.py`, `tests/fixtures/melon_search.html`, `tests/fixtures/melon_empty.html`, `tests/fixtures/melon_song.html`

**Interfaces — Produces:**

```python
def melon_key(text: str) -> str
    # NFKC 정규화 → 소문자 → 둥근 괄호와 그 안 제거(겹친 괄호도 없어질 때까지) → str.isalnum()인 글자만.
def melon_query(title: str, artist: str) -> str | None
    # 제목·가수에서 괄호와 그 안을 빼고 공백을 하나로 줄여 "제목 가수". melon_key(제목)이 비면 None.
def same_song(title: str, artist: str, m_title: str, m_artist: str) -> bool
    # 키로 비교. 제목 키는 같고 비어 있지 않아야 한다.
    # 가수 키는 같거나, 두 키가 모두 2글자 이상이고 한쪽이 다른 쪽을 포함해야 한다.

class MelonRow(NamedTuple):
    song_id: str
    title: str
    artist: str        # 가수가 여럿이면 ", "로 이어 붙인다
    album_id: str | None

def parse_melon_search(html: str) -> list[MelonRow]
    # form#frm_defaultList가 있으면 그 안 tbody tr을 위에서부터.
    #   song_id = input.input_check의 value, title = a.fc_gray의 title 속성,
    #   artist = div#artistName 바로 아래 a.fc_mgray들의 글, album_id = goAlbumDetail('숫자')의 숫자.
    #   song_id가 숫자가 아니거나 제목·가수가 없으면 CrawlError.
    # form이 없고 div.section_no_data가 있으면 [].
    # 둘 다 없으면 CrawlError("멜론 검색 쪽이 아니다 …").
def parse_melon_detail(html: str) -> str | None
    # meta[property="og:title"]이 없으면 CrawlError(곡 쪽이 아니다).
    # og:image가 "https://cdnimg.melon.co.kr/"로 시작하고 "/album/images/"를 포함하고 255자 이하면 그 주소, 아니면 None.
def pick(title: str, artist: str, rows: list[MelonRow]) -> MelonRow | None
    # rows[:5]에서 same_song인 첫 줄. 없으면 None.
```

- [ ] **Step 1: 고정 자료를 만든다.** 실제 응답(레포 밖, 작업 지시에 경로가 있다)에서 줄여 만든다.
  - `melon_search.html`: `<form id="frm_defaultList">` 안에 `<tr>` 두 줄만. 첫 줄은 실제 "가시 / 버즈"(곡 732519, 앨범 300646) 줄을 그대로, 둘째 줄은 같은 틀에 곡 `111`, 제목 `가시`, 가수 두 명(`다른가수`, `둘째`), 앨범 `222`로 바꾼 것. 스크립트·머리글·다른 표는 지운다.
  - `melon_empty.html`: `<div id="conts"><div class="section_no_data line">…</div></div>`만.
  - `melon_song.html`: 실제 곡 쪽의 `<meta property="og:…">` 줄들만.

- [ ] **Step 2: 실패하는 테스트를 쓴다** (`tests/test_melon_parse.py`).

```python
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
    ("사랑", "다비치,씨야", "사랑", "다비치, 씨야, 지연", True),   # 한쪽이 포함
    ("가시", "버즈", "가시", "다른가수", False),
    ("가시", "버즈", "가시나무", "버즈", False),
    ("우산", "비", "우산", "비와이", False),                      # 한 글자는 같아야만
    ("우산", "비", "우산", "비", True),
    ("(MR)", "버즈", "", "버즈", False),                          # 빈 제목 키
])
def test_same_song(t, a, mt, ma, same):
    assert crawl.same_song(t, a, mt, ma) is same

def test_parse_search():
    rows = crawl.parse_melon_search(read("melon_search.html"))
    assert rows == [crawl.MelonRow("732519", "가시", "버즈", "300646"),
                    crawl.MelonRow("111", "가시", "다른가수, 둘째", "222")]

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

def test_pick_first_match_within_top5():
    R = crawl.MelonRow
    rows = [R("1", "가시", "다른가수", None), R("2", "가시", "버즈", "9"), R("3", "가시", "버즈", "8")]
    assert crawl.pick("가시", "버즈", rows).song_id == "2"
    assert crawl.pick("가시", "없는가수", rows) is None
    six = [R(str(i), "x", "y", None) for i in range(5)] + [R("6", "가시", "버즈", None)]
    assert crawl.pick("가시", "버즈", six) is None
```

- [ ] **Step 3: 실패 확인.** Run: `.venv/bin/pytest tests/test_melon_parse.py -q` → `AttributeError: module 'crawl' has no attribute 'melon_key'` 류로 FAIL.
- [ ] **Step 4: 위 Interfaces대로 구현한다.**
- [ ] **Step 5: 통과 확인.** Run: `.venv/bin/pytest -q` → 전부 PASS(DB 테스트는 `TEST_DATABASE_URL`이 없으면 skip).
- [ ] **Step 6: 커밋.** `git add crawl.py tests/test_melon_parse.py tests/fixtures/melon_*.html && git commit -m "feat: melon search/detail parsers and strict song matching"`

---

### Task 2: 요청 통로 값 받기와 `melon-fetch`

**Files:**
- Modify: `crawl.py` (`class TJ`, `# ── 모드` 구역, `main`)
- Create: `tests/test_melon_fetch.py`
- Modify: `tests/test_request.py` (새 값 테스트만 추가, 기존 테스트는 손대지 않는다)

**Interfaces:**
- Consumes (Task 1): `melon_key`, `melon_query`, `pick`, `MelonRow`, `parse_melon_search`, `parse_melon_detail`.
- Produces:

```python
class TJ:
    def __init__(self, session=None, sleep=time.sleep, *, pause=2, retry_waits=RETRY_WAITS, follow_redirects=False)
    # 기본값이면 지금과 똑같이 동작한다. 멜론은 TJ(pause=1, retry_waits=(30,), follow_redirects=True).

MELON_SEARCH_URL = "https://www.melon.com/search/song/index.htm"   # params={"q": 검색어}
MELON_DETAIL_URL = "https://www.melon.com/song/detail.htm"         # params={"songId": 번호}

def melon_targets(conn) -> list[tuple[int, str, str]]
    # SELECT song_info_id, song_name, artist_name FROM song_info
    # WHERE melon_song_id IS NULL AND deleted_at IS NULL
    # 순서: country가 KOR, ENG, JPN, 그 밖(NULL 포함) 순 → song_number → song_info_id.
def read_results(path: Path) -> dict[str, dict]
    # 결과 파일 → {키: 마지막 줄}. 파일이 없으면 {}. 마지막 줄이 JSON으로 안 읽히면 그 줄만 버린다.
    # 마지막이 아닌 줄이 안 읽히면 CrawlError. 키는 f"{제목 키}\t{가수 키}".
def run_melon_fetch(http, targets: list[tuple[int, str, str]], out: Path, limit: int | None = None) -> dict
    # 돌려주는 요약: {"groups", "searched", "found", "not_found", "rematched", "details", "skipped_empty"}
```

결과 파일 한 줄(JSON, `ensure_ascii=False`, 줄마다 flush):

```json
{"key": "가시\t버즈", "q": "가시 버즈", "found": true, "melon_song_id": "732519", "album_id": "300646",
 "image": "https://cdnimg.melon.co.kr/…", "melon_title": "가시", "melon_artist": "버즈",
 "rows": [["732519", "가시", "버즈", "300646"], ["111", "가시", "다른가수, 둘째", "222"]]}
```

못 찾으면 `"found": false`이고 `melon_song_id`·`album_id`·`image`·`melon_title`·`melon_artist`는 `null`. `rows`는 검색 결과 위 5줄(나중에 규칙을 고쳐 요청 없이 다시 맞춰 보기 위해 남긴다).

`run_melon_fetch` 동작:
1. `targets`를 순서대로 키로 묶는다(같은 키는 처음 나온 제목·가수를 대표로). `melon_query`가 None이면 `skipped_empty`로 세고 넘어간다.
2. `read_results(out)`로 이미 있는 키를 읽는다. `album_id → image` 표를 기존 줄에서 만든다(image가 있는 줄만).
3. 묶음마다:
   - 키가 없으면: 검색 요청 → `parse_melon_search` → `pick`. (`searched` +1, `limit`은 이 수를 센다. `limit`에 닿으면 끝낸다.)
   - 키가 있고 `found`가 false이며 `rows`가 있으면: 요청 없이 저장된 `rows`로 `pick`을 다시 해 본다. 여전히 없으면 넘어간다. 맞으면 `rematched` +1 하고 아래로.
   - 키가 있고 `found`가 true면 넘어간다.
   - 맞은 줄이 있으면: `album_id`가 표에 있으면 그 그림을 쓰고, 없으면 곡 상세 요청 → `parse_melon_detail`(`details` +1), 그림이 있으면 표에 넣는다.
   - 결과 한 줄을 덧붙이고 flush.
4. 100묶음마다 진행 상황 한 줄을 출력한다. 끝에 요약을 출력하고 돌려준다.
5. `Blocked`·`CrawlError`는 잡지 않는다(이미 쓴 줄은 파일에 남는다).

CLI: `melon-fetch [--out data/melon/results.jsonl] [--limit N]`. `connect()`로 `melon_targets`를 읽고 **연결을 닫은 뒤** 받기를 시작한다(이틀 동안 DB 연결을 잡고 있지 않는다). `out`의 부모 폴더는 만든다.

- [ ] **Step 1: 실패하는 테스트를 쓴다.**

`tests/test_request.py`에 추가:

```python
def test_custom_pause_retry_and_redirects():
    sleeps, s = [], Session(Resp(503), Resp(200, "ok"), Resp(500), Resp(500))
    http = crawl.TJ(session=s, sleep=sleeps.append, pause=1, retry_waits=(30,), follow_redirects=True)
    assert http.request("GET", "u") == "ok"
    assert sleeps == [30, 1]
    assert s.calls[0][2]["allow_redirects"] is True
    with pytest.raises(crawl.CrawlError):
        http.request("GET", "u")
    assert len(s.calls) == 4
```

`tests/test_melon_fetch.py`: 가짜 통로(`request(method, url, params=…)`를 기록하고 URL별로 준비한 HTML을 돌려주는 클래스)와 Task 1의 고정 자료로 다음을 확인한다. 검색 HTML은 `melon_search.html`(가시/버즈가 첫 줄), 곡 상세는 `melon_song.html`, 결과 없음은 `melon_empty.html`.

```python
def test_groups_same_key_and_reuses_album_image(tmp_path)
    # targets = [(1,"가시","버즈"), (2,"가시 (MR)","버즈"), (3,"없는곡","버즈")]
    # → 검색 2번(가시 버즈, 없는곡 버즈), 곡 상세 1번. 파일 2줄: 하나는 found true + image, 하나는 found false + rows == [].
    # 요약 == {"groups": 2, "searched": 2, "found": 1, "not_found": 1, "rematched": 0, "details": 1, "skipped_empty": 0}
def test_album_cache_skips_detail(tmp_path)
    # 파일에 album_id "300646"·image가 있는 다른 키의 줄을 미리 써 둔다 → 가시/버즈는 검색 1번, 곡 상세 0번, 같은 image.
def test_resume_skips_done_keys_and_tolerates_truncated_last_line(tmp_path)
    # 한 번 돌린 뒤 파일 끝에 '{"key": "잘린' 을 덧붙이고 다시 돌린다 → 요청 0번, 예외 없음.
def test_limit_counts_searches(tmp_path)
    # 서로 다른 키 3개, limit=2 → 검색 2번, 파일 2줄.
def test_rematch_from_stored_rows_without_search(tmp_path)
    # 파일에 key "가시\t버즈", found false, rows [["732519","가시","버즈","300646"]] 줄을 미리 써 둔다
    # → 검색 0번, 곡 상세 1번, 덧붙은 줄이 found true. read_results는 마지막 줄(found true)을 돌려준다.
def test_empty_title_key_not_searched(tmp_path)
    # targets = [(1,"(MR)","버즈")] → 요청 0번, skipped_empty == 1, 파일은 없거나 비어 있다.
def test_unknown_page_stops_and_keeps_written_lines(tmp_path)
    # 두 번째 검색이 "<html>차단</html>" → CrawlError. 파일에는 첫 줄이 남아 있다.
def test_broken_middle_line_fails(tmp_path)
    # 가운데 줄이 깨진 파일 → read_results가 CrawlError.
def test_targets_order_and_filters(conn)
    # KOR 2곡(곡번호 5, 3), ENG 1, JPN 1, country NULL 1, melon_song_id가 있는 곡 1, deleted_at이 있는 곡 1을 넣는다
    # → melon_targets가 KOR(3,5) → ENG → JPN → NULL 순이고 뒤 두 곡은 없다.
```

- [ ] **Step 2: 실패 확인.** Run: `.venv/bin/pytest tests/test_melon_fetch.py tests/test_request.py -q` → 새 테스트 FAIL, 기존 `test_request.py` 테스트는 PASS.
- [ ] **Step 3: `TJ.__init__`에 `pause`, `retry_waits`, `follow_redirects`를 받게 하고 `request`가 그 값을 쓰게 한다.** 클래스 설명 한 줄도 맞게 고친다.
- [ ] **Step 4: `melon_targets`, `read_results`, `run_melon_fetch`, CLI를 구현한다.**
- [ ] **Step 5: 통과 확인.** Run: `.venv/bin/pytest -q` (DB 테스트까지 돌리려면 작업 지시의 `TEST_DATABASE_URL` 만드는 줄을 쓴다) → 전부 PASS.
- [ ] **Step 6: 커밋.** `git commit -m "feat: melon-fetch — resumable cover lookup into results.jsonl"`

---

### Task 3: `melon-load`, 실행 안내

**Files:**
- Modify: `crawl.py` (`# ── 모드` 구역, `main`), `README.md`
- Create: `tests/test_melon_load.py`

**Interfaces:**
- Consumes (Task 1·2): `melon_key`, `read_results`.
- Produces:

```python
def run_melon_load(conn, results: Path, dry_run: bool) -> dict
    # 1. read_results(results). 비어 있으면 CrawlError.
    # 2. SELECT song_info_id, song_name, artist_name, country FROM song_info
    #    WHERE melon_song_id IS NULL AND deleted_at IS NULL
    # 3. 곡마다 키(f"{melon_key(제목)}\t{melon_key(가수)}")로 결과를 찾는다.
    # 요약(출력하고 돌려준다):
    #   {"result_keys", "result_found", "songs_empty", "to_fill", "to_fill_by_country",
    #    "no_image", "not_found", "not_searched"}
    #   - to_fill: found 줄에 걸린 곡 수 / no_image: 그중 image가 null인 곡 수
    #   - not_found: found false 줄에 걸린 곡 수 / not_searched: 결과에 키가 없는 곡 수
    # 4. dry_run이 아니면 Global Constraints의 UPDATE를 1,000곡씩 executemany 하고 묶음마다 conn.commit().
    #    요약에 "updated"(실제로 바뀐 행 수 합)를 더한다. dry_run이면 쓰기·커밋을 하지 않는다.
```

CLI: `melon-load [--dry-run] [--results data/melon/results.jsonl]`. 둘 다 `connect()`가 필요하다(읽기).

- [ ] **Step 1: 실패하는 테스트를 쓴다** (`tests/test_melon_load.py`, `conn` 픽스처, 결과 파일은 `tmp_path`에 직접 쓴다).

```python
def test_fills_only_empty_songs_and_groups(conn, tmp_path)
    # 곡: (1,"가시","버즈",KOR), (2,"가시 (MR)","버즈",KOR), (3,"없는곡","버즈",ENG), (4,"안찾은곡","x",JPN),
    #     (5,"가시","버즈", melon_song_id="OLD", album="old.jpg")
    # 결과: "가시\t버즈" found(732519, image U), "없는곡\t버즈" not found
    # → 요약 to_fill 2, to_fill_by_country {"KOR": 2}, not_found 1, not_searched 1, updated 2
    # → 1·2번 곡은 album U / melon_song_id "732519", 5번 곡은 OLD / old.jpg 그대로, 3·4번은 NULL.
def test_dry_run_writes_nothing(conn, tmp_path)
    # 같은 자료, dry_run=True → 요약에 "updated" 없음, 모든 곡의 melon_song_id가 그대로.
def test_second_run_updates_nothing(conn, tmp_path)
    # 두 번째 실행의 updated == 0, to_fill == 0.
def test_found_without_image_sets_only_song_id(conn, tmp_path)
    # image null인 found 줄 → melon_song_id만 채워지고 album은 NULL, 요약 no_image 1.
def test_batches_of_1000(conn, tmp_path, monkeypatch)
    # 같은 키의 곡 2,500개(곡번호만 다름) → updated 2500. conn.commit 호출 수 3 (monkeypatch로 센다).
def test_empty_results_fail(conn, tmp_path)
    # 결과 파일이 없으면 CrawlError.
```

- [ ] **Step 2: 실패 확인.** Run: `TEST_DATABASE_URL=… .venv/bin/pytest tests/test_melon_load.py -q` → FAIL (`run_melon_load` 없음). `TEST_DATABASE_URL` 없이 돌리면 전부 skip이므로 이 작업은 반드시 DB를 붙여 돌린다.
- [ ] **Step 3: `run_melon_load`와 CLI를 구현한다.**
- [ ] **Step 4: README에 "멜론 앨범 그림" 절을 더한다.** 내용: 두 명령과 옵션, 순서(`--limit 200`으로 시험 → 결과 눈으로 확인 → 전체 → `melon-load --dry-run` 요약 확인 → `melon-load`), 이어 받기(다시 실행하면 된다), 못 찾은 곡을 다시 찾게 하는 법(그 줄을 지운다), 멈춤 규칙(403·429), 걸리는 시간(이틀 남짓), 필요한 환경변수는 기존 `DB_*`와 같다는 것. 비밀 값·호스트 주소는 쓰지 않는다.
- [ ] **Step 5: 통과 확인.** Run: `TEST_DATABASE_URL=… .venv/bin/pytest -q` → 전부 PASS, skip 0. `.venv/bin/python crawl.py melon-load --help`와 `melon-fetch --help`가 옵션을 보여 준다.
- [ ] **Step 6: 커밋.** `git commit -m "feat: melon-load — fill empty album and melon_song_id from results"`
