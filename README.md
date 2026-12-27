# SingSong-TJCrawl

TJ미디어 노래방 곡 목록을 PostgreSQL `song_info`에 넣는 크롤러. 코드는 `crawl.py` 하나다.

```
python crawl.py <모드>
```

## 모드

| 모드 | 하는 일 | 어디서 | TJ 요청 |
|---|---|---|---|
| `new` | 지난달~오늘 신곡 넣기 | CronJob, 매일 | 1번 |
| `chart` | 가요 TOP100을 `tj_score`에 반영 | CronJob, 매주 | 1번 |
| `roman` | 한글 제목의 로마자 발음과, 같은 가수의 다른 곡에 있는 가수 영어 이름을 `song_foreign_name`에 채우기. `new`와 `chart`도 끝에 같은 일을 한다 | 손으로, 한 번 | 0번 |
| `backfill-fetch --nation N --digit D` | 검색 결과 쪽을 받아 `data/pages`에 저장 (DB 안 씀) | 손으로, 한 번 | 쪽 수만큼 |
| `backfill-load [--dry-run]` | 저장한 파일을 읽어 DB에 넣기 | 손으로, 한 번 | 0번 |
| `melon-fetch [--limit N] [--out 파일]` | 멜론에서 앨범 그림 주소를 찾아 `data/melon/results.jsonl`에 쌓기 (DB는 읽기만) | 손으로, 한 번 | 0번 (멜론에 요청) |
| `melon-load [--dry-run] [--results 파일]` | 그 결과로 비어 있는 `album`·`melon_song_id` 채우기 | 손으로, 한 번 | 0번 |
| `melon [--limit 250] [--pause 6]` | 멜론을 한도만큼 검색해 곡을 바로 채우고 결과는 `melon_search` 표에 남기기 | 클러스터 CronJob, 매시간 | 0번 (멜론에 요청) |
| `melon-likes [--batch 100] [--limit N] [--pause 6]` | 멜론 좋아요 수를 id 100개씩 받아 `song_info.melon_likes`를 채우고 고치기(같은 `melon_song_id`인 줄은 모두). 빈 값·0인 곡을 먼저 하고, 멜론이 안 돌려준 id는 그대로 둔다. 막히면(403·406·429) 끝난 묶음은 남기고 바로 끝낸다 | 클러스터 CronJob, 매주 | 0번 (멜론에 요청) |
| `kono` | 공공데이터 노래연습장(`DATA_GO_KR_KEY` 필요)을 `kono` 표에 넣기: 빈 표면 영업 중인 곳 전부, 아니면 최근 3일 변경분 | 클러스터 CronJob, 매일 | 0번 (data.go.kr에 요청) |

`N`은 `KOR`, `ENG`, `JPN`, `D`는 `0`~`9`다. `new`와 `chart`는 이미지 진입점이 `python crawl.py`라서 CronJob에서는 `args: ["new"]`, `["chart"]`만 준다. 이미지는 UID 65532로 돈다.

## 환경변수

서버와 같은 이름이다. `backfill-fetch`는 필요 없다.

| 이름 | 비고 |
|---|---|
| `DB_HOST` | 필수 |
| `DB_PORT` | 기본 5432 |
| `DB_USER` | 필수 |
| `DB_PASSWORD` | 필수 |
| `DB_NAME` | 필수 |
| `DB_SSLMODE` | 기본 `disable`. 맥에서 클러스터 DB로 넣을 때는 `require` |

## 테스트

로컬 DB를 띄우고 실행한다. `TEST_DATABASE_URL`이 없으면 DB 테스트가 건너뛰어지므로 꼭 준다.

```bash
docker run -d --rm --name tjcrawl-pg -e POSTGRES_PASSWORD=postgres -p 54329:5432 postgres:18
uv venv --python 3.13 .venv && uv pip install --python .venv/bin/python -r requirements.txt -r requirements-dev.txt
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:54329/postgres .venv/bin/pytest -q
```

테스트는 TJ에 요청하지 않는다.

## TJ에 부담을 주지 않는 규칙

- 요청 사이 2초 이상. 스레드·비동기 없음.
- 동시 실행 금지. 두 터미널에서 같이 돌리지 않는다.
- 403·429가 나오면 프로그램이 바로 끝난다. 그날은 멈추고 다시 시도하지 않는다.

## `data/`는 커밋하지 않는다

이 레포는 공개다. `data/`(받은 쪽, 곡 목록)는 `.gitignore`에 있다. 커밋 전에 `git status --short`에 `data/`가 없는지 본다.

## 전체 채우기 (한 번만)

1. `python crawl.py backfill-fetch --nation KOR --digit 1`만 먼저 돌린다. 쪽 수가 331쪽보다 확실히 적어야 한다(예상은 약 200~300쪽). 331쪽이면 국가 필터가 안 먹는 것이니 멈춘다. 끝나면 `backfill-load --dry-run`을 돌려 `mr`이 0이 아닌지, `unknown_icons`가 비었는지 본다.
2. 문제가 없으면 나머지를 한 단위씩 돌린다. 단위는 (나라, 숫자) 30개다. 단위 사이에 5분을 쉬고, 나라별로 날을 나눈다. 반복문으로 돌릴 때는 첫 오류에서 멈추도록 `|| break`를 붙인다(예: `python crawl.py backfill-fetch --nation KOR --digit $d || break`). 어떤 오류든 바로 다시 돌리지 말고 메시지를 먼저 읽는다. 받은 파일은 다시 요청하지 않으므로 끊겨도 같은 명령을 다시 돌리면 이어진다.
3. `python crawl.py backfill-load --dry-run`으로 요약을 보고 숫자를 확인한다. 등록일 파일이 필요하다. `--dates`로 준다(기본 `data/audit-2026-12-03/newsong_201001.body`). 이 파일은 내 컴퓨터에만 있고 레포에는 없다.
4. `python crawl.py backfill-load`로 넣는다. 여러 번 돌려도 결과가 같다.
5. `new`, `chart` CronJob을 켠다.

맥에서 클러스터 DB로 넣을 때는 `kubectl port-forward`로 DB를 열고, `DB_HOST=localhost`와 `DB_SSLMODE=require`를 준다.

### 멈추는 조건

| 상황 | 처리 |
|---|---|
| 1쪽이 100곡이 아니다 | 프로그램이 스스로 멈춘다. 요청 수가 6배가 되므로 계속하지 말고 확인한다 |
| `KOR`의 쪽 수가 전체(약 331쪽)와 같다 | 국가 필터가 안 먹는 것이다. 멈춘다 — 코드 수정이 필요하다 |
| 단위별 쪽 수의 합이 4,500을 넘을 것 같다 | 더 받지 않고 멈춘다. 받은 파일은 그대로 둔다. (예상 합계는 3,000~3,400쪽. 이 확인은 사람이 한다) |
| `backfill-load` 요약의 `unknown_icons`, `date_only`가 크다 | 넣기 전에 원인을 본다. `date_only`가 크면 훑기에 구멍이 있는 것이고, `unknown_icons`는 표시 이름을 맞춰 고친다 |
| `dup_in_unit`이 비어 있지 않다 | 그 단위는 받는 동안 순서가 바뀌어 빠진 곡이 있을 수 있다. 넣지 말고 멈춘다. 그 단위 폴더를 지우고 다시 받을지 정한다 |

`units`는 전부 받았다면 30이어야 한다.

`date_only`는 구멍이 아닐 수도 있다. 등록일 파일에는 모든 나라의 곡이 있는데 검색 필터는 KOR·ENG·JPN뿐이다. 그래서 다른 나라 곡도 `date_only`에 잡히고, 그런 곡은 `country`가 NULL로 들어간다.

## 멜론 앨범 그림

`song_info`의 비어 있는 `album`(그림 주소)과 `melon_song_id`를 멜론에서 찾아 채운다. 틀린 그림은 빈 그림보다 나쁘므로, 제목과 가수가 확실히 맞는 곡만 채우고 나머지는 비워 둔다. 이미 `melon_song_id`가 있는 곡은 건드리지 않고, 이미 `album`이 있는 곡의 `album`도 덮어쓰지 않는다.

1. `python crawl.py melon-fetch --limit 200`으로 먼저 시험한다. `data/melon/results.jsonl`을 열어 찾은 곡과 그림이 맞는지 눈으로 본다.
2. 문제가 없으면 `--limit` 없이 전체를 돌린다. 요청 사이 6초(`--pause`로 바꿈)라 2주쯤 걸린다. 1초 간격은 약 465번 만에 멜론이 406으로 막았다.
3. `python crawl.py melon-load --dry-run`으로 요약을 본다. `to_fill`(채울 곡), `no_image`(그림 없이 번호만 채워질 곡), `not_found`, `not_searched`, `rejected`(받아 둔 결과가 지금 맞춤 규칙으로는 맞지 않아 채우지 않을 곡)를 확인한다. 맞춤 규칙을 고쳐도 다시 받을 필요 없이 `melon-load`가 저장된 결과를 새 규칙으로 다시 확인한다.
4. `python crawl.py melon-load`로 채운다. 1,000곡마다 커밋하고, 다시 돌려도 이미 채운 곡은 건드리지 않는다.

- 이어 받기: 끊기면 같은 명령을 다시 돌린다. 결과 파일에 있는 곡은 다시 요청하지 않는다.
- 못 찾은 곡을 다시 찾게 하려면 결과 파일에서 그 줄(`"found": false`)을 지우고 `melon-fetch`를 다시 돌린다.
- 멜론이 403·406·429를 주면 사이트가 우리를 거절하는 것이다. 프로그램이 바로 끝나며, 그날은 멈추고 같은 날 다시 시도하지 않고 우회도 하지 않는다.
- 멈출 때 `멈춘 묶음: …`으로 어느 묶음에서 멈췄는지 찍는다. 검색이 실제로 결과 없음 30번(`MELON_EMPTY_LIMIT`)을 연달아 받아도 차단이거나 쪽 모양이 바뀐 것으로 보고 멈춘다.
- 어떻게 해도 매번 실패하는 묶음은 결과 파일 끝에 `{"key": "<키>", "found": false, "rows": []}` 한 줄을 덧붙여 건너뛸 수 있다.
- `melon`은 같은 일을 클러스터 CronJob이 매시간 한도(`--limit`)만큼 한다. 검색 기록은 DB의 `melon_search` 표에 있고, 맥에서 `melon-fetch`와 동시에 돌리지 않는다. 멜론이 막으면(403·406·429) 그날은 더 보내지 않고 실패로 끝낸다.
- `melon`에서 한 묶음이 계속 실패하면 그 줄을 남겨 다음 실행부터 건너뛴다(오류로 끝나면 자동으로 남는다). 손으로 건너뛰려면 `insert into melon_search(search_key, found) values ('<제목키>\t<가수키>', false) on conflict (search_key) do update set found=false, rows='[]'`, 건너뛴 묶음을 다시 시도하려면 그 줄을 지운다.
- 필요한 환경변수는 위의 `DB_*`와 같다. 두 명령 모두 DB 연결이 필요하다(`melon-fetch`는 대상 곡을 읽기만 한다).
