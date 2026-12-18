import json
from dataclasses import replace
from pathlib import Path

import pytest

import crawl

ITEMS = json.loads((Path(__file__).parent / "fixtures" / "kono_page.json").read_text(encoding="utf-8"))["response"]["body"]["items"]["item"]


def test_kono_from_fixture():
    konos = [k for k in map(crawl.kono_from_item, ITEMS) if k]
    assert len(konos) == sum(1 for i in ITEMS if i["CRD_INFO_X"] and i["CRD_INFO_Y"]) == 9
    k = next(k for k in konos if "천호역점" in k.name)
    assert k.source_key == next(crawl.kono_key(i) for i in ITEMS if "천호역점" in i["BPLC_NM"])
    assert k.open and k.name_coin
    assert 37.4 < k.lat < 37.7 and 126.7 < k.lng < 127.3
    assert k.lat == pytest.approx(37.539415, abs=0.0005)
    assert k.lng == pytest.approx(127.126996, abs=0.0005)


def test_kono_address_prefers_road():
    k = crawl.kono_from_item(ITEMS[0])
    assert k.address == ITEMS[0]["ROAD_NM_ADDR"]
    k = crawl.kono_from_item({**ITEMS[0], "ROAD_NM_ADDR": ""})
    assert k.address == ITEMS[0]["LOTNO_ADDR"]
    k = crawl.kono_from_item({**ITEMS[0], "ROAD_NM_ADDR": None, "LOTNO_ADDR": ""})
    assert k.address is None


def test_kono_closed():
    assert crawl.kono_from_item({**ITEMS[0], "SALS_STTS_CD": "03"}).open is False


def test_kono_no_coord():
    sbs = next(i for i in ITEMS if i["BPLC_NM"] == "SBS노래연습장")
    assert crawl.kono_from_item(sbs) is None
    assert crawl.kono_from_item({**ITEMS[0], "CRD_INFO_Y": None}) is None


def test_name_coin():
    assert crawl.KONO_COIN.search("럭키코인노래연습장")
    assert not crawl.KONO_COIN.search("OO노래방")
    assert crawl.kono_from_item({**ITEMS[0], "BPLC_NM": "OO노래방"}).name_coin is False


def test_kono_bad_coord_text():
    assert crawl.kono_from_item({**ITEMS[0], "CRD_INFO_X": "  "}) is None
    assert crawl.kono_from_item({**ITEMS[0], "CRD_INFO_Y": "abc"}) is None


# ── 적재 ──────────────────────────────────────────────

from datetime import datetime  # noqa: E402

NOW = datetime(2026, 12, 18, 12, 0, tzinfo=crawl.KST)


@pytest.fixture
def kconn(conn):
    conn.execute(crawl.KONO_DDL.replace("create table if not exists", "create temp table"))
    conn.commit()  # run_kono_job이 실패하면 rollback하므로 임시 표를 먼저 확정한다
    return conn


class FakeApi:
    """요청을 기록하고 items를 numOfRows씩 JSON 쪽으로 잘라 돌려준다."""

    def __init__(self, items):
        self.items, self.calls = items, []

    def request(self, method, url, params=None, **kw):
        self.calls.append((url, params))
        n, p = params["numOfRows"], params["pageNo"]
        body = {"response": {"header": {"resultCode": "0", "resultMsg": "NORMAL SERVICE."},
                             "body": {"totalCount": len(self.items), "items": {"item": self.items[(p - 1) * n:p * n]}}}}
        return json.dumps(body)


def count(c):
    return c.execute("select count(*) from kono").fetchone()[0]


def test_upsert_insert_then_update(kconn):
    k = crawl.kono_from_item(ITEMS[0])
    assert crawl.upsert_konos(kconn, [k]) == {"inserted": 1, "updated": 0}
    r = crawl.upsert_konos(kconn, [replace(k, name="새이름")])
    assert r == {"inserted": 0, "updated": 1}
    assert kconn.execute("select name from kono where source_key=%s", (k.source_key,)).fetchone()[0] == "새이름"


def test_close_keeps_row(kconn):
    k = crawl.kono_from_item(ITEMS[0])
    crawl.upsert_konos(kconn, [k])
    crawl.upsert_konos(kconn, [replace(k, open=False)])
    assert count(kconn) == 1
    assert kconn.execute("select open from kono").fetchone()[0] is False


def test_job_full_then_delta(kconn, monkeypatch):
    monkeypatch.setattr(crawl, "KONO_PAGE_ROWS", 4)
    http = FakeApi(ITEMS)
    s = crawl.run_kono_job(kconn, http, "KEY", NOW)
    assert [c[1]["pageNo"] for c in http.calls] == [1, 2, 3]  # 10행 / 4 = 3쪽
    assert all(c[1]["cond[SALS_STTS_CD::EQ]"] == "01" and "cond[DAT_UPDT_PNT::GTE]" not in c[1] for c in http.calls)
    assert all(c[1]["serviceKey"] == "KEY" and c[1]["returnType"] == "json" for c in http.calls)
    assert (s["pages"], s["rows"], s["no_coord"], s["inserted"], s["updated"]) == (3, 10, 1, 9, 0)
    assert count(kconn) == 9  # MNG_NO가 겹치는 행도 지자체 코드로 구분돼 9개 모두 들어간다

    # 두 번째: 전체 조건 없이 3일 전부터, 폐업 행은 갱신만, 모르는 폐업 행은 넣지 않는다
    key0 = crawl.kono_key(ITEMS[0])
    closed_known = {**ITEMS[0], "SALS_STTS_CD": "03"}
    closed_new = {**ITEMS[1], "MNG_NO": "NEW-CLOSED", "SALS_STTS_CD": "03"}
    http = FakeApi([closed_known, closed_new])
    s = crawl.run_kono_job(kconn, http, "KEY", NOW)
    assert len(http.calls) == 1
    p = http.calls[0][1]
    assert p["cond[DAT_UPDT_PNT::GTE]"] == "20261215120000" and "cond[SALS_STTS_CD::EQ]" not in p
    assert count(kconn) == 9
    assert kconn.execute("select open from kono where source_key=%s", (key0,)).fetchone()[0] is False


def test_missing_key(monkeypatch, capsys):
    monkeypatch.delenv("DATA_GO_KR_KEY", raising=False)
    assert crawl.main(["kono"]) == 1
    assert "DATA_GO_KR_KEY" in capsys.readouterr().err


class Failing(FakeApi):
    """2쪽에서 게이트웨이 오류 JSON을 돌려준다."""

    def request(self, method, url, params=None, **kw):
        if params["pageNo"] == 2:
            return json.dumps({"OpenAPI_ServiceResponse": {"cmmMsgHeader": {"errMsg": "SERVICE ERROR"}}})
        return super().request(method, url, params, **kw)


def test_failed_full_load_leaves_table_empty(kconn, monkeypatch):
    monkeypatch.setattr(crawl, "KONO_PAGE_ROWS", 4)
    with pytest.raises(crawl.CrawlError):
        crawl.run_kono_job(kconn, Failing(ITEMS), "KEY", NOW)
    assert count(kconn) == 0  # 다음 실행이 다시 전체 적재로 간다


def test_bad_rows_skipped(kconn):
    bad = [{k: v for k, v in ITEMS[0].items() if k != "OPN_ATMY_GRP_CD"},
           {k: v for k, v in ITEMS[1].items() if k != "BPLC_NM"},
           {k: v for k, v in ITEMS[2].items() if k not in ("MNG_NO", "SALS_STTS_CD")}]
    s = crawl.run_kono_job(kconn, FakeApi(bad + [ITEMS[3]]), "KEY", NOW)
    assert (s["bad_rows"], s["inserted"]) == (3, 1)


def test_key_not_in_error(monkeypatch, capsys):
    import requests

    class Boom:
        def request(self, *a, **kw):
            raise requests.ConnectionError("HTTPSConnectionPool: url: /info?serviceKey=SECRET&pageNo=1")

    class Conn:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, *a):
            class R:
                def fetchone(self): return (False,)
            return R()
        def commit(self): pass
        def rollback(self): pass

    monkeypatch.setenv("DATA_GO_KR_KEY", "SECRET")
    monkeypatch.setattr(crawl, "connect", lambda: Conn())
    monkeypatch.setattr(crawl, "TJ", lambda *a, **kw: Boom())
    assert crawl.main(["kono"]) == 1
    err = capsys.readouterr().err
    assert "SECRET" not in err and "serviceKey=***" in err
