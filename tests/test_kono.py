import json
from pathlib import Path

import pytest

import crawl

ITEMS = json.loads((Path(__file__).parent / "fixtures" / "kono_page.json").read_text(encoding="utf-8"))["response"]["body"]["items"]["item"]


def test_kono_from_fixture():
    konos = [k for k in map(crawl.kono_from_item, ITEMS) if k]
    assert len(konos) == sum(1 for i in ITEMS if i["CRD_INFO_X"] and i["CRD_INFO_Y"]) == 9
    k = next(k for k in konos if "천호역점" in k.name)
    assert k.source_key == next(i["MNG_NO"] for i in ITEMS if "천호역점" in i["BPLC_NM"])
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
