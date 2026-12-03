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
