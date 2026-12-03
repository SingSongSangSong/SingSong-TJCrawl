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
