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


@pytest.mark.parametrize("status", [403, 406, 429])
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


def test_redirect_fails_without_following():
    tj, s, _ = make(Resp(302), Resp(200))
    with pytest.raises(crawl.CrawlError):
        tj.request("GET", "u")
    assert len(s.calls) == 1
    assert s.calls[0][2]["allow_redirects"] is False


def test_custom_pause_retry_and_redirects():
    sleeps, s = [], Session(Resp(503), Resp(200, "ok"), Resp(500), Resp(500))
    http = crawl.TJ(session=s, sleep=sleeps.append, pause=1, retry_waits=(30,), follow_redirects=True)
    assert http.request("GET", "u") == "ok"
    assert sleeps == [30, 1]
    assert s.calls[0][2]["allow_redirects"] is True
    with pytest.raises(crawl.CrawlError):
        http.request("GET", "u")
    assert len(s.calls) == 4
