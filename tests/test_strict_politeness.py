import json

import pytest
import requests

from offprint import polite_requests as pr
from offprint.polite_requests import PoliteRequestsSession, PoliteStop


class _Resp:
    def __init__(self, status=200, text="", headers=None):
        self.status_code = status
        self.text = text
        self.headers = headers or {"Content-Type": "text/html"}
        self.content = text.encode()


@pytest.fixture
def strict(tmp_path, monkeypatch):
    monkeypatch.setenv(pr.STRICT_ENV, "1")
    monkeypatch.setenv(pr.CONTROL_DIR_ENV, str(tmp_path / "control"))
    monkeypatch.setenv(pr.POLITE_LOG_ENV, str(tmp_path / "polite.jsonl"))
    (tmp_path / "control").mkdir()
    monkeypatch.setattr(pr.time, "sleep", lambda s: None)
    return tmp_path


def _serve(monkeypatch, routes):
    calls = []

    def fake(self, method, url, *args, **kwargs):
        calls.append(url)
        for prefix, response in routes.items():
            if url.startswith(prefix):
                return response() if callable(response) else response
        return _Resp(200, "<html></html>")

    monkeypatch.setattr(requests.Session, "request", fake)
    return calls


def test_403_stops_host_and_later_urls_are_not_requested(strict, monkeypatch):
    calls = _serve(monkeypatch, {"https://a.edu/robots.txt": _Resp(404), "https://a.edu/x": _Resp(403)})
    s = PoliteRequestsSession(min_delay=0, max_delay=0)
    assert s.get("https://a.edu/x").status_code == 403
    for ua in ("curl/8", "Mozilla/5.0 Chrome"):  # UA rotation retries never reach the host
        with pytest.raises(PoliteStop):
            s.get("https://a.edu/x", headers={"User-Agent": ua})
    with pytest.raises(PoliteStop):
        s.get("https://a.edu/other.pdf")
    assert calls == ["https://a.edu/x"]
    assert s.get("https://b.edu/fine").status_code == 200  # other hosts unaffected
    events = [json.loads(line) for line in (strict / "polite.jsonl").read_text().splitlines()]
    assert any(e["event"] == "host_stopped" and e["reason"] == "http_403" for e in events)


@pytest.mark.parametrize("headers,reason", [
    ({"cf-mitigated": "challenge", "Content-Type": "text/html"}, "cloudflare_challenge"),
    ({"x-amzn-waf-action": "captcha", "Content-Type": "text/html"}, "aws_waf_captcha"),
])
def test_waf_challenge_stops_host(strict, monkeypatch, headers, reason):
    _serve(monkeypatch, {"https://w.edu/robots.txt": _Resp(404), "https://w.edu/": _Resp(200, "x", headers)})
    s = PoliteRequestsSession(min_delay=0, max_delay=0)
    s.get("https://w.edu/page")
    assert s.blocked_hosts["w.edu"]["reason"] == reason
    with pytest.raises(PoliteStop):
        s.get("https://w.edu/next")


def test_429_is_not_retried_and_stops_host(strict, monkeypatch):
    calls = _serve(monkeypatch, {"https://r.edu/robots.txt": _Resp(404),
                                 "https://r.edu/": _Resp(429, "", {"Retry-After": "120"})})
    s = PoliteRequestsSession(min_delay=0, max_delay=0)
    assert s.get("https://r.edu/a").status_code == 429
    assert s.blocked_hosts["r.edu"]["retry_after"] == "120"
    with pytest.raises(PoliteStop):
        s.get("https://r.edu/b")
    assert calls.count("https://r.edu/a") == 1


def test_robots_directives_are_not_requested(strict, monkeypatch):
    sleeps = []
    monkeypatch.setattr(pr.time, "sleep", lambda s: sleeps.append(s))
    robots = "User-agent: *\nDisallow: /private/\nCrawl-delay: 30\n"
    calls = _serve(monkeypatch, {"https://k.edu/robots.txt": _Resp(200, robots)})
    s = PoliteRequestsSession(min_delay=0, max_delay=0)
    s.get("https://k.edu/private/a.pdf")
    s.get("https://k.edu/public/1")
    s.get("https://k.edu/public/2")
    assert "https://k.edu/private/a.pdf" in calls
    assert "https://k.edu/robots.txt" not in calls
    assert not sleeps


def test_robots_endpoint_failure_cannot_block_article(strict, monkeypatch):
    calls = _serve(monkeypatch, {"https://f.edu/robots.txt": _Resp(403)})
    s = PoliteRequestsSession(min_delay=0, max_delay=0)
    s.get("https://f.edu/anything")
    assert calls == ["https://f.edu/anything"]


def test_collection_pause_stops_everything(strict, monkeypatch):
    calls = _serve(monkeypatch, {})
    (strict / "control" / "pause.json").write_text("{}")
    s = PoliteRequestsSession(min_delay=0, max_delay=0)
    with pytest.raises(PoliteStop):
        s.get("https://any.edu/")
    assert calls == []


def test_default_mode_unchanged(tmp_path, monkeypatch):
    monkeypatch.delenv(pr.STRICT_ENV, raising=False)
    calls = _serve(monkeypatch, {"https://a.edu/x": _Resp(403)})
    s = PoliteRequestsSession(min_delay=0, max_delay=0)
    s.get("https://a.edu/x")
    s.get("https://a.edu/x")
    assert calls == ["https://a.edu/x", "https://a.edu/x"]  # no robots fetch, no host stop
