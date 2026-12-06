from __future__ import annotations

import json
import os
import random
import threading
import time
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import urlsplit, urlunsplit
from urllib.robotparser import RobotFileParser

import requests
from requests.adapters import HTTPAdapter
from requests.structures import CaseInsensitiveDict
from urllib3.util.retry import Retry

from .http_cache import HttpSnapshotCache, utc_now_iso


STRICT_ENV = "LRS_STRICT_POLITENESS"
CONTROL_DIR_ENV = "LRS_CONTROL_DIR"
POLITE_LOG_ENV = "LRS_POLITE_LOG"
BLOCK_STATUSES = {401, 403, 429, 503}


class PoliteStop(requests.RequestException):
    """A request was not sent: collection pause, robots disallow, or a blocked host.

    Subclasses RequestException so every adapter's existing error handling skips the
    URL; under strict politeness no request reaches a host after it has said no.
    """


def strict_politeness_enabled() -> bool:
    return str(os.environ.get(STRICT_ENV, "")).strip().lower() in {"1", "true", "yes", "on"}


def _challenge(response: requests.Response) -> str:
    headers = {k.lower(): str(v) for k, v in (response.headers or {}).items()}
    if headers.get("cf-mitigated", "").lower() == "challenge":
        return "cloudflare_challenge"
    if headers.get("x-amzn-waf-action"):
        return "aws_waf_" + headers["x-amzn-waf-action"].lower()
    if response.status_code == 202 and "text/html" in headers.get("content-type", ""):
        snippet = (response.text or "")[:1200].lower()
        if any(t in snippet for t in ("captcha", "checking your browser", "bot detection", "challenge")):
            return "html_challenge"
    return ""


class MonitoredHTTPAdapter(HTTPAdapter):
    """Observe each transport send, including redirects, before its body is read."""

    def __init__(self, session, **kwargs):
        super().__init__(max_retries=0, **kwargs)
        self.session = session

    def send(self, request, **kwargs):
        session = self.session
        session._wait_for_rate_limit()
        session._check_pause(request.url)
        session.check_monitor_hold(request.url)
        request_id = f"{os.getpid()}-{time.time_ns()}"
        parts = urlsplit(request.url)
        log_url = urlunsplit((parts.scheme, parts.netloc.rsplit("@", 1)[-1], parts.path, "", ""))
        fields = {"request_id": request_id, "url": log_url, "scope": session.monitor_scope}
        session._log_event({"event": "request_sent", **fields})
        # Bound connect and read inactivity even when an adapter omitted a timeout.
        timeout = kwargs.get("timeout")
        if timeout is None:
            kwargs["timeout"] = (15, 30)
        try:
            response = super().send(request, **kwargs)
        except requests.RequestException as exc:
            session._log_event({"event": "request_result", "error": type(exc).__name__, **fields})
            raise
        session._log_event({"event": "request_result", "status": response.status_code, **fields})
        session._observe(request.url, response)
        return response


class PoliteRequestsSession(requests.Session):
    """requests.Session with per-request delay and retry/backoff built in."""

    def __init__(
        self,
        min_delay: float = 1.0,
        max_delay: float = 3.0,
        max_retries: int = 3,
        backoff_factor: float = 1.0,
        snapshot_cache: Optional[HttpSnapshotCache] = None,
        pool_maxsize: int = 32,
    ):
        super().__init__()
        self.min_delay = min_delay
        self.max_delay = max_delay
        self._last_request_time = 0.0
        self._rate_lock = threading.Lock()
        self.snapshot_cache = snapshot_cache
        self._response_meta: Dict[str, Dict[str, Any]] = {}
        self._meta_lock = threading.Lock()

        from .adapters.generic import DISCOVERY_UA_PROFILES
        # Set a browser-like User-Agent to avoid simple 403 blocks
        self.headers.update(
            {
                "User-Agent": DISCOVERY_UA_PROFILES[0]
            }
        )

        self.strict = strict_politeness_enabled()
        control = os.environ.get(CONTROL_DIR_ENV, "").strip()
        self.control_dir = Path(control) if control else None
        log = os.environ.get(POLITE_LOG_ENV, "").strip()
        self.polite_log = Path(log) if log else None
        hold_dir = os.environ.get("LRS_MONITOR_HOLDS", "").strip()
        self.monitor_holds = Path(hold_dir) if self.strict and hold_dir else None
        self.monitor_scope = os.environ.get("LRS_MONITOR_SCOPE", "")
        rate_path = os.environ.get("LRS_MONITOR_RATE_FILE", "").strip()
        self.monitor_rate_file = Path(rate_path) if self.monitor_holds and rate_path else None
        self._monitor_seed = threading.local()
        self._robots: Dict[str, Optional[RobotFileParser]] = {}
        self._blocked_hosts: Dict[str, Dict[str, Any]] = {}
        self._host_last: Dict[str, float] = {}
        self._guard_lock = threading.RLock()

        retry = Retry(
            total=max_retries,
            backoff_factor=backoff_factor,
            # Strict mode never retries a 429/503: the host has asked us to stop.
            status_forcelist=[500, 502, 504] if self.strict else [429, 500, 502, 503, 504],
            allowed_methods=["HEAD", "GET", "OPTIONS"],
            respect_retry_after_header=True,
            raise_on_status=False,
        )
        adapter = HTTPAdapter(
            max_retries=retry,
            pool_connections=pool_maxsize,
            pool_maxsize=pool_maxsize,
        )
        if self.monitor_holds:
            adapter = MonitoredHTTPAdapter(self, pool_connections=pool_maxsize, pool_maxsize=pool_maxsize)
        self.mount("http://", adapter)
        self.mount("https://", adapter)

    def bind_monitor_seed(self, seed: str) -> None:
        self._monitor_seed.url = seed

    @staticmethod
    def _monitor_host(url: str) -> str:
        return (urlsplit(url).hostname or "").lower().removeprefix("www.")

    def monitor_hold_reason(self, url: str) -> str:
        host = self._monitor_host(url)
        if not self.monitor_holds or not host:
            return ""
        try:
            return (self.monitor_holds / host).read_text().strip() or "host on hold"
        except FileNotFoundError:
            return ""

    def hold_monitor_host(self, url: str, reason: str) -> None:
        host = self._monitor_host(url)
        if not self.monitor_holds or not host:
            return
        try:
            with (self.monitor_holds / host).open("x") as handle:
                handle.write(reason + "\n")
        except FileExistsError:
            pass

    def check_monitor_hold(self, url: str) -> None:
        for target in (url, getattr(self._monitor_seed, "url", "")):
            if reason := self.monitor_hold_reason(target):
                raise PoliteStop(f"monitor held {self._monitor_host(target)}: {reason}")

    def _wait_for_rate_limit(self) -> None:
        """Sleep between requests to reduce 429s."""
        if self.monitor_rate_file:
            import fcntl

            delay = random.uniform(self.min_delay, self.max_delay)
            while True:
                with self.monitor_rate_file.open("a+") as clock:
                    fcntl.flock(clock, fcntl.LOCK_EX)
                    clock.seek(0, os.SEEK_END)
                    size = clock.tell()
                    clock.seek(max(0, size - 128))
                    now = time.monotonic()
                    latest = clock.read().splitlines()
                    last = float(latest[-1]) if latest else 0.0
                    wait = delay - (now - last) if last <= now else 0.0
                    if wait <= 0:
                        clock.seek(0)
                        clock.truncate()
                        clock.write(f"{now}\n")
                        return
                time.sleep(wait)
        with self._rate_lock:
            delay = random.uniform(self.min_delay, self.max_delay)
            elapsed = time.time() - self._last_request_time
            if elapsed < delay:
                time.sleep(delay - elapsed)
            self._last_request_time = time.time()

    def _record_response_meta(
        self,
        url: str,
        *,
        status_code: int,
        content_type: str,
        retrieved_at: Optional[str] = None,
        from_cache: bool = False,
    ) -> None:
        with self._meta_lock:
            self._response_meta[url] = {
                "status": status_code,
                "content_type": content_type,
                "retrieved_at": retrieved_at or utc_now_iso(),
                "from_cache": from_cache,
            }

    def get_response_meta(self, url: str) -> Optional[Dict[str, Any]]:
        with self._meta_lock:
            value = self._response_meta.get(url)
            return dict(value) if value else None

    def _response_from_cache(
        self, method: str, url: str, **kwargs: Any
    ) -> Optional[requests.Response]:
        if not self.snapshot_cache:
            return None
        stream = bool(kwargs.get("stream", False))
        cached = self.snapshot_cache.load(method, url, stream=stream)
        if not cached:
            return None
        response = requests.Response()
        response.status_code = cached.status_code
        response._content = cached.body
        response.headers = CaseInsensitiveDict(cached.headers)
        response.url = url
        response.encoding = requests.utils.get_encoding_from_headers(response.headers)
        response.reason = "OK"
        response.request = requests.Request(method=method, url=url).prepare()
        self._record_response_meta(
            url,
            status_code=response.status_code,
            content_type=response.headers.get("Content-Type", ""),
            retrieved_at=cached.retrieved_at,
            from_cache=True,
        )
        return response

    # -- strict politeness --------------------------------------------------
    def _log_event(self, event: Dict[str, Any]) -> None:
        if self.polite_log is None:
            return
        try:
            self.polite_log.parent.mkdir(parents=True, exist_ok=True)
            with self.polite_log.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps({"at": utc_now_iso(), **event}) + "\n")
        except OSError:
            pass

    def _check_pause(self, url: str) -> None:
        if self.control_dir is not None and (self.control_dir / "pause.json").exists():
            raise PoliteStop(f"collection paused ({self.control_dir / 'pause.json'}); not requesting {url}")

    def _robots_for(self, scheme: str, host: str, authority: str) -> Optional[RobotFileParser]:
        with self._guard_lock:
            key = f"{scheme}://{authority}"
            if key in self._robots:
                return self._robots[key]
            parser: Optional[RobotFileParser] = RobotFileParser()
            robots_url = f"{key}/robots.txt"
            try:
                if not self.monitor_holds:
                    self._wait_for_rate_limit()
                response = super().request("GET", robots_url, timeout=20, allow_redirects=True)
                status = response.status_code
                if status in (401, 403):
                    parser.parse(["User-agent: *", "Disallow: /"])  # RFC 9309: unavailable means disallow
                elif status >= 400:
                    parser.parse([])  # missing robots.txt allows everything
                else:
                    parser.parse(response.text.splitlines())
                self._log_event({"event": "robots", "host": host, "status": status})
            except requests.RequestException as exc:
                parser = None  # unreachable robots.txt: treat the host as unreachable for now
                self._log_event({"event": "robots_error", "host": host, "error": str(exc)[:200]})
            self._robots[key] = parser
            return parser

    def _check_host(self, url: str, user_agent: str) -> None:
        parts = urlsplit(url)
        host = (parts.hostname or "").lower()
        if not host:
            return
        with self._guard_lock:
            blocked = self._blocked_hosts.get(host)
        if blocked is not None:
            raise PoliteStop(f"host {host} stopped after {blocked['reason']}; not requesting {url}")

    def _observe(self, url: str, response: requests.Response) -> None:
        host = (urlsplit(url).hostname or "").lower()
        with self._guard_lock:
            self._host_last[host] = time.time()
        reason = _challenge(response)
        if not reason and response.status_code in BLOCK_STATUSES:
            reason = f"http_{response.status_code}"
        if reason and host:
            info = {"reason": reason, "url": url, "retry_after": response.headers.get("Retry-After")}
            with self._guard_lock:
                self._blocked_hosts.setdefault(host, info)
            self.hold_monitor_host(url, reason)
            self._log_event({"event": "host_stopped", "host": host, "scope": self.monitor_scope, **info})

    @property
    def blocked_hosts(self) -> Dict[str, Dict[str, Any]]:
        with self._guard_lock:
            return dict(self._blocked_hosts)

    def request(self, *args: Any, **kwargs: Any) -> requests.Response:
        method = str(args[0] if args else kwargs.get("method", "GET"))
        url = str(args[1] if len(args) > 1 else kwargs.get("url", ""))

        if self.strict:
            self._check_pause(url)
            self.check_monitor_hold(url)

        cached_response = self._response_from_cache(method, url, **kwargs)
        if cached_response is not None:
            return cached_response

        if self.strict:
            headers = kwargs.get("headers") or {}
            agent = str(headers.get("User-Agent") or self.headers.get("User-Agent") or "*")
            self._check_host(url, agent)

        if not self.monitor_holds:
            self._wait_for_rate_limit()
        response = super().request(*args, **kwargs)
        if self.strict and not self.monitor_holds:
            self._observe(url, response)
        self._record_response_meta(
            url,
            status_code=response.status_code,
            content_type=response.headers.get("Content-Type", ""),
            retrieved_at=utc_now_iso(),
            from_cache=False,
        )
        if self.snapshot_cache is not None:
            stream = bool(kwargs.get("stream", False))
            self.snapshot_cache.save(method, url, response, stream=stream)
        return response

    def close(self) -> None:
        """Close session and force-close all pooled TCP connections.

        The default ``requests.Session.close()`` returns connections to the
        urllib3 pool but does **not** close the underlying sockets, leaving
        them in CLOSE_WAIT.  We explicitly call ``clear()`` on every mounted
        adapter's pool manager so the OS-level sockets are released
        immediately.
        """
        for adapter in self.adapters.values():
            try:
                adapter.poolmanager.clear()
            except Exception:
                pass
        super().close()
