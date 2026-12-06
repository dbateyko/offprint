"""Request-level Digital Commons coordination shared by HTML and PDF workers."""
from __future__ import annotations

import fcntl
import json
import time
from pathlib import Path
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

from offprint.digital_commons_gather import parse_retry_after


def research_user_agent(project_url):
    if not project_url or any(c in project_url for c in "\r\n"):
        raise ValueError("A valid collector project URL is required")
    return f"LawReviewCorpusBot/1.0 (+{project_url})"


class CollectionPaused(RuntimeError):
    def __init__(self, message, *, response=None):
        super().__init__(message)
        self.response = response


class RequestControl:
    GLOBAL_TRIPWIRE_HOSTS = 5
    GLOBAL_TRIPWIRE_WINDOW_SECONDS = 3600

    def __init__(self, directory: Path, minimum_delay=3.0, *,
                 global_tripwire_hosts=GLOBAL_TRIPWIRE_HOSTS,
                 global_tripwire_window_seconds=GLOBAL_TRIPWIRE_WINDOW_SECONDS):
        self.directory = directory
        self.minimum_delay = max(3.0, float(minimum_delay))
        self.global_tripwire_hosts = int(global_tripwire_hosts)
        self.global_tripwire_window_seconds = float(global_tripwire_window_seconds)
        directory.mkdir(parents=True, exist_ok=True)

    def host_hold_path(self, host: str) -> Path:
        safe = ''.join(c if c.isalnum() or c in '.-' else '_' for c in host.lower())
        return self.directory / 'host_holds' / f'{safe}.json'

    def _recent_held_hosts(self, now_ts: float) -> list[str]:
        hold_dir = self.directory / 'host_holds'
        if not hold_dir.is_dir():
            return []
        cutoff = now_ts - self.global_tripwire_window_seconds
        recent = []
        for path in sorted(hold_dir.glob('*.json')):
            try:
                data = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            if float(data.get('observed_at') or 0) >= cutoff:
                recent.append(str(data.get('host') or path.stem))
        return recent

    def request(self, get, url, *, crawl_delay=0, **kwargs):
        """Hold the request lease through the response and persist per-host pressure stops."""
        host = urlsplit(url).netloc.lower()
        with (self.directory / 'request.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            pause = self.directory / 'pause.json'
            if pause.exists():
                raise CollectionPaused(f'Collection paused: {pause}')
            host_hold = self.host_hold_path(host) if host else pause
            if host_hold.exists():
                raise CollectionPaused(f'Host paused ({host}): {host_hold}')
            policy_path = self.directory / 'politeness.json'
            policy = json.loads(policy_path.read_text()) if policy_path.exists() else {}
            minimum_delay = max(self.minimum_delay, float(policy.get('minimum_request_delay_seconds', 0)))
            timing = self.directory / 'requests.json'
            previous = json.loads(timing.read_text()) if timing.exists() else {}
            due = max(previous.get('_global', 0) + minimum_delay,
                      previous.get(host, 0) + max(minimum_delay, crawl_delay or 0))
            time.sleep(max(0, due - time.time()))
            if pause.exists():
                raise CollectionPaused(f'Collection paused: {pause}')
            if host_hold.exists():
                raise CollectionPaused(f'Host paused ({host}): {host_hold}')
            try:
                response = get(url, **kwargs)
            finally:
                previous['_global'] = previous[host] = time.time()
                temp = timing.with_suffix('.tmp')
                temp.write_text(json.dumps(previous))
                temp.replace(timing)
            pressure = response.status_code in {403, 429, 503}
            challenge = bool(response.headers.get('cf-mitigated') == 'challenge' or
                             response.headers.get('x-amzn-waf-action'))
            if pressure or challenge:
                now_ts = time.time()
                host_hold.parent.mkdir(parents=True, exist_ok=True)
                temp = host_hold.with_suffix('.tmp')
                temp.write_text(json.dumps({'reason': 'http_pressure_or_challenge',
                    'host': host, 'url': url, 'http_status': response.status_code,
                    'observed_at': now_ts,
                    'retry_after_seconds': parse_retry_after(response.headers.get('retry-after'))}))
                temp.replace(host_hold)
                recent_hosts = self._recent_held_hosts(now_ts)
                if self.global_tripwire_hosts > 0 and len(recent_hosts) >= self.global_tripwire_hosts:
                    gtemp = pause.with_suffix('.tmp')
                    gtemp.write_text(json.dumps({
                        'reason': 'multi_host_pressure_tripwire',
                        'hosts': recent_hosts,
                        'trigger_url': url,
                        'http_status': response.status_code,
                        'observed_at': now_ts,
                        'window_seconds': self.global_tripwire_window_seconds,
                    }))
                    gtemp.replace(pause)
                    raise CollectionPaused(
                        f'Multi-host pressure tripwire ({len(recent_hosts)} hosts): review {pause}',
                        response=response)
                raise CollectionPaused(f'HTTP {response.status_code}: {url}; review {host_hold}',
                                       response=response)
            return response


class MetadataSession:
    def __init__(self, directory, *, project_url, delay=3, timeout=90):
        if not project_url:
            raise ValueError('Collector project URL is required')
        from curl_cffi import requests
        self.session = requests.Session(headers={
            'User-Agent': research_user_agent(project_url), 'X-Research-Project': project_url})
        self.control = RequestControl(directory, delay)
        self.timeout = timeout
        self.robots = {}

    def get(self, url):
        return self.control.request(self.session.get, url, timeout=self.timeout)

    def close(self):
        self.session.close()
