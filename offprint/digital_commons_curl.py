"""Serial Digital Commons downloads using one stable curl_cffi session."""
from __future__ import annotations

import os
import re
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urljoin
from urllib.robotparser import RobotFileParser

from offprint.digital_commons_gather import (
    GatherAttempt, PersistentDigitalCommonsBrowser, canonical_dc_url,
    parse_retry_after, response_diagnostic, utc_now_iso,
)


class CurlDigitalCommonsSession:
    PROFILES = {'research': None, 'browser': 'chrome124'}

    def __init__(self, *, timeout_seconds=75, contact_email='', project_url='',
                 max_download_mib_per_second=0, state_dir=None, client_profile='research',
                 max_requests=0, request_delay_seconds=3, **kwargs):
        self.timeout = timeout_seconds
        self.max_requests = int(max_requests)
        if self.max_requests < 0:
            raise ValueError('max_requests cannot be negative')
        self.requests_sent = 0
        if client_profile not in self.PROFILES:
            raise ValueError(f'Unknown client profile: {client_profile}')
        self.impersonate = self.PROFILES[client_profile]
        from offprint.dc_control import research_user_agent
        # 'browser' restores the 2026-09-05/06 configuration (curl_cffi Chrome
        # impersonation) that delivered PDFs where the bare research UA is
        # challenged; the X-Research-Project header still names the collector.
        self.headers = {} if self.impersonate else {
            'User-Agent': research_user_agent(project_url or 'https://github.com/dbateyko/offprint')}
        if contact_email:
            self.headers['From'] = contact_email
        if project_url:
            self.headers['X-Research-Project'] = project_url
        self.max_recv_speed = int(max_download_mib_per_second * 1024 * 1024)
        self.robots = {}
        self.session = None
        self.control = None
        if state_dir is not None:
            from offprint.dc_control import RequestControl
            self.control = RequestControl(Path(state_dir), minimum_delay=request_delay_seconds)

    def __enter__(self):
        from curl_cffi import requests
        self.session = requests.Session(headers=self.headers, **(
            {'impersonate': self.impersonate} if self.impersonate else {}))
        return self

    def __exit__(self, *args):
        if self.session is not None:
            self.session.close()

    def download(self, item, destination: Path):
        from bs4 import BeautifulSoup
        from offprint.digital_commons_enumerator import _extract_article_page_metadata
        started = time.monotonic()
        diagnostics = []
        clicked = ''
        metadata = {}
        partial = destination.with_suffix('.pdf.part')

        def failure(status, error, retry=0):
            return PersistentDigitalCommonsBrowser._failure(
                item, started, status, error, clicked, retry, metadata, diagnostics)

        def get(url, **kwargs):
            if self.max_requests and self.requests_sent >= self.max_requests:
                raise RuntimeError('Per-run HTTP request ceiling reached; no request sent')
            self.requests_sent += 1
            request = self.session.get
            if self.control is not None:
                request = lambda u, **kw: self.control.request(self.session.get, u,
                    crawl_delay=max((p.crawl_delay('LawReviewCorpusBot') or 0 for p in self.robots.values()), default=0), **kw)
            response = request(url, timeout=self.timeout,
                               max_recv_speed=self.max_recv_speed, allow_redirects=False, **kwargs)
            diagnostics.append(response_diagnostic(SimpleNamespace(
                url=response.url, status=response.status_code, headers=response.headers)))
            return response

        try:
            origin = urljoin(item.page_url, '/')
            response = get(item.page_url)
            if response.status_code != 200 or diagnostics[-1]['kind']:
                return failure(response.status_code, 'landing_' + (diagnostics[-1]['kind'] or 'http_error'),
                               parse_retry_after(response.headers.get('retry-after')))
            soup = BeautifulSoup(response.text, 'lxml')
            metadata = _extract_article_page_metadata(soup, item.page_url,
                        soup.title.get_text() if soup.title else '')
            links = soup.select('a#pdf, a[href*="viewcontent.cgi"], a[href$=".pdf"]')
            for link in links:
                href = urljoin(response.url, link.get('href', ''))
                if item.pdf_url and canonical_dc_url(href) != canonical_dc_url(item.pdf_url):
                    continue
                # For sitemap-only article records accept the designated main PDF.
                if not item.pdf_url and link.get('id') != 'pdf':
                    continue
                clicked = href
                break
            if not clicked:
                # Only exact, structured TOC labels with no advertised PDF qualify.
                # Missing links on scholarship remain failures requiring review.
                title_tag = soup.select_one(
                    'meta[name="citation_title"], meta[name="bepress_citation_title"]')
                title = title_tag.get('content', '').strip() if title_tag else ''
                if (not item.pdf_url and not metadata.get('pdf_url') and not links
                        and not metadata.get('authors') and re.fullmatch(
                            r'Table of Contents(?: \(v\. \d+, no\. \d+\))?', title, re.I)):
                    attempt = failure(200, 'confirmed_table_of_contents_without_pdf')
                    attempt.status = 'skipped_non_article'
                    attempt.landing_metadata['doc_type'] = 'frontmatter'
                    return attempt
                withdrawal = soup.select('#beta .articleInfo em')
                if (not links and not metadata.get('pdf_url') and any(
                        node.get_text(' ', strip=True) == 'This paper has been withdrawn.'
                        for node in withdrawal)):
                    attempt = failure(200, 'publisher_withdrawn_without_pdf')
                    attempt.status = 'skipped_withdrawn'
                    attempt.landing_metadata['publication_status'] = 'withdrawn'
                    return attempt
                return failure(0, 'download_link_not_found')
            if not clicked.startswith(origin):
                return failure(0, 'unapproved_pdf_origin_or_robots')
            time.sleep(5)
            response = get(clicked, headers={'Referer': item.page_url})
            if response.status_code != 200 or diagnostics[-1]['kind']:
                return failure(response.status_code, 'pdf_' + (diagnostics[-1]['kind'] or 'http_error'),
                               parse_retry_after(response.headers.get('retry-after')))
            if not response.content.startswith(b'%PDF-'):
                return failure(response.status_code, 'invalid_pdf')
            destination.parent.mkdir(parents=True, exist_ok=True)
            partial.write_bytes(response.content)
            sha256, size = PersistentDigitalCommonsBrowser._hash_file(partial)
            os.replace(partial, destination)
            return GatherAttempt(
                gather_id=item.gather_id, domain=item.domain, page_url=item.page_url,
                requested_pdf_url=item.pdf_url, clicked_pdf_url=clicked,
                status='downloaded', http_status=200, error='', local_path=str(destination),
                pdf_sha256=sha256, pdf_size_bytes=size,
                elapsed_seconds=round(time.monotonic()-started, 3),
                dispatch_delay_seconds=0, attempted_at=utc_now_iso(),
                landing_metadata=metadata, response_diagnostics=diagnostics,
            )
        except Exception as exc:
            from offprint.dc_control import CollectionPaused
            if isinstance(exc, CollectionPaused) and exc.response is not None:
                response = exc.response
                diagnostics.append(response_diagnostic(SimpleNamespace(
                    url=response.url, status=response.status_code, headers=response.headers)))
                return failure(response.status_code, f'{type(exc).__name__}: {exc}',
                               parse_retry_after(response.headers.get('retry-after')))
            return failure(0, f'{type(exc).__name__}: {exc}')
        finally:
            partial.unlink(missing_ok=True)
