from types import SimpleNamespace

from offprint.digital_commons_curl import CurlDigitalCommonsSession
from offprint.digital_commons_gather import GatherItem


def test_session_downloads_designated_pdf_and_preserves_metadata(tmp_path, monkeypatch):
    monkeypatch.setattr('offprint.digital_commons_curl.time.sleep', lambda _: None)
    responses = [
        (200, b'<title>Test article</title><meta name="citation_title" content="Test article"><a id="pdf" href="/cgi/viewcontent.cgi?article=1&amp;context=lr">Download</a>'),
        (200, b'%PDF-1.7\ntest fixture'),
    ]
    calls = []
    class Session:
        def get(self, url, **kwargs):
            calls.append((url, kwargs))
            status, content = responses.pop(0)
            return SimpleNamespace(status_code=status, content=content,
                                   text=content.decode(), headers={}, url=url)
    client = CurlDigitalCommonsSession()
    client.session = Session()
    item = GatherItem('id', 'example.edu', 'https://example.edu/lr/vol1/iss1/1/', '', dc_source='sitemap_article')
    attempt = client.download(item, tmp_path/'test.pdf')
    assert attempt.status == 'downloaded'
    assert attempt.landing_metadata['title'] == 'Test article'
    assert calls[-1][1]['headers']['Referer'] == item.page_url
    assert all(kwargs['allow_redirects'] is False for _, kwargs in calls)
    assert attempt.clicked_pdf_url == 'https://example.edu/cgi/viewcontent.cgi?article=1&context=lr'
    assert (tmp_path/'test.pdf').read_bytes().startswith(b'%PDF-')
    assert not list(tmp_path.glob('*.part'))


def test_robots_is_not_requested(tmp_path, monkeypatch):
    monkeypatch.setattr('offprint.digital_commons_curl.time.sleep', lambda _: None)
    calls = []
    class Session:
        def get(self, url, **kwargs):
            calls.append(url)
            return SimpleNamespace(status_code=200, text='User-agent: *\nDisallow: /', headers={}, url=url)
    client = CurlDigitalCommonsSession()
    client.session = Session()
    result = client.download(GatherItem('id', 'example.edu', 'https://example.edu/lr/1/', ''), tmp_path/'test.pdf')
    assert result.error == 'download_link_not_found'
    assert calls == ['https://example.edu/lr/1/']
    assert len(calls) == 1


def test_challenge_on_landing_stops_before_pdf(tmp_path, monkeypatch):
    monkeypatch.setattr('offprint.digital_commons_curl.time.sleep', lambda _: None)
    calls = []
    class Session:
        def get(self, url, **kwargs):
            calls.append(url)
            if url.endswith('robots.txt'):
                return SimpleNamespace(status_code=200, text='User-agent: *\nDisallow:', headers={}, url=url)
            return SimpleNamespace(status_code=202, text='', headers={'x-amzn-waf-action': 'challenge', 'retry-after': '7200'}, url=url)
    client = CurlDigitalCommonsSession()
    client.session = Session()
    result = client.download(GatherItem('id', 'example.edu', 'https://example.edu/lr/1/', ''), tmp_path/'test.pdf')
    assert result.error == 'landing_aws_challenge'
    assert result.retry_after_seconds == 7200
    assert len(calls) == 1


def test_shared_pressure_pause_retains_status_headers_and_never_retries(tmp_path, monkeypatch):
    monkeypatch.setattr('offprint.digital_commons_curl.time.sleep', lambda _: None)
    calls = []
    class Session:
        def get(self, url, **kwargs):
            calls.append(url)
            return SimpleNamespace(status_code=403, text='', url=url,
                                   headers={'retry-after': '120', 'server': 'example'})
    client = CurlDigitalCommonsSession(state_dir=tmp_path/'control')
    client.session = Session()
    item = GatherItem('id', 'example.edu', 'https://example.edu/lr/1/', '')
    result = client.download(item, tmp_path/'test.pdf')
    assert result.http_status == 403
    assert result.retry_after_seconds == 120
    assert result.response_diagnostics[-1]['status'] == 403
    assert (tmp_path/'control/host_holds/example.edu.json').exists()
    assert not (tmp_path/'control/pause.json').exists()
    again = client.download(item, tmp_path/'test.pdf')
    assert len(calls) == 1
    assert again.http_status == 0  # Existing host hold: no new HTTP response.
    # A different host is not blocked by example.edu's host hold.
    other = GatherItem('id2', 'other.edu', 'https://other.edu/lr/1/', '')
    client.download(other, tmp_path/'other.pdf')
    assert len(calls) == 2
    assert (tmp_path/'control/host_holds/other.edu.json').exists()
    # Tripping 5 distinct hosts within the window escalates to a global pause.json.
    for i in range(3, 6):
        client.download(GatherItem(f'id{i}', f'host{i}.edu', f'https://host{i}.edu/lr/1/', ''), tmp_path/f'h{i}.pdf')
    assert (tmp_path/'control/pause.json').exists()
    sixth = client.download(GatherItem('id6', 'host6.edu', 'https://host6.edu/lr/1/', ''), tmp_path/'h6.pdf')
    assert len(calls) == 5
    assert sixth.http_status == 0


def test_browser_profile_impersonates_but_keeps_research_header(monkeypatch):
    import sys, types
    created = {}
    class FakeSession:
        def __init__(self, headers=None, impersonate=None):
            created['headers'] = headers; created['impersonate'] = impersonate
        def close(self): pass
    fake = types.ModuleType('curl_cffi'); fake.requests = types.SimpleNamespace(Session=FakeSession)
    monkeypatch.setitem(sys.modules, 'curl_cffi', fake)
    with CurlDigitalCommonsSession(project_url='https://example.org/p', client_profile='browser'):
        pass
    assert created['impersonate'] == 'chrome124'
    assert created['headers'] == {'X-Research-Project': 'https://example.org/p'}
    with CurlDigitalCommonsSession(project_url='https://example.org/p'):
        pass
    assert created['impersonate'] is None
    assert created['headers']['User-Agent'].startswith('LawReviewCorpusBot/1.0')


def test_request_ceiling_stops_after_landing_before_pdf(tmp_path, monkeypatch):
    monkeypatch.setattr('offprint.digital_commons_curl.time.sleep', lambda _: None)
    calls = []
    class Session:
        def get(self, url, **kwargs):
            calls.append(url)
            body = 'User-agent: *\nDisallow:' if url.endswith('robots.txt') else '<a id="pdf" href="/paper.pdf">PDF</a>'
            return SimpleNamespace(status_code=200, text=body, content=body.encode(), headers={}, url=url)
    client = CurlDigitalCommonsSession(max_requests=1)
    client.session = Session()
    result = client.download(GatherItem('id', 'example.edu', 'https://example.edu/lr/1/', ''), tmp_path/'test.pdf')
    assert len(calls) == 1
    assert 'request ceiling reached' in result.error
    assert not (tmp_path/'test.pdf').exists()


def test_redirect_is_returned_for_review_without_followup(tmp_path, monkeypatch):
    monkeypatch.setattr('offprint.digital_commons_curl.time.sleep', lambda _: None)
    calls = []
    class Session:
        def get(self, url, **kwargs):
            calls.append(url)
            assert kwargs['allow_redirects'] is False
            return SimpleNamespace(status_code=302, text='', headers={'Location':'https://other.example/'}, url=url)
    client = CurlDigitalCommonsSession(max_requests=3)
    client.session = Session()
    result = client.download(GatherItem('id', 'example.edu', 'https://example.edu/lr/1/', ''), tmp_path/'test.pdf')
    assert result.http_status == 302
    assert len(calls) == 1


def test_shared_politeness_floor_applies_to_request_controller(tmp_path, monkeypatch):
    import json
    from offprint.dc_control import RequestControl
    sleeps = []
    monkeypatch.setattr('offprint.dc_control.time.time', lambda: 1000)
    monkeypatch.setattr('offprint.dc_control.time.sleep', sleeps.append)
    (tmp_path/'politeness.json').write_text(json.dumps({'minimum_request_delay_seconds':60}))
    (tmp_path/'requests.json').write_text(json.dumps({'_global':990,'example.edu':990}))
    control = RequestControl(tmp_path)
    control.request(lambda *a, **kw: SimpleNamespace(status_code=200,headers={}), 'https://example.edu/a')
    assert sleeps == [50]
