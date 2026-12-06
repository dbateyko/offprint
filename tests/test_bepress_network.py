import pytest
from offprint.bepress_network import parse_page, url_key


def fixture(kind='listing'):
    return '''<div class="popular article"><a class="fbTooltip">Ignore popular</a></div>
    <div class="allArticles"><p class="disclaimer">50 full-text articles. Page 2 of 3.</p>
    <p class="stats">Articles 31 - 31 of 31</p><div class="article">
    <p><span class="title"><a class="fbTooltip" data-fb-tooltip="source:#fb-123 placement:right"
    href="http://example.edu/lr/vol2/iss1/3/">A Title</a></span>
    <span class="pubDate">2027</span><span class="meta">Jan 2027</span>
    <span class="institution">A University</span></p>
    <div class="floatbox" id="fb-123"><h4>A Title<small>, Doe, Jr., Jane Smith</small></h4>
    <h5>Faculty Scholarship</h5><hr><p>An abstract …</p><hr>
    <div><p>Go to article</p></div></div></div></div>'''


def test_excludes_popular_and_keeps_raw_evidence():
    records,total,bound=parse_page(fixture(),'listing',2)
    assert total==50 and bound==3 and len(records)==1
    r=records[0]
    assert r['authors_raw']=='Doe, Jr., Jane Smith'
    assert r['collection']=='Faculty Scholarship'
    assert r['abstract_snippet']=='An abstract …'
    assert r['abstract_truncated']
    assert r['article_url']=='http://example.edu/lr/vol2/iss1/3/'
    assert r['institution']=='A University'


def test_rejects_wrong_page_and_challenge():
    with pytest.raises(ValueError):parse_page(fixture(),'listing',1)
    with pytest.raises(ValueError):parse_page('<title>Just a moment</title>','listing',2)


def test_search_checks_offset_and_count():
    html=fixture().replace('<div class="popular article"><a class="fbTooltip">Ignore popular</a></div>','')
    records,total,bound=parse_page(html,'search',30)
    assert len(records)==1 and total==31 and bound==30
    with pytest.raises(ValueError):parse_page(html,'search',0)
    with pytest.raises(ValueError):parse_page(html.replace('31 - 31','31 - 32'),'search',30)


def test_url_key_retains_identity_query():
    assert url_key('http://www.example.edu/a/')==url_key('https://example.edu/a')
    assert url_key('https://example.edu/a?id=1')!=url_key('https://example.edu/a?id=2')


def test_checkpoint_and_export_preserve_provenance(tmp_path):
    import json
    from offprint.bepress_network import connect, ingest, export
    db=connect(tmp_path/'test.sqlite')
    ingest(db,tmp_path,fixture(),'listing',2,'2026-09-24T00:00:00Z')
    assert db.execute('SELECT record_count FROM pages').fetchone()[0]==1
    export(db,tmp_path)
    record=json.loads((tmp_path/'records.jsonl').read_text())
    assert record['source_listing_url']=='https://network.bepress.com/law/page2'
    assert record['fetched_at']=='2026-09-24T00:00:00Z'
    assert len(record['source_html_sha256'])==64
    db.close()


def test_journal_facet_survives_urls_and_rejects_unfiltered_html(tmp_path):
    from urllib.parse import parse_qs,urlsplit
    from offprint.bepress_network import page_url,connect,ingest
    url=page_url('search',30,'Journal')
    assert parse_qs(urlsplit(url).query)=={'start':['30'],'facet':['publication_type:"Journal"']}
    db=connect(tmp_path/'test.sqlite')
    with pytest.raises(ValueError,match='facet'):
        ingest(db,tmp_path,fixture(),'search',30,publication_type='Journal')
    html=fixture().replace('<div class="popular article"><a class="fbTooltip">Ignore popular</a></div>','')
    html+='<a href="?start=0&amp;facet=publication_type%3A%22Journal%22">First</a>'
    ingest(db,tmp_path,html,'search',30,publication_type='Journal')
    assert 'facet=' in db.execute('SELECT url FROM pages').fetchone()[0]
    db.close()


def test_504_retries_same_request_after_each_full_hour(tmp_path, monkeypatch):
    import json
    from types import SimpleNamespace
    import offprint.bepress_network as m
    clock=[1000.0]
    monkeypatch.setattr(m.time,'time',lambda:clock[0])
    monkeypatch.setattr(m.time,'sleep',lambda seconds:clock.__setitem__(0,clock[0]+seconds))
    calls=[]
    responses=iter([504,504,200])
    class Control:
        def request(self,get,url,**kwargs):
            calls.append((clock[0],url))
            return SimpleNamespace(status_code=next(responses))
    db=m.connect(tmp_path/'crawl.sqlite')
    result=m.request_with_504_retry(Control(),None,'https://example.org/page',
        db=db,out=tmp_path,kind='search',position=30)
    assert result.status_code==200
    assert calls==[(1000,'https://example.org/page'),(4600,'https://example.org/page'),(8200,'https://example.org/page')]
    assert db.execute('SELECT count(*) FROM failures').fetchone()[0]==2
    assert db.execute('SELECT count(*) FROM pages').fetchone()[0]==0
    assert not (tmp_path/'retry_504.json').exists()
    db.close()


def test_persisted_cooldown_honors_stop_and_pause(tmp_path,monkeypatch):
    import json
    import offprint.bepress_network as m
    from offprint.dc_control import CollectionPaused
    clock=[100.0]
    monkeypatch.setattr(m.time,'time',lambda:clock[0])
    def stop_during_sleep(seconds):
        clock[0]+=seconds
        (tmp_path/'STOP').touch()
    monkeypatch.setattr(m.time,'sleep',stop_during_sleep)
    retry=tmp_path/'retry_504.json'
    retry.write_text(json.dumps({'retry_at_epoch':3700}))
    with pytest.raises(m.CrawlStopped):m.wait_for_504_retry(tmp_path)
    assert retry.exists() and clock[0]==130
    (tmp_path/'STOP').unlink()
    (tmp_path/'control').mkdir()
    (tmp_path/'control/pause.json').write_text('{}')
    with pytest.raises(CollectionPaused):m.wait_for_504_retry(tmp_path)
    assert retry.exists()
    (tmp_path/'control/pause.json').unlink()
    monkeypatch.setattr(m.time,'sleep',lambda seconds:clock.__setitem__(0,clock[0]+seconds))
    m.wait_for_504_retry(tmp_path)
    assert clock[0]==3700 and not retry.exists()


@pytest.mark.parametrize('status',[403,429,503,500])
def test_non_504_responses_are_not_retried(tmp_path,status):
    from types import SimpleNamespace
    import offprint.bepress_network as m
    calls=[]
    class Control:
        def request(self,*args,**kwargs):
            calls.append(1)
            return SimpleNamespace(status_code=status)
    db=m.connect(tmp_path/'crawl.sqlite')
    assert m.request_with_504_retry(Control(),None,'https://example.org',db=db,
        out=tmp_path,kind='search',position=0).status_code==status
    assert len(calls)==1 and not (tmp_path/'retry_504.json').exists()
    db.close()
