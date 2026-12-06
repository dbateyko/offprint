"""Resumable, metadata-only Digital Commons Network listing harvest.

Raw responses are immutable gzip blobs; SQLite holds page checkpoints and source
observations, not canonical works. No publisher metadata is overwritten.
"""
from __future__ import annotations
import argparse
import fcntl
import gzip
import hashlib
import json
import re
import sqlite3
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlencode, parse_qs
from urllib.robotparser import RobotFileParser

from bs4 import BeautifulSoup

BASE = 'https://network.bepress.com'
RETRY_504_SECONDS = 3600

class CrawlStopped(Exception):
    pass

def wait_for_504_retry(out):
    """Persist the deadline across restarts and check operator controls while idle."""
    from offprint.dc_control import CollectionPaused
    retry = out/'retry_504.json'
    while True:
        if (out/'STOP').exists():
            raise CrawlStopped('Operator requested stop')
        if (out/'control/pause.json').exists():
            raise CollectionPaused('Collection paused during 504 cooldown')
        if not retry.exists():
            return
        remaining = json.loads(retry.read_text())['retry_at_epoch'] - time.time()
        if remaining <= 0:
            retry.unlink()
            return
        time.sleep(min(30, remaining))

def request_with_504_retry(control, get, url, *, db, out, kind, position, **kwargs):
    while True:
        wait_for_504_retry(out)
        progress(db,out,'running')
        response = control.request(get,url,**kwargs)
        if response.status_code != 504:
            return response
        deadline = time.time() + RETRY_504_SECONDS
        retry = dict(url=url,kind=kind,position=position,http_status=504,
                     retry_at_epoch=deadline,
                     retry_at=datetime.fromtimestamp(deadline,timezone.utc).isoformat())
        temp=out/'retry_504.tmp'
        temp.write_text(json.dumps(retry,indent=2));temp.replace(out/'retry_504.json')
        error=f'HTTP 504: {url}'
        with db:
            db.execute('INSERT INTO failures VALUES(?,?,?,?)',(now(),kind,position,error))
        progress(db,out,'cooldown',error,retry_at=retry['retry_at'])
        export(db,out)
        print(json.dumps(dict(at=now(),event='504_cooldown',**retry)),flush=True)

def page_url(kind, position, publication_type=None):
    if kind == 'listing':
        return f'{BASE}/law/page{position}'
    params = {'start': position}
    if publication_type:
        params['facet'] = f'publication_type:"{publication_type}"'
    return BASE + '/explore/law/?' + urlencode(params)

def now():
    return datetime.now(timezone.utc).isoformat()

def url_key(url):
    p = urlsplit(url)
    return p.netloc.lower().removeprefix('www.') + p.path.rstrip('/') + ('?' + p.query if p.query else '')

def parse_page(html, kind, position):
    soup = BeautifulSoup(html, 'lxml')
    scope = soup.select_one('.allArticles') if kind == 'listing' else soup
    if scope is None:
        raise ValueError('Missing All Articles section')
    if kind == 'listing':
        stats = scope.select_one('.disclaimer')
        m = re.search(r'([\d,]+) full-text articles\. Page (\d+) of (\d+)', stats.get_text(' ', strip=True) if stats else '')
        if not m or int(m[2]) != position:
            raise ValueError('Missing or wrong listing page number')
        total, bound = int(m[1].replace(',', '')), int(m[3])
    else:
        stats = soup.select_one('.stats')
        m = re.search(r'Articles\s+(\d+)\s*-\s*(\d+)\s*of\s*([\d,]+)', stats.get_text(' ', strip=True) if stats else '')
        if not m or int(m[1]) != position + 1:
            raise ValueError('Missing or wrong search offset')
        total = int(m[3].replace(',', ''))
        bound = ((total - 1) // 30) * 30
    records = []
    for link in scope.select('.article a.fbTooltip'):
        target = re.search(r'source:#([^\s]+)', link.get('data-fb-tooltip', ''))
        box = soup.find(id=target[1]) if target else None
        if box is None:
            raise ValueError('Missing article detail box')
        row = link.find_parent('p')
        def txt(node):
            return node.get_text(' ', strip=True) if node else None
        date = txt(row.select_one('.pubDate' if kind == 'listing' else '.meta'))
        author = txt(box.select_one('h4 small'))
        author = author.lstrip(', ').strip() if author else None
        # Preserve combined author strings: comma splitting corrupts name suffixes.
        abstract_parts = [p.get_text(' ', strip=True) for p in box.find_all('p', recursive=False)
                          if p.get_text(' ', strip=True)]
        abstract = ' '.join(abstract_parts) or None
        if abstract == 'No abstract provided.':
            abstract = None
        year_match = re.search(r'\b(\d{1,4})\s*$', date or '')
        year = int(year_match[1]) if year_match else None
        raw_url = link['href']
        records.append(dict(source_id=target[1].removeprefix('fb-'), article_url=raw_url,
            url_key=url_key(raw_url), title=txt(link), authors_raw=author,
            date_raw=date, year_raw=year,
            year_suspect=year is not None and not 1500 <= year <= datetime.now().year,
            collection=txt(box.select_one('h5')), institution=txt(row.select_one('.institution')),
            abstract_snippet=abstract, abstract_truncated=bool(abstract and abstract.endswith(('…', '...')))))
    if not records or len({r['source_id'] for r in records}) != len(records):
        raise ValueError('Empty page or repeated source IDs')
    if kind == 'search' and len(records) != int(m[2]) - int(m[1]) + 1:
        raise ValueError('Search result count differs from advertised range')
    return records, total, bound

def connect(path):
    db = sqlite3.connect(path)
    db.executescript('''
    PRAGMA journal_mode=WAL;
    CREATE TABLE IF NOT EXISTS pages(kind TEXT, position INTEGER, url TEXT, fetched_at TEXT,
      sha256 TEXT, raw_path TEXT, record_count INTEGER, advertised_total INTEGER, bound INTEGER,
      PRIMARY KEY(kind,position));
    CREATE TABLE IF NOT EXISTS observations(kind TEXT, position INTEGER, ordinal INTEGER,
      source_id TEXT, url_key TEXT, data TEXT, PRIMARY KEY(kind,position,ordinal));
    CREATE INDEX IF NOT EXISTS observation_source ON observations(source_id);
    CREATE TABLE IF NOT EXISTS failures(at TEXT, kind TEXT, position INTEGER, error TEXT);
    ''')
    return db

def ingest(db, raw_dir, html, kind, position, fetched_at=None, publication_type=None):
    if publication_type:
        soup=BeautifulSoup(html,'lxml')
        navigation=[a for a in soup.select('a[href]')
                    if a.get_text(' ',strip=True) in {'First','Prev','Next','Last'}]
        facet=f'publication_type:"{publication_type}"'
        if not navigation or any(facet not in parse_qs(urlsplit(a['href']).query).get('facet',[])
                                 for a in navigation):
            raise ValueError('Search pagination lost the requested publication-type facet')
    records, total, bound = parse_page(html, kind, position)
    payload = html.encode(); sha = hashlib.sha256(payload).hexdigest()
    dest = raw_dir / f'{sha}.html.gz'
    if not dest.exists():
        with dest.open('xb') as f:
            f.write(gzip.compress(payload, mtime=0))
    url = page_url(kind, position, publication_type)
    with db:
        db.execute('INSERT INTO pages VALUES(?,?,?,?,?,?,?,?,?)',
            (kind, position, url, fetched_at or now(), sha, str(dest), len(records), total, bound))
        db.executemany('INSERT INTO observations VALUES(?,?,?,?,?,?)',
            [(kind, position, i, r['source_id'], r['url_key'], json.dumps(r, ensure_ascii=False)) for i, r in enumerate(records)])
    return len(records)

def progress(db, out, state, error=None, **extra):
    value = dict(state=state, updated_at=now(), error=error,
        grain='source listing observation; source IDs are repository records, not deduplicated works',
        pages={k:n for k,n in db.execute('SELECT kind,count(*) FROM pages GROUP BY kind')},
        observations=db.execute('SELECT count(*) FROM observations').fetchone()[0],
        unique_source_ids=db.execute('SELECT count(DISTINCT source_id) FROM observations').fetchone()[0],
        bounds={k:b for k,b in db.execute('SELECT kind,max(bound) FROM pages GROUP BY kind')})
    value.update(extra)
    tmp=out/'progress.tmp'; tmp.write_text(json.dumps(value,indent=2));tmp.replace(out/'progress.json')
    return value

def export(db, out):
    # Prefer listing observations for institution; retain every observation in SQLite.
    dest=out/'records.jsonl'; temp=dest.with_suffix('.tmp')
    with temp.open('w') as f:
        for data, url, fetched, sha in db.execute('''SELECT data,url,fetched_at,sha256 FROM (
          SELECT o.data,p.url,p.fetched_at,p.sha256,row_number() OVER
          (PARTITION BY source_id ORDER BY CASE o.kind WHEN 'listing' THEN 0 ELSE 1 END,o.position) n
          FROM observations o JOIN pages p USING(kind,position)) WHERE n=1'''):
            record=json.loads(data)
            record.update(source_listing_url=url, fetched_at=fetched, source_html_sha256=sha)
            f.write(json.dumps(record,ensure_ascii=False)+'\n')
    temp.replace(dest)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--raw-dir',type=Path,required=True)
    p.add_argument('--seed-dir',type=Path)
    p.add_argument('--max-pages',type=int,default=0)
    p.add_argument('--delay',type=float,default=3)
    p.add_argument('--views',choices=['search','both'],default='search',
                   help='Search-only by default; retain existing observations from either view.')
    p.add_argument('--publication-type',choices=['Journal'])
    p.add_argument('--export-only',action='store_true')
    args=p.parse_args();out=args.output.resolve();raw=args.raw_dir.resolve()
    if args.publication_type and (args.views!='search' or args.seed_dir):
        p.error('Filtered runs require search-only and cannot import unfiltered seeds')
    out.mkdir(parents=True,exist_ok=True);raw.mkdir(parents=True,exist_ok=True)
    with (out/'crawler.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        db=connect(out/'crawl.sqlite')
        scope_file=out/'filter_scope.json'
        requested_filter={'publication_type':args.publication_type}
        if scope_file.exists():
            if json.loads(scope_file.read_text()) != requested_filter:
                raise ValueError('Filter differs from checkpoint scope; use a separate output directory')
        elif db.execute('SELECT count(*) FROM pages').fetchone()[0] and args.publication_type:
            raise ValueError('Cannot mix filtered pages with existing unfiltered checkpoints')
        else:
            scope_file.write_text(json.dumps(requested_filter,indent=2))
        if args.export_only:
            export(db,out);return
        manifest=out/'manifest.json'
        if not manifest.exists():
            manifest.write_text(json.dumps(dict(created_at=now(),source=BASE,scope=args.views,
                grain='repository source records and page observations; no work-level deduplication',
                code_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                git_commit=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
                raw_dir=str(raw),schema_version=1,command=__import__('sys').argv,
                limitations=['Mutable offset pagination can shift during a crawl.', 'Collection is not necessarily a journal.',
                    'Author strings and displayed dates are raw evidence.', 'Abstracts may be truncated.',
                    'No automatic canonical metadata changes.']),indent=2))
        with (out/'invocations.jsonl').open('a') as log:
            log.write(json.dumps(dict(at=now(),command=__import__('sys').argv,views=args.views,publication_type=args.publication_type,
                code_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest()))+'\n')
        (out/'active_scope.json').write_text(json.dumps(dict(views=args.views,publication_type=args.publication_type,updated_at=now(),
            retained_prior_observations=True),indent=2))
        if args.seed_dir:
            for name,kind,pos in [('law','listing',1),('page2','listing',2),('last','listing',10594),
                                  ('explore','search',0),('searchlast','search',543390)]:
                f=args.seed_dir/(name+'.html')
                if f.exists() and not db.execute('SELECT 1 FROM pages WHERE kind=? AND position=?',(kind,pos)).fetchone():
                    ingest(db,raw,f.read_text(),kind,pos,datetime.fromtimestamp(f.stat().st_mtime,timezone.utc).isoformat())
        from curl_cffi import requests
        from offprint.dc_control import RequestControl
        control=RequestControl(out/'control',minimum_delay=args.delay)
        session=requests.Session(impersonate='chrome124',headers={'X-Research-Project':'https://github.com/dbateyko/offprint'})
        kind,position='robots',0
        try:
            # Spread pilot over time before walking both enumerations.
            pilot=[('listing',100),('listing',5000),('listing',10000),('search',270000),('search',450000)]
            def tasks():
                yield 'search',0
                if not args.publication_type:
                    yield from (task for task in pilot if args.views=='both' or task[0]=='search')
                for k,start,step in [('search',0,30),('listing',1,1)]:
                    if args.views=='search' and k!='search':continue
                    pos=start
                    while True:
                        bound=db.execute('SELECT max(bound) FROM pages WHERE kind=?',(k,)).fetchone()[0]
                        if bound is None or pos>bound:break
                        yield k,pos
                        pos+=step
            for kind,position in tasks():
                if db.execute('SELECT 1 FROM pages WHERE kind=? AND position=?',(kind,position)).fetchone():continue
                if (out/'STOP').exists():
                    progress(db,out,'stopped');export(db,out);return
                if args.max_pages and count>=args.max_pages:
                    progress(db,out,'pilot_complete');export(db,out);return
                url=page_url(kind,position,args.publication_type)
                progress(db,out,'running')
                r=request_with_504_retry(control,session.get,url,db=db,out=out,
                    kind=kind,position=position,timeout=90,crawl_delay=0)
                if r.status_code!=200:raise RuntimeError(f'HTTP {r.status_code}: {url}')
                n=ingest(db,raw,r.text,kind,position,publication_type=args.publication_type);count+=1
                progress(db,out,'running')
                print(json.dumps(dict(at=now(),kind=kind,position=position,records=n)),flush=True)
                if count%100==0:export(db,out)
            export(db,out);progress(db,out,'complete')
        except CrawlStopped:
            progress(db,out,'stopped');export(db,out)
        except Exception as exc:
            with db:db.execute('INSERT INTO failures VALUES(?,?,?,?)',(now(),kind,position,str(exc)))
            progress(db,out,'blocked',str(exc));export(db,out)
            raise
        finally:
            session.close();db.close()

if __name__=='__main__':main()
