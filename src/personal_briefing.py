"""Personal discovery layer. Run from Horizon root: uv run python -m src.personal_briefing --hours 24"""
import asyncio
import collections
import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import feedparser
import httpx
from .main import main
from .models import ContentItem, SourceType
from .orchestrator import HorizonOrchestrator

CAPS = {'oss-projects': 12, 'ai-frontier': 8, 'ai-infra': 8, 'research': 8,
        'career': 4, 'life-tools': 6, 'major-tech': 4, 'other': 4}
TERMS = ('few-shot', 'domain generalization', 'domain adaptation', 'anomaly detection',
         'plant disease', 'small object', 'open-set', 'agriculture')
old_fetch = HorizonOrchestrator.fetch_all_sources
old_analyze = HorizonOrchestrator.analyze_items
watch = Path('data/personal-watchlist.md')


def ident(prefix, url):
    return prefix + ':' + hashlib.sha256(url.encode()).hexdigest()[:20]


def project(row, profile, now):
    if row.get('archived') or row.get('fork') or not row.get('description'):
        return None
    url, name = row['html_url'], row['full_name']
    stars = row.get('stargazers_count', 0)
    license_name = (row.get('license') or {}).get('spdx_id', 'unknown')
    description = row['description']
    content = (f'{name}: {description}\nTotal stars: {stars}; language: {row.get("language")}; '
               f'license: {license_name}; last pushed: {row.get("pushed_at")}; '
               f'created: {row.get("created_at")}. Topics: {row.get("topics", [])}. '
               'Repository search result, not necessarily a new release. Installation and performance not verified.')
    return ContentItem(id=ident('github:search', url), source_type=SourceType.GITHUB,
                       title=f'{name} ({stars} stars) — {description}', url=url, content=content,
                       author=name.split('/')[0], published_at=now, profile=profile,
                       metadata={'repo': name, 'category': profile, 'feed_name': 'GitHub search'})


async def github(now):
    recent = (now-timedelta(days=30)).date().isoformat()
    created = (now-timedelta(days=90)).date().isoformat()
    queries = [('oss-projects', f'topic:ai stars:>=100 created:>={created} pushed:>={recent}'),
               ('oss-projects', f'topic:developer-tools stars:>=100 pushed:>={recent}'),
               ('life-tools', f'topic:macos stars:>=100 pushed:>={recent}'),
               ('life-tools', f'topic:productivity stars:>=100 pushed:>={recent}')]
    headers = {'Accept': 'application/vnd.github+json', 'User-Agent': 'Horizon-personal'}
    if os.getenv('GITHUB_TOKEN'):
        headers['Authorization'] = 'Bearer ' + os.environ['GITHUB_TOKEN']
    items = []
    async with httpx.AsyncClient(timeout=25, headers=headers) as client:
        for profile, q in queries:
            try:
                r = await client.get('https://api.github.com/search/repositories', params={
                    'q': q+' archived:false fork:false', 'sort': 'stars', 'order': 'desc', 'per_page': 8})
                r.raise_for_status()
                batch = [project(row, profile, now) for row in r.json().get('items', [])]
                batch = [x for x in batch if x is not None]
                items.extend(batch)
                print(f'Personal GitHub search {profile}: {len(batch)} candidates')
            except Exception as e:
                print(f'Personal GitHub search {profile}: {type(e).__name__}, status={getattr(getattr(e,"response",None),"status_code","")}')
    return items


async def papers(now):
    start = (now-timedelta(days=14)).strftime('%Y%m%d0000')
    end = now.strftime('%Y%m%d2359')
    terms = ' OR '.join('ti:"'+t+'"' for t in TERMS)
    q = f'(cat:cs.CV OR cat:cs.LG) AND ({terms}) AND submittedDate:[{start} TO {end}]'
    try:
        async with httpx.AsyncClient(timeout=30, follow_redirects=True) as client:
            r = await client.get('https://export.arxiv.org/api/query', params={
                'search_query':q,'start':0,'max_results':10,'sortBy':'submittedDate','sortOrder':'descending'},
                headers={'User-Agent':'Horizon-personal/1.0'})
            r.raise_for_status()
        items=[]
        for e in feedparser.parse(r.content).entries:
            url=e.get('id','')
            if 'arxiv.org/abs/' not in url: continue
            items.append(ContentItem(id=ident('rss:arxiv-search',url),source_type=SourceType.RSS,
                title=' '.join(e.title.split()),url=url,
                content='arXiv preprint; code and peer review not verified.\n'+' '.join(e.get('summary','').split()),
                published_at=datetime.fromisoformat(e.published.replace('Z','+00:00')),profile='research',
                metadata={'category':'research','feed_name':'arXiv targeted search'}))
        print(f'Personal arXiv search: {len(items)} candidates')
        return items
    except Exception as e:
        print(f'Personal arXiv search unavailable: {type(e).__name__}, status={getattr(getattr(e,"response",None),"status_code","")}')
        return []


def cap(items):
    groups=collections.defaultdict(list); seen=set()
    for item in items:
        url=str(item.url).rstrip('/')
        if url in seen: continue
        seen.add(url)
        key=item.profile if isinstance(item.profile,str) and item.profile in CAPS else 'other'
        groups[key].append(item)
    result=[]
    for key, rows in groups.items():
        # Keep direct search candidates first, then rotate between other sources.
        feeds=collections.defaultdict(collections.deque)
        for item in rows:
            feeds[item.metadata.get('feed_name') or item.source_type.value].append(item)
        selected=[]
        while feeds and len(selected)<CAPS[key]:
            for label in list(feeds):
                if len(selected)>=CAPS[key]: break
                queue=feeds[label]; selected.append(queue.popleft())
                if not queue: del feeds[label]
        print(f'Personal prefilter {key}: {len(rows)} -> {len(selected)}')
        result.extend(selected)
    return result


async def fetch(self,since):
    now=datetime.now(timezone.utc)
    base, repos, research=await asyncio.gather(old_fetch(self,since),github(now),papers(now))
    if (repos or research) and self.last_fetch_report and self.last_fetch_report.all_failed:
        self.last_fetch_report=None
    return cap(repos+research+base)


async def analyze(self,items):
    rows=await old_analyze(self,items)
    groups=collections.defaultdict(list)
    for item in rows:
        state=item.processing
        if state and state.analysis:
            groups[state.classification.profile].append((item,state.analysis))
    for key, pairs in sorted(groups.items()):
        settings=self.config.processing.profile_settings.get(key)
        histogram=collections.Counter(str(a.score) for _,a in pairs)
        print(f'Score diagnostics {key}: threshold={settings.threshold if settings else None}, scores={dict(histogram)}')
        for item,a in sorted(pairs,key=lambda x:x[1].score if x[1].score is not None else -1,reverse=True)[:2]:
            print(f'Score sample {key}: {a.score}; {item.title[:100]}; {a.reason[:160]}')
    print(f'Score records: {sum(map(len,groups.values()))}/{len(rows)}')
    if not any(self.passes_profile_filter(item) for item in rows):
        ranked=sorted([(i,a) for pairs in groups.values() for i,a in pairs if a.score is not None and a.score>=5],key=lambda x:x[1].score,reverse=True)
        if ranked:
            lines=['## 待核候选（未达到正式推荐标准）','','仅供判断，不代表正式推荐。','']
            used=set()
            for i,a in ranked:
                group=i.processing.classification.profile
                if group in used: continue
                used.add(group)
                title=i.title.replace('[','［').replace(']','］').replace('\n',' ')[:140]
                summary=a.summary.replace('\n',' ')[:160]
                lines.append(f'- [{title}]({i.url}) — {a.score}/10；{summary}')
                if len(used)>=3: break
            watch.write_text('\n'.join(lines),encoding='utf-8')
    return rows


def prepare():
    p=Path('data/config.json'); c=json.loads(p.read_text())
    # Keep existing user-created profiles and quotas. Limit noise before AI.
    for key,v in c['processing']['profile_settings'].items():
        if key!='major-tech': v['threshold']=6.5
        profile=Path('profiles')/key/'analysis.md'
        if profile.exists():
            with profile.open('a',encoding='utf-8') as f:
                f.write('\nCalibration: Return a numeric score on the 0–10 scale, not 0–100. A relevant, actionable project or paper with credible supplied evidence may score 7 even when details need verification. Do not penalize missing optional metadata as if it were false. Reject unrelated or promotional items.\n')
    c['sources']['rss']=[s for s in c['sources'].get('rss',[]) if s.get('name')!='arXiv cs.CV']
    c['sources']['reddit']={'enabled':False}
    c['sources']['telegram']={'enabled':False}
    p.write_text(json.dumps(c,ensure_ascii=False),encoding='utf-8')


if __name__=='__main__':
    watch.unlink(missing_ok=True)
    prepare()
    HorizonOrchestrator.fetch_all_sources=fetch
    HorizonOrchestrator.analyze_items=analyze
    main()
    if watch.is_file():
        report=Path('data/summaries')/f'horizon-{datetime.now(timezone.utc).date().isoformat()}-zh.md'
        if report.is_file():
            with report.open('a',encoding='utf-8') as f: f.write('\n\n'+watch.read_text(encoding='utf-8')+'\n')
