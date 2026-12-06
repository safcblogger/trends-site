"""Daily UK sustained-search-trends pipeline for trends.cultureddigital.co.uk

  python trends_daily.py                 full daily run (fetch, classify, draft, build, publish)
  python trends_daily.py --limit 10      only fetch the first 10 candidate terms (testing)
  python trends_daily.py --no-fetch      skip Google Trends; rebuild and publish from the database
  python trends_daily.py --no-publish    build into ./site but do not commit or push
  python trends_daily.py --list-drafts   show drafts waiting for approval
  python trends_daily.py --approve SLUG  publish a draft (SLUG, or 'all')
  python trends_daily.py --reject SLUG   discard a draft

State lives in data/trends.db (SQLite). New subjects are researched and drafted by `claude -p`
and stay drafts unless AUTO_PUBLISH is True. Existing subjects update their status and log daily.
"""
import argparse, shutil, datetime as dt, html, json, os, re, sqlite3, statistics as st, subprocess, sys, time, urllib.request
import xml.etree.ElementTree as E

ROOT = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(ROOT, 'data', 'trends.db')
CI = os.environ.get('CI') == 'true' or '--ci' in sys.argv
SITE = os.path.dirname(ROOT) if CI else os.path.join(ROOT, 'site')   # CI: the repo root IS the site; local: a clone
BASE = 'https://trends.cultureddigital.co.uk/'
MVP = 'https://mvp.cultureddigital.co.uk/'
AUTO_PUBLISH = os.environ.get('AUTO_PUBLISH', '').lower() == 'true'   # drafts go live unreviewed only if set. Default: reviewed first.
MAX_NEW_PER_RUN = 4         # new subjects drafted per day
TODAY = dt.date.today().isoformat()
CATS = {0: 'All', 3: 'Arts & Entertainment', 5: 'Computers & Electronics', 7: 'Finance', 8: 'Games', 11: 'Home & Garden',
        13: 'Internet & Telecom', 14: 'People & Society', 16: 'News', 18: 'Shopping', 19: 'Law & Government',
        20: 'Sports', 45: 'Health', 47: 'Autos & Vehicles', 66: 'Pets & Animals', 67: 'Travel', 71: 'Food & Drink',
        174: 'Science'}


# ---------------------------------------------------------------- database
def db():
    c = sqlite3.connect(DB); c.row_factory = sqlite3.Row
    c.executescript('''
    CREATE TABLE IF NOT EXISTS terms(term TEXT PRIMARY KEY, cat TEXT, first_seen TEXT, last_seen TEXT, cls TEXT,
        onset TEXT, last7 REAL, act28 INTEGER, subject TEXT, ignored INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS obs(term TEXT, day TEXT, idx INTEGER, PRIMARY KEY(term, day));
    CREATE TABLE IF NOT EXISTS class_hist(term TEXT, day TEXT, cls TEXT, PRIMARY KEY(term, day));
    CREATE TABLE IF NOT EXISTS subjects(slug TEXT PRIMARY KEY, title TEXT, body TEXT, status TEXT, published INTEGER,
        created TEXT, updated TEXT);
    CREATE TABLE IF NOT EXISTS log(slug TEXT, day TEXT, entry TEXT);
    CREATE TABLE IF NOT EXISTS runs(day TEXT PRIMARY KEY, candidates INTEGER, sustained INTEGER, new_drafts INTEGER, note TEXT);
    ''')
    if not c.execute('SELECT 1 FROM subjects').fetchone():
        seed = os.path.join(ROOT, 'seed_subjects.json')
        if os.path.exists(seed):
            for s in json.load(open(seed, encoding='utf8')):
                c.execute('INSERT INTO subjects VALUES(?,?,?,?,?,?,?)', (s['slug'], s['title'], json.dumps(s), s['status'], s['published'], s['created'], TODAY))
                c.execute('INSERT INTO log VALUES(?,?,?)', (s['slug'], s['created'], 'Page created. Status sustained.'))
                for t in s['terms']:
                    c.execute('INSERT OR IGNORE INTO terms(term,subject,first_seen) VALUES(?,?,?)', (t, s['slug'], s['created']))
            c.commit()
    return c


# ---------------------------------------------------------------- google trends
def tryit(fn, n=3, wait=30):
    for _ in range(n):
        try: return fn()
        except Exception as e:
            print('retry', str(e)[:70], flush=True); time.sleep(wait)


def discover(p):
    cand = {}
    for c, name in CATS.items():
        def f():
            p.build_payload([''], cat=c, geo='GB', timeframe='today 3-m')
            return p.related_queries()['']['rising']
        r = tryit(f)
        if r is not None:
            for _, row in r.head(6).iterrows():
                cand.setdefault(row['query'], name)
        time.sleep(2)
    try:
        req = urllib.request.Request('https://trends.google.com/trending/rss?geo=GB', headers={'User-Agent': 'Mozilla/5.0'})
        for i in E.fromstring(urllib.request.urlopen(req, timeout=30).read()).iter('item'):
            cand.setdefault(i.find('title').text, 'Live feed')
    except Exception as e:
        print('feed failed', e)
    return cand


def fetch(p, q):
    rec = {}
    for key, tf in (('daily90', 'today 3-m'), ('weekly12m', 'today 12-m')):
        def f():
            p.build_payload([q], geo='GB', timeframe=tf)
            d = p.interest_over_time()
            return [] if d.empty else [[str(ix.date()), int(v), bool(pt)] for ix, v, pt in zip(d.index, d[q], d['isPartial'])]
        rec[key] = tryit(f, wait=45) or []
        time.sleep(2)
    return rec


def classify(rec):
    """Fixed rules, published on the site's method page. Do not change without dating the change."""
    d, w = rec['daily90'], rec['weekly12m']
    if len(d) < 60 or len(w) < 40: return None
    comp = [x for x in d if not x[2]]; v = [x[1] for x in comp]; n = len(v)
    pre = st.median(v[:30]); last7 = sum(v[-7:]) / 7; act28 = sum(1 for x in v[-28:] if x >= 10)
    pi = v.index(max(v))
    onset = next((i for i, x in enumerate(v) if x >= 10 and x >= 3 * max(pre, 1)), None)
    run = None if onset is None else n - onset
    wbase = st.median([x[1] for x in w if not x[2]][:-13])
    if pre >= 20 or wbase >= 20: cls = 'Established'
    elif onset is None: cls = 'Low or flat'
    elif run < 14: cls = 'Too new to call'
    elif act28 >= 14 and last7 >= 15: cls = 'Sustained riser'
    elif pi < n - 7 and last7 < 10: cls = 'Spike, faded'
    else: cls = 'Mixed'
    return dict(cls=cls, onset=comp[onset][0] if onset is not None else None, last7=round(last7, 1), act28=act28, points=[(x[0], x[1]) for x in comp])


def collect(c, limit):
    from pytrends.request import TrendReq
    p = TrendReq(hl='en-GB', tz=0, timeout=(10, 25), retries=0)
    cand = discover(p)
    known = [r['term'] for r in c.execute('SELECT term FROM terms WHERE subject IS NOT NULL')]
    for t in known: cand.setdefault(t, None)           # always re-check terms that already have a page
    items = list(cand.items())[:limit] if limit else list(cand.items())
    print('candidates', len(cand), 'checking', len(items), flush=True)
    for q, cat in items:
        r = classify(fetch(p, q))
        c.execute('INSERT OR IGNORE INTO terms(term,cat,first_seen) VALUES(?,?,?)', (q, cat, TODAY))
        if r is None: continue
        c.execute('UPDATE terms SET last_seen=?, cls=?, onset=?, last7=?, act28=?, cat=COALESCE(cat,?) WHERE term=?', (TODAY, r['cls'], r['onset'], r['last7'], r['act28'], cat, q))
        c.execute('INSERT OR REPLACE INTO class_hist VALUES(?,?,?)', (q, TODAY, r['cls']))
        c.executemany('INSERT OR REPLACE INTO obs VALUES(?,?,?)', [(q, d, i) for d, i in r['points']])
        c.commit()
    return len(cand)


# ---------------------------------------------------------------- subjects: status and drafting
def refresh_status(c):
    for s in c.execute('SELECT * FROM subjects').fetchall():
        ts = c.execute('SELECT * FROM terms WHERE subject=? AND cls IS NOT NULL AND last_seen=?', (s['slug'], TODAY)).fetchall()
        if not ts: continue
        if any(t['cls'] == 'Sustained riser' for t in ts): new = 'Sustained'
        elif any((t['last7'] or 0) >= 10 for t in ts): new = 'Easing'
        else: new = 'Faded'
        if new != s['status']:
            c.execute('UPDATE subjects SET status=?, updated=? WHERE slug=?', (new, TODAY, s['slug']))
            c.execute('INSERT INTO log VALUES(?,?,?)', (s['slug'], TODAY, f'Status changed from {s["status"].lower()} to {new.lower()}. Checked against Google Trends UK.'))
    c.commit()


PROMPT = '''You are drafting neutral, sourced briefings for a UK site that explains why UK Google searches are sustained.
Today is {today}. Candidate search terms that stayed elevated for weeks (term, category, first rose):
{cands}
Existing subjects (slug: title): {existing}

1. Group variants of the same subject (e.g. spelling variants, "x game" and "x unlimited"). If a term belongs to an existing subject, return it under attach_to with that slug.
2. Skip terms that are not a real subject (generic words, navigation searches such as logins, unclear). List them under skip.
3. For at most {maxnew} NEW subjects, research with web search and fetch, then return a briefing.
Rules: only state what a source you actually read says, and name it. Never invent figures, dates or quotes. If sources conflict or the cause is unclear, say so in "open". Say "fits" or "consistent with" when dates line up but no source states the link. Neutral, UK English, no hype. No search volumes, no ranking promises.
Return ONLY JSON, no prose:
{{"attach_to":[{{"term":"","slug":""}}],"skip":["term"],"new":[{{"slug":"kebab-case","title":"","tag":"Games|TV|Film|Markets|News|Sport|Home and energy|Shopping|Travel|Health|Other","terms":["..."],
"what":"1-2 sentences","why":["sentence with attribution and one or more <a href=\\"https://...\\">source</a> links"],
"open":"what is not established","src":[["Publisher","https://..."]],
"seo":{{"intent":"","who":"","content":["","",""],"timing":"","caution":""}}}}]}}
SEO block is for businesses: what searchers seem to want, who could use it, content that would fit, timing, cautions (label as our analysis; no volumes, no ranking promises).'''


def draft_new(c):
    rows = c.execute("SELECT * FROM terms WHERE cls='Sustained riser' AND last_seen=? AND subject IS NULL AND ignored=0", (TODAY,)).fetchall()
    if not rows: return 0
    if not (shutil.which('claude') or shutil.which('claude.cmd')):
        print(f'{len(rows)} sustained terms have no page yet; claude CLI not available, so drafting was skipped:', ', '.join(r['term'] for r in rows)); return 0
    existing = '; '.join(f'{r["slug"]}: {r["title"]}' for r in c.execute('SELECT slug,title FROM subjects'))
    cands = '\n'.join(f'- {r["term"]} | {r["cat"] or "unknown"} | {r["onset"]}' for r in rows)
    CLAUDE = shutil.which('claude') or shutil.which('claude.cmd') or shutil.which('claude.exe') or 'claude'
    out = subprocess.run([CLAUDE, '-p', '--output-format', 'json', '--allowedTools', 'WebSearch', 'WebFetch', '--max-turns', '40'],
                         input=PROMPT.format(today=TODAY, cands=cands, existing=existing, maxnew=MAX_NEW_PER_RUN),
                         capture_output=True, text=True, timeout=3000, encoding='utf8')
    try:
        txt = json.loads(out.stdout)['result']; data = json.loads(txt[txt.index('{'):txt.rindex('}') + 1])
    except Exception as e:
        print('draft step failed:', e, out.stdout[:300], out.stderr[:300]); return 0
    for a in data.get('attach_to', []):
        if c.execute('SELECT 1 FROM subjects WHERE slug=?', (a.get('slug'),)).fetchone():
            c.execute('UPDATE terms SET subject=? WHERE term=?', (a['slug'], a['term']))
    for t in data.get('skip', []): c.execute('UPDATE terms SET ignored=1 WHERE term=?', (t,))
    n = 0
    for s in data.get('new', [])[:MAX_NEW_PER_RUN]:
        slug = re.sub(r'[^a-z0-9-]+', '-', s.get('slug', '').lower()).strip('-')
        if not slug or c.execute('SELECT 1 FROM subjects WHERE slug=?', (slug,)).fetchone(): continue
        terms = [t for t in s.get('terms', []) if c.execute('SELECT 1 FROM terms WHERE term=?', (t,)).fetchone()]
        if not terms: continue
        onsets = [r['onset'] for t in terms for r in c.execute('SELECT onset FROM terms WHERE term=?', (t,)) if r['onset']]
        s.update(slug=slug, terms=terms, first_iso=min(onsets) if onsets else TODAY, status='Sustained', published=1 if AUTO_PUBLISH else 0, created=TODAY)
        s['why'] = [clean(w) for w in s.get('why', [])]
        for k in ('what', 'open'): s[k] = clean(s.get(k, ''))
        c.execute('INSERT INTO subjects VALUES(?,?,?,?,?,?,?)', (slug, s['title'], json.dumps(s), 'Sustained', s['published'], TODAY, TODAY))
        c.execute('INSERT INTO log VALUES(?,?,?)', (slug, TODAY, 'Page created. Status sustained.'))
        for t in terms: c.execute('UPDATE terms SET subject=? WHERE term=?', (slug, t))
        n += 1
        summ = os.environ.get('GITHUB_STEP_SUMMARY')
        if summ:
            with open(summ, 'a', encoding='utf8') as f:
                f.write(f"### {'Published' if AUTO_PUBLISH else 'DRAFT'}: {s['title']} (`{slug}`)\n\n{plain(s['what'])}\n\n" + ''.join('- ' + plain(w) + '\n' for w in s['why']) + f"\nNot established: {plain(s['open'])}\n\nApprove: run the workflow with approve = `{slug}`.\n\n")
    c.commit(); return n


def clean(t):
    """Allow only plain text and https links in model output."""
    t = re.sub(r'<a\s+href="(https://[^"\s<>]+)"[^>]*>(.*?)</a>', lambda m: '\x00%s\x01%s\x02' % (m.group(1), m.group(2)), t)
    t = html.escape(re.sub(r'<[^>]+>', '', t), quote=False)
    return re.sub('\x00(.*?)\x01(.*?)\x02', lambda m: '<a href="%s" rel="noopener" target="_blank">%s</a>' % (html.escape(m.group(1), quote=True), m.group(2)), t)


# ---------------------------------------------------------------- site build

CD = 'https://cultureddigital.co.uk'
DISC = BASE + 'search-discovery/'
LINKS_ALL = [
    ('Understand the market (SEO strategy)', CD + '/services/seo-strategy/understand-the-market/'),
    ('Plan the content', CD + '/services/seo-strategy/plan-the-content/'),
    ('Measure what works', CD + '/services/seo-strategy/measure/'),
    ('Ongoing SEO', CD + '/services/ongoing-seo/'),
]
LEARN_ALL = [
    ('How to check a content plan against Google\'s helpful content questions', CD + '/insights/learn/how-to-check-a-content-plan-against-googles-helpful-content-questions/'),
    ('Using Search Console and Analytics together to find the opportunity', CD + '/insights/strategy/using-search-console-and-analytics-together-to-find-where-the-opportunity-is/'),
    ('How to read the Search Console performance report', CD + '/insights/learn/how-to-read-the-search-console-performance-report/'),
]
EXTRA = {   # extra links by subject tag
    'Home and energy': [('How to check a product page for product structured data', CD + '/insights/learn/how-to-check-a-product-page-for-product-structured-data/'), ('Is the drop real? Seasonality and reporting checks', CD + '/insights/search/is-the-drop-real-checking-anomalies-seasonality-and-reporting-first/')],
    'Shopping': [('How to check a product page for product structured data', CD + '/insights/learn/how-to-check-a-product-page-for-product-structured-data/')],
    'Markets': [('AI-generated SEO content: what Google\'s guidance says about review', CD + '/insights/ai-search/ai-generated-seo-content-what-googles-guidance-says-about-review/')],
    'Film': [('Digital PR and authority link building', CD + '/services/authority-link-building/digital-pr/')],
    'TV': [('Digital PR and authority link building', CD + '/services/authority-link-building/digital-pr/')],
    'Games': [('Getting your business found on AI search', CD + '/insights/ai-search/getting-your-business-found-on-ai-search-what-to-do-and-what-to-ignore/')],
}


def qtype(term):
    """Rule-based label for the shape of a search. Our rule, shown on the method page."""
    w = term.lower()
    if re.search(r'\b(login|log in|sign in)\b', w): return 'Navigational (finding a site)'
    if re.search(r'\b(best|vs|versus|review|reviews|compare|alternatives?)\b', w): return 'Comparison'
    if re.search(r'\b(price|prices|cost|buy|deal|deals|sale|cheap|discount)\b', w): return 'Buying or price'
    if re.search(r'\b(how|what|when|where|why|who|can|does|is)\b', w): return 'Question'
    if re.search(r'\b(news|results|score|live|today)\b', w): return 'News or live'
    return 'Name or topic'


def plain(h): return html.unescape(re.sub(r'<[^>]+>', '', h))


def faq(s):
    first = plain(s['why'][0]) if s['why'] else ''
    qa = [(f'What is {s["title"]}?', plain(s['what'])),
          (f'Why are people searching for {s["title"]}?', first),
          (f'Is {s["title"]} still trending?', f'Status on {fmt(s["updated"])}: {s["status"].lower()}. Searches first rose on {fmt(s["first_iso"])}, per Google Trends UK (an index against each term\'s own peak, not a count of searches).')]
    vis = ''.join(f'<h3>{html.escape(q)}</h3><p>{html.escape(a)}</p>' for q, a in qa if a)
    ld = {"@context": "https://schema.org", "@type": "FAQPage", "mainEntity": [{"@type": "Question", "name": q, "acceptedAnswer": {"@type": "Answer", "text": a}} for q, a in qa if a]}
    return f'<section aria-labelledby="faq"><h2 id="faq">Quick answers</h2>{vis}</section>', '<script type="application/ld+json">' + json.dumps(ld) + '</script>'


def help_card(s):
    li = lambda xs: ''.join(f'<li><a href="{u}" target="_blank" rel="noopener">{html.escape(n)}</a></li>' for n, u in xs)
    return (f'<section class="card" aria-labelledby="help"><h2 id="help">Turn this into search traffic</h2>'
            f'<p>The steps are the same for any sustained subject: check the demand you can serve, plan content from evidence, publish one lasting page, then measure. Cultured Digital covers each stage:</p>'
            f'<ul class="pl">{li(LINKS_ALL)}</ul><p class="note">Guides to read first:</p><ul class="pl">{li(LEARN_ALL + EXTRA.get(s["tag"], []))}</ul>'
            f'<div class="btns"><a class="btn" href="{CD}/services/seo-strategy/" target="_blank" rel="noopener">SEO strategy services</a><a class="btn ghost" href="{CD}/contact/" target="_blank" rel="noopener">Talk to us</a></div>'
            f'<p class="note">New to the terms? See the <a href="{CD}/insights/learn/glossary/" target="_blank" rel="noopener">SEO glossary</a> and our <a href="{DISC}">search discovery guide</a>.</p></section>')


def fmt(d):
    return dt.date.fromisoformat(d).strftime('%-d %b %Y') if os.name != 'nt' else dt.date.fromisoformat(d).strftime('%#d %b %Y')


def L(t, u): return f'<a href="{html.escape(u, quote=True)}" rel="noopener" target="_blank">{html.escape(t)}</a>'


def build(c, out, include_drafts=False):
    P = json.load(open(os.path.join(ROOT, 'parts.json'), encoding='utf8'))
    TR = 'https://trends.google.com/trends/explore?geo=GB&date=today%203-m&q='
    subs = []
    for r in c.execute('SELECT * FROM subjects ORDER BY created DESC, title').fetchall():
        if not r['published'] and not include_drafts: continue
        s = json.loads(r['body']); s['status'] = r['status']; s['updated'] = r['updated']
        ts = c.execute('SELECT * FROM terms WHERE subject=?', (r['slug'],)).fetchall()
        on = [t['onset'] for t in ts if t['onset']]
        s['first_iso'] = min(on) if on else s['first_iso']
        s['act'] = max([t['act28'] or 0 for t in ts if t['last_seen']] or [s.get('act0', 0)])
        s['log'] = [(l['day'], l['entry']) for l in c.execute('SELECT * FROM log WHERE slug=? ORDER BY day DESC, rowid DESC', (r['slug'],))]
        s['draft'] = not r['published']; subs.append(s)
    order = {'Sustained': 0, 'Easing': 1, 'Faded': 2}
    subs.sort(key=lambda s: (order.get(s['status'], 3), s['first_iso']), reverse=False)
    os.makedirs(out, exist_ok=True)

    def shell(slug, title, desc, hero, main, extra_ld=''):
        url = BASE + (slug + '/' if slug else '')
        et = html.escape(title, quote=True); ed = html.escape(desc, quote=True)
        head = f'<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{html.escape(title)}</title><link rel="canonical" href="{url}"><meta name="robots" content="index,follow,max-image-preview:large"><meta property="og:image" content="{BASE}thumb.png"><meta property="og:image:width" content="1200"><meta property="og:image:height" content="630"><meta name="twitter:image" content="{BASE}thumb.png"><link rel="icon" href="data:,"><meta name="description" content="{ed}"><meta property="og:type" content="article"><meta property="og:title" content="{et}"><meta property="og:description" content="{ed}"><meta property="og:url" content="{url}"><meta property="og:site_name" content="Cultured Digital Ltd"><meta name="twitter:card" content="summary_large_image"><meta name="twitter:title" content="{et}"><meta name="twitter:description" content="{ed}">{P["fonts"]}'
        extra = '<style>.sub{border-top:2px solid var(--ink);padding:4px 0 10px;margin:26px 0}.sub h3{font-family:Newsreader,Georgia,serif;font-size:1.45rem;font-weight:600;color:var(--navy);margin:.1em 0 .2em}.sub h3 a{color:inherit;text-decoration:none}.sub h3 a:hover{text-decoration:underline}.tg{display:inline-block;background:#e6f4f8;color:var(--navy);font-size:.74rem;font-weight:600;padding:3px 9px;margin:10px 0 0}.st{display:inline-block;background:#fdf1e4;color:#7a3a00;font-size:.74rem;font-weight:600;padding:3px 9px;margin:10px 0 0 6px}ul.pl{margin:4px 0}.seo{background:var(--paper2);border-top:1px solid var(--ink);padding:2px 18px 16px;margin:24px 0}.seo h3{font-size:.74rem;letter-spacing:.1em;text-transform:uppercase;color:var(--navy);margin:14px 0 2px}nav.tabs{flex-wrap:wrap;gap:4px 18px}nav.tabs a{white-space:nowrap}.draft{background:#fff3cd;border:1px solid #d9b100;padding:8px 12px;font-size:.85rem}</style>'
        ld = '<script type="application/ld+json">' + json.dumps({"@context": "https://schema.org", "@type": "WebPage", "name": title, "url": url, "description": desc, "inLanguage": "en-GB", "dateModified": TODAY, "publisher": {"@type": "Organization", "name": "Cultured Digital Ltd", "url": "https://cultureddigital.co.uk"}, "author": {"@type": "Person", "name": "Dean Cruddace"}}) + '</script>'
        header = P['header'].replace('<a href="https://analysis.cultureddigital.co.uk/">All analyses</a>', f'<a href="{DISC}">Search discovery</a><a href="{CD}/services/seo-strategy/" target="_blank" rel="noopener">SEO services</a><a href="{MVP}" target="_blank" rel="noopener">Concept sites</a>').replace('<a href="https://analysis.cultureddigital.co.uk/">Analysis</a>', f'<a href="{BASE}">Trends</a>').replace('Gaza and Israel deaths data', html.escape(title.split(':')[0][:48])).replace('https://analysis.cultureddigital.co.uk/israel-gaza-deaths-data/', url).replace('israel-gaza-deaths-data', 'trends')
        method = f'''<main class="wrap" id="v-method" hidden><h1>How the data was compiled</h1><p class="lede">The rules used to choose subjects and write each briefing. Updated daily; this page was built on {fmt(TODAY)}.</p>
<h2>1. Choosing subjects</h2><ul class="pl"><li>Candidates come from Google Trends "rising" queries for the UK across 18 categories plus the UK daily trending feed ({L("Google Trends", "https://trends.google.com/trending?geo=GB")}). The sample is limited to what those lists surface.</li><li>For each term we take the UK daily index for 90 days and the weekly index for 12 months. Google indexes each term 0 to 100 against its own peak. It is not a search count, and terms cannot be compared by size.</li><li><b>Sustained</b> (our arithmetic): low before it rose (median of its first 30 days under 20), first rose to at least three times that level and 10 or more, at 10 or more on at least 14 of the last 28 days, and averaging at least 15 over the last 7 days. Terms that spiked and faded do not get a page. These rules are fixed; any change will be dated here.</li><li><b>Shape of a search</b> (our rule, applied to the wording only): contains login or sign in: navigational; best, vs, review, compare or alternatives: comparison; price, cost, buy, deal or sale: buying or price; how, what, when, where, why, who: question; news, results, score or live: news or live; anything else: name or topic. It says nothing about who searched or why.</li><li><b>Status</b>: Sustained while any of a subject's terms meets the test; Easing when none does but one still averages 10 or more over 7 days; Faded when none does. Pages stay up after a subject fades.</li></ul>
<h2>2. Writing each briefing</h2><ul class="pl"><li>Explanations come from published articles found by web search and drafted with AI assistance. Each claim is attributed and linked. Claims in only one source, or that conflict, are left out or flagged under "What is not established".</li><li>"Fits" means the dates line up with an event but no source states the link.</li></ul>
<h2>3. The SEO section</h2><ul class="pl"><li>This section is our analysis, not a measured result. It reads the wording of the searches, the dates they rose and the sources to suggest what searchers want and what content could serve them. It contains no search volumes, no ranking promises and no traffic forecasts.</li></ul>
<h2>4. Limits</h2><ul class="pl"><li>Check details at the linked article before quoting. Informational only, not financial or business advice.</li></ul></main>'''
        footer = P['footer'].replace('Charts are licensed CC BY 4.0 for Cultured Digital Ltd&rsquo;s presentation only. Underlying figures remain under their publishers&rsquo; own terms, linked beside each figure.', 'Written briefings &copy; Cultured Digital Ltd. Articles, figures and names remain under their publishers&rsquo; own terms, linked beside each claim.').replace('Informational only.', 'Search interest data: Google Trends, indexed per term, not search volumes. Informational only, not financial or business advice.')
        sj = P['shared_js'].replace('https://analysis.cultureddigital.co.uk/israel-gaza-deaths-data/', url).replace('Gaza death toll and Israeli deaths since 7 October 2023 (sourced data)', title)
        sd = P['share_dialogs'].replace('https://analysis.cultureddigital.co.uk/israel-gaza-deaths-data/', url)
        body = f'<body>{header}<div id="v-data"><div class="band"><div class="wrap"><section class="hero">{hero}</section></div></div><main class="wrap">{main}{sd}</main></div>{method}{footer}<script>\n{sj}</script>{P["dlg_js"]}</script></body></html>'
        return head + P['head_css'] + extra + ld + extra_ld + '</head>' + body

    WHY = '<section class="intro" aria-labelledby="why"><h2 id="why" class="ft">Why this page exists</h2><p>Lists of "what is trending" show the words people searched, rarely the reason, and they vanish within days. A subject can stay high for weeks, and a score alone does not say what it is, why anyone cares, or what a business could do about it.</p><p><b>What it does.</b> It keeps a permanent page for each UK Google search subject that began trending and stayed elevated, explaining what it is, why people are searching, and what is still unknown. Every claim links to its source and is labelled as reported by that source. Gaps and conflicts between sources are shown, not filled. Our own arithmetic is limited to the dates and day counts taken from Google Trends. The SEO section is labelled as our analysis.</p><p><b>Why it is built this way.</b> So that the evidence, not a position, is the starting point. The page takes no view, does not rank subjects and makes no predictions about search results. Anyone can check a claim against its source. If something is wrong or missing, the "Help improve the data" button at the foot of the page is how to say so.</p></section>'
    CTA = f'<section class="card"><h2>Want a website built around a subject like this?</h2><p>Cultured Digital builds concept websites that show a business a different creative direction before any commitment. See what they look like at <a href="{MVP}" target="_blank" rel="noopener">mvp.cultureddigital.co.uk</a>.</p><div class="btns"><a class="btn" href="{MVP}" target="_blank" rel="noopener">Visit the concept sites</a></div></section>'
    cards = ''
    for s in subs:
        seo = s['seo']
        h3 = lambda t: f'<h3>{t}</h3>'
        seo_html = f'<section class="seo" aria-labelledby="seo"><h2 id="seo">The search opportunity</h2><p class="note">Our analysis, not a measured result. No search volumes, no ranking promises.</p>{h3("What searchers seem to want")}<p>{clean(seo.get("intent", ""))}</p>{h3("Who could use this")}<p>{clean(seo.get("who", ""))}</p>{h3("Content that would fit")}<ul class="pl">{"".join("<li>" + clean(x) + "</li>" for x in seo.get("content", []))}</ul>{h3("Timing")}<p>{clean(seo.get("timing", ""))}</p>{h3("Cautions")}<p>{clean(seo.get("caution", ""))}</p></section>'
        hero = f'<h1>{html.escape(s["title"])}: what it is and why the UK is searching</h1><p class="lede">{s["what"]}</p><div class="guide" aria-label="Reading guide"><div><b>Reported</b>A claim stated by the linked source, not verified by us.</div><div><b>Fits</b>Dates line up with an event, but no source states the link.</div><div><b>Not established</b>Sources conflict or are missing. We say so.</div></div>'
        rows = ''.join(f'<tr><td data-label="Date">{fmt(d)}</td><td data-label="Entry">{html.escape(e)}</td></tr>' for d, e in s['log'])
        terms = ', '.join(f'<a href="{TR}{t.replace(" ", "%20")}" rel="noopener" target="_blank">{html.escape(t)}</a>' for t in s['terms'])
        snap_rows = ''.join(f'<tr><td data-label="Search"><a href="{TR}{tm.replace(" ", "%20")}" rel="noopener" target="_blank">{html.escape(tm)}</a></td><td data-label="Shape of the search">{qtype(tm)}</td></tr>' for tm in s['terms'])
        snap = f'<section aria-labelledby="snap"><h2 id="snap">Search discovery snapshot</h2><p>Status <b>{s["status"]}</b> on {fmt(s["updated"])}. First rose {fmt(s["first_iso"])}; most recently elevated on {s["act"]} of the last 28 days. These are the searches we track for this subject. The shape label is our own rule (see <a href="#method">how it was compiled</a>); it describes the wording of the search, not who searched.</p><div class="tw"><table class="rt"><thead><tr class="rh"><th>Search</th><th>Shape of the search</th></tr></thead><tbody>{snap_rows}</tbody></table></div><p class="note">Source: Google Trends UK index, relative to each term\'s own peak, not search volume. Method: <a href="{DISC}">search discovery</a>.</p></section>'
        faq_html, faq_ld = faq(s)
        main = ('<p class="draft">DRAFT: not published. Check every claim against its source before approving.</p>' if s['draft'] else '') + snap + f'<h2>Why people are searching</h2><ul class="pl">{"".join("<li>" + w + "</li>" for w in s["why"])}</ul><h2>What is not established</h2><p>{s["open"]}</p>{seo_html}{help_card(s)}{faq_html}<h2>Update log</h2><div class="tw"><table class="rt"><thead><tr class="rh"><th>Date</th><th>Entry</th></tr></thead><tbody>{rows}</tbody></table></div><p class="note">Sources: {" &middot; ".join(L(a, b) for a, b in s["src"])}</p>' + WHY
        desc = f'What {s["title"]} is, why UK searches for it have stayed high since {fmt(s["first_iso"])}, and how a business could use it for SEO. Sourced, with gaps shown.'
        os.makedirs(f'{out}/{s["slug"]}', exist_ok=True)
        open(f'{out}/{s["slug"]}/index.html', 'w', encoding='utf8').write(shell(s['slug'], f'{s["title"]}: why the UK is searching and how SEO could help', desc, hero, main, faq_ld))
        cards += f'<article class="sub"><p style="margin:0"><span class="tg">{html.escape(s["tag"])}</span><span class="st">{s["status"]}</span></p><h3><a href="{s["slug"]}/">{html.escape(s["title"])}</a></h3><p>{s["what"]}</p><p class="note">First rose {fmt(s["first_iso"])} &middot; last checked {fmt(s["updated"])} &middot; <a href="{s["slug"]}/">Read the briefing and the SEO angle</a></p></article>'

    DISCOVERY_MAIN = f"""<section aria-labelledby="def"><h2 id="def" class="ft">What search discovery means here</h2><p>In this guide, search discovery means finding subjects that people in the UK are starting to search for, early enough to publish something useful, and telling a lasting interest apart from a one-day spike. It is a way to decide what to write, not a prediction of how any page will rank.</p></section>
<section aria-labelledby="shapes"><h2 id="shapes">Three shapes of search demand</h2><div class="tw"><table class="rt"><thead><tr class="rh"><th>Shape</th><th>What it looks like</th><th>What it usually suits</th></tr></thead><tbody>
<tr><td data-label="Shape"><b>Spike</b></td><td data-label="What it looks like">High for a day or two, then gone. A match result, a one-day news story.</td><td data-label="What it usually suits">A short news-style update at most. Not worth a permanent page. This site gives spikes no page.</td></tr>
<tr><td data-label="Shape"><b>Sustained</b></td><td data-label="What it looks like">Stays elevated for weeks. On this site: <a href="{BASE}krillion/">Krillion</a>, <a href="{BASE}heated-blankets-and-oodie/">heated blankets</a>.</td><td data-label="What it usually suits">A lasting page that answers the questions people are asking, updated as the subject changes.</td></tr>
<tr><td data-label="Shape"><b>Seasonal</b></td><td data-label="What it looks like">Returns at the same time each year. Our data covers 12 months, so it cannot confirm a repeat; compare your own Search Console history.</td><td data-label="What it usually suits">One evergreen page refreshed each year, not a new address every year.</td></tr>
</tbody></table></div></section>
<section aria-labelledby="how"><h2 id="how">How this site finds subjects</h2><ol class="pl"><li>Collect UK "rising" queries from Google Trends across 18 categories, plus the UK daily trending feed.</li><li>For each term, take 90 days of daily data and 12 months of weekly data.</li><li>Apply a fixed test for <b>sustained</b>: low before it rose, at least three times higher afterwards, and elevated on at least 14 of the last 28 days. The exact rule is on the <a href="{BASE}#method">method page</a>.</li><li>Research why people are searching from published sources, link every claim, and say what is not established.</li><li>Keep a permanent page for each subject and update its status as it eases or fades.</li></ol></section>
<section aria-labelledby="act"><h2 id="act">From a trend to a page</h2><ol class="pl"><li><b>Check the demand you can actually serve.</b> A trend is only useful if it fits what your business does. See <a href="{CD}/services/seo-strategy/understand-the-market/" target="_blank" rel="noopener">understanding the market</a> and how to use <a href="{CD}/insights/strategy/using-search-console-and-analytics-together-to-find-where-the-opportunity-is/" target="_blank" rel="noopener">Search Console and Analytics together</a> to see where you already appear.</li><li><b>Plan the content from evidence.</b> Start from what searchers ask, not from the trend word. Read what Google's guidance asks of <a href="{CD}/insights/strategy/planning-content-from-evidence-what-googles-helpful-content-guidance-asks/" target="_blank" rel="noopener">content planned from evidence</a>, and use <a href="{CD}/services/seo-strategy/plan-the-content/" target="_blank" rel="noopener">content planning</a> if you want help.</li><li><b>Publish one lasting page,</b> not a page per spelling. Check it with <a href="{CD}/insights/learn/how-to-check-a-content-plan-against-googles-helpful-content-questions/" target="_blank" rel="noopener">Google's helpful content questions</a>.</li><li><b>Measure it.</b> Read the <a href="{CD}/insights/learn/how-to-read-the-search-console-performance-report/" target="_blank" rel="noopener">Search Console performance report</a> after a few weeks and decide whether to keep, update or retire the page.</li></ol></section>
<section aria-labelledby="lim"><h2 id="lim">What this cannot tell you</h2><ul class="pl"><li>Google Trends gives an index against each term's own peak. It is not a count of searches, and terms cannot be compared by size.</li><li>The sample is limited to the queries Google surfaces as rising or trending, so many sustained subjects are missed.</li><li>It does not say how any page will rank, and nothing here promises rankings or traffic.</li></ul></section>
<section aria-labelledby="see"><h2 id="see">Subjects to look at</h2><ul class="pl">{"".join(f'<li><a href="{BASE}{s["slug"]}/">{html.escape(s["title"])}</a> ({s["status"].lower()})</li>' for s in subs)}</ul></section>"""
    disc_hero = '<h1>Search discovery: finding UK search demand while it is still forming</h1><p class="lede">How to tell a lasting interest from a one-day spike, and what to do with each, using sustained UK Google searches as the worked examples.</p>'
    os.makedirs(f'{out}/search-discovery', exist_ok=True)
    open(f'{out}/search-discovery/index.html', 'w', encoding='utf8').write(shell('search-discovery', 'Search discovery: how to find UK search demand while it is forming', 'What search discovery means, how to tell sustained, seasonal and spike search demand apart, and how to turn a sustained UK search trend into a lasting page. Worked examples and the limits of the data.', disc_hero, DISCOVERY_MAIN + CTA))
    hero = '<h1>Sustained UK search trends, explained</h1><p class="lede">A permanent page for each subject that began trending in UK Google searches and stayed high for weeks: what it is, why people are searching, and how SEO could help a business.</p><div class="guide" aria-label="Reading guide"><div><b>Sustained</b>High on most days for weeks, not a one-day spike.</div><div><b>Easing</b>Falling back but still above the sustained line.</div><div><b>Faded</b>Was sustained, no longer elevated. The page stays.</div></div>'
    open(f'{out}/index.html', 'w', encoding='utf8').write(shell('', 'Sustained UK search trends, explained: why people are searching', 'Permanent pages for UK Google search subjects that stayed trending for weeks: what each is, why people are searching, and how SEO could help. Sourced, gaps shown.', hero, WHY + f'<section class="card"><h2>New here? Start with search discovery</h2><p>Each subject below began trending in UK searches and stayed high. The <a href="{DISC}">search discovery guide</a> explains how to tell sustained, seasonal and one-day demand apart, and how to turn a sustained subject into a lasting page. For help, see <a href="{CD}/services/seo-strategy/" target="_blank" rel="noopener">Cultured Digital\'s SEO strategy services</a>.</p></section><h2 class="ft">Subjects</h2><p>{len(subs)} subjects, sustained first. Order is not a ranking.</p>{cards}{CTA}'))
    open(f'{out}/robots.txt', 'w').write(f'User-agent: *\nAllow: /\nDisallow: /automation/\nSitemap: {BASE}sitemap.xml\n')
    open(f'{out}/sitemap.xml', 'w').write('<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' + f'<url><loc>{BASE}</loc><lastmod>{TODAY}</lastmod></url>\n<url><loc>{DISC}</loc><lastmod>{TODAY}</lastmod></url>\n' + ''.join(f'<url><loc>{BASE}{s["slug"]}/</loc><lastmod>{s["updated"]}</lastmod></url>\n' for s in subs) + '</urlset>\n')
    return len(subs)


def git(*a):
    return subprocess.run(['git', '-C', SITE, '-c', 'user.name=Dean Cruddace', '-c', 'user.email=noreply@users.noreply.github.com', *a], capture_output=True, text=True)


def publish(c, push=True):
    if CI:
        print('built', build(c, SITE), 'subjects into', SITE); return
    if not os.path.isdir(os.path.join(SITE, '.git')):
        subprocess.run(['git', 'clone', '-q', 'https://github.com/safcblogger/trends-site.git', SITE])
    git('pull', '--rebase', '-q')
    n = build(c, SITE)
    if not push: print('built', n, 'subjects (not pushed)'); return
    git('add', '-A')
    if not git('status', '--porcelain').stdout.strip(): print('no changes to publish'); return
    git('commit', '-q', '-m', f'Daily update {TODAY}: {n} subjects\n\nCo-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>')
    r = git('push', '-q', 'origin', 'main'); print('push', r.returncode, r.stderr[:200])
    live = 'not seen'
    for _ in range(12):                       # Hostinger auto-deploy can take a few minutes
        time.sleep(30)
        try:
            if urllib.request.urlopen(BASE + 'sitemap.xml?c=' + str(time.time()), timeout=30).read().decode('utf8').count('<loc>') == n + 2: live = 'live'; break
        except Exception as e: live = str(e)[:60]
    print('live check', BASE, live)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--ci', action='store_true'); ap.add_argument('--limit', type=int); ap.add_argument('--no-fetch', action='store_true'); ap.add_argument('--no-publish', action='store_true')
    ap.add_argument('--list-drafts', action='store_true'); ap.add_argument('--approve'); ap.add_argument('--reject'); ap.add_argument('--preview', help='build drafts too into this folder')
    a = ap.parse_args()
    c = db()
    if a.list_drafts:
        for r in c.execute('SELECT slug,title,created FROM subjects WHERE published=0'): print(r['slug'], '|', r['title'], '|', r['created'])
        return
    if a.reject:
        c.execute('DELETE FROM subjects WHERE slug=? AND published=0', (a.reject,)); c.execute('UPDATE terms SET subject=NULL, ignored=1 WHERE subject=?', (a.reject,)); c.commit(); return
    if a.approve:
        q = 'UPDATE subjects SET published=1, updated=? WHERE published=0' + ('' if a.approve == 'all' else ' AND slug=?')
        c.execute(q, (TODAY,) if a.approve == 'all' else (TODAY, a.approve)); c.commit()
        publish(c, push=not a.no_publish); return
    if a.preview:
        print('preview', build(c, a.preview, include_drafts=True), 'subjects ->', a.preview); return
    cand = new = 0
    if not a.no_fetch:
        cand = collect(c, a.limit); refresh_status(c)
    try: new = draft_new(c)
    except Exception as e: print('draft step failed:', repr(e)); new = 0
    sus = c.execute("SELECT COUNT(*) FROM terms WHERE cls='Sustained riser' AND last_seen=?", (TODAY,)).fetchone()[0]
    c.execute('INSERT OR REPLACE INTO runs VALUES(?,?,?,?,?)', (TODAY, cand, sus, new, '')); c.commit()
    print(f'{TODAY}: {cand} candidates, {sus} sustained terms, {new} new drafts')
    publish(c, push=not a.no_publish)


if __name__ == '__main__':
    main()
