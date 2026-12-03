"""CryptoBot V3. Standard-library paper trading terminal; no wallet or order API."""
import argparse, base64, csv, datetime as dt, hmac, io, json, math, os, random, re, threading, time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from urllib.parse import urlsplit

DEX='https://api.dexscreener.com'
GECKO='https://api.geckoterminal.com/api/v2/networks/solana'
RPC=os.getenv('SOLANA_RPC_URL','https://api.mainnet-beta.solana.com')
TOKEN_PROGRAM='TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA'
ADDR=re.compile(r'^[1-9A-HJ-NP-Za-km-z]{32,44}$')
INTERVAL=30; STALE=100; STOP=.08; TARGET=.15; TRAIL=.06; MAX_HOLD=3600
LIQ=20000; MAX_POS=3; MAX_ALLOC=.10; MAX_EXPOSURE=.25; RISK=.005

def number(x):
    try:
        y=float(x); return y if math.isfinite(y) else 0.
    except (TypeError, ValueError, OverflowError): return 0.
def valid(a): return isinstance(a,str) and bool(ADDR.fullmatch(a))
def utc(t=None): return dt.datetime.fromtimestamp(time.time() if t is None else t,dt.timezone.utc).isoformat(timespec='seconds')
def day(t=None): return utc(t)[:10]
def req(url,payload=None):
    r=Request(url,data=None if payload is None else json.dumps(payload).encode(),headers={'User-Agent':'CryptoBotPaper/3.0','Accept':'application/json','Content-Type':'application/json'})
    with urlopen(r,timeout=6) as f:
        return json.loads(f.read(5_000_001))
def cost_rate(notional,liquidity):
    # Illustrative 0.6% per side plus liquidity-dependent impact, not a DEX quote.
    return min(.25,.006+2*max(0,notional)/max(1,liquidity))
def parse(p):
    if p.get('chainId')!='solana' or not valid(p.get('pairAddress')): return None
    b=p.get('baseToken') or {}; tx=(p.get('txns') or {}).get('m5') or {}; pc=p.get('priceChange') or {}; v=p.get('volume') or {}
    if not valid(b.get('address')): return None
    return dict(id=p['pairAddress'],mint=b['address'],symbol=str(b.get('symbol','?'))[:24],price=number(p.get('priceUsd')),liq=number((p.get('liquidity') or {}).get('usd')),vol=number(v.get('m5')),vol24=number(v.get('h24')),change=number(pc.get('m5')),hour=number(pc.get('h1')),buys=number(tx.get('buys')),sells=number(tx.get('sells')),created=number(p.get('pairCreatedAt'))/1000,received=time.time())
def score(q):
    return round(min(30, max(0,math.log10(max(q['liq'],1)/LIQ+1)*25)) + min(25,max(0,q['vol']/max(q['liq'],1)*150)) + min(20, max(0,q['change']*2)) + min(15,max(0,(q['buys']/(q['sells']+1)-1)*10)) + min(10,max(0,q['hour']*.5)),1)
def basic(q):
    if q['price']<=0: return 'Invalid price'
    if q['liq']<LIQ: return f"Liquidity ${q['liq']:,.0f} below $20,000"
    if not q['created'] or time.time()-q['created']<3600: return 'Pair age below 60 min or unknown'
    if q['vol']<2000: return '5m volume below $2,000'
    if q['buys']<15: return '5m buys below 15'
    if q['buys']<=1.3*q['sells']: return 'Buy/sell ratio not above 1.3'
    if not 2<=q['change']<=15: return '5m momentum outside 2–15%'
    if q['hour'] < -15: return '1h decline exceeds 15%'
    if q['vol']>q['liq']*4: return 'Unusual volume relative to pool liquidity'
    return None

class Feed:
    def __init__(self): self.cache={}; self.errors={}; self.retry={}; self.universe={}; self.last_discovery=0
    def call(self,name,url,ttl=0):
        now=time.time(); old=self.cache.get(name)
        if old and now-old[0]<ttl: return old[1]
        if now<self.retry.get(name,0): return None
        try:
            data=req(url); self.cache[name]=(time.time(),data); self.errors.pop(name,None); self.retry.pop(name,None); return data
        except Exception as e:
            self.errors[name]=type(e).__name__+(f' {e.code}' if isinstance(e,HTTPError) else '')
            self.retry[name]=now+(90 if isinstance(e,HTTPError) and e.code==429 else 30); return None
    def discover(self):
        now=time.time()
        jobs=[('profiles',DEX+'/token-profiles/latest/v1'),('boosts',DEX+'/token-boosts/top/v1'),('gecko trending',GECKO+'/trending_pools?page=1'),('gecko top pools',GECKO+'/pools?page=1'),('gecko new pools',GECKO+'/new_pools?page=1')]
        # Calls are bounded; discovery feeds are refreshed at most every two minutes.
        with ThreadPoolExecutor(max_workers=5) as pool:
            results=list(pool.map(lambda j:self.call(*j,ttl=120),jobs))
        for (name,_), data in zip(jobs,results):
            if data is None: continue
            if name in ('profiles','boosts') and isinstance(data,list):
                for x in data[:60]:
                    if x.get('chainId')=='solana' and valid(x.get('tokenAddress')): self.universe['mint:'+x['tokenAddress']]=now
            elif isinstance(data,dict):
                for x in data.get('data',[])[:40]:
                    a=(x.get('attributes') or {}).get('address')
                    if valid(a): self.universe['pair:'+a]=now
        self.universe={k:v for k,v in self.universe.items() if now-v<900}
        # Prioritize pool discovery, cap retained addresses and rotate large universes.
        for prefix,cap in [('pair:',90),('mint:',90)]:
            keys=sorted((k for k in self.universe if k.startswith(prefix)),key=self.universe.get,reverse=True)
            for k in keys[cap:]: self.universe.pop(k,None)
        self.last_discovery=now
    def market(self,tick):
        if time.time()-self.last_discovery>=60: self.discover()
        jobs=[]
        for prefix,endpoint in [('pair:',DEX+'/latest/dex/pairs/solana/'),('mint:',DEX+'/tokens/v1/solana/')]:
            keys=[k.split(':',1)[1] for k in self.universe if k.startswith(prefix)]
            if keys:
                offset=(tick*30)%len(keys); keys=(keys[offset:]+keys[:offset])[:60]
                for i in range(0,len(keys),30): jobs.append((prefix+str(i//30),endpoint+','.join(keys[i:i+30])))
        rows=[]
        with ThreadPoolExecutor(max_workers=4) as pool:
            results=list(pool.map(lambda j:self.call(*j),jobs))
        for d in results:
            rows.extend(d if isinstance(d,list) else (d.get('pairs') or []) if isinstance(d,dict) else [])
        best={}
        for raw in rows:
            q=parse(raw)
            if q and (q['mint'] not in best or q['liq']>best[q['mint']]['liq']): best[q['mint']]=q
        return list(best.values())
    def positions(self,ids):
        if not ids: return {}
        d=self.call('position quotes',DEX+'/latest/dex/pairs/solana/'+','.join(ids))
        rows=(d.get('pairs') or []) if isinstance(d,dict) else []
        return {q['id']:q for p in rows if (q:=parse(p)) and q['id'] in ids}

class Bot:
    def __init__(self,capital=45,demo=False,folder=None):
        self.demo=demo; self.capital=self.cash=capital; self.open={}; self.closed=[]; self.logs=[]; self.curve=[capital]; self.cooldown={}; self.peak=capital; self.day=day(); self.day_start=capital; self.halted=False; self.paused=False; self.daily_halt=False; self.tick=0; self.total=0; self.passed=0; self.risk_total=0; self.counts=Counter(); self.market=[]; self.last=None; self.status='Starting'; self.lock=threading.RLock(); self.feed=Feed(); self.riskcache={}; self.prices={}; self.storage_error=''; self.started=time.time(); self.phase='Starting'; self.last_cycle=0
        mount=os.getenv('RAILWAY_VOLUME_MOUNT_PATH'); override=os.getenv('BOT_DATA_DIR'); self.durable=bool(mount and os.path.isdir(mount) and (not override or os.path.abspath(override)==os.path.abspath(mount)))
        self.folder=Path(folder or override or mount or Path(__file__).resolve().parent/'bot_data'); self.file=self.folder/('demo_v3.json' if demo else 'paper_v3.json'); self.load()
    def log(self,a,s,r): self.logs=(self.logs+[dict(time=utc(),action=a,symbol=s,reason=r)])[-300:]
    def load(self):
        try:
            self.folder.mkdir(parents=True,exist_ok=True)
            if self.file.exists():
                d=json.loads(self.file.read_text()); assert d['version']==3
                for k in ('capital','cash','open','closed','logs','curve','cooldown','peak','day','day_start','halted','paused','daily_halt','tick','total','passed','risk_total'): setattr(self,k,d[k])
                self.counts=Counter(d['counts']);
                for pos in self.open.values(): pos['last_time']=0
                self.log('RECOVER','BOT','Saved portfolio restored; awaiting fresh quotes')
            self.save()
        except Exception as e: self.storage_error='Storage load failed: '+type(e).__name__; self.halted=True
    def save(self):
        if self.storage_error: return False
        try:
            d={k:getattr(self,k) for k in ('capital','cash','open','closed','logs','curve','cooldown','peak','day','day_start','halted','paused','daily_halt','tick','total','passed','risk_total')}; d.update(version=3,counts=dict(self.counts)); tmp=self.file.with_suffix('.tmp')
            with tmp.open('w') as f: json.dump(d,f,allow_nan=False); f.flush(); os.fsync(f.fileno())
            os.replace(tmp,self.file); return True
        except Exception as e: self.storage_error='Storage write failed: '+type(e).__name__; self.halted=True; return False
    def risk(self,q):
        if self.demo: return None
        mint=q['mint']; c=self.riskcache.get(mint)
        if c and time.time()-c[0]<(60 if c[1]=='On-chain risk data unavailable' else 180): return c[1]
        try:
            r=req(RPC,dict(jsonrpc='2.0',id=1,method='getAccountInfo',params=[mint,{'encoding':'jsonParsed','commitment':'confirmed'}]))['result']['value']; info=r['data']['parsed']['info']; supply=int(info['supply'])
            if r['owner']!=TOKEN_PROGRAM: reason='Unsupported token program'
            elif info['mintAuthority'] is not None or info['freezeAuthority'] is not None: reason='Active mint/freeze authority'
            elif supply<=0: reason='Invalid supply'
            else:
                ac=req(RPC,dict(jsonrpc='2.0',id=2,method='getTokenLargestAccounts',params=[mint,{'commitment':'confirmed'}]))['result']['value']; assert ac
                ratios=sorted((int(x['amount'])/supply for x in ac),reverse=True)
                reason='Largest account >25% of supply' if ratios[0]>.25 else 'Top 10 accounts >65% of supply' if sum(ratios[:10])>.65 else None
        except Exception: reason='On-chain risk data unavailable'
        self.riskcache[mint]=(time.time(),reason); return reason
    def demo_market(self):
        result=[]
        for i in range(12):
            s=f'DEMO-{i}'; price=self.prices.get(s,.001*(i+1))*random.uniform(.95,1.08); self.prices[s]=price
            result.append(dict(id=s,mint=s,symbol=s,price=price,liq=80000 if i<10 else 5000,vol=7000,vol24=90000,change=5,hour=12,buys=40,sells=18,created=time.time()-7200,received=time.time()))
        return result
    def value(self,p):
        gross=p['qty']*p['last']; return gross*(1-cost_rate(gross,p['liq']))
    def equity(self): return self.cash+sum(self.value(p) for p in self.open.values())
    def stale(self): return any(time.time()-p['last_time']>STALE or p['liq']<=0 for p in self.open.values())
    def exits(self,quotes):
        now=time.time()
        for k,p in list(self.open.items()):
            q=quotes.get(k)
            if not q or q['price']<=0 or now-q['received']>STALE:
                self.log('STALE',p['symbol'],'Missing fresh valid price; no simulated fill'); continue
            p.update(last=q['price'],liq=q['liq'],last_time=q['received']); val=self.value(p); ret=val/p['cost']-1; p['best']=max(p['best'],ret)
            reason='Stop threshold' if ret<=-STOP else 'Target threshold' if ret>=TARGET else 'Trailing threshold' if p['best']>=.07 and p['best']-ret>=TRAIL else 'Time exit' if now-p['time']>=MAX_HOLD else 'Liquidity deterioration' if q['liq']<p['entry_liq']*.5 else None
            if reason and q['liq']>0:
                self.cash+=val; trade=dict(symbol=p['symbol'],mint=p['mint'],entry_time=utc(p['time']),exit_time=utc(now),entry=p['entry'],exit=q['price'],cost=p['cost'],proceeds=val,pnl=val-p['cost'],reason=reason); self.closed.append(trade); del self.open[k]; self.cooldown[p['mint']]=now+1800; self.log('EXIT',p['symbol'],f"{reason}; P/L ${trade['pnl']:+.2f}"); self.save()
            elif reason: self.log('STALE',p['symbol'],'No reported liquidity; exit not simulated')
    def limits(self):
        eq=self.equity(); self.peak=max(self.peak,eq)
        if day()!=self.day and not self.stale(): self.day=day(); self.day_start=eq; self.daily_halt=False
        if eq<=self.peak*.90 and not self.halted: self.halted=True; self.log('HALT','BOT','10% peak drawdown; new entries stopped')
        if eq<=self.day_start*.96 and not self.daily_halt: self.daily_halt=True; self.log('HALT','BOT','4% UTC day loss; new entries stopped until next day')
    def blocked(self):
        if self.storage_error: return self.storage_error
        if self.paused or self.halted or self.daily_halt: return 'Entries paused or loss limit reached'
        if self.stale(): return 'Existing position quote stale'
        if len(self.open)>=MAX_POS: return 'Position count limit'
        return None
    def enter(self,q):
        if self.blocked() or time.time()-q['received']>STALE or q['id'] in self.open or any(p['mint']==q['mint'] for p in self.open.values()): return False
        eq=self.equity(); exposure=sum(p['cost'] for p in self.open.values()); size=min(self.cash,eq*MAX_ALLOC,eq*MAX_EXPOSURE-exposure,eq*RISK/(STOP+.012),q['liq']*.0001)
        if size<1: return False
        now=time.time(); self.cash-=size; self.open[q['id']]=dict(symbol=q['symbol'],mint=q['mint'],qty=size*(1-cost_rate(size,q['liq']))/q['price'],cost=size,entry=q['price'],last=q['price'],liq=q['liq'],entry_liq=q['liq'],last_time=q['received'],time=now,best=0.); self.log('ENTER',q['symbol'],f"All configured checks passed; score {q['score']}; paper allocation ${size:.2f}"); self.save(); return True
    def cycle(self):
        with self.lock: self.phase='Refreshing positions'; ids=list(self.open); self.tick+=1
        if self.demo:
            rows=self.demo_market(); quotes={q['id']:q for q in rows}
        else:
            quotes=self.feed.positions(ids); rows=None
        with self.lock:
            self.exits(quotes); self.limits(); self.phase='Discovering markets'
        if rows is None: rows=self.feed.market(self.tick)
        with self.lock:
            self.market=[dict(q,score=score(q),check='Pending') for q in rows]; self.total+=len(rows); self.phase='Filtering candidates'; self.last=utc(); self.status=('Synthetic demo' if self.demo else 'Market feed connected') if rows else 'No fresh discovery quotes; entries skipped'; ranked=sorted(self.market,key=lambda q:q['score'],reverse=True)
            self.cooldown={k:v for k,v in self.cooldown.items() if v>time.time()}; eligible=[]
            for q in ranked:
                reason=basic(q)
                if q['id'] in self.open or any(p['mint']==q['mint'] for p in self.open.values()): q['check']='Open position'; continue
                if reason: q['check']=reason; self.counts[reason.split(' $')[0] if not reason.startswith('Liquidity') else 'Insufficient liquidity']+=1; continue
                self.passed+=1; q['check']='Basic filters passed'; eligible.append(q)
            if rows: self.log('SCAN','BOT',f'{len(rows)} candidates; {len(eligible)} passed basic filters')
        # Rotate among qualifying candidates, but keep highest-scoring candidates first initially.
        if len(eligible)>4:
            offset=((self.tick-1)*4)%len(eligible); eligible=eligible[offset:]+eligible[:offset]
        for i,q in enumerate(eligible):
            with self.lock:
                reason=self.blocked() or ('Cooldown after exit' if q['mint'] in self.cooldown else None)
                if reason: q['check']=reason; continue
                if i>=4: q['check']='On-chain check deferred to later cycle'; continue
                self.phase='Checking on-chain risk'
            reason=self.risk(q)
            with self.lock:
                self.risk_total+=1
                if reason: q['check']=reason; self.counts[reason]+=1; self.log('FILTER',q['symbol'],reason); continue
                q['check']='Entered paper trade' if self.enter(q) else 'Risk passed; entry blocked or quote aged'
        with self.lock:
            self.curve=(self.curve+[self.equity()])[-720:]; self.phase='Idle between scans'; self.last_cycle=time.time(); self.save()
    def run(self):
        while True:
            start=time.monotonic()
            try: self.cycle()
            except Exception as e:
                with self.lock: self.status='Cycle error; no further entries this cycle'; self.phase='Recovering'; self.log('ERROR','BOT',type(e).__name__); self.save()
            time.sleep(max(3,(5 if self.demo else INTERVAL)-(time.monotonic()-start)))
    def snapshot(self):
        with self.lock:
            eq=self.equity(); wins=sum(t['pnl']>0 for t in self.closed); losses=sum(t['pnl']<0 for t in self.closed)
            return dict(demo=self.demo,capital=self.capital,equity=eq,cash=self.cash,pnl=eq-self.capital,realized=sum(t['pnl'] for t in self.closed),wins=wins,losses=losses,closed=len(self.closed),status=self.status,paused=self.paused,halted=self.halted,daily_halt=self.daily_halt,last=self.last,curve=list(self.curve),market=sorted([dict(q) for q in self.market],key=lambda q:q['score'],reverse=True),positions=[dict(p,pnl=self.value(p)-p['cost'],stale=time.time()-p['last_time']>STALE or p['liq']<=0) for p in self.open.values()],logs=self.logs[-70:][::-1],trades=self.closed[-100:][::-1],tick=self.tick,total=self.total,passed=self.passed,risk_total=self.risk_total,counts=self.counts.most_common(8),sources=dict(self.feed.errors),universe=len(self.feed.universe),phase=self.phase,storage=self.storage_error or ('Railway volume detected' if self.durable else 'Local disk only; redeploy may reset'),drawdown=(1-eq/self.peak)*100,stale=self.stale(),uptime=int(time.time()-self.started),last_cycle_age=int(time.time()-self.last_cycle) if self.last_cycle else None)

DASHBOARD=r'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>CryptoBot V3</title><style>
*{box-sizing:border-box}body{margin:0;background:#0d141b;color:#e1eaf1;font:14px system-ui,sans-serif}main{max-width:1200px;margin:auto;padding:16px}header{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap}h1{margin:0;font-size:28px;letter-spacing:-1px}h2{font-size:14px;text-transform:uppercase;letter-spacing:1px;color:#93acbd;margin:0 0 12px}small,.muted{color:#9bb0bd}button,a.action{border:1px solid #385268;background:#192b39;color:#e1eaf1;padding:10px 13px;border-radius:8px;font:inherit;text-decoration:none;display:inline-block}button:disabled{opacity:.5}.tag{display:inline-block;background:#48371a;color:#f8d38c;border:1px solid #7b6235;padding:5px 9px;border-radius:6px;font-weight:700}.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(125px,1fr));gap:9px;margin:16px 0}.card,section{background:#14212b;border:1px solid #2a3d4c;border-radius:12px;padding:14px;min-width:0}.metric{font-size:24px;font-weight:730;margin-top:5px;font-variant-numeric:tabular-nums}.layout{display:grid;grid-template-columns:minmax(0,1fr);gap:12px}.modules{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:8px}.mod{border-left:3px solid #53a7a1;background:#1a2b37;border-radius:6px;padding:10px;overflow-wrap:anywhere}.mod b{display:block;margin-bottom:4px}.scroll{overflow:auto;max-height:390px}table{border-collapse:collapse;width:100%;white-space:nowrap}th,td{padding:9px;text-align:left;border-bottom:1px solid #2b3b48;font-variant-numeric:tabular-nums}th{color:#9bb0bd;font-size:11px;text-transform:uppercase;position:sticky;top:0;background:#14212b}.green{color:#66d7ad}.red{color:#ff999c}.amber{color:#f5cc80}svg{width:100%;height:150px;background:#0e1b23;border-radius:7px}footer{color:#9bb0bd;padding:18px 0;line-height:1.5}.warning{padding:10px 0;line-height:1.5;overflow-wrap:anywhere}#status{line-height:1.5} @media(min-width:820px){.wide{display:grid;grid-template-columns:1fr 1fr;gap:12px}}@media(max-width:500px){main{padding:12px}.metric{font-size:22px}}
</style></head><body><main><header><div><h1>CryptoBot <span class="green">V3</span></h1><div id="status" class="muted">Connecting…</div></div><div><span class="tag" id="mode">PAPER ONLY</span> <button id="toggle">Pause entries</button></div></header><div id="notice" class="warning amber"></div><div class="stats" id="stats"></div><div class="layout"><section><h2>Module activity</h2><div class="modules" id="modules"></div></section><div class="wide"><section><h2>Equity curve · recent samples</h2><svg viewBox="0 0 600 150" preserveAspectRatio="none" aria-label="Equity chart"><polyline id="line" fill="none" stroke="#66d7ad" stroke-width="3" vector-effect="non-scaling-stroke"/></svg></section><section><h2>Rejection diagnostics · cumulative</h2><div class="scroll"><table id="reject"></table></div></section></div><section><h2>Market scanner · ranked by heuristic score</h2><div class="scroll"><table id="market"></table></div></section><section><h2>Open paper positions</h2><div class="scroll"><table id="positions"></table></div></section><section><h2>Closed paper trades</h2><a class="action" href="/trades.csv">Download trade CSV</a><div class="scroll"><table id="trades"></table></div></section><section><h2>Decision log · UTC</h2><div class="scroll"><table id="logs"></table></div></section></div><footer>Simulation only. No wallet, no real orders, no guaranteed return. Indicative prices and illustrative costs, not executable quotes. Risk checks do not prove token safety. UTC daily limits stop new entries, not existing-position monitoring.</footer></main><script>
const $=id=>document.getElementById(id), money=n=>Number(n).toLocaleString('en-US',{style:'currency',currency:'USD'}), price=n=>Number(n).toPrecision(6), pct=n=>Number(n).toFixed(2)+'%';
function table(id,heads,rows){const t=$(id);t.replaceChildren();let r=t.insertRow();heads.forEach(h=>{let e=document.createElement('th');e.textContent=h;r.append(e)});if(!rows.length){let e=t.insertRow().insertCell();e.colSpan=heads.length;e.textContent='No records yet';return}rows.forEach(row=>{let r=t.insertRow();row.forEach(v=>{let e=r.insertCell();e.textContent=v})})}
function card(label,value,kind){let c=document.createElement('div');c.className='card';let a=document.createElement('small');a.textContent=label;let b=document.createElement('div');b.className='metric '+(kind||'');b.textContent=value;c.append(a,b);return c}
function module(label,value){let c=document.createElement('div');c.className='mod';let b=document.createElement('b');b.textContent=label;let a=document.createElement('small');a.textContent=value;c.append(b,a);return c}
let busy=false;async function update(){if(busy)return;busy=true;try{let r=await fetch('/state',{cache:'no-store'});if(!r.ok)throw Error('HTTP '+r.status);let s=await r.json();$('mode').textContent=s.demo?'SYNTHETIC DEMO':'LIVE DATA · PAPER';$('status').textContent=s.status+' · '+(s.last||'Awaiting first scan')+' · '+s.phase;$('toggle').textContent=s.paused?'Resume entries':'Pause entries';$('notice').textContent=[s.storage,s.halted?'Session loss halt':null,s.daily_halt?'Daily loss halt':null,s.stale?'Stale position price: new entries blocked':null,s.last_cycle_age>120?'Scan cycle delayed':null,...Object.entries(s.sources).map(([k,v])=>k+': '+v)].filter(Boolean).join(' · ');$('stats').replaceChildren(...[['Equity',money(s.equity)],['Cash',money(s.cash)],['Net P/L',money(s.pnl),s.pnl<0?'red':'green'],['Realized P/L',money(s.realized)],['Closed trades',s.closed],['Wins / losses',s.wins+' / '+s.losses],['Drawdown',pct(s.drawdown)],['Scanned (incl. repeats)',s.total],['Basic passes',s.passed],['Risk evaluations',s.risk_total]].map(x=>card(...x)));$('modules').replaceChildren(...[['Scanner',s.market.length+' candidates this cycle; '+s.universe+' retained addresses'],['Risk check',s.risk_total+' evaluations (cached included)'],['Sizer','0.5% modeled risk budget per entry'],['Executor',s.positions.length+' open · '+s.closed+' closed'],['Logger',s.tick+' scan cycles'],['Equity',pct(s.drawdown)+' peak drawdown']].map(x=>module(...x)));let c=s.curve,min=Math.min(...c)-.01,max=Math.max(...c)+.01;$('line').setAttribute('points',c.map((v,i)=>`${c.length===1?0:i*600/(c.length-1)},${140-(v-min)*130/(max-min)}`).join(' '));table('reject',['Reason','Count'],s.counts);table('market',['Token','Score','Price','Liquidity','5m move','Screen'],s.market.map(q=>[q.symbol,q.score,price(q.price),money(q.liq),pct(q.change),q.check]));table('positions',['Token','Cost','Entry','Last price','P/L','Quote'],s.positions.map(p=>[p.symbol,money(p.cost),price(p.entry),price(p.last),money(p.pnl),p.stale?'STALE':'Recent']));table('trades',['Token','Exit UTC','P/L','Reason'],s.trades.map(t=>[t.symbol,t.exit_time,money(t.pnl),t.reason]));table('logs',['UTC','Action','Token','Reason'],s.logs.map(x=>[x.time,x.action,x.symbol,x.reason]))}catch(e){$('status').textContent='Dashboard disconnected: '+e.message}finally{busy=false}}$('toggle').onclick=async()=>{const b=$('toggle');b.disabled=true;try{let r=await fetch('/toggle',{method:'POST',headers:{'X-Paper-Terminal':'local'}});if(!r.ok)throw Error('HTTP '+r.status);await update()}catch(e){$('notice').textContent='Control failed: '+e.message}finally{b.disabled=false}};update();setInterval(update,3000);
</script></body></html>'''

def csv_safe(v):
    return "'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@')) else v

def main():
    p=argparse.ArgumentParser(); p.add_argument('--demo',action='store_true'); p.add_argument('--capital',type=float,default=45); p.add_argument('--port',type=int,default=int(os.getenv('PORT','8765'))); a=p.parse_args()
    if not math.isfinite(a.capital) or a.capital<=0: p.error('capital must be positive')
    cloud=bool(os.getenv('RAILWAY_ENVIRONMENT_ID') or os.getenv('RAILWAY_SERVICE_ID') or os.getenv('PORT')); host='0.0.0.0' if cloud else '127.0.0.1'; password=os.getenv('DASHBOARD_PASSWORD',''); expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode(); bot=Bot(a.capital,a.demo)
    class Handler(BaseHTTPRequestHandler):
        def setup(self): super().setup(); self.connection.settimeout(10)
        def send(self,status,typ,body,extra=None):
            self.send_response(status); self.send_header('Content-Type',typ); self.send_header('Content-Length',str(len(body))); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY'); self.send_header('Referrer-Policy','no-referrer'); self.send_header('Content-Security-Policy',"default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'")
            for k,v in (extra or {}).items(): self.send_header(k,v)
            self.end_headers(); self.wfile.write(body)
        def authorized(self):
            if not cloud and not password: return True
            if not password: self.send(503,'text/plain',b'Set DASHBOARD_PASSWORD in Railway Variables.'); return False
            if hmac.compare_digest(self.headers.get('Authorization','').encode(),expected.encode()): return True
            self.send(401,'text/plain',b'Login required',{'WWW-Authenticate':'Basic realm="CryptoBot", charset="UTF-8"'}); return False
        def do_GET(self):
            if not self.authorized(): return
            path=urlsplit(self.path).path
            if path=='/': self.send(200,'text/html; charset=utf-8',DASHBOARD.encode())
            elif path=='/state': self.send(200,'application/json',json.dumps(bot.snapshot(),allow_nan=False).encode())
            elif path=='/trades.csv':
                fields=['symbol','mint','entry_time','exit_time','entry','exit','cost','proceeds','pnl','reason']; out=io.StringIO(); w=csv.DictWriter(out,fieldnames=fields); w.writeheader()
                with bot.lock:
                    for t in bot.closed: w.writerow({k:csv_safe(t.get(k,'')) for k in fields})
                self.send(200,'text/csv; charset=utf-8',out.getvalue().encode(),{'Content-Disposition':'attachment; filename="paper_trades.csv"'})
            else: self.send(404,'text/plain',b'Not found')
        def do_POST(self):
            if not self.authorized(): return
            if self.path=='/toggle' and self.headers.get('X-Paper-Terminal')=='local':
                with bot.lock: bot.paused=not bot.paused; bot.log('CONTROL','BOT','Entries paused' if bot.paused else 'Entries resumed subject to limits'); ok=bot.save()
                self.send(200 if ok else 503,'application/json',b'{}')
            else: self.send(403,'text/plain',b'Forbidden')
        def log_message(self,*args): pass
    server=ThreadingHTTPServer((host,a.port),Handler); threading.Thread(target=bot.run,daemon=True).start(); print(f'CryptoBot V3 PAPER ONLY on {host}:{a.port}; data directory {bot.folder}; persistent mount detected {bot.durable}',flush=True)
    try: server.serve_forever()
    except KeyboardInterrupt: server.server_close()
if __name__=='__main__': main()
