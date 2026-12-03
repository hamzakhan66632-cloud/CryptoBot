import argparse, json, time, threading, urllib.request, math, random, os, base64, hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
BASE='https://api.dexscreener.com'; ROOT=Path(__file__).resolve().parent
FEE=.005 # illustrative total cost on each side, not an actual quote

def request(url, payload=None):
    req=urllib.request.Request(url, data=None if payload is None else json.dumps(payload).encode(), headers={'User-Agent':'PaperTerminal/1.0','Content-Type':'application/json'})
    with urllib.request.urlopen(req, timeout=8) as res: return json.load(res)

def num(x):
    try:
        y=float(x); return y if math.isfinite(y) else 0
    except (TypeError,ValueError): return 0

def parse(p):
    b=p.get('baseToken') or {}; t=(p.get('txns') or {}).get('m5') or {}
    return dict(id=p['pairAddress'],mint=b.get('address'),symbol=str(b.get('symbol','?'))[:20],price=num(p.get('priceUsd')),liq=num((p.get('liquidity') or {}).get('usd')),vol=num((p.get('volume') or {}).get('m5')),change=num((p.get('priceChange') or {}).get('m5')),buys=num(t.get('buys')),sells=num(t.get('sells')),created=num(p.get('pairCreatedAt'))/1000)

class Bot:
    def __init__(self, capital=45, demo=False):
        self.capital=self.cash=capital; self.demo=demo; self.open={}; self.seen=set(); self.closed=[]; self.logs=[]; self.curve=[capital]; self.market=[]; self.status='Starting'; self.lock=threading.RLock(); self.paused=False; self.riskcache={}; self.peak=capital; self.halted=False; self.last=None; self.tick=0; self.prices={}; self.marks={}
    def log(self, action, sym, reason):
        event=dict(time=time.strftime('%H:%M:%S'),action=action,symbol=sym,reason=reason); self.logs.append(event); self.logs=self.logs[-200:]
        try:
            with open(ROOT/('demo_log.jsonl' if self.demo else 'paper_log.jsonl'),'a',encoding='utf8') as f: f.write(json.dumps(event)+'\n')
        except OSError: pass
    def fetch(self):
        if self.demo:
            out=[]
            for i,s in enumerate(['DEMO-A','DEMO-B','DEMO-C','DEMO-D','DEMO-E','DEMO-F']):
                price=self.prices.get(s,.001*(i+1))*random.uniform(.91,1.12); self.prices[s]=price
                out.append(dict(id=s,mint=s,symbol=s,price=price,liq=30000 if i!=5 else 1000,vol=5000,change=random.uniform(-4,12),buys=35,sells=15,created=time.time()-7200))
            return out
        feeds=request(BASE+'/token-profiles/latest/v1')
        if not isinstance(feeds,list): raise ValueError('Unexpected profile response')
        mints=list(dict.fromkeys(x['tokenAddress'] for x in feeds if x.get('chainId')=='solana' and x.get('tokenAddress')))[:30]
        pairs=request(BASE+'/tokens/v1/solana/'+','.join(mints)) if mints else []
        if not isinstance(pairs,list): raise ValueError('Unexpected pairs response')
        best={}
        for p in pairs:
            if p.get('chainId')!='solana' or not p.get('pairAddress'): continue
            q=parse(p)
            if q['mint'] not in mints: continue
            if q['mint'] not in best or q['liq']>best[q['mint']]['liq']: best[q['mint']]=q
        # Always refresh positions even when they leave the discovery feed.
        with self.lock: ids=list(self.open)
        if ids:
            extra=request(BASE+'/latest/dex/pairs/solana/'+','.join(ids))
            pairs=extra.get('pairs')
            if not isinstance(pairs,list): raise ValueError('Position prices unavailable')
            for p in pairs:
                if p.get('pairAddress') in ids: best['open:'+p['pairAddress']]=parse(p)
        return list({x['id']:x for x in best.values()}.values())
    def basic_screen(self,q):
        if q['price']<=0: return 'Invalid price'
        if q['liq']<20000: return f"Liquidity ${q['liq']:,.0f} below $20,000"
        if not q['created']: return 'Pair age unavailable'
        age=time.time()-q['created']
        if age<3600: return f'Pair age {max(0,age)/60:.0f} min below 60 min'
        if q['vol']<2000: return f"5m volume ${q['vol']:,.0f} below $2,000"
        if q['buys']<15: return f"5m buys {q['buys']:.0f} below 15"
        if q['buys']<=q['sells']*1.3: return 'Buy/sell ratio not above 1.3'
        if not 2<=q['change']<=15: return f"5m move {q['change']:.1f}% outside 2–15%"
        return None
    def screen(self,q):
        if self.demo: return None
        mint=q['mint']; cached=self.riskcache.get(mint)
        if cached and time.time()-cached[0]<300: return cached[1]
        try:
            rpc=os.environ.get('SOLANA_RPC_URL','https://api.mainnet-beta.solana.com')
            r=request(rpc,{'jsonrpc':'2.0','id':1,'method':'getAccountInfo','params':[mint,{'encoding':'jsonParsed'}]})['result']['value']
            if r['owner']!='TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA': reason='Unsupported token program'
            else:
                info=r['data']['parsed']['info']; supply=int(info['supply'])
                if info['mintAuthority'] is not None or info['freezeAuthority'] is not None: reason='Active mint/freeze authority'
                elif supply<=0: reason='Invalid supply'
                else:
                    ac=request(rpc,{'jsonrpc':'2.0','id':2,'method':'getTokenLargestAccounts','params':[mint]})['result']['value']
                    if not ac: reason='Holder data unavailable'
                    else: reason='Largest account concentration > 25%' if int(ac[0]['amount'])/supply>.25 else None
        except Exception: reason='On-chain risk data unavailable'
        self.riskcache[mint]=(time.time(),reason); return reason
    def equity(self): return self.cash+sum(p['qty']*p['last']*(1-FEE) for p in self.open.values())
    def cycle(self):
        quotes=self.fetch(); by={q['id']:q for q in quotes}; now=time.time()
        with self.lock:
            self.market=quotes; self.marks={}; self.last=time.strftime('%H:%M:%S'); self.status='Demo feed' if self.demo else 'Market feed connected'; self.tick+=1
            for id,p in list(self.open.items()):
                q=by.get(id)
                if not q or q['price']<=0:
                    self.log('STALE',p['symbol'],'No valid quote; simulated exit unavailable'); continue
                p['last']=q['price']; p['last_time']=now; proceeds=p['qty']*p['last']*(1-FEE); ret=proceeds/p['cost']-1
                if ret<=-.08 or ret>=.15 or now-p['time']>=3600:
                    reason='Stop threshold' if ret<=-.08 else 'Target threshold' if ret>=.15 else 'Time exit'
                    self.cash+=proceeds; pnl=proceeds-p['cost']; self.closed.append(pnl); del self.open[id]; self.log('EXIT',p['symbol'],f'{reason}; simulated P/L ${pnl:+.2f}')
            eq=self.equity(); self.peak=max(self.peak,eq)
            if eq<=self.peak*.90:
                if not self.halted: self.log('HALT','BOT','10% session drawdown; new entries disabled')
                self.halted=True
            self.curve=(self.curve+[eq])[-500:]
        # Network risk checks run outside the dashboard lock.
        checked=0
        ranked=sorted(quotes,key=lambda x:x['vol'],reverse=True)
        if ranked:
            offset=((self.tick-1)*6)%len(ranked)
            ranked=ranked[offset:]+ranked[:offset]
        for q in ranked:
            with self.lock:
                if q['id'] in self.open:
                    self.marks[q['id']]='Open position'; continue
                if q['mint'] in self.seen:
                    self.marks[q['id']]='Already traded this session'; continue
                reason=self.basic_screen(q)
                if reason:
                    self.marks[q['id']]=reason; self.log('FILTER',q['symbol'],reason); continue
                if self.paused or self.halted or len(self.open)>=3:
                    self.marks[q['id']]='Entries paused, halted or position limit'; continue
                if checked>=6:
                    self.marks[q['id']]='Basic checks passed; on-chain check deferred'; continue
            checked+=1; reason=self.screen(q)
            with self.lock:
                self.marks[q['id']]=reason or 'Basic checks passed'
                if reason:
                    self.log('FILTER',q['symbol'],reason); continue
                if self.paused or self.halted or len(self.open)>=3: continue
                size=min(self.cash,self.equity()*.10, q['liq']*.0001)
                if size<1:
                    self.marks[q['id']]='Allocation below $1'; continue
                self.cash-=size; self.seen.add(q['mint']); self.open[q['id']]=dict(symbol=q['symbol'],qty=size*(1-FEE)/q['price'],cost=size,entry=q['price'],last=q['price'],last_time=time.time(),time=time.time()); self.log('ENTER',q['symbol'],f'Basic checks passed; simulated allocation ${size:.2f}')
    def run(self):
        while True:
            try: self.cycle()
            except Exception as e:
                with self.lock: self.status='Feed error; no new entries this cycle'; self.log('ERROR','FEED',str(e)[:150])
            time.sleep(5 if self.demo else 30)
    def snapshot(self):
        with self.lock:
            eq=self.equity(); return dict(demo=self.demo,capital=self.capital,equity=eq,cash=self.cash,pnl=eq-self.capital,wins=sum(x>0 for x in self.closed),losses=sum(x<0 for x in self.closed),closed=len(self.closed),status=self.status,paused=self.paused,halted=self.halted,last=self.last,curve=self.curve,market=[dict(q,check=self.marks.get(q['id'],'Not checked')) for q in self.market],positions=[dict(p,pnl=p['qty']*p['last']*(1-FEE)-p['cost'],stale=time.time()-p['last_time']>90) for p in self.open.values()],logs=self.logs[-50:][::-1])

def main():
    parser=argparse.ArgumentParser(); parser.add_argument('--demo',action='store_true'); parser.add_argument('--capital',type=float,default=45); parser.add_argument('--port',type=int,default=int(os.environ.get('PORT','8765'))); a=parser.parse_args()
    if not math.isfinite(a.capital) or a.capital<=0: parser.error('capital must be positive')
    bot=Bot(a.capital,a.demo)
    cloud=bool(os.environ.get('RAILWAY_ENVIRONMENT_ID') or os.environ.get('RAILWAY_SERVICE_ID') or os.environ.get('PORT'))
    host='0.0.0.0' if cloud else '127.0.0.1'
    password=os.environ.get('DASHBOARD_PASSWORD','')
    if cloud and not password:
        print('Set DASHBOARD_PASSWORD in Railway Variables to unlock the dashboard.',flush=True)
    expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode()
    class Handler(BaseHTTPRequestHandler):
        def authorized(self):
            if not cloud and not password: return True
            if not password:
                self.send(503,'text/plain',b'Set DASHBOARD_PASSWORD in Railway service Variables and redeploy.')
                return False
            supplied=self.headers.get('Authorization','')
            if hmac.compare_digest(supplied.encode(),expected.encode()): return True
            self.send_response(401)
            self.send_header('WWW-Authenticate','Basic realm="Crypto Bot", charset="UTF-8"')
            self.send_header('Cache-Control','no-store')
            self.end_headers(); self.wfile.write(b'Login required')
            return False
        def do_GET(self):
            if not self.authorized(): return
            if self.path=='/': self.send(200,'text/html', (ROOT/'dashboard.html').read_bytes())
            elif self.path=='/state': self.send(200,'application/json',json.dumps(bot.snapshot()).encode())
            else: self.send(404,'text/plain',b'Not found')
        def do_POST(self):
            if not self.authorized(): return
            if self.path=='/toggle' and self.headers.get('X-Paper-Terminal')=='local':
                with bot.lock: bot.paused=not bot.paused; bot.log('CONTROL','BOT','New entries paused' if bot.paused else 'New entries resumed (unless halted)')
                self.send(200,'application/json',b'{}')
            else: self.send(403,'text/plain',b'Forbidden')
        def send(self,status,typ,body):
            self.send_response(status); self.send_header('Content-Type',typ+'; charset=utf-8'); self.send_header('Cache-Control','no-store'); self.end_headers(); self.wfile.write(body)
        def log_message(self,*args): pass
    server=ThreadingHTTPServer((host,a.port),Handler); threading.Thread(target=bot.run,daemon=True).start(); print(f'Listening on {host}:{a.port}. PAPER ONLY. Ctrl+C to stop.',flush=True)
    try: server.serve_forever()
    except KeyboardInterrupt: server.server_close()
if __name__=='__main__': main()
