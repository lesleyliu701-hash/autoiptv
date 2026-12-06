#!/usr/bin/env python3
"""Maintain a personal M3U playlist using user-approved HTTP(S) sources."""
import argparse, concurrent.futures, json, os, re, shutil, subprocess, sys, time
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.parse import urlsplit
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
import threading
ROOT = Path(__file__).resolve().parent
ATTR = re.compile(r'([\w-]+)="([^"]*)"')

def channel(name):
    n = re.sub(r'\s+', '', name.upper()).replace('中央电视台', 'CCTV').replace('央视', 'CCTV')
    if '山东卫视' in n or n == 'SDTV': return '山东卫视'
    m = re.search(r'CCTV[-_]?((?:[48]K)|(?:1[0-7]|[1-9])(?:\+|PLUS)?)(?!\d)', n)
    if not m: return None
    x = m.group(1).replace('PLUS', '+')
    if '+' in x and x != '5+': return None
    return 'CCTV-' + x

def order(n):
    x = n.removeprefix('CCTV-')
    return (int(x.rstrip('+')), bool('+' in x)) if x.rstrip('+').isdigit() else (99, {'4K':0,'8K':1,'山东卫视':2}.get(x,3))

def http_url(u):
    try:
        p = urlsplit(u); return p.scheme in ('http','https') and bool(p.hostname) and not p.username and not p.password and not any(c in u for c in '\r\n\x00')
    except ValueError: return False

def parse_m3u(text):
    pending = None
    for line in text.splitlines():
        line = line.strip().lstrip('\ufeff')
        if line.startswith('#EXTINF:'):
            # Split at the first comma outside quoted attributes.
            parts = re.split(r',(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)', line, maxsplit=1)
            attrs = dict(ATTR.findall(parts[0])); name = parts[-1] if len(parts)>1 else ''
            pending = {'name': channel(name) or channel(attrs.get('tvg-name','')) or channel(attrs.get('tvg-id','')), 'attrs':attrs}
        elif line.startswith('#EXTVLCOPT:') and pending:
            k,_,v=line[11:].partition('=')
            if k in ('http-user-agent','http-referrer','http-referer'):
                pending['attrs']['http-referer' if k != 'http-user-agent' else k]=v
        elif line and not line.startswith('#'):
            if pending and pending['name'] and http_url(line):
                attrs=pending['attrs']; yield {'name':pending['name'],'url':line,'ua':attrs.get('http-user-agent',''),'referer':attrs.get('http-referer',attrs.get('http-referrer',''))}
            pending=None

def load_source(src):
    if http_url(src):
        with urlopen(Request(src,headers={'User-Agent':'AutoIPTV/1.0'}),timeout=15) as r:
            if not http_url(r.geturl()): raise ValueError('invalid redirect')
            raw=r.read(8_000_001)
            if len(raw)>8_000_000: raise ValueError('playlist too large')
    else:
        p=Path(src); p=p if p.is_absolute() else ROOT/p
        raw=p.read_bytes()
    return list(parse_m3u(raw.decode('utf-8-sig',errors='replace')))

def safe_header(s): return not any(c in s for c in '\r\n\x00')
def probe(item, timeout):
    start=time.monotonic(); u=item['url']; ua=item.get('ua',''); ref=item.get('referer','')
    if not http_url(u) or not safe_header(ua) or not safe_header(ref): return None
    cmd=['ffprobe','-v','error','-rw_timeout','8000000','-protocol_whitelist','http,https,tcp,tls,crypto','-analyzeduration','3000000','-probesize','2000000']
    if ua: cmd+=['-user_agent',ua]
    if ref: cmd+=['-referer',ref]
    cmd+=['-read_intervals','%+2','-select_streams','v:0','-show_packets','-show_streams','-show_entries','packet=size:stream=width,height','-of','json','-i',u]
    try:
        r=subprocess.run(cmd,capture_output=True,text=True,timeout=timeout)
        if r.returncode: return None
        d=json.loads(r.stdout); streams=d.get('streams',[]); packets=d.get('packets',[])
        if not streams or len(packets)<2: return None
        w=int(streams[0].get('width',0)); h=int(streams[0].get('height',0))
        if not w or not h: return None
        return dict(item,width=w,height=h,seconds=round(time.monotonic()-start,2),checked=datetime.now(timezone.utc).isoformat(),stale=False)
    except (OSError,ValueError,subprocess.TimeoutExpired): return None

def atomic(path, value):
    tmp=path.with_suffix(path.suffix+'.tmp'); tmp.write_text(value,encoding='utf-8'); os.replace(tmp,path)

def read_state(path):
    try: return json.loads(path.read_text(encoding='utf-8')).get('channels',{})
    except (OSError,ValueError): return {}

def render(channels):
    lines=['#EXTM3U']
    for name, rows in sorted(channels.items(),key=lambda x:order(x[0])):
        for i,r in enumerate(rows):
            label=name+('（待复核）' if r.get('stale') else '')+(f' 备用{i}' if i else '')
            group='待复核' if r.get('stale') else ('备用线路' if i else ('山东频道' if name=='山东卫视' else '央视频道'))
            extra=''.join(f' {key}="{r.get(k,"").replace(chr(34),"")}"' for key,k in [('http-user-agent','ua'),('http-referer','referer')] if r.get(k))
            lines.extend([f'#EXTINF:-1 tvg-id="{name.replace("-", "")}" tvg-name="{name}" group-title="{group}"{extra},{label}',r['url']])
    return '\n'.join(lines)+'\n'

def update(cfg,out):
    out.mkdir(parents=True,exist_ok=True)
    if not shutil.which('ffprobe'): raise RuntimeError('请先安装 FFmpeg（含 ffprobe）')
    old=read_state(out/'status.json'); candidates={}; errors=[]
    for i,src in enumerate(cfg['sources']):
        try:
            for r in load_source(src): candidates.setdefault(r['name'],{})[(r['url'],r['ua'],r['referer'])]=r
        except Exception as e: errors.append(f'来源 {i+1}: {type(e).__name__}'); print(errors[-1],file=sys.stderr)
    for name, rows in old.items():
        for r in rows:
            if http_url(r['url']): candidates.setdefault(name,{}).setdefault((r['url'],r.get('ua',''),r.get('referer','')),r)
    # Previously working URLs first, then round of newly discovered candidates.
    tasks=[]
    for name, rows in candidates.items():
        known={r['url'] for r in old.get(name,[])}; vals=list(rows.values()); vals.sort(key=lambda r:r['url'] not in known)
        tasks.extend(vals[:int(cfg.get('max_candidates_per_channel',16))])
    good={}; workers=max(1,min(12,int(cfg.get('workers',6))))
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        for r in pool.map(lambda x:probe(x,int(cfg.get('timeout_seconds',15))),tasks):
            if r: good.setdefault(r['name'],[]).append(r)
    result={}; limit=max(1,int(cfg.get('lines_per_channel',3)))
    for name in set(candidates)|set(old):
        rows=sorted(good.get(name,[]),key=lambda r:(-r['height'],-r['width'],r['seconds']))
        if rows: result[name]=rows[:limit]
        elif old.get(name): result[name]=[dict(r,stale=True) for r in old[name][:limit]]
    status={'updated_utc':datetime.now(timezone.utc).isoformat(),'tested':len(tasks),'working_channels':len(good),'source_errors':errors,'channels':result}
    if result: atomic(out/'live.m3u',render(result))
    atomic(out/'status.json',json.dumps(status,ensure_ascii=False,indent=2)+'\n')
    print(f'检测 {len(tasks)} 条线路，{len(good)} 个频道有可用线路；{len(result)-len(good)} 个频道仅保留待复核线路。')
    return bool(good)

def serve(cfg,out,port,interval):
    def loop():
        while True:
            try: update(cfg,out)
            except Exception as e: print(f'更新失败: {e}',file=sys.stderr)
            time.sleep(interval*3600)
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.split('?')[0] != '/live.m3u': self.send_error(404); return
            try: data=(out/'live.m3u').read_bytes()
            except OSError: self.send_error(503,'No playlist yet'); return
            self.send_response(200); self.send_header('Content-Type','application/x-mpegURL'); self.send_header('Cache-Control','no-store'); self.send_header('Content-Length',str(len(data))); self.end_headers(); self.wfile.write(data)
    threading.Thread(target=loop,daemon=True).start()
    print(f'LAN service: http://<本机局域网IP>:{port}/live.m3u',flush=True)
    ThreadingHTTPServer(('0.0.0.0',port),Handler).serve_forever()

def main():
    p=argparse.ArgumentParser(); p.add_argument('--config',type=Path,default=ROOT/'sources.json'); p.add_argument('--output',type=Path,default=ROOT/'output'); p.add_argument('--serve',action='store_true'); p.add_argument('--port',type=int,default=8765); p.add_argument('--hours',type=float,default=6); a=p.parse_args()
    cfg=json.loads(a.config.read_text(encoding='utf-8'))
    if a.serve: serve(cfg,a.output,a.port,max(.25,a.hours))
    else: sys.exit(0 if update(cfg,a.output) else 2)
if __name__=='__main__': main()
