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

GROUPS = ['央视频道','超高清频道','省级卫视','山东频道','国内地方台','港澳频道','英国频道','国际频道']
CAPS = [65,45,70,65,90,35,45,75]
PRIORITY = re.compile(r'BBC|Sky News|NHK|France.?24|DW|CGTN|Bloomberg|ABC News|Al Jazeera|CNA|Arirang|KBS|凤凰|鳳凰|山东|齐鲁|济南|青岛',re.I)
FOREIGN = re.compile(r'BBC (News|World)|Sky News|NHK World|France.?24|DW(?:\b| Deutsch)|CGTN|Al Jazeera|ABC News|CNA\b|Arirang|KBS World|Bloomberg|Euronews|TRT World|UN Web TV|NASA|PBS News|GB News|TalkTV|SBS World',re.I)
PROVINCES = {'Beijing':'北京','Hunan':'湖南','Zhejiang':'浙江','Jiangsu':'江苏','Shandong':'山东','Shanghai':'东方','Dragon':'东方','Guangdong':'广东','Shenzhen':'深圳','Anhui':'安徽','Tianjin':'天津','Henan':'河南','Hebei':'河北','Hubei':'湖北','Jiangxi':'江西','Sichuan':'四川','Chongqing':'重庆','Fujian':'福建','Liaoning':'辽宁','Guangxi':'广西','Guizhou':'贵州','Yunnan':'云南','Shaanxi':'陕西','Shanxi':'山西','Heilongjiang':'黑龙江','Jilin':'吉林','Hainan':'海南','Gansu':'甘肃','Ningxia':'宁夏','Qinghai':'青海','Xinjiang':'新疆','Tibet':'西藏','Inner Mongolia':'内蒙古'}

# Public broadcaster CDN candidates; availability must be tested on the viewer's network.
SD_CHANNELS = {'山东卫视':'sdtv','山东齐鲁':'qlpd','山东体育':'typd','山东新闻':'ggpd','山东生活':'shpd','山东综艺':'zypd','山东农科':'nkpd','山东文旅':'yspd','山东少儿':'sepd'}
META_KEYS = ('tvg-id','tvg-name','tvg-logo','catchup','catchup-source','catchup-days','catchup-correction')

def shandong_candidates():
    for name, code in SD_CHANNELS.items():
        yield {'name':name,'group':'山东频道','url':f'https://livealone302.iqilu.com/iqilu/{code}hjOF03kn.m3u8','ua':'','referer':'','local_candidate':True}

def classify(name, attrs, region=''):
    hint=attrs.get('group-title',''); ident=attrs.get('tvg-id','')
    name=re.sub(r'\s*\((?:\d{3,4}[pi]|not 24/7|geo-blocked|[48]k)\)\s*$', '', name, flags=re.I).strip()
    if not name or re.search(r'adult|xxx|porn|成人|色情|购物|shopping|teleshopping',name+' '+hint,re.I): return None
    # Named, openly available international news/public-service channels only.
    if region in ('英国频道','国际频道') and not FOREIGN.search(name): return None
    n=re.sub(r'\s+','',name.upper()).replace('中央电视台','CCTV').replace('央视','CCTV')
    m=re.search(r'CCTV[-_]?([48]K|(?:1[0-7]|[1-9])(?:\+|PLUS)?)(?!\d)',n)
    uhd=re.search(r'4K|8K|UHD|超高清',name+' '+hint,re.I)
    if m:
        x=m.group(1).replace('PLUS','+')
        if '+' in x and x!='5+': return None
        name='CCTV-'+x
        if x in ('4K','8K'): return name,'超高清频道'
        if uhd: return name+' 4K','超高清频道'
        return name,'央视频道'
    for en,cn in PROVINCES.items():
        if re.match(re.escape(en)+r'\s+(?:Satellite|TV Satellite)',name,re.I) or (en=='Dragon' and name.lower().startswith('dragon tv')):
            name=cn+'卫视'+(' 4K' if uhd else ''); break
    name=re.sub(r'[\x00-\x1f",]',' ',name).strip()[:100]
    if not uhd:
        alias=re.sub(r'[\s\-·]+','',name).replace('频道','').replace('高清','').replace('休闲','')
        if alias in SD_CHANNELS: return alias,'山东频道'
        if alias=='齐鲁': return '山东齐鲁','山东频道'
    if uhd:
        if not re.search(r'4K|8K|UHD|超高清',name,re.I): name+=' 4K'
        return name,'超高清频道'
    if region=='港澳频道' or re.search(r'\.(hk|mo)$',ident,re.I): return name,'港澳频道'
    if region in ('英国频道','国际频道'): return name,region
    if re.search(r'山东|齐鲁|济南|青岛|烟台|潍坊|淄博|威海|东营|德州|滨州|临沂|日照|济宁|泰安|聊城|菏泽|枣庄|SHANDONG|QILU|JINAN|QINGDAO',name,re.I): return name,'山东频道'
    if re.search(r'卫视|衛視|satellite',name+' '+hint,re.I): return name,'省级卫视'
    if region=='国内地方台' or re.search(r'[\u4e00-\u9fff]',name): return name,'国内地方台'
    return (name,'国际频道') if FOREIGN.search(name) else None

def group_of(name,row):
    g=row.get('group') or (classify(name,{}) or (name,'国内地方台'))[1]
    return g if g in GROUPS else '国内地方台'

def order(n):
    x=n.removeprefix('CCTV-')
    return (int(x.rstrip('+')),bool('+' in x),n) if x.rstrip('+').isdigit() else (99,False,n)

def http_url(u):
    try:
        p = urlsplit(u); return p.scheme in ('http','https') and bool(p.hostname) and not p.username and not p.password and not any(c in u for c in '\r\n\x00')
    except ValueError: return False

def parse_m3u(text, region=''):
    pending = None
    defaults = {}
    for line in text.splitlines():
        line = line.strip().lstrip('\ufeff')
        if line.startswith('#EXTM3U'):
            defaults={k:v for k,v in ATTR.findall(line) if k.startswith('catchup')}
        elif line.startswith('#EXTINF:'):
            # Split at the first comma outside quoted attributes.
            parts = re.split(r',(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)', line, maxsplit=1)
            attrs = {**defaults, **dict(ATTR.findall(parts[0]))}; name = parts[-1] if len(parts)>1 else ''
            c=classify(name,attrs,region)
            pending={'name':c[0],'group':c[1],'attrs':attrs} if c else None
        elif line.startswith('#EXTVLCOPT:') and pending:
            k,_,v=line[11:].partition('=')
            if k in ('http-user-agent','http-referrer','http-referer'):
                pending['attrs']['http-referer' if k != 'http-user-agent' else k]=v
        elif line and not line.startswith('#'):
            if pending and pending['name'] and http_url(line):
                attrs=pending['attrs']; yield {'name':pending['name'],'group':pending['group'],'url':line,'ua':attrs.get('http-user-agent',''),'referer':attrs.get('http-referer',attrs.get('http-referrer','')), 'meta':{k:attrs[k] for k in META_KEYS if k in attrs}}
            pending=None

def load_source(src):
    region=''
    if isinstance(src,dict): region=src.get('group',''); src=src['url']
    if http_url(src):
        with urlopen(Request(src,headers={'User-Agent':'AutoIPTV/1.0'}),timeout=15) as r:
            if not http_url(r.geturl()): raise ValueError('invalid redirect')
            raw=r.read(8_000_001)
            if len(raw)>8_000_000: raise ValueError('playlist too large')
    else:
        p=Path(src); p=p if p.is_absolute() else ROOT/p
        raw=p.read_bytes()
    return list(parse_m3u(raw.decode('utf-8-sig',errors='replace'),region))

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
        if item.get('group')=='超高清频道':
            minw,minh=(7680,4320) if '8K' in item['name'].upper() else (3840,2160)
            if w<minw or h<minh: return None
        return dict(item,width=w,height=h,seconds=round(time.monotonic()-start,2),checked=datetime.now(timezone.utc).isoformat(),stale=False)
    except (OSError,ValueError,subprocess.TimeoutExpired): return None

def atomic(path, value):
    tmp=path.with_suffix(path.suffix+'.tmp'); tmp.write_text(value,encoding='utf-8'); os.replace(tmp,path)

def read_state(path):
    try: return json.loads(path.read_text(encoding='utf-8')).get('channels',{})
    except (OSError,ValueError): return {}

def render(channels):
    lines=['#EXTM3U url-tvg="https://epg.aptv.app/pp.xml.gz"']
    for name, rows in sorted(channels.items(),key=lambda x:(GROUPS.index(group_of(x[0],x[1][0])),order(x[0]))):
        for i,r in enumerate(rows):
            label=name+('（本地待测）' if r.get('local_candidate') and r.get('stale') else '（待复核）' if r.get('stale') else '')+(f' 备用{i}' if i else '')
            group=group_of(name,r) if r.get('local_candidate') and r.get('stale') else '待复核' if r.get('stale') else ('备用线路' if i else group_of(name,r))
            extra=''.join(f' {key}="{r.get(k,"").replace(chr(34),"")}"' for key,k in [('http-user-agent','ua'),('http-referer','referer')] if r.get(k))
            meta=dict(r.get('meta',{}))
            meta.setdefault('tvg-id',name.replace('-', ''))
            meta.setdefault('tvg-name',name)
            fields=''.join(f' {key}="{str(meta[key]).replace(chr(34), "")}"' for key in META_KEYS if key in meta and safe_header(str(meta[key])))
            lines.extend([f'#EXTINF:-1{fields} group-title="{group}"{extra},{label}',r['url']])
    return '\n'.join(lines)+'\n'

def update(cfg,out):
    out.mkdir(parents=True,exist_ok=True)
    if not shutil.which('ffprobe'): raise RuntimeError('请先安装 FFmpeg（含 ffprobe）')
    old=read_state(out/'status.json'); candidates={}; errors=[]
    for i,src in enumerate(cfg['sources']):
        try:
            for r in load_source(src): candidates.setdefault(r['name'],{})[(r['url'],r['ua'],r['referer'])]=r
        except Exception as e: errors.append(f'来源 {i+1}: {type(e).__name__}'); print(errors[-1],file=sys.stderr)
    for r in shandong_candidates():
        candidates.setdefault(r['name'],{})[(r['url'],r['ua'],r['referer'])]=r
    for name, rows in old.items():
        for r in rows:
            if http_url(r['url']): candidates.setdefault(name,{}).setdefault((r['url'],r.get('ua',''),r.get('referer','')),r)
    # Previously working URLs first, then round of newly discovered candidates.
    buckets={g:[] for g in GROUPS}
    for name, rows in candidates.items():
        known={r['url'] for r in old.get(name,[])}; vals=list(rows.values())
        vals.sort(key=lambda r:(not r.get('local_candidate',False),r['url'] not in known))
        buckets[group_of(name,vals[0])].append(vals[:int(cfg.get('max_candidates_per_channel',4))])
    tasks=[]
    for g,cap in zip(GROUPS,CAPS):
        lists=buckets[g]
        lists.sort(key=lambda x:(not bool(PRIORITY.search(x[0]['name'])),order(x[0]['name'])))
        selected=[]
        for i in range(int(cfg.get('max_candidates_per_channel',4))):
            for rows in lists:
                if i<len(rows): selected.append(rows[i])
                if len(selected)>=cap: break
            if len(selected)>=cap: break
        tasks.extend(selected)
    good={}; workers=max(1,min(12,int(cfg.get('workers',6))))
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        for r in pool.map(lambda x:probe(x,int(cfg.get('timeout_seconds',15))),tasks):
            if r: good.setdefault(r['name'],[]).append(r)
    result={}; limit=max(1,int(cfg.get('lines_per_channel',3)))
    for name in set(candidates)|set(old):
        rows=sorted(good.get(name,[]),key=lambda r:(-r['height'],-r['width'],r['seconds']))
        if rows: result[name]=rows[:limit]
        elif name in SD_CHANNELS:
            local=[dict(r,stale=True) for r in candidates.get(name,{}).values() if r.get('local_candidate')]
            prior=[dict(r,stale=True) for r in old.get(name,[]) if r['url'] not in {a['url'] for a in local}]
            if local or prior: result[name]=(local+prior)[:limit]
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
