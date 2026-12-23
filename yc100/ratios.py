#!/usr/bin/env python3
"""Run from work/ inside the funded driver, after one fresh seed."""
import concurrent.futures as cf
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess as sp
import sys
import time

MATRIX = [(5,5),(10,5),(8,7),(7,8),(5,10)]
BENCH = '/opt/oracache/ycbench -config /opt/oracache/nodes.json -keys 10000000 -seconds 60'
SAMPLE = '''import time,json,sys
from pathlib import Path
end=time.monotonic()+float(sys.argv[1])
while time.monotonic()<end:
 lines=Path('/proc/net/snmp').read_text().splitlines()
 tcp=[s.split() for s in lines if s.startswith('Tcp:')]
 nic={s.split(':')[0].strip():[int(x) for x in s.split(':')[1].split()] for s in Path('/proc/net/dev').read_text().splitlines()[2:] if not s.strip().startswith('lo:')}
 print(json.dumps([time.time_ns(),Path('/proc/stat').read_text().splitlines()[0],nic,dict(zip(*tcp))['RetransSegs']]),flush=True)
 time.sleep(1)
'''

def hosts(g,w):
 gateways=[f'gw{j if j>1 else ""}-{r}' for r in 'ab' for j in range(1,g+1)]
 workers={(f'load{i+1 if i else ""}-{r}' if i<5 else f'gw{15-i}-{r}'):(r,i) for r in 'ab' for i in range(w)}
 assert len(workers)==2*w and not set(gateways).intersection(workers)
 return gateways,workers


def parallel(fn,items,n=10):
 with cf.ThreadPoolExecutor(n) as pool:
  return list(pool.map(fn,items))


def ssh(h,cmd,timeout=30,log=None,check=True,opening=False):
 args=['ssh','-n','-F','ssh_config','-o','BatchMode=yes','-o','ConnectTimeout=8','-o','ServerAliveInterval=15','-o','ServerAliveCountMax=3','-S',str(mux/h)]
 if opening:
  args+=['-o','ControlMaster=auto','-o','ControlPersist=20m','-o','ConnectionAttempts=3']
  if h!='load-a':args+=['-o',f'ProxyCommand=ssh -F ssh_config -S {mux}/load-a -W %h:%p load-a']
 else:args+=['-o','ProxyCommand=false']
 args += [h,cmd]
 if log:
  with log.open('wb') as out:return sp.run(args,stdout=out,stderr=sp.STDOUT,timeout=timeout,check=check).returncode
 return sp.check_output(args,timeout=timeout,text=True).strip()


def connect(h):
 assert ssh(h,'sha256sum /opt/oracache/ycbench /opt/oracache/nodes.json',opening=True,timeout=75).split()[::2]==hashes,h


def lease(seconds=0):
 now=time.time()
 if any((root/s).exists() for s in ('stop','closing','verified','destroying')) or now+seconds>=min(deadline,ttl) or now-(root/'lease').stat().st_mtime>=1200:
  raise RuntimeError('lease, TTL or hard cap')
 (root/'lease').touch()


def arm(g,w):
 lease(210)
 path=root/f'g{g}w{w}';path.mkdir()
 active,workers=hosts(g,w)
 print(path,'roles',flush=True)
 def role(h):
  if h in active:cmd='sudo -n systemctl start oracache && systemctl is-active --quiet oracache'
  else:cmd='sudo -n systemctl stop oracache && test "$(systemctl is-active oracache)" = inactive'
  ssh(h,cmd,timeout=55)
 parallel(role,allgw)
 check=BENCH+f' -phase check -gateways {g}'
 ssh('load-a',check,timeout=110,log=path/'before.log')
 targets=active+list(workers)
 def clock(h):
  sp.run(['ssh','-F','ssh_config','-S',str(mux/h),'-O','check',h],check=True,timeout=6,stderr=sp.DEVNULL)
  bounds=[]
  for _ in range(3):
   t=time.time_ns();remote=int(ssh(h,'date +%s%N'));end=time.time_ns();bounds.append((end-t,remote-(end+t)//2))
  return min(bounds)
 bounds=dict(zip(workers,parallel(clock,workers)))
 (path/'clocks.json').write_text(json.dumps(bounds))
 if any(rtt>200_000_000 for rtt,_ in bounds.values()):raise RuntimeError('clock uncertainty exceeds 100ms')
 lease(150)
 with cf.ThreadPoolExecutor(60) as pool:
  telemetry={h:pool.submit(ssh,h,'python3 -u -c '+shlex.quote(SAMPLE)+' 79',100,path/(h+'.stats')) for h in targets}
  time.sleep(3)
  if any(f.done() or not (path/(h+'.stats')).stat().st_size for h,f in telemetry.items()):raise RuntimeError('no live telemetry')
  start=int(time.time())+9
  print(path,'start',start,len(workers),'workers',flush=True)
  (path/'start').write_text(str(start))
  jobs={}
  for h,(r,i) in workers.items():
   cmd=BENCH+f' -phase {r} -gateways {g} -workers {w} -worker {i} -start {start} -clock-offset={bounds[h][1]}ns 2>&1'
   jobs[h]=pool.submit(ssh,h,cmd,110,path/(h+'.log'),False)
  while time.time()<start-0.5:
   ready=[h for h in workers if (path/(h+'.log')).exists() and f'worker ready: coordinator={start*10**9} local={start*10**9+bounds[h][1]}' in (path/(h+'.log')).read_text()]
   if len(ready)==len(workers):break
   time.sleep(0.1)
  else:raise RuntimeError('not all workers ready before scheduled start')
  (path/'ready.json').write_text(json.dumps([time.time_ns(),ready]))
  codes={h:f.result() for h,f in jobs.items()}
  (path/'codes.json').write_text(json.dumps(codes))
  if any(rc not in (0,1) for rc in codes.values()):raise RuntimeError(codes)
  for h,f in telemetry.items():
   f.result();rows=[json.loads(s) for s in (path/(h+'.stats')).read_text().splitlines()];assert len(rows)>=65,h
 with (path/'summary.json').open('w') as out:
  sp.run([sys.executable,'../ratio_report.py',str(path),str(g),str(w),str(start)],stdout=out,check=True)
 ssh('load-a',check,timeout=110,log=path/'after.log')
 lease();print(path,'complete',flush=True)


if __name__=='__main__':
 root=Path(sys.argv[1]);deadline=int(sys.argv[2]);ttl=int(sys.argv[3])+29*60
 assert json.loads(Path('terraform.tfvars.json').read_text())['prefix']==str(root)
 mux=Path(os.environ['XDG_RUNTIME_DIR'])/(root.name+'-ratio');mux.mkdir(mode=0o700)
 allgw=hosts(10,5)[0];allhosts=allgw+list(hosts(10,5)[1]);assert len(set(allhosts))==30
 hashes=[hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in ['bin/ycbench','nodes.json']]
 lease();connect('load-a');parallel(connect,[h for h in allhosts if h!='load-a'],5)
 for g,w in MATRIX:arm(g,w)
