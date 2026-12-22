import jinja2 as j,subprocess as sp,sys,time,os,shlex,json,urllib.request as u
from pathlib import Path
os.environ.update(NO_PROXY='*',no_proxy='*',BENCH_BATCH='1',GOMAXPROCS='2');nodes=[f'{r}-{k}-{i}' for r in 'ab' for k in range(8) for i in range(1,4)];names=nodes+['gw-a','gw-b','cp'];hosts={n:dict(private_ip='127.94.0.'+str(i+1)) for i,n in enumerate(names)}
def render(f,**args):return j.Template(Path('templates',f).read_text(),trim_blocks=True,undefined=j.StrictUndefined).render(groups=dict(storage=nodes,gateways=names[48:50]),hostvars=hosts,**args)
c=json.loads(render('cp.json.j2'));c.update(partition_count=8,partitions=[dict(partition_id=k,region='region-'+r,group_id=f'region-{r}/shard-{k}/replication-1',leader_node_id=f'{r}-{k}-1',replica_node_ids=[f'{r}-{k}-{i}' for i in range(1,4)]) for r in 'ab' for k in range(8)]);Path('cp.json').write_text(json.dumps(c));ps=[]
def fetch(n,path):return u.urlopen('http://'+hosts[n]['private_ip']+':28191/'+path,timeout=2).read().decode()
def leaders():
 a={}
 for n in nodes:
  d=json.loads(fetch(n,'status'));assert d['Ready'] and d['LeaderID'];a.setdefault(n[:-2],set()).add((d['LeaderID'],d['Term']))
 assert len(a)==16 and all(len(v)==1 for v in a.values());return a
try:
 for x in ['cp']+names[:-1]:
  text=render('oracache.service.j2',inventory_hostname=x,**hosts[x]);args=shlex.split(text.split('ExecStart=')[1].replace(chr(92)+chr(10),' ').replace('/opt/oracache/cp.json','cp.json').replace('/var/lib/oracache/membership.json',f'state{os.getpid()}.json'));args[0]='./cp' if x=='cp' else './gw' if x.startswith('gw') else './localstorage';ps.append(sp.Popen(args,stdout=open(x+'.log','w'),stderr=sp.STDOUT))
 time.sleep(8);assert all(p.poll()==None for p in ps);a=leaders();print('leaders',a,flush=True);sp.run(['./verify'],timeout=320,check=True);counts=json.loads(Path('counts').read_text());obs={}
 for n in nodes:
  m=fetch(n,'metrics').splitlines();get=lambda name:sum(float(s.split()[1]) for s in m if s.startswith(name+'{'));obs[n]=get('oracache_storage_keys');assert obs[n]==counts[int(n[2])],(n,obs[n],counts);assert get('oracache_replication_outbox_pending')==0
 print('replicas',len(obs),sum(obs.values()),'leaders stable',a==leaders());assert all(p.poll()==None for p in ps);Path('obs.json').write_text(json.dumps(obs))
finally:
 for p in ps:p.terminate()
 for p in ps:
  try:p.wait(4)
  except sp.TimeoutExpired:p.kill();p.wait()
