import json,requests,sys,time,pathlib,re
root=pathlib.Path(sys.argv[1]); tempo='http://127.0.0.1:19300/api/datasources/proxy/uid/tempo/api/'; pyro='http://127.0.0.1:19340/querier.v1.QuerierService/'
def get(url,p=None):
 r=requests.get(url,params=p,headers={'Accept':'application/json'},timeout=15);r.raise_for_status();return r.json()
def post(path,p):
 r=requests.post(pyro+path,json=p,timeout=30);r.raise_for_status();return r.json()
def save(path,v):path.write_text(json.dumps(v))
def capture(label,start):
 d=root/label;d.mkdir(exist_ok=True);end=start+60
 for typ in post('ProfileTypes',{})['profileTypes']:
  if typ['sampleType'] not in ['cpu','alloc_space','inuse_space','delay','goroutine']:continue
  for svc in ['api-gateway','storage-node']:
   name=svc+'-'+typ['name']+'-'+typ['sampleType'];p=post('SelectMergeStacktraces',dict(profileTypeID=typ['ID'],labelSelector='{service_name="'+svc+'"}',start=start*1000,end=end*1000,maxNodes=5000));save(d/(name+'.json'),p);print(label,name,len(p.get('flamegraph',{}).get('names',[])))
 ids=set()
 for minimum in [0,100,500,900]:
  # Sample across the whole minute. One saturated search often covers just its first seconds.
  found={}
  for left in range(start,end,10):
   q=dict(start=left,end=left+10,limit=1000)
   if minimum:q['minDuration']=str(minimum)+'ms'
   for row in get(tempo+'search',q).get('traces',[]):
    found[row['traceID']]=row
  rows=list(found.values())
  rows=[r for r in rows if start<=int(r['startTimeUnixNano'])/1e9<end];save(d/('search%d.json'%minimum),rows);print(label,minimum,len(rows))
  for op in ('get','put'):
   a=sorted([r for r in rows if op in r.get('rootTraceName','').lower()],key=lambda r:r.get('durationMs',0));ids.update(r['traceID'] for r in a[:5]+a[-25:])
  for left in range(start,end,10):
   ids.update([r['traceID'] for r in rows if left<=int(r['startTimeUnixNano'])/1e9<left+10][:2])
 save_ids = d/'requested.txt'
 save_ids.write_text(''.join(i+'\n' for i in sorted(ids)))
 for i in ids:
  try:save(d/(i+'.json'),get(tempo+'traces/'+i))
  except requests.RequestException as e: print(e)
 print(label,'requested traces',len(ids))
if __name__=='__main__':
 for line in (root/'windows').read_text().splitlines():
  label,t=line.split()
  try:capture(label,int(t))
  except (requests.RequestException,ValueError,KeyError) as e: print(label,'incomplete:',e)
 for f in (root/'obs').glob('*.log'):
  for i in set(re.findall(r'traceID[^a-f0-9]+([a-f0-9]{32})',f.read_text())):
   try:save(root/('flight-'+i+'.json'),get(tempo+'traces/'+i))
   except requests.RequestException as e: print(e)