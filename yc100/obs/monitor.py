import json,sys,pathlib
root=pathlib.Path(sys.argv[1]);ips=json.load(open('nodes.json'));jobs=[]
for job,pattern,port,count in [('storage-node',('a-','b-'),28191,48),('api-gateway',('gw',),9466,10),('cp-api',('cp',),9464,1)]:
 targets=[dict(targets=[f'{ip}:{port}'],labels=dict(host=name)) for name,ip in ips.items() if name.startswith(pattern)]
 assert len(targets)==count,(job,len(targets))
 jobs.append(dict(job_name=job,proxy_url='socks5://127.0.0.1:19825',static_configs=targets))
(root/'prom.yml').write_text(json.dumps(dict(**{'global':dict(scrape_interval='5s',scrape_timeout='4s')},scrape_configs=jobs)))