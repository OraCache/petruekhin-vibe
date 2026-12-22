#!/usr/bin/env python3
import json
import re
import subprocess
import time
from ipaddress import IPv4Address, IPv4Network
from pathlib import Path

import jwt
import requests
from cryptography.hazmat.primitives.serialization import load_ssh_public_key


GROUPS = {
    'control': ['cp'],
    'gateways': [f'gw{suffix}-{r}' for r in 'ab' for suffix in ('', '2', '3', '4', '5')],
    'generators': [f'load{suffix}-{r}' for r in 'ab' for suffix in ('', '2', '3', '4', '5')],
    'storage': [f'{r}-{s}-{p}' for r in 'ab' for s in range(8) for p in range(1, 4)],
}
PRIVATE = tuple(map(IPv4Network, ['10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16']))


def authenticate(session):
    path = Path(json.loads(Path('terraform.tfvars.json').read_text())['key_file'])
    if not path.is_absolute():
        raise ValueError('key_file must be absolute')
    key = json.loads(path.read_text())
    url = 'https://iam.api.cloud.yandex.net/iam/v1/tokens'
    now = int(time.time())
    token = jwt.encode({'iss': key['service_account_id'], 'aud': url, 'iat': now, 'exp': now + 300},
                       key['private_key'], 'PS256', headers={'kid': key['id']})
    response = session.post(url, json={'jwt': token}, timeout=12)
    response.raise_for_status()
    session.headers['Authorization'] = 'Bearer ' + response.json()['iamToken']


def host_keys(session, nodes):
    keys = {}
    for attempt in range(24):
        if attempt:
            time.sleep(5)
        for name in nodes.keys() - keys.keys():
            url = f"https://compute.api.cloud.yandex.net/compute/v1/instances/{nodes[name]['id']}:serialPortOutput"
            try:
                response = session.get(url, params={'port': 1}, timeout=10)
            except (requests.Timeout, requests.ConnectionError):
                continue
            if response.status_code in (404, 429) or response.status_code >= 500:
                continue
            response.raise_for_status()
            matches = set(re.findall(r'\bssh-ed25519 AAAA[A-Za-z0-9+/]{64}(?=\s|$)', response.json()['contents']))
            if not matches:
                continue
            if len(matches) != 1:
                raise ValueError(f'Ambiguous serial host key: {name}')
            key = matches.pop()
            load_ssh_public_key(key.encode())
            if key in keys.values():
                raise ValueError(f'Reused host key: {name}')
            keys[name] = key
        if len(keys) == len(nodes):
            return keys
    raise SystemExit('Missing serial host keys: ' + ', '.join(sorted(nodes.keys() - keys.keys())))


def main():
    nodes = json.loads(subprocess.check_output(['terraform', 'output', '-json', 'nodes']))
    if set(nodes) != {name for group in GROUPS.values() for name in group}:
        raise ValueError('Expected the complete 69-node topology')
    ips = {}
    for name, node in nodes.items():
        addr = IPv4Address(node['private_ip'])
        if not any(addr in net for net in PRIVATE) or not re.fullmatch('[a-z0-9]+', node['id']):
            raise ValueError(name)
        if name != 'load-a' and node['public_ip']:
            raise ValueError(f'Unexpected public address: {name}')
        ips[name] = str(addr)
    if len(set(ips.values())) != len(nodes) or len({n['id'] for n in nodes.values()}) != len(nodes):
        raise ValueError('Duplicate address or instance ID')
    jump = IPv4Address(nodes['load-a']['public_ip'])
    if not jump.is_global or jump.is_multicast:
        raise ValueError('Expected a public load-a address')

    with requests.Session() as session:
        authenticate(session)
        keys = host_keys(session, nodes)

    base = Path.cwd()
    config = f'''Host *
    User ubuntu
    IdentityFile "{base}/id_ed25519"
    IdentitiesOnly yes
    BatchMode yes
    StrictHostKeyChecking yes
    UserKnownHostsFile "{base}/known_hosts"
    GlobalKnownHostsFile none
    HostKeyAlgorithms ssh-ed25519
Host * !load-a
    ProxyJump load-a
'''
    known = []
    for name, ip in ips.items():
        host = jump if name == 'load-a' else ip
        config += f'Host {name}\n    HostName {host}\n'
        known.append(f'{host} {keys[name]}\n')
    children = {role: {'hosts': {n: {'private_ip': ips[n]} for n in names}}
                for role, names in GROUPS.items()}
    variables = {'ansible_user': 'ubuntu', 'ansible_python_interpreter': '/usr/bin/python3',
                 'ansible_ssh_common_args': f'-F "{base}/ssh_config"'}
    Path('known_hosts').write_text(''.join(known))
    Path('ssh_config').write_text(config)
    Path('nodes.json').write_text(json.dumps(ips, indent=2))
    Path('hosts.yml').write_text(json.dumps({'all': {'vars': variables, 'children': children}}, indent=2))


if __name__ == '__main__':
    main()
