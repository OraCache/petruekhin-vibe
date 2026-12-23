"""Run from the Terraform directory with requests and PyJWT[crypto] installed."""

import argparse
import ipaddress
import json
from pathlib import Path
import re
import subprocess
import time

import jwt
import requests

ZONES = {"a": "ru-central1-a", "b": "ru-central1-d"}
CIDRS = {"a": "10.82.10.0/24", "b": "10.82.11.0/24"}
NODES = {"cp": ("a", 2, 8)}
for region in ZONES:
    for role, count in (("gw", 10), ("load", 5)):
        for suffix in ("", *range(2, count + 1)):
            NODES[f"{role}{suffix}-{region}"] = (region, 2, 8)
    for shard in range(8):
        for replica in range(1, 4):
            NODES[f"{region}-{shard}-{replica}"] = (region, 4, 32)


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def config():
    c = json.loads(Path("terraform.tfvars.json").read_text())
    require(set(c) == {"cloud_id", "folder_id", "key_file", "admin_ip", "prefix"}
            and all(isinstance(v, str) and v for v in c.values()), "invalid tfvars")
    require(re.fullmatch(r"ora-[a-z0-9]{8}", c["prefix"]), "invalid run prefix")
    require(Path(c["key_file"]).is_absolute(), "expected absolute key_file")
    ipaddress.IPv4Address(c["admin_ip"])
    return c


def session(c):
    key = json.loads(Path(c["key_file"]).read_text())
    url = "https://iam.api.cloud.yandex.net/iam/v1/tokens"
    now = int(time.time())
    signed = jwt.encode({"iss": key["service_account_id"], "aud": url,
                         "iat": now, "exp": now + 360}, key["private_key"],
                        algorithm="PS256", headers={"kid": key["id"]})
    response = requests.post(url, json={"jwt": signed}, timeout=20)
    response.raise_for_status()
    api = requests.Session()
    api.headers["Authorization"] = "Bearer " + response.json()["iamToken"]
    folder = api.get("https://resource-manager.api.cloud.yandex.net/resource-manager/v1/folders/"
                     + c["folder_id"], timeout=20)
    folder.raise_for_status()
    f = folder.json()
    require(f["id"] == c["folder_id"] and f["cloudId"] == c["cloud_id"]
            and f["status"] == "ACTIVE", "wrong cloud or inactive folder")
    return api


def items(api, endpoint, kind, **params):
    url = f"https://{endpoint}.api.cloud.yandex.net/{endpoint}/v1/{kind}"
    params["pageSize"] = 100
    while True:
        response = api.get(url, params=params, timeout=20)
        response.raise_for_status()
        page = response.json()
        # YC omits empty repeated fields, including instances after destroy.
        require(kind in page or not page or set(page) == {"nextPageToken"}, f"unexpected {kind} response")
        yield from page.get(kind, [])
        if not page.get("nextPageToken"):
            return
        params["pageToken"] = page["nextPageToken"]


def verify(api, c):
    found = []
    for service, kinds in [("compute", ("instances", "disks")),
                           ("vpc", ("networks", "subnets", "securityGroups"))]:
        for kind in kinds:
            for item in items(api, service, kind, folderId=c["folder_id"]):
                if item.get("name", "").startswith(c["prefix"]):
                    found.append(f"{kind}: {item['name']} ({item['id']})")
    require(not found, "prefix in use:\n" + "\n".join(found))
    print(c["prefix"], "no matching resources")


def preflight(api, c):
    verify(api, c)
    needed = {"compute.instances.count": len(NODES), "compute.disks.count": len(NODES),
              "vpc.networks.count": 1, "vpc.subnets.count": 2,
              "vpc.securityGroups.count": 1, "vpc.externalAddresses.count": 1}
    for region, zone in ZONES.items():
        sizes = [(cpu, ram) for r, cpu, ram in NODES.values() if r == region]
        needed[f"compute.instanceCores.count.{zone}"] = sum(cpu for cpu, _ in sizes)
        needed[f"compute.instanceMemory.size.{zone}"] = sum(ram for _, ram in sizes) << 30
        needed[f"compute.ssdDisks.size.{zone}"] = len(sizes) * 24 << 30

    free = {}
    for service in ("compute", "vpc"):
        params = {"resource.id": c["cloud_id"], "resource.type": "resource-manager.cloud"}
        for q in items(api, "quota-manager", "quotaLimits", service=service, **params):
            if q["quotaId"] in needed:
                free[q["quotaId"]] = int(q["limit"]) - int(q["usage"])
    for name, amount in needed.items():
        print(name, "need", amount, "available", free.get(name, "unknown"))
    require(all(free.get(k, -1) >= n for k, n in needed.items()), "insufficient or missing quota")


def guard(c, plan):
    require(plan["applyable"] and plan["complete"] and not plan["errored"], "incomplete plan")
    require({k: v["value"] for k, v in plan["variables"].items()} == c, "plan differs from tfvars")
    data = {x["address"]: x["values"] for x in plan["prior_state"]["values"]["root_module"]["resources"]}
    f = data["data.yandex_resourcemanager_folder.target"]
    require(f["id"] == c["folder_id"] and f["cloud_id"] == c["cloud_id"]
            and f["status"].lower() == "active", "wrong plan folder")
    image = data["data.yandex_compute_image.ubuntu"]["id"]
    prefix = c["prefix"]
    changes = plan["resource_changes"]
    resources = {}
    for x in changes:
        change = x["change"]
        require(change["actions"] == ["create"] and change["after"]["folder_id"] == c["folder_id"],
                f"unexpected action or folder: {x['address']}")
        resources[x["address"]] = change["after"]
    require(len(changes) == len(resources) == 83, "expected 83 distinct creates")
    require(resources["yandex_vpc_network.run"]["name"] == prefix, "wrong network")
    for r, zone in ZONES.items():
        subnet = resources[f'yandex_vpc_subnet.run["{r}"]']
        require(subnet["name"] == f"{prefix}-{r}" and subnet["zone"] == zone
                and subnet["v4_cidr_blocks"] == [CIDRS[r]], "wrong subnet")

    sg = resources["yandex_vpc_security_group.run"]
    require(sg["name"] == prefix, "wrong security group")
    internal = ("ANY", -1, sorted(CIDRS.values()))
    ssh = ("TCP", 22, [c["admin_ip"] + "/32"])
    for direction, expected in [("ingress", [internal, ssh]), ("egress", [internal])]:
        rules = sg[direction]
        require(all(not r["v6_cidr_blocks"] and not r["security_group_id"] and not r["predefined_target"]
                    and r["from_port"] == r["to_port"] == -1 for r in rules)
                and sorted((r["protocol"], r["port"], sorted(r["v4_cidr_blocks"])) for r in rules) == expected,
                f"unexpected {direction}")

    # Subnet and security group IDs are unknown until creation; check their references.
    configs = {x["address"]: x["expressions"] for x in plan["configuration"]["root_module"]["resources"]}
    nic, = configs["yandex_compute_instance.node"]["network_interface"]
    require("yandex_vpc_security_group.run.id" in nic["security_group_ids"]["references"]
            and "yandex_vpc_subnet.run" in nic["subnet_id"]["references"], "wrong NIC references")
    key = Path("id_ed25519.pub").read_text().strip()
    require(key.startswith("ssh-ed25519 ") and len(key.splitlines()) == 1, "invalid SSH key")
    for node, (r, cpu, ram) in NODES.items():
        vm = resources[f'yandex_compute_instance.node["{node}"]']
        size, = vm["resources"]
        policy, = vm["scheduling_policy"]
        disk, = vm["boot_disk"]
        boot, = disk["initialize_params"]
        interface, = vm["network_interface"]
        name = f"{prefix}-{node}"
        require(vm["name"] == name and vm["zone"] == ZONES[r] and vm["platform_id"] == "standard-v2"
                and policy["preemptible"] is True and not size["gpus"]
                and (size["cores"], size["memory"], size["core_fraction"]) == (cpu, ram, 100)
                and disk["auto_delete"] is True and not vm["secondary_disk"]
                and boot["name"] == name + "-boot" and boot["image_id"] == image
                and boot["size"] == 24 and boot["type"] == "network-ssd"
                and interface["nat"] is (node == "load-a") and not vm["service_account_id"]
                and vm["metadata"]["ssh-keys"] == "ubuntu:" + key, f"unexpected settings: {node}")
    print(prefix, "83 creates, 79 preemptible VMs, NAT only on load-a")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("preflight", "guard", "verify"))
    command = parser.parse_args().command
    c = config()
    if command == "guard":
        guard(c, json.loads(subprocess.check_output(["terraform", "show", "-json", "run.plan"])))
    else:
        with session(c) as api:
            if command == "preflight":
                preflight(api, c)
            else:
                verify(api, c)


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, ValueError, TypeError, jwt.PyJWTError, subprocess.CalledProcessError) as exc:
        raise SystemExit(f"cloud check failed: {exc}") from None
