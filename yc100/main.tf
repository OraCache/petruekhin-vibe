locals {
  zones = { a = "ru-central1-a", b = "ru-central1-d" }
  cidrs = { a = "10.82.10.0/24", b = "10.82.11.0/24" }
  nodes = merge({
    for t in setproduct(keys(local.zones), range(8), range(1, 4)) :
    join("-", t) => { region = t[0], cores = 4, ram = 32 }
    }, {
    for t in setproduct(keys(local.zones), ["gw", "load"], range(1, 11)) :
    "${t[1]}${t[2] == 1 ? "" : tostring(t[2])}-${t[0]}" => { region = t[0], cores = 2, ram = 8 }
    if t[1] == "gw" || t[2] <= 5
    }, {
    cp = { region = "a", cores = 2, ram = 8 }
  })
}

resource "yandex_vpc_network" "run" {
  folder_id = data.yandex_resourcemanager_folder.target.id
  name      = var.prefix
}

resource "yandex_vpc_subnet" "run" {
  for_each       = local.zones
  folder_id      = data.yandex_resourcemanager_folder.target.id
  name           = "${var.prefix}-${each.key}"
  zone           = each.value
  network_id     = yandex_vpc_network.run.id
  v4_cidr_blocks = [local.cidrs[each.key]]
}

resource "yandex_vpc_security_group" "run" {
  folder_id  = data.yandex_resourcemanager_folder.target.id
  name       = var.prefix
  network_id = yandex_vpc_network.run.id
  ingress {
    protocol       = "ANY"
    v4_cidr_blocks = values(local.cidrs)
  }
  ingress {
    protocol       = "TCP"
    port           = 22
    v4_cidr_blocks = ["${var.admin_ip}/32"]
  }
  egress {
    protocol       = "ANY"
    v4_cidr_blocks = values(local.cidrs)
  }
}

resource "yandex_compute_instance" "node" {
  timeouts {
    create = "10m"
  }
  for_each    = local.nodes
  folder_id   = data.yandex_resourcemanager_folder.target.id
  name        = "${var.prefix}-${each.key}"
  labels      = { experiment = var.prefix }
  zone        = local.zones[each.value.region]
  platform_id = "standard-v2"
  resources {
    cores         = each.value.cores
    memory        = each.value.ram
    core_fraction = 100
  }
  scheduling_policy {
    preemptible = true
  }
  boot_disk {
    auto_delete = true
    initialize_params {
      name     = "${var.prefix}-${each.key}-boot"
      image_id = data.yandex_compute_image.ubuntu.id
      type     = "network-ssd"
      size     = 24
    }
  }
  network_interface {
    subnet_id          = yandex_vpc_subnet.run[each.value.region].id
    security_group_ids = [yandex_vpc_security_group.run.id]
    nat                = each.key == "load-a"
  }
  metadata = {
    ssh-keys  = "ubuntu:${trimspace(file("id_ed25519.pub"))}"
    user-data = "#cloud-config\nruncmd:\n  - 'cat /etc/ssh/ssh_host_ed25519_key.pub > /dev/ttyS0'\n"
  }
}

output "nodes" {
  value = { for k, v in yandex_compute_instance.node : k => {
    id         = v.id
    private_ip = v.network_interface[0].ip_address
    public_ip  = v.network_interface[0].nat_ip_address
  } }
}
