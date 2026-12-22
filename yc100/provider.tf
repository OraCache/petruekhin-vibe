terraform {
  required_version = ">= 1.13.5"
  required_providers {
    yandex = {
      source  = "yandex-cloud/yandex"
      version = "0.268.0"
    }
  }
}

variable "cloud_id" { type = string }
variable "folder_id" { type = string }

variable "key_file" {
  type = string
  validation {
    condition     = startswith(var.key_file, "/") && fileexists(var.key_file)
    error_message = "Use an absolute path to the service account key file."
  }
}

variable "admin_ip" {
  type = string
  validation {
    condition     = try(cidrhost("${var.admin_ip}/32", 0) == var.admin_ip && can(cidrnetmask("${var.admin_ip}/32")), false)
    error_message = "Use a plain IPv4 address."
  }
}

variable "prefix" {
  type = string
  validation {
    condition     = can(regex("^ora-[a-z0-9]{8}$", var.prefix))
    error_message = "Use ora- followed by eight lowercase letters or digits unique to this run."
  }
}

provider "yandex" {
  cloud_id                 = var.cloud_id
  folder_id                = var.folder_id
  service_account_key_file = var.key_file
}

data "yandex_resourcemanager_folder" "target" {
  folder_id = var.folder_id
  lifecycle {
    postcondition {
      condition     = self.id == var.folder_id && self.cloud_id == var.cloud_id && lower(self.status) == "active"
      error_message = "The specified folder is not active in the requested cloud."
    }
  }
}

data "yandex_compute_image" "ubuntu" {
  family = "ubuntu-2404-lts"
}
