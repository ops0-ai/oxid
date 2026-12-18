# Live GCP check of real registry modules (project ops0-470113, europe-west3). Cheap resources
# only: a VPC network with two subnets and a firewall rule, and a storage bucket. Every name
# starts with var.run_id; the bucket is labelled oxid-run = var.run_id (networks take no labels).
terraform {
  required_providers {
    google      = { source = "hashicorp/google", version = "6.50.0" }
    google-beta = { source = "hashicorp/google-beta", version = "8.12.0" }
  }
}

variable "run_id" {
  type = string
  validation {
    condition     = can(regex("^oxid-live-[a-z0-9]{6,12}$", var.run_id))
    error_message = "run_id must look like oxid-live-<6 to 12 lowercase letters or digits>."
  }
}

variable "project" {
  type    = string
  default = "ops0-470113"
}

provider "google" {
  project = var.project
  region  = "europe-west3"
}

provider "google-beta" {
  project = var.project
  region  = "europe-west3"
}

module "network" {
  source  = "terraform-google-modules/network/google"
  version = "18.4.0"

  project_id   = var.project
  network_name = "${var.run_id}-net"

  subnets = [
    {
      subnet_name   = "${var.run_id}-a"
      subnet_ip     = "10.98.1.0/24"
      subnet_region = "europe-west3"
    },
    {
      subnet_name           = "${var.run_id}-b"
      subnet_ip             = "10.98.2.0/24"
      subnet_region         = "europe-west3"
      subnet_private_access = "true"
    },
  ]

  ingress_rules = [{
    name          = "${var.run_id}-allow-ssh"
    source_ranges = ["10.98.0.0/16"]
    allow         = [{ protocol = "tcp", ports = ["22"] }]
  }]
}

module "bucket" {
  source  = "terraform-google-modules/cloud-storage/google//modules/simple_bucket"
  version = "12.4.1"

  project_id    = var.project
  name          = "${var.run_id}-bucket"
  location      = "EU"
  force_destroy = true
  versioning    = true
  labels        = { oxid-run = var.run_id }
}

output "network" { value = module.network.network_self_link }
output "subnets" { value = module.network.subnets_names }
output "bucket" { value = module.bucket.name }
