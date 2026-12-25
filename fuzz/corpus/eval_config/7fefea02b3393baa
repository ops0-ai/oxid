terraform {
  required_providers {
    google      = { source = "hashicorp/google", version = "6.50.0" }
    google-beta = { source = "hashicorp/google-beta", version = "8.12.0" }
  }
}

# Offline: a fake token; planning creates calls no API.
provider "google" {
  project      = "oxid-compat-project"
  region       = "europe-west3"
  access_token = "oxid-compat-fake-token"
}

module "network" {
  source  = "terraform-google-modules/network/google"
  version = "18.4.0"

  project_id   = "oxid-compat-project"
  network_name = "oxid-compat"
  routing_mode = "GLOBAL"

  subnets = [
    {
      subnet_name   = "subnet-01"
      subnet_ip     = "10.10.10.0/24"
      subnet_region = "europe-west3"
    },
    {
      subnet_name           = "subnet-02"
      subnet_ip             = "10.10.20.0/24"
      subnet_region         = "europe-west3"
      subnet_private_access = "true"
      subnet_flow_logs      = "true"
    },
  ]

  secondary_ranges = {
    subnet-01 = [{ range_name = "pods", ip_cidr_range = "192.168.64.0/24" }]
  }

  routes = [{
    name              = "egress-internet"
    destination_range = "0.0.0.0/0"
    tags              = ["egress-inet"]
    next_hop_internet = "true"
  }]

  ingress_rules = [{
    name          = "allow-ssh"
    source_ranges = ["10.0.0.0/8"]
    allow         = [{ protocol = "tcp", ports = ["22"] }]
  }]
}

output "network_name" { value = module.network.network_name }
output "subnets_ips" { value = module.network.subnets_ips }
