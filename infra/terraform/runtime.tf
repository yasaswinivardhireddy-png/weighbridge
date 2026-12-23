# What runs: a private network, Kafka, Airflow, a cluster for the gateway, and its database.
# Spark needs nothing here, because serverless Dataproc batches start and stop on their own.

resource "google_compute_network" "platform" {
  name                    = "weighbridge"
  auto_create_subnetworks = false
}

resource "google_compute_subnetwork" "platform" {
  name                     = "weighbridge-${var.region}"
  region                   = var.region
  network                  = google_compute_network.platform.id
  ip_cidr_range            = "10.10.0.0/20"
  private_ip_google_access = true
}

# Dataproc workers talk to each other on every port, but only within the subnet.
resource "google_compute_firewall" "internal" {
  name          = "weighbridge-internal"
  network       = google_compute_network.platform.name
  source_ranges = [google_compute_subnetwork.platform.ip_cidr_range]

  allow {
    protocol = "tcp"
  }
  allow {
    protocol = "udp"
  }
}

resource "google_managed_kafka_cluster" "events" {
  cluster_id = "events"
  location   = var.region
  labels     = local.labels

  capacity_config {
    vcpu_count   = 3
    memory_bytes = 3 * 4 * pow(1024, 3)
  }
  gcp_config {
    access_config {
      network_configs {
        subnet = google_compute_subnetwork.platform.id
      }
    }
  }
  depends_on = [google_project_service.api]
}

resource "google_managed_kafka_topic" "topic" {
  for_each = {
    pos-sales   = { partitions = 48, days = 7 }
    query-audit = { partitions = 6, days = 7 }
  }
  topic_id           = each.key
  cluster            = google_managed_kafka_cluster.events.cluster_id
  location           = var.region
  partition_count    = each.value.partitions
  replication_factor = 3
  configs = {
    "min.insync.replicas" = "2"
    "retention.ms"        = tostring(each.value.days * 24 * 3600 * 1000)
  }
}

resource "google_composer_environment" "airflow" {
  name   = "weighbridge"
  region = var.region
  labels = local.labels

  config {
    environment_size = "ENVIRONMENT_SIZE_SMALL"
    software_config {
      image_version = var.airflow_image
      env_variables = {
        GCP_REGION  = var.region
        CODE_BUCKET = google_storage_bucket.code.name
        LAKE_BUCKET = google_storage_bucket.lake.name
        SUBNETWORK  = google_compute_subnetwork.platform.id
        GATEWAY_URL = "https://weighbridge.${var.project}.internal"
      }
    }
    node_config {
      service_account = google_service_account.workload["composer"].email
      network         = google_compute_network.platform.id
      subnetwork      = google_compute_subnetwork.platform.id
    }
  }
  depends_on = [google_project_iam_member.workload]
}

resource "google_container_cluster" "platform" {
  name                = "weighbridge"
  location            = var.region
  enable_autopilot    = true
  network             = google_compute_network.platform.id
  subnetwork          = google_compute_subnetwork.platform.id
  deletion_protection = true
  resource_labels     = local.labels

  private_cluster_config {
    enable_private_nodes = true
  }
}

# The gateway's pods act as its service account without any key files.
resource "google_service_account_iam_member" "gateway_pods" {
  service_account_id = google_service_account.workload["gateway"].name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project}.svc.id.goog[weighbridge/gateway]"
  depends_on         = [google_container_cluster.platform]
}

resource "google_compute_global_address" "database" {
  name          = "weighbridge-database"
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = 20
  network       = google_compute_network.platform.id
}

resource "google_service_networking_connection" "database" {
  network                 = google_compute_network.platform.id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.database.name]
}

resource "google_sql_database_instance" "budgets" {
  name                = "weighbridge"
  region              = var.region
  database_version    = "POSTGRES_17"
  deletion_protection = true

  settings {
    tier              = "db-custom-2-7680"
    edition           = "ENTERPRISE"
    availability_type = "REGIONAL"
    user_labels       = local.labels

    ip_configuration {
      ipv4_enabled    = false
      private_network = google_compute_network.platform.id
      ssl_mode        = "ENCRYPTED_ONLY"
    }
    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
    }
    database_flags {
      name  = "cloudsql.iam_authentication"
      value = "on"
    }
  }
  depends_on = [google_service_networking_connection.database]
}
