# Storage: the lake (Iceberg tables in Cloud Storage, registered in BigLake) and the BigQuery warehouse.

resource "google_storage_bucket" "lake" {
  name                        = "${var.project}-lake"
  location                    = var.region
  labels                      = local.labels
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  soft_delete_policy {
    retention_duration_seconds = 604800
  }
}

resource "google_storage_bucket" "code" {
  name                        = "${var.project}-code"
  location                    = var.region
  labels                      = local.labels
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = true
  }
}

# Spark writes through this Iceberg REST catalog, and BigQuery reads the same tables as project.catalog.dataset.table.
resource "google_biglake_iceberg_catalog" "lake" {
  name             = google_storage_bucket.lake.name
  catalog_type     = "CATALOG_TYPE_GCS_BUCKET"
  credential_mode  = "CREDENTIAL_MODE_VENDED_CREDENTIALS"
  primary_location = var.region
  depends_on       = [google_project_service.api]
}

resource "google_storage_bucket_iam_member" "catalog" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_biglake_iceberg_catalog.lake.biglake_service_account}"
}

resource "google_bigquery_dataset" "retail" {
  dataset_id                 = "retail"
  location                   = var.region
  labels                     = local.labels
  delete_contents_on_destroy = false
  max_time_travel_hours      = 168
}

resource "google_bigquery_table" "sales" {
  dataset_id               = google_bigquery_dataset.retail.dataset_id
  table_id                 = "sales"
  description              = "One row per line of a receipt. Published nightly by the retail_sales_daily DAG."
  labels                   = local.labels
  deletion_protection      = true
  require_partition_filter = true
  clustering               = ["store_id"]

  time_partitioning {
    type          = "DAY"
    field         = "sale_date"
    expiration_ms = 1000 * 60 * 60 * 24 * 365 * 3
  }

  schema = jsonencode([
    { name = "event_id", type = "STRING", mode = "REQUIRED" },
    { name = "sale_date", type = "DATE", mode = "REQUIRED" },
    { name = "sale_ts", type = "TIMESTAMP" },
    { name = "store_id", type = "INTEGER" },
    { name = "item_id", type = "INTEGER" },
    { name = "channel", type = "STRING" },
    { name = "quantity", type = "INTEGER" },
    { name = "net_amount", type = "NUMERIC" },
    {
      name       = "loyalty_email", type = "STRING"
      policyTags = { names = [google_data_catalog_policy_tag.restricted["email"].name] }
    },
  ])
}

resource "google_bigquery_table" "dimension" {
  for_each = {
    calendar = [["date", "DATE"], ["fiscal_year", "INTEGER"], ["fiscal_week", "INTEGER"], ["holiday", "STRING"], ["is_holiday", "BOOLEAN"]]
    stores   = [["store_id", "INTEGER"], ["store_name", "STRING"], ["state", "STRING"], ["region", "STRING"]]
    items    = [["item_id", "INTEGER"], ["item_name", "STRING"], ["dept_id", "INTEGER"], ["brand", "STRING"]]
  }
  dataset_id          = google_bigquery_dataset.retail.dataset_id
  table_id            = each.key
  labels              = local.labels
  deletion_protection = true
  schema              = jsonencode([for column in each.value : { name = column[0], type = column[1] }])
}
