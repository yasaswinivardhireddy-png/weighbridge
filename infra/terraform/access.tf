# Who may read what. Restricted columns are protected by BigQuery itself, so the rule holds outside the gateway too.

resource "google_data_catalog_taxonomy" "sensitive" {
  region                 = var.region
  display_name           = "weighbridge-sensitive"
  description            = "Columns that need a grant."
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]
  depends_on             = [google_project_service.api]
}

resource "google_data_catalog_policy_tag" "restricted" {
  for_each = {
    email = "Email addresses"
    name  = "Names of people"
  }
  taxonomy     = google_data_catalog_taxonomy.sensitive.id
  display_name = "pii.${each.key}"
  description  = each.value
}

# Analysts who query a restricted column directly see a hash. Stewards see the value.
resource "google_bigquery_datapolicy_data_policy" "masked" {
  for_each         = google_data_catalog_policy_tag.restricted
  location         = var.region
  data_policy_id   = "mask_${each.key}"
  policy_tag       = each.value.name
  data_policy_type = "DATA_MASKING_POLICY"

  data_masking_policy {
    predefined_expression = "SHA256"
  }
}

resource "google_bigquery_datapolicy_data_policy_iam_member" "masked_reader" {
  for_each       = google_bigquery_datapolicy_data_policy.masked
  location       = each.value.location
  data_policy_id = each.value.data_policy_id
  role           = "roles/bigquerydatapolicy.maskedReader"
  member         = "group:${var.analyst_group}"
}

resource "google_data_catalog_policy_tag_iam_member" "reader" {
  for_each = {
    for pair in setproduct(keys(google_data_catalog_policy_tag.restricted), ["steward", "gateway", "pipelines"]) :
    "${pair[0]}-${pair[1]}" => { tag = pair[0], who = pair[1] }
  }
  policy_tag = google_data_catalog_policy_tag.restricted[each.value.tag].name
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member = {
    steward   = "group:${var.steward_group}"
    gateway   = google_service_account.workload["gateway"].member
    pipelines = google_service_account.workload["pipelines"].member
  }[each.value.who]
}

# One identity per workload, with only the roles that its job needs.
resource "google_service_account" "workload" {
  for_each = {
    gateway   = "Runs the queries that the gateway lets through"
    pipelines = "Runs Spark batches"
    composer  = "Runs Airflow"
  }
  account_id   = each.key
  display_name = each.value
}

locals {
  project_roles = {
    gateway   = ["roles/bigquery.jobUser", "roles/bigquery.metadataViewer", "roles/cloudsql.client", "roles/managedkafka.client"]
    pipelines = ["roles/dataproc.worker", "roles/biglake.editor", "roles/managedkafka.client", "roles/serviceusage.serviceUsageConsumer"]
    composer  = ["roles/composer.worker", "roles/dataproc.editor", "roles/bigquery.jobUser", "roles/biglake.viewer"]
  }
  project_role_members = merge([
    for name, roles in local.project_roles : { for role in roles : "${name}-${role}" => { name = name, role = role } }
  ]...)
}

resource "google_project_iam_member" "workload" {
  for_each = local.project_role_members
  project  = var.project
  role     = each.value.role
  member   = google_service_account.workload[each.value.name].member
}

resource "google_service_account_iam_member" "composer_starts_pipelines" {
  service_account_id = google_service_account.workload["pipelines"].name
  role               = "roles/iam.serviceAccountUser"
  member             = google_service_account.workload["composer"].member
}

# Analysts have no role on this dataset. The gateway is the way in.
resource "google_bigquery_dataset_iam_member" "retail" {
  for_each   = { gateway = "roles/bigquery.dataViewer", composer = "roles/bigquery.dataEditor" }
  dataset_id = google_bigquery_dataset.retail.dataset_id
  role       = each.value
  member     = google_service_account.workload[each.key].member
}

resource "google_storage_bucket_iam_member" "code" {
  for_each = { pipelines = "roles/storage.objectViewer", composer = "roles/storage.objectViewer" }
  bucket   = google_storage_bucket.code.name
  role     = each.value
  member   = google_service_account.workload[each.key].member
}
