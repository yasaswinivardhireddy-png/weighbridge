# Checks the promises this configuration makes, without a Google Cloud project. Run with: terraform test

mock_provider "google" {
  mock_resource "google_data_catalog_policy_tag" {
    defaults = { name = "projects/p/locations/us-central1/taxonomies/1/policyTags/2" }
  }
  mock_resource "google_compute_network" {
    defaults = { id = "projects/p/global/networks/weighbridge" }
  }
  mock_resource "google_compute_subnetwork" {
    defaults = { id = "projects/p/regions/us-central1/subnetworks/weighbridge" }
  }
  mock_resource "google_service_account" {
    defaults = {
      name   = "projects/p/serviceAccounts/sa@p.iam.gserviceaccount.com"
      email  = "sa@p.iam.gserviceaccount.com"
      member = "serviceAccount:sa@p.iam.gserviceaccount.com"
    }
  }
}

variables {
  project       = "retail-analytics-1"
  analyst_group = "analysts@example.com"
  steward_group = "stewards@example.com"
}

run "sales_table_is_cheap_to_query" {
  command = apply

  assert {
    condition     = google_bigquery_table.sales.require_partition_filter
    error_message = "A query without a partition filter would read three years of sales."
  }
  assert {
    condition     = google_bigquery_table.sales.time_partitioning[0].field == "sale_date" && google_bigquery_table.sales.clustering[0] == "store_id"
    error_message = "The layout differs from what the advisor recommends."
  }
}

run "restricted_columns_stay_restricted" {
  command = apply

  assert {
    condition = alltrue([
      for column in jsondecode(google_bigquery_table.sales.schema) :
      try(length(column.policyTags.names) == 1, false) if strcontains(column.name, "email")
    ])
    error_message = "Every email column needs a policy tag."
  }
  assert {
    condition     = !anytrue([for member in google_bigquery_dataset_iam_member.retail : strcontains(member.member, var.analyst_group)])
    error_message = "Analysts must go through the gateway."
  }
  assert {
    condition = !anytrue([
      for member in google_data_catalog_policy_tag_iam_member.reader : strcontains(member.member, var.analyst_group)
    ])
    error_message = "Analysts must not read restricted columns in the clear."
  }
}

run "nothing_is_public" {
  command = apply

  assert {
    condition = alltrue([
      for bucket in [google_storage_bucket.lake, google_storage_bucket.code] :
      bucket.public_access_prevention == "enforced" && bucket.uniform_bucket_level_access
    ])
    error_message = "Buckets must not be public."
  }
  assert {
    condition     = !google_sql_database_instance.budgets.settings[0].ip_configuration[0].ipv4_enabled
    error_message = "The database must not have a public address."
  }
}

run "workloads_have_no_broad_roles" {
  command = apply

  assert {
    condition = !anytrue([
      for grant in google_project_iam_member.workload : contains(["roles/owner", "roles/editor", "roles/bigquery.admin"], grant.role)
    ])
    error_message = "Service accounts get narrow roles only."
  }
}
