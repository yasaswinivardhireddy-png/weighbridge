terraform {
  required_version = ">= 1.9"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
  }
}

provider "google" {
  project = var.project
  region  = var.region
}

variable "project" {
  description = "Google Cloud project that holds the platform."
  type        = string
}

variable "region" {
  description = "Region for every regional resource. Data stays here."
  type        = string
  default     = "us-central1"
}

variable "analyst_group" {
  description = "Google group of the analysts, who query BigQuery through the gateway."
  type        = string
}

variable "steward_group" {
  description = "Google group that may see restricted columns in the clear."
  type        = string
}

variable "airflow_image" {
  description = "Cloud Composer 3 image."
  type        = string
  default     = "composer-3-airflow-3.1"
}

locals {
  labels = { app = "weighbridge" }
  apis = [
    "artifactregistry", "biglake", "bigquery", "bigquerydatapolicy", "composer", "container", "datacatalog", "dataproc",
    "managedkafka", "sqladmin", "servicenetworking",
  ]
}

resource "google_project_service" "api" {
  for_each           = toset(local.apis)
  service            = "${each.value}.googleapis.com"
  disable_on_destroy = false
}
