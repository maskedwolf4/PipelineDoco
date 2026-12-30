terraform {
  required_version = ">= 1.10"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
  }
  # shortcut: the state is a local file (ignored by git), add a GCS backend when a second person deploys
}

provider "google" {
  project = var.project_id
  region  = var.region
  # The budget API refuses the login of a person without a project that the calls count for.
  billing_project       = var.project_id
  user_project_override = true
}

locals {
  name = "pipelinedoco"
}

resource "google_project_service" "api" {
  for_each = toset([
    "artifactregistry", "billingbudgets", "cloudbilling", "cloudresourcemanager", "iam", "iamcredentials",
    "logging", "monitoring", "run", "secretmanager", "sts",
  ])
  service            = "${each.key}.googleapis.com"
  disable_on_destroy = false # something else in the project may use it
}

data "google_project" "main" {
  depends_on = [google_project_service.api]
}

data "google_billing_account" "main" {
  billing_account = var.billing_account
  lookup_projects = false
  depends_on      = [google_project_service.api]
}

# Apply this one first, alone: -target=google_billing_budget.monthly
resource "google_billing_budget" "monthly" {
  billing_account = var.billing_account
  display_name    = "${local.name}-monthly"

  budget_filter {
    projects = ["projects/${data.google_project.main.number}"]
    # Otherwise the free trial hides all costs until it is used up.
    credit_types_treatment = "EXCLUDE_ALL_CREDITS"
  }

  # Google accepts only the currency of the billing account.
  amount {
    specified_amount {
      currency_code = data.google_billing_account.main.currency_code
      units         = tostring(ceil(var.monthly_budget_usd * var.currency_per_usd))
    }
  }

  threshold_rules {
    threshold_percent = 0.5
    spend_basis       = "CURRENT_SPEND"
  }
  threshold_rules {
    threshold_percent = 1.0
    spend_basis       = "FORECASTED_SPEND"
  }

  all_updates_rule {
    monitoring_notification_channels = [google_monitoring_notification_channel.email.id]
  }

  lifecycle {
    precondition {
      condition     = (data.google_billing_account.main.currency_code == "USD") == (var.currency_per_usd == 1)
      error_message = "The billing account uses ${data.google_billing_account.main.currency_code}. Set currency_per_usd to what one dollar costs in it (1 for USD)."
    }
  }
}
