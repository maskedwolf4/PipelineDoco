output "address" {
  description = "Of the web app. Also for the repository variable BASE_URL, but only after the service exists."
  value       = google_cloud_run_v2_service.main.uri
}

output "github_variables" {
  description = "For the repository variables on GitHub. DEPLOY_ENABLED belongs there too: the environment is read too late for it."
  value = {
    GCP_PROJECT_ID                 = var.project_id
    GCP_REGION                     = var.region
    GCP_REGISTRY                   = local.registry
    GCP_DEPLOY_ACCOUNT             = google_service_account.deploy.email
    GCP_WORKLOAD_IDENTITY_PROVIDER = google_iam_workload_identity_pool_provider.github.name
  }
}
