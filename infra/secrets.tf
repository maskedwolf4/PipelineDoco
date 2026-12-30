# Created empty. The owner sets each value outside Terraform, so none is in the code or the state.
resource "google_secret_manager_secret" "setting" {
  for_each  = toset(flatten(local.containers[*].secrets))
  secret_id = "${local.name}-${each.key}"

  replication {
    auto {}
  }

  depends_on = [google_project_service.api]
}

# --- The account of the service. It may read these secrets, and has no other role.

resource "google_service_account" "service" {
  account_id   = "${local.name}-service"
  display_name = "PipelineDoco, the running service"
  depends_on   = [google_project_service.api]
}

resource "google_secret_manager_secret_iam_member" "service" {
  for_each  = google_secret_manager_secret.setting
  secret_id = each.value.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.service.email}"
}

# --- deploy.yml signs in with a token of GitHub, so no key is stored there

# Google keeps the names of a deleted pool and provider for 30 days. To apply again after a
# `terraform destroy`, undelete both with gcloud and import them.
resource "google_iam_workload_identity_pool" "github" {
  workload_identity_pool_id = "${local.name}-github"
  depends_on                = [google_project_service.api]
}

resource "google_iam_workload_identity_pool_provider" "github" {
  workload_identity_pool_id          = google_iam_workload_identity_pool.github.workload_identity_pool_id
  workload_identity_pool_provider_id = "github"
  attribute_mapping = {
    "google.subject"       = "assertion.sub"
    "attribute.repository" = "assertion.repository"
  }
  attribute_condition = "assertion.repository == '${var.github_repository}' && assertion.environment == 'production' && assertion.ref == 'refs/heads/main'"

  oidc {
    issuer_uri = "https://token.actions.githubusercontent.com"
  }
}

resource "google_service_account" "deploy" {
  account_id   = "${local.name}-deploy"
  display_name = "PipelineDoco, deploy.yml on GitHub"
  depends_on   = [google_project_service.api]
}

resource "google_service_account_iam_member" "github" {
  service_account_id = google_service_account.deploy.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "principalSet://iam.googleapis.com/${google_iam_workload_identity_pool.github.name}/attribute.repository/${var.github_repository}"
}

# --- It can push images and give the service a new one. It cannot read a secret or delete anything.

resource "google_artifact_registry_repository_iam_member" "deploy" {
  repository = google_artifact_registry_repository.images.name
  location   = var.region
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.deploy.email}"
}

# roles/run.developer could also delete the service and open a shell in it.
resource "google_project_iam_custom_role" "deploy" {
  role_id = "${local.name}Deploy"
  title   = "PipelineDoco deploy"
  permissions = [
    "run.configurations.get", "run.operations.get", "run.revisions.get", "run.revisions.list",
    "run.routes.get", "run.services.get", "run.services.update",
  ]
  depends_on = [google_project_service.api]
}

resource "google_cloud_run_v2_service_iam_member" "deploy" {
  name     = google_cloud_run_v2_service.main.name
  location = var.region
  role     = google_project_iam_custom_role.deploy.id
  member   = "serviceAccount:${google_service_account.deploy.email}"
}

# Cloud Run asks for this before it starts a new version as that account.
resource "google_service_account_iam_member" "deploy_as_service" {
  service_account_id = google_service_account.service.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.deploy.email}"
}
