# Plans against a fake Google Cloud, so it needs no account and no network.
mock_provider "google" {
  mock_data "google_billing_account" {
    defaults = { currency_code = "USD" }
  }
  mock_resource "google_service_account" {
    defaults = {
      name  = "projects/example-project/serviceAccounts/fake@example-project.iam.gserviceaccount.com"
      email = "fake@example-project.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id        = "example-project"
  billing_account   = "000000-000000-000000"
  alert_email       = "owner@example.com"
  supabase_url      = "https://project.supabase.co"
  github_repository = "owner/name"
}

run "plan" {
  command = plan

  assert {
    condition     = [for c in google_cloud_run_v2_service.main.template[0].containers : c.name if length(c.ports) > 0] == ["web"]
    error_message = "Only the web app may be reached from the internet."
  }

  assert {
    condition     = toset([for c in google_cloud_run_v2_service.main.template[0].containers : c.name]) == toset(["web", "api", "worker", "redis"])
    error_message = "The list of containers changed."
  }

  assert {
    condition     = google_cloud_run_v2_service.main.template[0].scaling[0].max_instance_count == 1 && google_cloud_run_v2_service.main.template[0].scaling[0].min_instance_count == 0
    error_message = "Redis and the copies of the data live in the one instance, and it stops without visitors."
  }

  assert {
    condition     = alltrue([for c in google_cloud_run_v2_service.main.template[0].containers : c.resources[0].cpu_idle == false])
    error_message = "The worker needs CPU between the requests."
  }

  # What a container waits for needs a startup probe, or Cloud Run refuses the service.
  assert {
    condition = alltrue(flatten([
      for c in google_cloud_run_v2_service.main.template[0].containers : [
        for name in coalesce(c.depends_on, []) : [
          for other in google_cloud_run_v2_service.main.template[0].containers : length(other.startup_probe) == 1 if other.name == name
        ]
      ]
    ]))
    error_message = "A container waits for one without a startup probe."
  }

  assert {
    condition = {
      for c in google_cloud_run_v2_service.main.template[0].containers :
      c.name => join(" ", sort([for e in c.env : e.value_source[0].secret_key_ref[0].secret if length(e.value_source) > 0]))
      } == {
      web    = ""
      api    = "pipelinedoco-POSTGRES_URL"
      worker = "pipelinedoco-GROQ_API_KEY pipelinedoco-POSTGRES_URL pipelinedoco-QDRANT_API_KEY"
      redis  = ""
    }
    error_message = "A container gets a secret that it does not need, or misses one."
  }

  assert {
    condition = alltrue(flatten([
      for c in google_cloud_run_v2_service.main.template[0].containers : [
        for e in c.env : length(e.value_source) > 0 || !can(regex("KEY|TOKEN|SECRET|PASSWORD|POSTGRES", e.name))
      ]
    ]))
    error_message = "A secret is given as a plain setting."
  }

  assert {
    condition     = toset(keys(google_secret_manager_secret.setting)) == toset(["POSTGRES_URL", "GROQ_API_KEY", "QDRANT_API_KEY"])
    error_message = "The list of secrets changed."
  }

  assert {
    condition = (
      keys(google_secret_manager_secret_iam_member.service) == keys(google_secret_manager_secret.setting) &&
      alltrue([for name, m in google_secret_manager_secret_iam_member.service : m.role == "roles/secretmanager.secretAccessor" && m.secret_id == "pipelinedoco-${name}"])
    )
    error_message = "The service may read exactly its own secrets."
  }

  # Every place where Terraform code could store a secret value, or give an account more than one thing.
  assert {
    condition = alltrue([
      for file in fileset(path.module, "*.tf") :
      !can(regex("google_secret_manager_secret_version|secret_data|google_service_account_key|google_project_iam_(member|binding|policy)|google_monitoring_uptime", file("${path.module}/${file}")))
    ])
    error_message = "A secret value, a stored key, a role on the whole project or an uptime check was added."
  }

  assert {
    condition     = length(flatten([for file in fileset(path.module, "*.tf") : regexall("resource \"google_\\w+_iam_\\w+\"", file("${path.module}/${file}"))])) == 7
    error_message = "There is a new access rule, which this test has to check too."
  }

  assert {
    condition     = google_cloud_run_v2_service_iam_member.public.member == "allUsers" && google_cloud_run_v2_service_iam_member.public.role == "roles/run.invoker"
    error_message = "Visitors may only call the service."
  }

  assert {
    condition     = toset(google_project_iam_custom_role.deploy.permissions) == toset(["run.configurations.get", "run.operations.get", "run.revisions.get", "run.revisions.list", "run.routes.get", "run.services.get", "run.services.update"])
    error_message = "The deploy account may only update the service."
  }

  assert {
    condition     = google_iam_workload_identity_pool_provider.github.attribute_condition == "assertion.repository == 'owner/name' && assertion.environment == 'production' && assertion.ref == 'refs/heads/main'"
    error_message = "Only main in the production environment of this repository may deploy."
  }

  assert {
    condition = (
      google_billing_budget.monthly.amount[0].specified_amount[0].units == "20" &&
      { for r in google_billing_budget.monthly.threshold_rules : r.spend_basis => r.threshold_percent } == { CURRENT_SPEND = 0.5, FORECASTED_SPEND = 1 } &&
      google_monitoring_notification_channel.email.labels.email_address == var.alert_email
    )
    error_message = "The budget has to warn the owner."
  }

  assert {
    condition = alltrue([
      for file in concat(flatten([for pattern in ["*", "tests/*", "monitoring/*"] : tolist(fileset(path.module, pattern))]), [".terraform.lock.hcl", "../.github/workflows/deploy.yml", "../.github/workflows/checks.yml"]) :
      # Put together here, so that this file does not find itself.
      !can(regex(join("|", ["(?i)amaz${"on"}", "\\ba${"ws"}", "\\bec${"s"}\\b", "\\bec${"r"}\\b", "far${"gate"}"]), file("${path.module}/${file}")))
    ])
    error_message = "Something of the old cloud is left."
  }
}

run "langfuse" {
  command = plan
  variables { langfuse = true }

  assert {
    condition = {
      for c in google_cloud_run_v2_service.main.template[0].containers :
      c.name => length([for e in c.env : e if length(e.value_source) > 0])
    } == { web = 0, api = 1, worker = 5, redis = 0 }
    error_message = "Only the worker gets the Langfuse keys."
  }
}

run "secret_among_the_settings" {
  command = plan
  variables { settings = { GROQ_API_KEY = "x" } }
  expect_failures = [var.settings]
}

run "deploy_from_anywhere" {
  command = plan
  variables { github_repository = "owner/*" }
  expect_failures = [var.github_repository]
}

# The currency is only read once the APIs are on, so this one is applied, to the fake.
run "budget_in_another_currency" {
  command = apply
  plan_options { target = [google_billing_budget.monthly] }
  override_data {
    target = data.google_billing_account.main
    values = { currency_code = "EUR" }
  }
  expect_failures = [google_billing_budget.monthly]
}

# What the owner applies before the first images exist. It must not need the service.
run "before_the_images" {
  command = apply
  plan_options {
    target = [
      google_artifact_registry_repository_iam_member.deploy,
      google_iam_workload_identity_pool_provider.github,
      google_service_account_iam_member.github,
      google_secret_manager_secret.setting,
    ]
  }

  assert {
    condition     = output.github_variables.GCP_REGISTRY == "us-central1-docker.pkg.dev/example-project/pipelinedoco"
    error_message = "The first run of deploy.yml needs these values."
  }
}
