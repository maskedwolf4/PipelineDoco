locals {
  registry = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"

  settings = merge(
    { LLM_MODE = "mock" }, # live costs money, so it has to be set on purpose
    var.settings,
    { SUPABASE_URL = var.supabase_url, REDIS_URL = "redis://127.0.0.1:6379/0" },
  )

  # All share one network, as on the laptop. From outside only the port of `web` can be reached.
  # A probe may come from outside the container, so what has one listens on 0.0.0.0.
  # With CPU between the requests, less than 1 CPU for a container is not allowed.
  containers = [
    {
      name        = "web"
      image       = "${local.registry}/web:live"
      memory      = "512Mi"
      command     = null
      args        = null
      port        = 3000
      probe       = null # Cloud Run waits for the port by itself
      after       = ["api"]
      environment = { API_URL = "http://127.0.0.1:8000" }
      secrets     = []
    },
    {
      name    = "api"
      image   = "${local.registry}/app:live"
      memory  = "1Gi"
      command = ["doco", "serve", "--host", "0.0.0.0"]
      args    = null
      port    = null
      # Only the port: /api/health is 503 without Postgres, and a new instance would not repair that.
      probe       = { port = 8000, period = 5, failures = 48 }
      after       = ["redis"]
      environment = local.settings
      secrets     = ["POSTGRES_URL"]
    },
    {
      name  = "worker"
      image = "${local.registry}/app:live"
      # Files count as memory here: about 30 MB for each visitor's copy of the data, kept for a day.
      memory      = "4Gi"
      command     = ["doco", "worker"]
      args        = null
      port        = null
      probe       = null
      after       = ["redis"]
      environment = local.settings
      secrets = concat(
        ["POSTGRES_URL", "GROQ_API_KEY", "QDRANT_API_KEY"],
        var.langfuse ? ["LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY"] : [],
      )
    },
    {
      # Not saved: if it restarts empty, the worker connects again and sends the unfinished jobs again.
      name        = "redis"
      image       = "docker.io/library/redis@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe" # 7-alpine
      memory      = "512Mi"
      command     = null
      args        = ["redis-server", "--save", "", "--appendonly", "no", "--protected-mode", "no", "--maxmemory", "48mb", "--maxmemory-policy", "noeviction"]
      port        = null
      probe       = { port = 6379, period = 1, failures = 30 }
      after       = []
      environment = {}
      secrets     = []
    },
  ]
}

resource "google_artifact_registry_repository" "images" {
  repository_id = local.name
  location      = var.region
  format        = "DOCKER"

  # What is kept wins over what is deleted.
  cleanup_policies {
    id     = "keep-the-last-three"
    action = "KEEP"
    most_recent_versions {
      keep_count = 3
    }
  }
  cleanup_policies {
    id     = "delete-the-others"
    action = "DELETE"
    condition {
      tag_state = "ANY"
    }
  }

  depends_on = [google_project_service.api]
}

resource "google_cloud_run_v2_service" "main" {
  name                = local.name
  location            = var.region
  deletion_protection = false # `terraform destroy` after the demo leaves nothing that costs money

  template {
    service_account       = google_service_account.service.email
    execution_environment = "EXECUTION_ENVIRONMENT_GEN2"
    timeout               = "900s" # the live events of a repair

    # Never more: Redis, the clean template and the visitors' copies live inside the instance.
    scaling {
      min_instance_count = var.min_instances
      max_instance_count = 1
    }

    dynamic "containers" {
      for_each = local.containers
      content {
        name       = containers.value.name
        image      = containers.value.image
        command    = containers.value.command
        args       = containers.value.args
        depends_on = containers.value.after

        resources {
          cpu_idle = false # the worker goes on when no request is open
          limits   = { cpu = "1", memory = containers.value.memory }
        }

        dynamic "ports" {
          for_each = containers.value.port == null ? [] : [containers.value.port]
          content {
            container_port = ports.value
          }
        }

        dynamic "startup_probe" {
          for_each = containers.value.probe == null ? [] : [containers.value.probe]
          content {
            period_seconds    = startup_probe.value.period
            failure_threshold = startup_probe.value.failures
            timeout_seconds   = 1
            tcp_socket {
              port = startup_probe.value.port
            }
          }
        }

        dynamic "env" {
          for_each = containers.value.environment
          content {
            name  = env.key
            value = env.value
          }
        }

        dynamic "env" {
          for_each = containers.value.secrets
          content {
            name = env.value
            value_source {
              secret_key_ref {
                secret  = google_secret_manager_secret.setting[env.value].secret_id
                version = "latest"
              }
            }
          }
        }
      }
    }
  }

  lifecycle {
    # deploy.yml puts newer images there. The order is the one of local.containers.
    ignore_changes = [
      template[0].containers[0].image,
      template[0].containers[1].image,
      template[0].containers[2].image,
    ]
  }

  depends_on = [google_project_service.api, google_secret_manager_secret_iam_member.service]
}

# Everybody may call it: the API checks the logins itself.
resource "google_cloud_run_v2_service_iam_member" "public" {
  name     = google_cloud_run_v2_service.main.name
  location = var.region
  role     = "roles/run.invoker"
  member   = "allUsers"
}
