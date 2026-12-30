resource "google_monitoring_notification_channel" "email" {
  display_name = "${local.name}-alerts"
  type         = "email"
  labels       = { email_address = var.alert_email }
  depends_on   = [google_project_service.api]
}

# No uptime check: its visits would keep the instance awake, which costs money.
resource "google_monitoring_alert_policy" "errors" {
  display_name          = "${local.name}-errors"
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.email.id]

  conditions {
    display_name = "An error in the logs"
    condition_matched_log {
      # Python writes plain text, which has no severity in Cloud Logging.
      filter = <<-EOT
        resource.type="cloud_run_revision"
        resource.labels.service_name="${local.name}"
        (severity>=ERROR OR textPayload=~"(ERROR|CRITICAL)[:/]")
      EOT
    }
  }

  alert_strategy {
    notification_rate_limit {
      period = "3600s"
    }
    auto_close = "86400s"
  }

  documentation {
    content = "A 503 of the API means that Postgres or Redis is down. The logs of the service say which."
  }
}
