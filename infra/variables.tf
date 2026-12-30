variable "project_id" {
  description = "An existing project with billing, only for this."
  type        = string
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "billing_account" {
  description = "The ID of the billing account, such as 012345-6789AB-CDEF01."
  type        = string
}

variable "alert_email" {
  description = "Gets the budget and error alerts."
  type        = string
}

variable "monthly_budget_usd" {
  description = "Alerts at half of it, and when the forecast is above it. It stops nothing."
  type        = number
  default     = 20
}

variable "currency_per_usd" {
  description = "What one dollar costs in the currency of the billing account, roughly. 1 when that is USD."
  type        = number
  default     = 1
}

variable "supabase_url" {
  description = "The project whose logins are accepted. Without it the API does not start on a public address."
  type        = string

  validation {
    condition     = startswith(var.supabase_url, "https://")
    error_message = "Use the https:// address of the Supabase project."
  }
}

variable "settings" {
  description = "Settings of the API and the worker from .env.example that are not secret, such as LLM_PRIMARY_MODEL, its prices and QDRANT_URL."
  type        = map(string)
  default     = {}

  validation {
    condition     = !anytrue([for name in keys(var.settings) : can(regex("KEY|TOKEN|SECRET|PASSWORD|POSTGRES", name))])
    error_message = "A secret does not belong here: it would be stored in the state. Set its value in Secret Manager."
  }
}

variable "langfuse" {
  description = "Give the worker the Langfuse keys. Their secrets need a value first, or it does not start."
  type        = bool
  default     = false
}

variable "min_instances" {
  description = "0: it stops without visitors, and the next one waits for the start. 1: always on, and paid for all the time."
  type        = number
  default     = 0

  validation {
    condition     = contains([0, 1], var.min_instances)
    error_message = "0 or 1: there is never more than one instance."
  }
}

variable "github_repository" {
  description = "The repository whose production environment may deploy, as <owner>/<name>, written exactly as on GitHub."
  type        = string

  validation {
    condition     = can(regex("^[A-Za-z0-9-]+/[A-Za-z0-9._-]+$", var.github_repository))
    error_message = "Only one repository may deploy: use <owner>/<name>."
  }
}
