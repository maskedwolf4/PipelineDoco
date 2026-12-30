variable "region" {
  type    = string
  default = "us-east-1"
}

variable "alert_email" {
  description = "Gets the budget and error alerts."
  type        = string
}

variable "monthly_budget_usd" {
  description = "Alerts at half of it, and when the forecast is above it. It stops nothing."
  type        = number
  default     = 50
}

variable "certificate_arn" {
  description = "An issued ACM certificate for the domain, in the same region."
  type        = string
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
    error_message = "A secret does not belong here: it would be stored in the state. Set its value in Secrets Manager."
  }
}

variable "langfuse" {
  description = "Give the worker the Langfuse keys. Their secrets need a value first, or it does not start."
  type        = bool
  default     = false
}

variable "github_oidc_subject" {
  description = "The `sub` claim that may deploy: the production environment of this repository, in the form its settings show, such as repo:<owner>/<name>:environment:production."
  type        = string

  validation {
    condition     = endswith(var.github_oidc_subject, ":environment:production") && !strcontains(var.github_oidc_subject, "*")
    error_message = "Only the production environment of one repository may deploy."
  }
}
