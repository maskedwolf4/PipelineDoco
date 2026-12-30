# Plans against a fake AWS, so it needs no account and no network.
mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = { names = ["us-east-1a", "us-east-1b"] }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{}" }
  }
}

variables {
  alert_email         = "owner@example.com"
  certificate_arn     = "arn:aws:acm:us-east-1:123456789012:certificate/00000000-0000-0000-0000-000000000000"
  supabase_url        = "https://project.supabase.co"
  github_oidc_subject = "repo:owner/name:environment:production"
}

run "plan" {
  command = plan

  assert {
    condition     = length(aws_budgets_budget.monthly.notification) == 2 && alltrue([for n in aws_budgets_budget.monthly.notification : contains(n.subscriber_email_addresses, var.alert_email)])
    error_message = "The budget has to warn the owner."
  }

  assert {
    condition     = toset([for rule in aws_vpc_security_group_ingress_rule.internet : rule.from_port]) == toset([80, 443])
    error_message = "Only 80 and 443 are open to the internet."
  }

  assert {
    condition = alltrue([
      for rule in concat(values(aws_vpc_security_group_ingress_rule.from_balancer), [aws_vpc_security_group_ingress_rule.redis_from_api]) :
      rule.cidr_ipv4 == null && rule.cidr_ipv6 == null && rule.prefix_list_id == null
    ])
    error_message = "A task may only be reached from another security group."
  }

  assert {
    condition     = aws_lb_listener.http.default_action[0].type == "redirect" && aws_lb_listener.https.protocol == "HTTPS"
    error_message = "Plain HTTP only redirects."
  }

  assert {
    condition     = toset(keys(aws_secretsmanager_secret.setting)) == toset(["POSTGRES_URL", "GROQ_API_KEY", "QDRANT_API_KEY"])
    error_message = "The list of secrets changed."
  }

  # Every place where Terraform code could open a port or store a secret value.
  assert {
    condition = alltrue([
      for file in fileset(path.module, "*.tf") :
      !can(regex("aws_secretsmanager_secret_version|aws_ssm_parameter|aws_nat_gateway|aws_security_group_rule|ingress\\s*\\{", file("${path.module}/${file}")))
    ])
    error_message = "A secret value, a NAT gateway or a rule outside the checked ones was added."
  }

  assert {
    condition     = length(flatten([for file in fileset(path.module, "*.tf") : regexall("resource \"aws_vpc_security_group_ingress_rule\"", file("${path.module}/${file}"))])) == 3
    error_message = "There is a new ingress rule, which this test has to check too."
  }
}

# The task definitions can only be read in a plan when the names in them are known.
run "tasks" {
  command = plan

  override_resource {
    target          = aws_secretsmanager_secret.setting
    override_during = plan
    values          = { arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:fake" }
  }
  override_resource {
    target          = aws_ecr_repository.image
    override_during = plan
    values          = { repository_url = "registry.example/image" }
  }

  assert {
    condition = alltrue([
      for task in aws_ecs_task_definition.service : alltrue([
        for container in jsondecode(task.container_definitions) : alltrue([
          for setting in try(container.environment, []) : !can(regex("KEY|TOKEN|SECRET|PASSWORD|POSTGRES", setting.name))
        ])
      ])
    ])
    error_message = "A secret is given as a plain setting."
  }

  assert {
    condition     = [for s in jsondecode(aws_ecs_task_definition.service["api"].container_definitions)[0].secrets : s.name] == ["POSTGRES_URL"] && jsondecode(aws_ecs_task_definition.service["web"].container_definitions)[0].secrets == []
    error_message = "A service gets a secret that it does not need."
  }
}

run "secret_among_the_settings" {
  command = plan
  variables { settings = { GROQ_API_KEY = "x" } }
  expect_failures = [var.settings]
}

run "deploy_from_anywhere" {
  command = plan
  variables { github_oidc_subject = "repo:owner/name:*" }
  expect_failures = [var.github_oidc_subject]
}
