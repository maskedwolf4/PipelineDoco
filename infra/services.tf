locals {
  settings = merge(
    { LLM_MODE = "mock" }, # live costs money, so it has to be set on purpose
    var.settings,
    { SUPABASE_URL = var.supabase_url },
  )

  services = {
    web = {
      image       = "web"
      cpu         = 256
      memory      = 512
      port        = 3000
      health_path = "/"
      command     = null
      environment = {}
      secrets     = []
    }
    api = {
      image       = "app"
      cpu         = 256
      memory      = 512
      port        = 8000
      health_path = "/api/health"
      command     = ["doco", "serve", "--host", "0.0.0.0"]
      environment = merge(local.settings, {
        REDIS_URL = "redis://redis.${local.name}.internal:6379/0"
      })
      secrets = ["POSTGRES_URL"]
    }
    worker = {
      image       = "app"
      cpu         = 1024
      memory      = 3072
      port        = null
      health_path = null
      command     = ["doco", "worker"]
      environment = merge(local.settings, { REDIS_URL = "redis://127.0.0.1:6379/0" })
      secrets = concat(
        ["POSTGRES_URL", "GROQ_API_KEY", "QDRANT_API_KEY"],
        var.langfuse ? ["LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY"] : [],
      )
    }
  }
  public_services = { for name, service in local.services : name => service if service.port != null }

  # Not saved: if it restarts empty, the worker connects again and sends the unfinished jobs again.
  redis = {
    name         = "redis"
    image        = "public.ecr.aws/docker/library/redis:7-alpine"
    essential    = true
    command      = ["redis-server", "--save", "", "--appendonly", "no", "--protected-mode", "no", "--maxmemory", "48mb", "--maxmemory-policy", "noeviction"]
    memory       = 64
    portMappings = [{ containerPort = 6379 }]
    healthCheck  = { command = ["CMD", "redis-cli", "ping"], interval = 5, retries = 3 }
  }
}

resource "aws_ecr_repository" "image" {
  for_each     = toset(["app", "web"])
  name         = "${local.name}/${each.key}"
  force_delete = true # `terraform destroy` after the demo leaves nothing that costs money

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_lifecycle_policy" "image" {
  for_each   = aws_ecr_repository.image
  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the last three"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 3 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_ecs_cluster" "main" {
  name = local.name
}

resource "aws_cloudwatch_log_group" "service" {
  for_each          = local.services
  name              = "/${local.name}/${each.key}"
  retention_in_days = 14
}

resource "aws_ecs_task_definition" "service" {
  for_each                 = local.services
  family                   = "${local.name}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = each.value.cpu
  memory                   = each.value.memory
  # Fetches the image and the secrets. There is no task role: the code itself calls nothing in AWS.
  execution_role_arn = aws_iam_role.execution[each.key].arn

  container_definitions = jsonencode(concat(
    [merge(
      {
        name      = each.key
        essential = true
        # shortcut: one moving tag, so a rollback is a new deploy of an older commit
        image        = "${aws_ecr_repository.image[each.value.image].repository_url}:live"
        environment  = [for name, value in each.value.environment : { name = name, value = value }]
        secrets      = [for name in each.value.secrets : { name = name, valueFrom = aws_secretsmanager_secret.setting[name].arn }]
        portMappings = each.value.port == null ? [] : [{ containerPort = each.value.port }]
        dependsOn    = each.key == "worker" ? [{ containerName = "redis", condition = "HEALTHY" }] : []
        logConfiguration = {
          logDriver = "awslogs"
          options = {
            awslogs-group         = aws_cloudwatch_log_group.service[each.key].name
            awslogs-region        = var.region
            awslogs-stream-prefix = each.key
          }
        }
      },
      each.value.command == null ? {} : { command = each.value.command },
    )],
    each.key == "worker" ? [local.redis] : [],
  ))
}

resource "aws_ecs_service" "service" {
  for_each        = local.services
  name            = each.key
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.service[each.key].arn
  desired_count   = 1
  launch_type     = "FARGATE"

  # One worker at a time: the old Redis goes away before the new one takes its name.
  deployment_minimum_healthy_percent = each.key == "worker" ? 0 : 100
  deployment_maximum_percent         = each.key == "worker" ? 100 : 200
  health_check_grace_period_seconds  = each.value.port == null ? null : 120

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets          = aws_subnet.public[*].id
    security_groups  = [aws_security_group.service[each.key].id]
    assign_public_ip = true # the way out without a NAT gateway
  }

  dynamic "load_balancer" {
    for_each = each.value.port == null ? [] : [each.value.port]
    content {
      target_group_arn = aws_lb_target_group.service[each.key].arn
      container_name   = each.key
      container_port   = load_balancer.value
    }
  }

  dynamic "service_registries" {
    for_each = each.key == "worker" ? [aws_service_discovery_service.redis.arn] : []
    content {
      registry_arn = service_registries.value
    }
  }

  depends_on = [aws_lb_listener.https, aws_lb_listener_rule.api, aws_iam_role_policy.execution]
}
