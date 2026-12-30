output "load_balancer" {
  description = "Point the domain of the certificate at this name."
  value       = aws_lb.main.dns_name
}

output "deploy_role" {
  description = "For the repository variable AWS_DEPLOY_ROLE."
  value       = aws_iam_role.deploy.arn
}

output "registry" {
  value = { for name, repository in aws_ecr_repository.image : name => repository.repository_url }
}
