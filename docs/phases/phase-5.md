# Phase 5: Ship it

**Result:** a stranger opens your link, breaks the pipeline and watches it recover.

**Read first:** `ARCHITECTURE.md` sections 14 to 17.

## Owner tasks

- [ ] Set a Google Cloud budget alert before the first deployment
- [ ] Create the Supabase project and the GitHub Actions secrets
- [ ] Run every `terraform apply` and `terraform destroy` yourself, after reading the plan
- [ ] Ask someone who has not seen the project to try the demo (P5-9)
- [ ] Run one public benchmark and record the command, date and score (P5-10)
- [ ] Record a demo video of two to three minutes

## Build order

Get everything working locally first (steps 1 to 5), then deploy.

1. FastAPI routes, Celery worker and Redis queue, with idempotent healing (P5-1, P5-2, P5-4)
2. Supabase login, token checks in the API and per-user access rules (P5-3)
3. Live agent steps over server-sent events
4. Dashboard: incident list, incident page and eval page, with browser tests (P5-6)
5. Rate limit, daily budget and labeled replay for the public demo (P5-5)
6. Prometheus metrics and Grafana dashboards
7. Terraform: Cloud Run, Artifact Registry, secrets, budget and alerts (P5-7)
8. GitHub Actions: checks and smoke eval on pull requests, then build and deploy from `main`
9. Kafka input as an optional extra (P5-8)
10. README with the problem, a diagram, the results, the limits and how to run it

## Design notes

- Set `BASE_URL` to the local address first, then run all the cases again on the deployed address.
- Load the triage model once when the worker starts.
- Give each service only the secrets it needs.
- Test the load balancer rules early. `/api/*` and the web app share one address.
- Put the holdout result in the README, not the dev result.

## Not in this phase

Kubernetes, several regions and automatic merging. List them as future work.
