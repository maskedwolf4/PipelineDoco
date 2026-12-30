# Deploy to Google Cloud

Only the owner runs these steps. They cost money from step 4 on. Nothing here was ever run against a real account: the files were validated, and the
four containers were tried together on a laptop.

**Before a public demo:** the dashboard needs a login page for Supabase. Without it the site opens, but nobody can break or repair anything.

## What you need

| | What | Where it goes |
|---|---|---|
| Google Cloud | A project with billing turned on | `infra/terraform.tfvars` |
| Supabase | A project with **ES256** signing keys (Project settings, JWT keys). Its address, and the connection string of the **session pooler**, port 5432. The transaction pooler breaks our locks | Address: `terraform.tfvars`. Connection string: Secret Manager |
| Qdrant Cloud | A free cluster: address and key | Address: `terraform.tfvars`. Key: Secret Manager |
| Groq | The key | Secret Manager |

Never put a password or a key into `terraform.tfvars`, a commit or a chat.

## Steps

Set your project once for each terminal: `export PROJECT_ID=<your project>`

1. **Merge** `gcp` into `main` and push. The deploy workflow runs only from `main`.
2. **Sign in** and turn on what Terraform itself needs:

   ```bash
   gcloud auth application-default login
   ```

   ```bash
   gcloud services enable serviceusage.googleapis.com cloudresourcemanager.googleapis.com cloudbilling.googleapis.com --project "$PROJECT_ID"
   ```

3. **Fill in the settings.** `cp infra/terraform.tfvars.example infra/terraform.tfvars`, then edit it. `github_repository` needs the exact upper and lower
   case. Leave `LLM_MODE = "mock"` for the first start. If your billing account is not in US dollars, for example in rupees, set `currency_per_usd` to what one
   dollar costs.
4. **Budget alert first.** Read each plan before you type `yes`. If Google says that an API is not enabled yet, wait two minutes and repeat.

   ```bash
   terraform -chdir=infra init
   ```

   ```bash
   terraform -chdir=infra apply -target=google_billing_budget.monthly
   ```

5. **What the images need:**

   ```bash
   terraform -chdir=infra apply -target=google_artifact_registry_repository_iam_member.deploy -target=google_iam_workload_identity_pool_provider.github -target=google_service_account_iam_member.github -target=google_secret_manager_secret.setting
   ```

6. **The three secrets,** all needed also in mock mode. Run this once for each of `POSTGRES_URL`, `GROQ_API_KEY` and `QDRANT_API_KEY`. It waits for you to
   paste the value, shows nothing, and leaves nothing in the shell history:

   ```bash
   NAME=POSTGRES_URL; read -rs V && printf %s "$V" | gcloud secrets versions add "pipelinedoco-$NAME" --data-file=- --project "$PROJECT_ID"; unset V
   ```

7. **GitHub.** In the repository settings, create the environment `production` with yourself as required reviewer. Then add these as **repository** variables:
   the five values of `terraform -chdir=infra output github_variables`, and `DEPLOY_ENABLED` = `true`. Leave `BASE_URL` out for now.
8. **Build the images:** GitHub, Actions, `deploy`, Run workflow. The first run only builds and pushes them, and says so.
9. **Start the service:**

   ```bash
   terraform -chdir=infra apply
   ```

10. **Check it.** Add the repository variable `BASE_URL` with the value of `terraform -chdir=infra output -raw address`. Open that address, and
    `<address>/api/health`. The first start takes a while.
11. **Fill the knowledge base** in Qdrant Cloud once, from the laptop (about 4 minutes):

    ```bash
    read -rp "Qdrant address: " U; read -rsp "Qdrant key: " K; QDRANT_URL="$U" QDRANT_API_KEY="$K" uv run doco kb load; unset U K
    ```

12. **Real repairs:** set `LLM_MODE = "live"`, the model and its two prices in `terraform.tfvars`, with a small `DAILY_LLM_BUDGET_USD` such as `"0.05"`, and apply again.

Later versions: push to `main` and run the workflow `deploy` again. It also updates the service.

## Cost

About $0.30 for each hour awake (4 CPU and 6 GiB, us-central1, prices of 2026-12-30). The free amount of Google covers about 16 of these hours a month. The service
stops at the latest 15 minutes after the last visitor. With `min_instances = 1` it never sleeps, starts at once and costs about $220 a month. The model, Supabase and
Qdrant come on top if you leave their free plans. The budget alert only warns, it stops nothing.

## Stop everything

```bash
terraform -chdir=infra destroy
```

This deletes the service, the images and the secrets, but nothing at Supabase or Qdrant. Google keeps the name of the GitHub sign-in for 30 days, see the comment in `infra/secrets.tf`.

## What only the first real deployment can show

- Whether the containers start in the right order on Cloud Run, and how long a start from sleep takes.
- Whether the deploy account has enough rights to update the service from the second run on. If Google refuses, give it `roles/run.developer` on this service.
- Whether your organization forbids public services. That is unlikely for a personal project.
