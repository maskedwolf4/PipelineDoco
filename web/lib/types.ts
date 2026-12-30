// The JSON of src/pipelinedoco/core/contracts.py. tests/types.spec.ts compares the field names.

export interface Health {
  status: "ok" | "down";
  llm_mode: "mock" | "live";
  failed: string[];
}

export interface Job {
  id: string;
  kind: "break" | "heal";
  incident_id: string | null;
  state: "queued" | "running" | "done" | "failed";
  replay: boolean;
  error: string | null;
}

export type Outcome = "pr_opened" | "retried_ok" | "escalated" | "no_action";

export interface IncidentRow {
  id: string;
  failure_kind: string;
  failed_node: string;
  status: string;
  created_at: string;
  outcome: Outcome | null;
}

export interface HealStep {
  seq: number;
  node: string;
  attempt: number;
  at: string;
}

export interface RelationDiff {
  added: Record<string, string>;
  removed: Record<string, string>;
  type_changed: Record<string, [string, string]>;
}

export interface Incident {
  id: string;
  run_id: string;
  failure_kind: string;
  failed_node: string;
  error_text: string;
  schema_diff: Record<string, RelationDiff> | null;
  status: "open" | "healing" | "fix_proposed" | "resolved" | "escalated";
  created_at: string;
}

export interface Evidence {
  id: string;
  tool: string;
  content: string;
}

export interface Diagnosis {
  cause: string;
  evidence_ids: string[];
  confidence: number;
  fix_in_code: boolean;
}

export interface ValidationResult {
  status: "passed" | "failed" | "not_run";
  stage: "reply" | "policy" | "apply" | "build" | "metrics" | null;
  errors: string[];
  metrics_compared: number;
  base_sha: string | null;
  tables: Record<string, string>;
}

export interface AttemptView {
  attempt_no: number;
  diagnosis: Diagnosis | null;
  patch: string | null;
  validation: ValidationResult;
  cost_usd: number;
}

export interface HealResult {
  incident_id: string;
  outcome: Outcome;
  validation: "passed" | "failed" | "not_run";
  attempts: number;
  cost_usd: number;
  confidence: number | null;
  pr_url: string | null;
  pr_mode: "local" | "github";
  llm_mode: "mock" | "live";
}

export interface Recording {
  recorded_at: string;
  git_sha: string;
  model: string;
}

export interface IncidentPage {
  incident: Incident;
  attempts: AttemptView[];
  evidence: Evidence[];
  steps: HealStep[];
  result: HealResult | null;
  job: Job | null;
  recording: Recording | null;
}

export interface EvalSummary {
  split: "dev" | "smoke" | "holdout" | "selected";
  variant: "rag" | "no-rag";
  model: string;
  git_sha: string;
  cases: number;
  metrics: Record<string, number | null>;
  counts: Record<string, [number, number]>;
  stale_commits: number;
}
