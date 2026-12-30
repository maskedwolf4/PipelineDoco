import type { Outcome } from "./types";

export const KINDS: Record<string, string> = {
  model_error: "A model failed to build",
  test_failure: "A data test failed",
  source_missing: "Source data is missing",
  infrastructure: "The warehouse did not answer",
  silent_drift: "Every step passed, but the numbers are wrong",
};

export const STATUSES: Record<string, string> = {
  open: "Broken",
  healing: "Repair running",
  fix_proposed: "Fix ready for review",
  resolved: "Resolved",
  escalated: "Handed to a person",
};

export const OUTCOMES: Record<Outcome, string> = {
  pr_opened: "Fix ready for review",
  retried_ok: "Running the pipeline again was enough",
  escalated: "Handed to a person",
  no_action: "Nothing needed a repair",
};

const date = new Intl.DateTimeFormat("en-GB", { day: "numeric", month: "short", year: "numeric" });
const time = new Intl.DateTimeFormat("en-GB", { timeStyle: "medium" });

export const day = (iso: string) => date.format(new Date(iso));
export const clock = (iso: string) => time.format(new Date(iso));

export function seconds(value: number): string {
  if (value < 10) return `${value.toFixed(1)}\u00a0s`;
  const whole = Math.round(value);
  return whole < 60 ? `${whole}\u00a0s` : `${Math.floor(whole / 60)} min ${whole % 60} s`;
}

export const dollars = (value: number) => `$${value.toFixed(4)}`;
