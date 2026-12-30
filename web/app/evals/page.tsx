"use client";

import { Loading, Problem, Text } from "@/components/ui";
import { useApi } from "@/lib/api";
import { dollars, seconds } from "@/lib/format";
import type { EvalSummary } from "@/lib/types";

const SPLITS: Record<EvalSummary["split"], [string, string]> = {
  dev: ["Dev set only", "The agent was tuned on these cases, so expect less on new ones."],
  smoke: ["Smoke set only", "A few cases for a quick check. Too few to say how good the agent is."],
  selected: [
    "Selected dev cases only",
    "One dev case for each fault type, chosen before the run. The agent was tuned on the dev set.",
  ],
  holdout: ["Holdout set", "Cases that were kept away from the agent while it was built."],
};
const RATES = [
  ["fix_rate", "Correct fixes", "of the cases that need a fix"],
  ["wrong_fix_rate", "Wrong pull requests", "of all pull requests, lower is better"],
  ["triage_accuracy", "Right action chosen", "of all fault cases"],
  ["silent_recall", "Silent faults found", "of the faults that raise no error"],
  ["false_alarm_rate", "False alarms", "of the harmless changes, lower is better"],
];

export default function Evals() {
  const { data, error, load } = useApi<EvalSummary[]>("/api/metrics/summary");
  return (
    <>
      <title>Results - PipelineDoco</title>
      <h1>How well the agent repairs</h1>
      <p className="prose">
        Known faults are put into the pipeline, and a fix counts only if the tables match a clean
        run.
      </p>
      {error && <Problem error={error} retry={load} />}
      {!data && !error && <Loading what="the results" />}
      {data?.length === 0 && <p data-ready>No finished evaluation yet.</p>}
      {!!data?.length && (
        <div data-ready>
          {data.map((summary) => (
            <Summary key={`${summary.split}-${summary.variant}`} summary={summary} />
          ))}
        </div>
      )}
    </>
  );
}

function Summary({ summary }: { summary: EvalSummary }) {
  const { split, variant, model, git_sha, cases, metrics, counts, stale_commits: stale } = summary;
  const [title, meaning] = SPLITS[split];
  const cost = metrics.cost_per_incident_usd;
  const time = metrics.median_seconds;
  return (
    <section>
      <h2>
        {title}, {variant === "rag" ? "with" : "without"} the knowledge base
      </h2>
      <p className="prose">{meaning}</p>
      <table>
        <thead>
          <tr>
            <th scope="col">Measure</th>
            <th scope="col">Cases</th>
            <th scope="col">Rate</th>
          </tr>
        </thead>
        <tbody>
          {RATES.map(([key, name, base]) => {
            const count = counts[key];
            const rate = metrics[key];
            return (
              <tr key={key}>
                <th scope="row">
                  {name} <span className="muted">{base}</span>
                </th>
                <td>{count ? `${count[0]} of ${count[1]}` : "no count"}</td>
                <td>{rate == null ? "not measured" : `${Math.round(rate * 100)}%`}</td>
              </tr>
            );
          })}
          <tr>
            <th scope="row">
              Model cost <span className="muted">mean for each case</span>
            </th>
            <td>{cases}</td>
            <td>{cost == null ? "not measured" : dollars(cost)}</td>
          </tr>
          <tr>
            <th scope="row">
              Time to an outcome <span className="muted">median</span>
            </th>
            <td />
            <td>{time == null ? "not measured" : seconds(time)}</td>
          </tr>
        </tbody>
      </table>
      <p className="muted">
        <Text>{model}</Text> at commit <span className="mono">{git_sha.slice(0, 7)}</span>.{" "}
        {stale > 0 &&
          `The agent has changed in ${stale} ${stale === 1 ? "commit" : "commits"} since, so these numbers are old.`}
      </p>
    </section>
  );
}
