import type { ReactNode } from "react";
import { clock, day, dollars, KINDS, OUTCOMES, STATUSES } from "@/lib/format";
import type { AttemptView, HealResult, Incident, IncidentPage } from "@/lib/types";
import { Duration, Text } from "./ui";

const STEPS: Record<string, string> = {
  gather: "Collect evidence",
  decide: "Choose what to do",
  retry: "Run the pipeline again",
  diagnose: "Look for the cause",
  propose: "Write a fix",
  validate: "Test the fix on copied data",
  open_pr: "Prepare the pull request",
  escalate: "Hand over to a person",
};
const STAGES = {
  reply: "the model's answer could not be used",
  policy: "a safety rule refused the change",
  apply: "the change did not fit the code",
  build: "the pipeline still failed with it",
  metrics: "it changed numbers that should stay the same",
};

export const isActive = (page: IncidentPage) =>
  page.job?.kind === "heal" && (page.job.state === "queued" || page.job.state === "running");

export function IncidentView({ page, children }: { page: IncidentPage; children?: ReactNode }) {
  const { incident, attempts, evidence, result } = page;
  const active = isActive(page);
  const last = attempts.at(-1);
  const cited = new Set(attempts.flatMap((attempt) => attempt.diagnosis?.evidence_ids ?? []));
  const broken = active || incident.status === "open";
  return (
    <article data-ready>
      <header className="incident-head">
        <p className={broken ? "status signal" : "status"}>
          {active ? "Repair running" : STATUSES[incident.status]}
        </p>
        <h1 className="mono">
          <Text>{incident.failed_node}</Text>
        </h1>
        <p>
          {KINDS[incident.failure_kind] ?? incident.failure_kind},{" "}
          <time dateTime={incident.created_at}>
            {day(incident.created_at)}, {clock(incident.created_at)}
          </time>
        </p>
        {result && <Result result={result} />}
        {children}
      </header>

      <div className="columns">
        <section aria-labelledby="timeline">
          <h2 id="timeline">Timeline</h2>
          <Timeline page={page} active={active} />
        </section>

        <div>
          <section aria-labelledby="error">
            <h2 id="error">What broke</h2>
            <pre className="wrap">
              <Text>{incident.error_text}</Text>
            </pre>
            <SchemaChanges diff={incident.schema_diff} />
          </section>

          <section aria-labelledby="cause">
            <h2 id="cause">Cause</h2>
            {last ? <Cause attempt={last} /> : <Missing active={active}>No cause found yet.</Missing>}
          </section>

          <section aria-labelledby="evidence">
            <h2 id="evidence">Evidence</h2>
            {evidence.length === 0 && <Missing active={active}>Nothing collected yet.</Missing>}
            {evidence.map((item) => (
              <details key={item.id}>
                <summary>
                  <span className="mono">
                    <Text>{`${item.id} ${item.tool}`}</Text>
                  </span>
                  {cited.has(item.id) && <span className="muted"> used for the cause</span>}
                </summary>
                <pre className="wrap">
                  <Text>{item.content}</Text>
                </pre>
              </details>
            ))}
          </section>

          <section aria-labelledby="fix">
            <h2 id="fix">Proposed change</h2>
            {last ? <Diff attempt={last} /> : <Missing active={active}>No change yet.</Missing>}
          </section>

          <section aria-labelledby="validation">
            <h2 id="validation">Test on copied data</h2>
            {last ? <Validation attempt={last} /> : <Missing active={active}>Not tested yet.</Missing>}
          </section>

          {attempts.length > 1 && (
            <section aria-labelledby="earlier">
              <h2 id="earlier">Earlier attempts</h2>
              {attempts.slice(0, -1).map((attempt) => (
                <details key={attempt.attempt_no}>
                  <summary>
                    Attempt {attempt.attempt_no}: {verdict(attempt)}
                  </summary>
                  <Cause attempt={attempt} />
                  <Diff attempt={attempt} />
                  <Validation attempt={attempt} />
                </details>
              ))}
            </section>
          )}
        </div>
      </div>
    </article>
  );
}

const Missing = ({ active, children }: { active: boolean; children: string }) => (
  <p className="muted">{active ? "Waiting for this step." : children}</p>
);

function Result({ result }: { result: HealResult }) {
  const link = githubLink(result.pr_url);
  return (
    <>
      {result.llm_mode === "mock" && (
        <p>
          <strong>Mock run.</strong> The model&apos;s replies were canned, so this is not a real
          repair.
        </p>
      )}
      <p>
        {result.outcome === "retried_ok" && "Running the pipeline again was enough. "}
        {result.outcome === "pr_opened" &&
          (result.pr_mode === "local"
            ? "The fix was tested locally, no pull request was sent. "
            : "A person decides whether to merge the fix. ")}
        {result.attempts}{" "}
        {result.attempts === 1 ? "attempt" : "attempts"},{" "}
        <span className="mono">{dollars(result.cost_usd)}</span> for the model.{" "}
        {link && (
          <a href={link} rel="noreferrer">
            Open the pull request on GitHub
          </a>
        )}
      </p>
    </>
  );
}

function githubLink(value: string | null): string | null {
  const url = value ? URL.parse(value) : null;
  return url?.origin === "https://github.com" ? url.href : null;
}

function verdict({ validation }: AttemptView) {
  if (validation.status === "passed") return "passed";
  const reason = validation.stage ? `, ${STAGES[validation.stage]}` : "";
  return (validation.status === "failed" ? "refused" : "not tested") + reason;
}

function Timeline({ page, active }: { page: IncidentPage; active: boolean }) {
  const { incident, steps, attempts, result, job } = page;
  return (
    <ol className="track" role="list" aria-labelledby="timeline" aria-live="polite">
      <li className={active || result ? "" : "now"}>
        <time dateTime={incident.created_at}>{clock(incident.created_at)}</time>
        <div>
          <span className="stop">Pipeline broke</span>
        </div>
      </li>
      {steps.map((step, index) => {
        const next = steps[index + 1];
        const running = active && !next;
        const tested =
          step.node === "validate" && attempts.find((a) => a.attempt_no === step.attempt);
        return (
          <li key={step.seq} className={running ? "now" : ""}>
            <time dateTime={step.at}>{clock(step.at)}</time>
            <div>
              <span className="stop">
                <Text>{STEPS[step.node] ?? step.node}</Text>
              </span>
              <span className="muted">
                {running && " running now"}
                {step.attempt > 1 && ` attempt ${step.attempt}`}
                {next && (
                  <span className="mono">
                    {" "}
                    <Duration from={step.at} to={next.at} />
                  </span>
                )}
              </span>
              {tested && <p>{verdict(tested)}</p>}
            </div>
          </li>
        );
      })}
      {active && steps.length === 0 && (
        <li className="now">
          <span />
          <div>
            <span className="stop">Waiting for a free worker</span>
          </div>
        </li>
      )}
      {!active && job?.kind === "heal" && job.state === "failed" && (
        <li>
          <span />
          <div>
            <span className="stop">The repair stopped without a result</span>
          </div>
        </li>
      )}
      {result && !active && (
        <li>
          <span />
          <div>
            <span className="stop">{OUTCOMES[result.outcome]}</span>
          </div>
        </li>
      )}
    </ol>
  );
}

function Cause({ attempt: { diagnosis } }: { attempt: AttemptView }) {
  if (!diagnosis) return <p className="muted">The model gave no usable cause.</p>;
  return (
    <>
      <p className="prose">
        <Text>{diagnosis.cause}</Text>
      </p>
      <p className="muted">
        The model rates its confidence at {Math.round(diagnosis.confidence * 100)}%
        {diagnosis.evidence_ids.length > 0 && (
          <>
            {" "}
            and cites <Text>{diagnosis.evidence_ids.join(", ")}</Text>
          </>
        )}
        .
      </p>
    </>
  );
}

function Diff({ attempt: { attempt_no, patch } }: { attempt: AttemptView }) {
  if (!patch) return <p className="muted">This attempt gave no change.</p>;
  const lines = patch.split("\n");
  const start = lines.findIndex((line) => line.startsWith("@@")); // file names come before it
  return (
    <pre className="diff" tabIndex={0} role="region" aria-label={`Change of attempt ${attempt_no}`}>
      {lines.map((line, index) => (
        <span
          key={index}
          className={index < start ? "" : { "+": "added", "-": "removed", "@": "place" }[line[0]]}
        >
          <Text>{line}</Text>
          {"\n"}
        </span>
      ))}
    </pre>
  );
}

function Validation({ attempt }: { attempt: AttemptView }) {
  const { status, errors, metrics_compared: compared } = attempt.validation;
  return (
    <>
      <p>
        <strong>{sentence(verdict(attempt))}</strong>.{" "}
        {compared > 0
          ? `${compared.toLocaleString("en")} numbers compared with the last healthy run.`
          : status === "passed" && "There was no healthy run to compare the numbers with."}
      </p>
      {errors.map((error, index) => (
        <pre key={index} className="wrap">
          <Text>{error}</Text>
        </pre>
      ))}
    </>
  );
}

const sentence = (text: string) => text[0].toUpperCase() + text.slice(1);

function SchemaChanges({ diff }: { diff: Incident["schema_diff"] }) {
  if (!diff) return <p className="muted">There was no healthy run to compare the columns with.</p>;
  const lines = Object.entries(diff).flatMap(([relation, change]) => [
    ...Object.entries(change.removed).map(([name, type]) => `${relation}: ${name} (${type}) is gone`),
    ...Object.entries(change.added).map(([name, type]) => `${relation}: ${name} (${type}) is new`),
    ...Object.entries(change.type_changed).map(
      ([name, [before, after]]) => `${relation}: ${name} was ${before}, is now ${after}`,
    ),
  ]);
  if (lines.length === 0) {
    return <p className="muted">No column changed since the last healthy run.</p>;
  }
  return (
    <ul className="mono changes">
      {lines.map((line) => (
        <li key={line}>
          <Text>{line}</Text>
        </li>
      ))}
    </ul>
  );
}
