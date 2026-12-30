"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useEffect, useState, type FormEvent } from "react";
import { Loading, Problem, Text } from "@/components/ui";
import { api, ApiError, asApiError, useApi } from "@/lib/api";
import { clock, day, KINDS, OUTCOMES, STATUSES } from "@/lib/format";
import type { IncidentRow, Job } from "@/lib/types";

const FAULTS = [
  ["F01", "Rename a column", "The supplier gives a column another name."],
  ["F03", "Duplicate some rows", "One day arrives with part of its trips twice."],
  ["F05", "Deliver a day late", "One day of data is not there when the pipeline starts."],
  ["F07", "Drop a column", "A column stops arriving."],
];
const JOB = "doco-break-job"; // so that a reload keeps waiting for it

export default function Home() {
  const incidents = useApi<IncidentRow[]>("/api/incidents");
  return (
    <>
      <title>Incidents - PipelineDoco</title>
      <h1>Break a data pipeline, then watch it recover</h1>
      <BreakForm />
      <section aria-labelledby="incidents">
        <h2 id="incidents">Your incidents</h2>
        {incidents.error && <Problem error={incidents.error} retry={incidents.load} />}
        {!incidents.data && !incidents.error && <Loading what="your incidents" />}
        {incidents.data?.length === 0 && (
          <p data-ready>No incidents yet. Break the pipeline to get one.</p>
        )}
        {!!incidents.data?.length && <Incidents rows={incidents.data} />}
      </section>
    </>
  );
}

function Incidents({ rows }: { rows: IncidentRow[] }) {
  return (
    <ol className="track dated" role="list" data-ready>
      {rows.map((row) => (
        <li key={row.id} className={row.status === "open" || row.status === "healing" ? "now" : ""}>
          <time dateTime={row.created_at}>
            {day(row.created_at)}
            <br />
            {clock(row.created_at)}
          </time>
          <div>
            <Link href={`/incidents/${encodeURIComponent(row.id)}`} className="mono">
              <Text>{row.failed_node}</Text>
            </Link>
            <p>
              <span className="stop">
                {row.outcome ? OUTCOMES[row.outcome] : (STATUSES[row.status] ?? row.status)}
              </span>
              <span className="muted"> {KINDS[row.failure_kind] ?? row.failure_kind}</span>
            </p>
          </div>
        </li>
      ))}
    </ol>
  );
}

function BreakForm() {
  const router = useRouter();
  const [jobId, setJobId] = useState<string | null>(null);
  const [sending, setSending] = useState(false);
  const [error, setError] = useState<ApiError | null>(null);

  useEffect(() => setJobId(sessionStorage.getItem(JOB)), []);

  useEffect(() => {
    if (!jobId) return;
    let stopped = false;
    let timer: ReturnType<typeof setTimeout>;
    const stop = (problem: ApiError | null) => {
      sessionStorage.removeItem(JOB);
      setJobId(null);
      setError(problem);
    };
    const look = async () => {
      try {
        const job = await api<Job>(`/api/jobs/${encodeURIComponent(jobId)}`);
        if (stopped) return;
        if (job.state === "done" && job.incident_id) {
          sessionStorage.removeItem(JOB);
          return router.push(`/incidents/${encodeURIComponent(job.incident_id)}`);
        }
        if (job.state === "done" || job.state === "failed") {
          return stop(new ApiError(job.error ?? "The pipeline did not break.", 0));
        }
      } catch (problem) {
        if (stopped) return;
        // Anything else may pass: the job goes on without us.
        if (asApiError(problem).status === 404) return stop(asApiError(problem));
      }
      timer = setTimeout(look, 1000);
    };
    void look();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, [jobId, router]);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const fault = String(new FormData(event.currentTarget).get("fault"));
    setSending(true);
    setError(null);
    try {
      const job = await api<Job>(`/api/demo/break?fault=${encodeURIComponent(fault)}`, "POST");
      sessionStorage.setItem(JOB, job.id);
      setJobId(job.id);
    } catch (problem) {
      setError(asApiError(problem));
    } finally {
      setSending(false);
    }
  }

  const busy = sending || jobId !== null;
  return (
    <form onSubmit={submit}>
      <fieldset>
        <legend>What should go wrong?</legend>
        {FAULTS.map(([id, name, text], index) => (
          <label key={id}>
            <input type="radio" name="fault" value={id} defaultChecked={index === 0} />
            <span>
              <strong>{name}</strong> <span className="muted">{text}</span>
            </span>
          </label>
        ))}
      </fieldset>
      {/* Not disabled while busy, or the keyboard would lose its place. */}
      <button type="submit" aria-disabled={busy} onClick={(e) => busy && e.preventDefault()}>
        Break the pipeline
      </button>
      <p role="status">{busy && "Breaking your own copy of the pipeline and running it…"}</p>
      {error && <Problem error={error} />}
    </form>
  );
}
