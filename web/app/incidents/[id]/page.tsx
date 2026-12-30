"use client";

import Link from "next/link";
import { useParams, useRouter } from "next/navigation";
import { useCallback, useEffect, useState } from "react";
import { IncidentView, isActive } from "@/components/IncidentView";
import { Loading, Problem, Text } from "@/components/ui";
import { api, type ApiError, asApiError, liveEvents } from "@/lib/api";
import type { HealStep, IncidentPage, Job } from "@/lib/types";

/** Both lists, because a page that was asked for earlier may arrive after a live step. */
function merge(a: HealStep[], b: HealStep[]): HealStep[] {
  const bySeq = new Map([...a, ...b].map((step) => [step.seq, step]));
  return [...bySeq.values()].sort((x, y) => x.seq - y.seq);
}

export default function Incident() {
  const id = String(useParams().id);
  const router = useRouter();
  const [page, setPage] = useState<IncidentPage | null>(null);
  const [error, setError] = useState<ApiError | null>(null);
  const [refusal, setRefusal] = useState<ApiError | null>(null);
  const [lost, setLost] = useState(false);
  const path = `/api/incidents/${id}`;

  const load = useCallback(async () => {
    try {
      const next = await api<IncidentPage>(path);
      setPage((old) => ({ ...next, steps: merge(old?.steps ?? [], next.steps) }));
      setError(null);
    } catch (problem) {
      setError(asApiError(problem));
    }
  }, [path]);
  useEffect(() => void load(), [load]);

  const active = page !== null && isActive(page);
  useEffect(() => {
    if (!active) return;
    const control = new AbortController();
    const { signal } = control;
    async function watch() {
      let seen = -1;
      while (!signal.aborted) {
        let pause = 2;
        try {
          for await (const { event, data } of liveEvents(id, seen, signal)) {
            setLost(false);
            if (event === "end") {
              if (data.replay) return router.push("/recording");
              return await load();
            }
            seen = data.seq;
            setPage((old) => old && { ...old, steps: merge(old.steps, [data]) });
            void load(); // the cause, the change and the test appear while it runs
          }
        } catch (problem) {
          if (signal.aborted) return;
          setLost(true);
          pause = asApiError(problem).retryAfter ?? 3;
        }
        await new Promise((done) => setTimeout(done, pause * 1000));
        if (!signal.aborted) await load(); // the end may have come in the meantime
      }
    }
    void watch();
    return () => control.abort();
  }, [active, id, load, router]);

  async function repair() {
    setRefusal(null);
    try {
      const job = await api<Job>(`${path}/heal`, "POST");
      setPage((old) => old && { ...old, job });
      if (job.state === "done") await load();
    } catch (problem) {
      setRefusal(asApiError(problem));
    }
  }

  if (!page) {
    const unknown = error?.status === 404 || error?.status === 422; // 422: not even an ID
    return (
      <>
        <title>Incident - PipelineDoco</title>
        {unknown ? (
          <>
            <h1>There is no such incident</h1>
            <p>
              It does not exist, or it belongs to someone else. <Link href="/">Your incidents</Link>
            </p>
          </>
        ) : error ? (
          <Problem error={error} retry={load} />
        ) : (
          <Loading what="the incident" />
        )}
      </>
    );
  }

  const { job, incident } = page;
  return (
    <>
      <title>Incident - PipelineDoco</title>
      <IncidentView page={page}>
        {job?.replay && (
          <p className="prose">
            Today&apos;s budget for the model is used up, so nothing was repaired.{" "}
            <Link href="/recording">Watch a recorded repair</Link> instead.
          </p>
        )}
        {job?.state === "failed" && (
          <p role="alert" className="problem">
            The repair stopped. <Text>{job.error ?? "No reason was given."}</Text>
          </p>
        )}
        {incident.status === "open" && !active && (
          <button type="button" onClick={repair}>
            Repair it
          </button>
        )}
        {refusal && <Problem error={refusal} />}
        {active && lost && <p role="status">The live view was cut. Connecting again…</p>}
        {error && <Problem error={error} retry={load} />}
      </IncidentView>
    </>
  );
}
