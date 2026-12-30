"use client";

import { IncidentView } from "@/components/IncidentView";
import { Loading, Problem, Text } from "@/components/ui";
import { useApi } from "@/lib/api";
import { day } from "@/lib/format";
import type { IncidentPage } from "@/lib/types";

export default function RecordingPage() {
  const { data: page, error, load } = useApi<IncidentPage>("/api/recording");
  const real = page?.result?.llm_mode === "live";
  return (
    <>
      <title>Recorded repair - PipelineDoco</title>
      {error?.status === 404 ? (
        <>
          <h1>Recorded repair</h1>
          <p>No recording has been saved yet.</p>
        </>
      ) : (
        error && <Problem error={error} retry={load} />
      )}
      {!page && !error && <Loading what="the recording" />}
      {page && (
        <>
          <p className="banner">
            <strong>
              Recording of a {real ? "real repair" : "mock run"}
              {page.recording && ` from ${day(page.recording.recorded_at)}`}, not your incident
            </strong>
          </p>
          <IncidentView page={page}>
            {page.recording && (
              <p className="muted">
                Made with <Text>{page.recording.model}</Text> at commit{" "}
                <span className="mono">
                  <Text>{page.recording.git_sha.slice(0, 7)}</Text>
                </span>
                .
              </p>
            )}
          </IncidentView>
        </>
      )}
    </>
  );
}
