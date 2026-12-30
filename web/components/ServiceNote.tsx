"use client";

import { useEffect, useState } from "react";
import type { Health } from "@/lib/types";

/** One line when the demo is not in its normal state. */
export function ServiceNote() {
  const [health, setHealth] = useState<Health | null>(null);
  useEffect(() => {
    // Not through api(): this route needs no login, and its 503 has a body worth reading.
    fetch("/api/health", { cache: "no-store" })
      .then((response) => response.json())
      .then(setHealth, () => undefined);
  }, []);
  if (health?.status === "down") {
    return <p className="note">Part of the demo is down: {health.failed.join(", ")}.</p>;
  }
  if (health?.llm_mode === "mock") {
    return <p className="note">Mock mode: model replies are canned, so no repair here is real.</p>;
  }
  return null;
}
