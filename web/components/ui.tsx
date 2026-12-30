import type { ApiError } from "@/lib/api";
import { seconds } from "@/lib/format";

// Everything that has no shape of its own: control, format and direction characters, odd spaces.
const HIDDEN = /((?![\n\t ])[\p{Cc}\p{Cf}\p{Zs}\u2028\u2029\ufe00-\ufe0f])/u;

/** Untrusted text. Characters that could hide or reorder something appear as their code. */
export function Text({ children }: { children: string }) {
  return children.split(HIDDEN).map((part, index) =>
    index % 2 ? (
      <span key={index} className="code-point">
        {`U+${part.codePointAt(0)!.toString(16).toUpperCase().padStart(4, "0")}`}
      </span>
    ) : (
      part
    ),
  );
}

export function Problem({ error, retry }: { error: ApiError; retry?: () => void }) {
  return (
    <div role="alert" className="problem">
      <p>
        <strong>
          <Text>{error.message}</Text>
        </strong>
        {error.retryAfter !== null && ` Try again in ${wait(error.retryAfter)}.`}
      </p>
      {retry && (
        <button type="button" className="quiet" onClick={retry}>
          Try again
        </button>
      )}
    </div>
  );
}

const wait = (value: number) =>
  value <= 90 ? `${value} seconds` : `${Math.ceil(value / 60)} minutes`;

export const Loading = ({ what }: { what: string }) => (
  <p role="status" className="muted">
    Loading {what}…
  </p>
);

export function Duration({ from, to }: { from: string; to: string }) {
  return <>{seconds(Math.max(0, (Date.parse(to) - Date.parse(from)) / 1000))}</>;
}
