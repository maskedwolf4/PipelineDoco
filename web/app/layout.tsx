import type { Metadata } from "next";
import Link from "next/link";
import { connection } from "next/server";
import type { ReactNode } from "react";
import { ServiceNote } from "@/components/ServiceNote";
import "./globals.css";

export const metadata: Metadata = {
  description: "A data pipeline that finds what broke, tests a fix and asks a person to merge it.",
};

export default async function Layout({ children }: { children: ReactNode }) {
  await connection(); // no page built in advance: each one needs the nonce of its request
  return (
    <html lang="en">
      <body>
        <a className="skip" href="#content">
          Skip to the content
        </a>
        <header className="site">
          <Link href="/" className="name">
            PipelineDoco
          </Link>
          <nav aria-label="Pages">
            <Link href="/">Incidents</Link>
            <Link href="/recording">Recorded repair</Link>
            <Link href="/evals">Results</Link>
          </nav>
        </header>
        <ServiceNote />
        <main id="content" tabIndex={-1}>
          {children}
        </main>
      </body>
    </html>
  );
}
