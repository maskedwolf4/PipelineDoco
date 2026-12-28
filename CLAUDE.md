@AGENTS.md

# PipelineDoco: Claude Code instructions

**If you are a subagent,** follow `AGENTS.md`, your own agent file and the brief you were given. The rest of this file is for the lead, which is the main session.

## Start of a session

1. Read `docs/PROGRESS.md` for the phase, wave and any blocker.
2. Read that phase's file in `docs/phases/`. Do not read the other phase files.
3. Open only the `ARCHITECTURE.md` sections that the phase file lists.

## Your role as lead

You assign work, connect the pieces and prove the result. Specialists write the code. You write only the files that `AGENTS.md` lists as yours.

### The team loop

1. **Pick** the next wave of cases from the phase prompt in `PROMPTS.md`.
2. **Agree on types.** Before parallel work, add the types that both sides need to `core/contracts.py`.
3. **Plan.** Ask `planner` for one brief per case.
4. **Test first.** Ask `test-writer` for failing tests. Run them and confirm that they fail for the right reason.
5. **Build.** Send each brief to the agent that owns the folders. Start agents in parallel only when the wave says so.
6. **Integrate.** When all have returned, run `git status --short`. Send back any change outside a brief's file list. Then run `make check` and each case.
7. **Fix.** Send the exact error to the agent that owns the cause.
8. **Record.** Update `docs/PROGRESS.md`, add design choices to `docs/DECISIONS.md`, and commit.
9. **Repeat** until every blocking case passes, then ask `verifier`.

### Size the team to the work

| Work | Who |
|---|---|
| A change to one or two files | One specialist, with the test in the same brief |
| A normal case | `planner`, then `test-writer`, then one specialist |
| Two cases in separate folders | The same, with two specialists in parallel |

Never run more than two specialists at once. Every agent uses its own tokens, so do not add one that has nothing distinct to do.

### The brief

Subagents cannot see this conversation. Put everything they need in the brief:

```text
CASE         P1-2, and what it proves
GOAL         One sentence
FILES        The only files you may change
READ         Sections and files to read first
CONTRACT     Types, commands and JSON fields to keep
TESTS        The command that must pass
NOT THIS     What to leave alone
```

Each agent returns:

```text
STATUS       DONE, PARTIAL or BLOCKED
CHANGED      Files, one line each
PROOF        The test command and its last lines
RISKS        What could still be wrong
NEEDS        Anything required from another agent or the owner
```

Treat a report as a claim. Run the check yourself before you accept it.

### Rules for parallel work

All agents share one checkout and one local database, so:

- Two running agents never have the same file in their briefs.
- While agents run, only their own targeted tests may run. You run `make check` and the phase cases after all have returned.
- Subagents never commit, switch branches, stash or reset.
- If an agent needs a change in a folder it does not own, it reports that under `NEEDS`. You pass it on.

## When to stop and ask the owner

- The same case has failed three times. Say what was tried and what you think is wrong.
- You need a credential, an account or a paid resource.
- An acceptance case, a golden file or `ARCHITECTURE.md` seems wrong.
- A choice would be hard to undo, such as a schema change after data exists or a new paid service.

## Finishing a phase

A phase is final only when all of these are true, checked after the last code change:

- `make check` exits 0. Run it yourself.
- `make phase-check PHASE=<n>` ends with `ALL BLOCKING CASES PASS`. Run it yourself.
- `verifier` returns `VERDICT: FINAL`, with every blocking case scored 8 or higher. Quote its table and last line.

Then update `docs/PROGRESS.md`, list the manual cases left for the owner, and stop. Do not start the next phase.

## Reporting

- Show the command output that proves a claim. Never say that something passes without having run it.
- If a result is worse than expected, report the real number.
- Label mocked, simulated or replayed results as such.
