# Loom portfolio and demo

## Lead with the failure

> I built a Python workflow engine that recovers after a worker dies between performing an effect and reporting it. Here are both attempts, the single effect receipt, and the event history that led to completion.

Use this pitch once the scenario has passed. For architecture discussions, describe why a lost reply and a failed transaction can look identical from the caller's perspective. Walk the interviewer through the persisted facts that resolve each case.

### 60–90 second demo storyboard

| Time | Viewer sees | Proof on screen |
|---|---|---|
| 0–15s | Start a local artifact-review workflow | Run ID, first scheduled activity, worker A claim |
| 15–35s | Process terminates at the scripted point after the mock effect | Effect receipt exists, activity completion is pending |
| 35–55s | Worker B takes over and the workflow reaches approval | Second attempt, reused receipt, one completion for the same logical activity |
| 55–75s | Send approval and watch the run finish | Signal, subsequent progress, terminal event |
| 75–90s | Open the history and checker output | One effect in the mock store and one terminal event, tied to the visible run ID |

Use a scripted cut point to make the recording reproducible. Show a compact CLI timeline first. A read-only web timeline, if built, should display the same events, worker attempts, and final checks with the underlying history one click away. Put the demo near the top of the project README beside the reproduction command and guarantees.

## Evidence to publish

1. **Failure report.** For each scenario, publish the cut point, expected behavior, observed result, and relevant events or test output. Link to one real bug and its regression when one is found.
2. **Reproducibility.** Record commit, commands, Python/PostgreSQL versions, worker count, laptop/CI environment, and seeds for simulation. Tag simulation and real-process runs with their corresponding artifacts.
3. **Performance.** Measure schedule-to-start p50/p95, throughput, and replay time across several history lengths. Pin environment and workload, state concurrency, include warm-up and sample sizes, and record errors and timeouts. Use modest observed numbers with context. Trace recovery time separately from steady-state latency because it depends on the configured lease and polling interval.
4. **Design walkthrough.** Include a short diagram of client, server, worker, database, and effect store. Highlight where history and work commit together and where effect idempotency crosses a service boundary.

## Résumé copy after verification

- Built Loom, a durable workflow engine in Python and PostgreSQL with deterministic replay, fenced worker leases, and crash recovery for sequential workloads.
- Verified recovery across **[N] real-process fault runs** and **[M] seeded simulation cases**, including lost commit replies and duplicate activity attempts. Published reproducible traces and invariant checks.
- Optional measured bullet. Sustained **[X] completed activities/s** at **[Y] ms p95 schedule-to-start latency** with **[W] workers**, on **[hardware]** under **[workload]**.

Pick the strongest two bullets that match the verified artifacts for a given role. Once the companion integration works, the same failure sequence can run against an Anvil checkpoint and a human approval gate. Use the standalone demo for applications while those dependencies are in progress.

## Questions to be ready for

- Can you show the difference between repeating an activity and replaying its recorded result?
- Why does a unique history sequence fail to prevent a duplicated logical completion?
- What if the effect succeeds, the reply is lost, and the old worker remains alive?
- How do you prevent an approval that arrives mid-replay from being missed?
- What evidence backs your strongest résumé claim, and when does that claim stop applying?
