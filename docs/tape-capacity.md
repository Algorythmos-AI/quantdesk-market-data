# Tape capacity

The tape recorder (`tape.py`, `tape_worker.py`) must keep every row of every session. When the writer falls
behind, rows wait in memory up to `MAX_BUFFER_BYTES` (256 MiB). Past that bound the event loop never waits:
the rows are dropped, counted by session and cause (`backlog`), and the session is never shown as complete.
This page sets how much the tape must keep up with, explains why, and says how a shortfall is caught before
it costs rows.

## The target

With **no row dropped**, the tape records a burst of **241,000 rows/s for 120 s**: 234,000 OPRA and 7,000 SIP.
It runs at 17,000 rows/s for 20 s before the burst and 40 s after it. The conditions are those of the service:
3.5 CPUs and 2 GiB, three encoder processes, and one other core busy on the host.

That is the `target` profile of the capacity benchmark:

```bash
tests/bench/run_capacity.sh --cpus 3.5 --memory 2g --load-cores 1.0 -- --profile target --encoders 3 --require-no-drops
```

## Why that number

| Measured | When | OPRA rows/s | How long |
|---|---|---|---|
| Busiest 10 s seen | 2026-12-16, 09:33:50 New York | 117,097 | 10 s, in a 50 s burst of 4.6 M rows |
| Longest busy stretch seen | 2026-12-15, 09:43:30 New York | 52,502 | 90 s |
| SIP at the open | 2026-12-09 to 12-18 | 1,100 to 3,500 | |

- **Rate: twice the busiest 10 s seen.** These numbers come from eight sessions, which do not include the
  year's busiest opens. Twice the peak is the smallest margin that covers an open as busy again as 12-16
  without a drop.
- **Length: 120 s.** That is the longest busy stretch seen (90 s) plus a third. Length matters as much as
  rate: a writer slower than the input fills the bound at the difference between the two rates.
- **One core busy elsewhere.** At 09:30 the host also runs the Docker HEALTHCHECK, qd-anchor, qd-md-live and
  the other services. The recorder must not depend on having the whole machine.

These figures come from the hb ledger and the tape's own receive times. Revise them when a session beats
them (see *How we will know*).

## What the capacity depends on

The 12-09 to 12-18 drops (12.0%, 6.9%, 4.7%, then 345,819 rows on 12-16 and 71,445 on 12-18) were not
caused by the host running out of CPU. The service used about one core of its 3.5, and the encoders were
starved. The cause was CPython's GIL:

- **Two things set the writer's rate when the loop is busy.** In the open's busiest seconds the event loop holds
  the GIL most of the time. The writer thread needs the GIL for its own Python work: a pipe write and a poll for
  each piece of every *frame*, and about fifteen file-system calls per *part*. Its rate is then set by that work
  per row, and, when the loop never lets go of the GIL by itself, by the wait for each hand-off (up to CPython's
  switch interval, 5 ms).
- **The old writer did a lot of that work per row.** Measured with the loop idle, it spent 3.8 µs per row
  holding the GIL at one row a frame, and 1.2 µs at four. The fixed writer spends 0.58 µs and 0.29 µs.
- **So the drain fell as the input rose.** On a developer Mac, the old writer drained about 90,000 rows/s with
  the loop idle and about 27,000 with the loop 90% busy (one row a frame). A tenth of the GIL at 3.8 µs/row is
  26,000 rows/s.
- **The work per row comes first.** With the loop 90% busy (it sleeps 1 ms in every 10), a shorter switch
  interval (5 ms down to 0.2 ms) left the old drain unchanged, at 0.30 to 0.32 of its idle rate. With the loop
  saturated, the old drain was 0.01 of its idle rate at 5 ms and 0.04 at 0.2 ms: the interval alone does not fix
  the old writer.
- **Then the hand-off.** With the per-row work fixed and the loop saturated, the drain was 0.08 of idle at 5 ms
  and 0.77 at 0.2 ms. A 1 ms interval was tried and rejected: through the `target` burst it raised the loop's own
  lag (p99 120 ms against 20 ms at 5 ms), and the live quotes come first. The fixed writer meets the target at
  CPython's 5 ms, and the interval stays there.
- These figures are thread CPU time and drain rates on a developer Mac (one encoder, one row a frame), not
  GIL-held time measured directly.
- **The memory accounting made it worse.** At the start of a flush, frames in flight were charged twice, so
  the bound was reached at half the real memory.

The fix (fix/tape-writer-handoffs) keeps the drain at 0.60 to 0.64 of its idle rate with the loop 90% busy (old: 0.30
to 0.31):

- each part goes to its encoder process in one write;
- parts are written as they are encoded, not after the last one;
- the file-system checks are made once per session and stream, not once per part;
- frames in flight are charged once;
- a seal holds only its session's flock, never the writer's lock (the 12-17 seal held the writer for 17 min).

### Benchmark: 12-16's measured burst, scaled

Conditions: Linux VM (4 CPUs, arm64), 3.5 CPUs, 2 GiB, one core busy, three encoders, four OPRA rows a frame.

| Scale | Rows fed | Old: dropped | Old: buffer peak | Fix: dropped | Fix: buffer peak |
|---|---|---|---|---|---|
| 1× | 5.9 M | 0 | 48.8 MiB | | |
| 1.5× | 8.9 M | 2,445,765 (28%) | 460 MiB | | |
| 2× | 11.8 M | 4,951,961 (42%) | 466 MiB | 0 | 5.2 MiB |
| 2.5× | 14.8 M | 6,834,388 (46%) | 485 MiB | | |
| 3× | 17.7 M (old: 14.8 M; its loop saturated) | 6,652,752 (45%) | 507 MiB | 0 | 6.9 MiB |
| 4× | 21.0 M (the loop's parse limit on this VM, about 250,000 rows/s) | | | 0 | 8.5 MiB |
| `target` | 29.9 M | 17,227,732 (58%) | 500 MiB | 0 | 13.4 MiB |

The buffer peaks above 256 MiB in the old code are the double charge at work: the accounted bytes passed
the bound before the memory did.

Two more runs set what to watch next:

- **One OPRA row a frame (12-16 ×1).** The old recorder dropped 4,392,470 of 5.9 M rows (74%). The fixed one,
  at 2×, dropped none, but the loop's own parse of one-row frames topped out near 100,000 rows/s on this VM, so
  only 8.0 M of the 11.8 M rows were fed. 12-16 lost 0.064% on the host, so the real frames carry several rows
  (section C of the host read gives the figure). If they ever carry one, the event loop is the next limit.
- **Two encoders (12-16 ×3).** The fixed recorder dropped 835,762 rows (4.7%), against none with three. Once the
  GIL limit is gone, the encoder processes are the limit, and that one scales with cores. The target holds with
  `QD_MD_TAPE_ENCODERS=3`, the host's setting. The code's default is 2.

**Natively on the Mac (no container, no load core), final code, `target` profile.** At 5 ms: 29.94 M rows fed,
none dropped, buffer peak 2.1 MiB, loop lag p99 20 ms. At 1 ms: 29.93 M fed, none dropped, buffer 2.9 MiB, loop lag
p99 120 ms. (A first pair of runs, made while other work ran on the machine, fed only 70% and 84%: the fed-share
check failed both, as it should.)

**Calibration.** These runs are on a developer VM (Apple silicon), not the host. An e2-standard-4 core is likely
slower: the host-read output (section J: the host's rows/s against the service's CPU in the 2026-12-18 sampler
window) gives the host's cost per row. Until it is in, the target is met on the VM only, and the margin on the host
is an estimate. Any recommendation on host size or CPU limits that rests on these runs is provisional until then.

## How a shortfall is caught

| Where | What | When |
|---|---|---|
| CI (`make test`) | `test_tape_capacity_gate`: the writer's drain with the loop 90% busy must stay at least 0.45 of its idle drain (best of three). Before the fix it was 0.30 to 0.31; after it, 0.60 to 0.64 (Mac). The structural tests in `test_tape_handoffs` count pipe writes per part, file-system calls per session, the in-flight charge, and the seal's locks, and check that the writer leaves the switch interval alone. | Every PR |
| Before a release | The `target` benchmark above, with `--require-no-drops`: exit 1 on any drop, and on a run whose loop fed under 99% of the profile's rows (a saturated loop is a failure, not a smaller pass). Its result goes in the release PR. Nothing enforces this yet: it is a release checklist step, not a CI job (it needs Docker and about 4 minutes). | Every release that touches `tape.py`, `tape_worker.py`, `streams.py` or `state.py` |
| Live | The buffer reaching 50% of its bound pages `TAPE_HEADROOM_LOW` (priority 4) while no row is lost, and the `/health` check `tape_headroom` is degraded until the buffer is back under 10%. The header `x-qd-tape-buffer-pct` carries the buffer now. | Seconds |
| Every heartbeat | `tape.peak_pct` (the highest buffer charge since the last row), `rows_in`, `rows_out`, `busy_ms` | 1 min |
| Daily report | `p2-report`'s `tape_headroom` line: buffer peak %, the busiest minute's rows in and written per second, writer busy %, `flag=LOW` at 50% | Daily |
| At the seal | The service's own seal (17:00:15 New York, the next morning in Sydney) pages `TAPE_SESSION_INCOMPLETE <date> <cause>` for each session it seals with any dropped row, naming the cause that dropped the most. | Daily |
| While it happens | qd-md-live pages "market-data is dropping tape rows" when a dropped file grows | 5 min |

Why 50%: at half the bound no row is lost yet, but a burst twice as long would have been. That is the margin
the target asks for.

## How we will know

- A session whose `tape_headroom` line shows `buffer_peak_pct` above 25, or `rows_in_s_max` above 120,000:
  rerun the benchmark at that rate, and raise the target if the margin is under 2×.
- Any `TAPE_HEADROOM_LOW` page means the margin is gone, even when no row was dropped.

## Not covered yet

- **Rows received against rows written.** The dropped counts cover every cause the recorder knows of. A process
  killed with rows in memory (the container's memory limit, for one: 61,868 `memory.max` events on the host)
  loses them without a count, and the session can still seal as complete. A per-session reconciliation of rows
  received (the heartbeat's `rows_in`) against rows sealed would catch it; it is not built.
- **The console's host page** lists market-data's checks by name and does not show `tape_headroom` yet. Adding it
  before this release is deployed would show it as not reported.
