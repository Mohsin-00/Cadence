# Load test

500 runs of 10 steps on 4 worker processes, one API process, and Postgres with its default durability (every commit waits for the disk), all on one machine: 13th Gen Intel(R) Core(TM) i5-13420H (12 threads), Windows 11. Python 3.15.2. A step waits 1 to 3 seconds, like a call to a model; the tables show what the engine adds to that.

## 500 runs at once

500 of 500 completed. At the peak 500 were in flight. 5,000 steps and 16,500 events in 29 s: 175 steps and 576 events a second. Other programs used 24% of the processor meanwhile.

| | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| `POST /runs`, 10 clients at once | 40 ms | 61 ms | 114 ms | 144 ms |
| A new run waits for a worker | 13 ms | 26 ms | 45 ms | 73 ms |
| Added to each step (log, commit, next step) | 13 ms | 31 ms | 48 ms | 137 ms |
| Added to a whole run of 10 steps | 176 ms | 235 ms | 272 ms | 293 ms |
| For comparison: one `INSERT` and its commit, nothing else | 2 ms | 3 ms | 3 ms | 11 ms |

## The same, with one worker killed after 8 seconds

500 of 500 completed. The dead worker had 128 runs, and the others took all of them over. Finished steps that were done again: 0. A lease lasts 10 s, which is most of the wait.

| | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| From `kill -9` to the run being taken over | 8.4 s | 8.5 s | 8.5 s | 8.5 s |

Made with `python scripts/loadtest.py --save`. The numbers come from the event log.
