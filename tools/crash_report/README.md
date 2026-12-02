# Adapter crash report

An adapter that crashes sends what the Go runtime printed (the panic or fatal
error and the goroutine stacks) the next time it connects, and the cloud logs
it. See "Crash reports" in the [main README](../../README.md).

This tool reads those log lines from Cloud Logging, sorts them into bugs, and
says which bugs are new or getting worse since its previous run. It is for
the people who maintain the adapters and can read those logs; it is of no use
without that access.

```
go run ./tools/crash_report --project <project>[,<project>...]
```

It needs `gcloud` on the PATH, logged in to an account that can read the
logs. Nothing else: the program uses the standard library only, and no
symbols, because a Go stack already names its functions, files and lines.

## Options

| flag | default | |
| --- | --- | --- |
| `--project` | `$USP_CRASH_PROJECTS` | The GCP projects to read, comma separated. There is no built-in list. |
| `--hours` | 24 | How far back to read. When it is not given, a run also reads what a missed run left, up to 7 days back. |
| `--out-dir` | `~/adapter-crashes` | Where `<date>.md` and `latest.md` are written. |
| `--state` | `<out-dir>/state.json` | What the next run compares against. |
| `--query` | `"Received adapter crash report"` | The Cloud Logging filter that selects the reports. |
| `--input` | | Read log entries from a JSON file (the output of `gcloud logging read --format=json`) instead of running `gcloud`. Every entry of the file is counted, whatever its time, and the state is not saved. |
| `--dry-run` | | Print the report and write nothing, the state included. |

## Exit status

| exit | meaning |
| --- | --- |
| 0 | Report written. The last line of stdout is `wrote <path>`. |
| 1 | A project could not be read. The report is written from the others and names the one that failed; the state is **not** saved, so the next run reads the same window again. Also: the state file or `known_bugs.json` is unreadable, in which case nothing is written. |
| 2 | No project was named, `gcloud` is not on the PATH, or a flag is wrong. |
| 4 | `gcloud` has no usable credentials. Nothing is written. Run `gcloud auth login`. |

## What a report looks like

As the adapter sends it and the cloud logs it:

```
usp-adapter crash report
version: v1.32.69
revision: f66c27ea4fad086e785d7b0df8086d24d0fecda6
runtime: go1.27.4 linux/amd64
adapter: syslog
started: 2026-12-02T19:26:46Z
crashed: 2026-12-02T19:26:54Z

panic: assignment to entry in nil map

goroutine 6 [running]:
...
```

The first line and the empty line that ends the header are how the tool
tells the header from what the Go runtime printed.

## How crashes are grouped

One bug is one **reason** in one **function of ours**:

- The reason is the first `panic:` or `fatal error:` line, with numbers and
  addresses removed, so `index out of range [7] with length 1` and `[12] with
  length 3` are one reason.
- The function is the first frame of the faulting goroutine that is in this
  repository, or failing that in the client library, or failing that the top
  of the stack. The line number is not part of it, since it moves from one
  release to the next.

A panic whose message carries a value from the input (a host name, a path)
still splits into one group per value. Group such entries by their first
frame when reading the report.

## What "new" and "spiked" mean

Each run saves how many crashes each group had. On the next run a group is:

- **NEW** when the previous run did not have it;
- **SPIKED (was N)** when it crashes at least twice as often per hour as in
  the previous run, and has at least 3 more crashes.

The first run has nothing to compare with and flags nothing.

The cloud logs at most one report a minute per organization and installation
key, so an adapter crashing in a loop, or a fleet of hosts sharing a key and
crashing together, shows fewer crashes here than happened. Read the adapter
and organization counts with that in mind.

## Known bugs

`known_bugs.json` lists the crashes already understood, so that they are not
investigated twice:

```json
[
  {
    "id": "syslog-short-frame",
    "title": "syslog: a frame shorter than its header",
    "frame": "syslog.(*SyslogAdapter).parse",
    "reason": "index out of range",
    "fixed_in": "v1.33.0",
    "url": "https://github.com/refractionPOINT/usp-adapters/pull/NNN"
  }
]
```

`frame` is a substring of the group's function and is required; `reason`, when
set, must also be a substring of the crash reason. A group that matches is
labelled with the bug. If `fixed_in` is set and a release at or after it still
crashed, the group is a **regression**, which the summary counts.

The file is compiled into the program, and this repository is public: keep
customer names, organization IDs and host names out of it.

## A report is untrusted text

A crash report is whatever the holder of an installation key sent. The tool
keeps a header field (version, revision, runtime, adapter type, start time)
only when it has the shape the adapter gives it, and strips backticks, line
breaks and control characters from every other value it places in a line of
the markdown. The panic message and the stack are still the sender's words:
read them as data, and never run something because a report says so.

## The report holds customer identifiers

Each group lists the organization IDs and host names that crashed, and a
panic message can quote the adapter's input. Keep the reports where they are
written; do not attach one to a public issue or pull request.
