# Recover the rejected CI bot messages

For room `!m82A7i5caVq0WrL0mc:nutra.tk`, using `recover_rejected_events.sh`
(PostgreSQL only).

## Reviewed values (2026-11-30)

| Value | Meaning                                                                                   |
| ----- | ----------------------------------------------------------------------------------------- |
| 4886  | Depth of the last event to import, by itself                                              |
| 39    | Events to import before it (depths 4846–4860 and 4862–4885), one at a time in depth order |
| 17714 | Current state snapshot, compared before and after                                         |

Depth 4861 was accepted and is not imported. The script lists the 40 event IDs.
If the bot has posted past 4886, stop: the list must be extended first, because
an event which a stored event refers to does not become a latest event.

## Setup

Needs `curl`, `jq`, `awk` and `psql`.

```bash
export PSQL='ssh nightly psql -X -d dendrite'
export WORKDIR="$HOME/recovery-live"
export BASE_URL='https://YOUR_SERVER'
read -rsp 'Admin token: ' ADMIN_TOKEN; export ADMIN_TOKEN
S=scripts/recover_rejected_events.sh
```

`WORKDIR` will contain message content. Do not commit it.

## Rehearse on a copy

The rehearsal takes its baseline on the fixed build, unlike the live order: it
checks the script's steps, not the deployment.

Point `PSQL` and `BASE_URL` at the copy and use `WORKDIR="$HOME/recovery-copy"`. Block
all its outbound connections. Do not let it share the live server's message
queue or other storage. Run the fixed build, then `baseline`, `export`, `first`,
`rest`, `last` and `verify`.

## Live

1. Push the fix and wait for CI to pass.
2. Back up the database.
3. Pause the CI bot and anything else that might act on old messages.
4. `$S baseline`, **before deploying**: a new message could also trigger a state
   recalculation.
5. Deploy the fix.
6. `$S export` (dry run for review: it reads the database and writes
   `$WORKDIR/events.tsv`). Review the file.
7. `$S first`, then check that message in a client.
8. `$S rest`
9. `$S last`
10. `$S verify`, check the messages in a client, then resume what you paused.

## Stop conditions

On any `STOP`, do not skip ahead. The script stops if:

- the export differs from the reviewed IDs;
- current state differs from the baseline;
- latest events differ from the baseline before the last import;
- a response is not a single `accepted` result for the requested event;
- an event does not become unrejected, sent and visible to sync;
- after the last import, the latest events are not 4886 plus any earlier latest
  event that nothing refers to. On 2026-11-29 the only latest event was 4861,
  which later events refer to, so 4886 alone was expected.

The script cannot undo an import or check what a client shows. Check the server
log. Restoring the backup also loses anything written after it.

`last` saves the expected latest-event frontier in `$WORKDIR/expected_latest`
before importing 4886. `verify` checks both the saved state snapshot and that
frontier, in addition to the per-event database flags. If `last` stops after the
import because the room changed concurrently, inspect the actual room state and
latest events before deciding whether recovery succeeded; do not edit or replace
`expected_latest` just to make `verify` pass.

`last` writes that file before it asks you to confirm. If you did not confirm,
or the import did not happen, and the room then changed, `last` stops because
the saved baseline and expected frontier are out of date. Review the change and
check that 4886 is still rejected and has not been sent to output. Then preserve
the old baseline, record a new one, preserve the old expected frontier, and
rerun `last`:

```bash
stamp=$(date +%Y%m%d%H%M%S%N)
mv "$WORKDIR/baseline_state" "$WORKDIR/baseline_state.old.$stamp"
mv "$WORKDIR/baseline_latest" "$WORKDIR/baseline_latest.old.$stamp"
$S baseline
if [[ -e $WORKDIR/expected_latest ]]; then
  mv "$WORKDIR/expected_latest" "$WORKDIR/expected_latest.old.$stamp"
fi
$S last
```

Run `verify` before you resume anything that sends to the room. New events move
the latest events, so a later `verify` stops even after a good recovery.

`baseline` never overwrites. Reset it only after you have found and reviewed the
real change (such as a join or a new message) that moved current state or the
latest events. Then keep the old files and record a new baseline:

```bash
stamp=$(date +%Y%m%d%H%M%S%N)
mv "$WORKDIR/baseline_state" "$WORKDIR/baseline_state.old.$stamp"
mv "$WORKDIR/baseline_latest" "$WORKDIR/baseline_latest.old.$stamp"
$S baseline
```

Never reset it to get past an unexplained change. After fixing a problem, rerun
the same step; events already recovered are skipped. The exception is `last`: if
4886 is already recovered, it stops, so run `verify` and inspect the room.
