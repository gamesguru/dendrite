#!/usr/bin/env bash
# Re-import bot messages that were rejected because of an incomplete state
# snapshot. Only first, rest and last change the server. Deploy the fix first.
# PostgreSQL only. See recover_rejected_events.md.
#
#   baseline  record current state (run BEFORE deploying the fix)
#   export    save the rejected events to $WORKDIR (run before any import)
#   first     import the earliest event only
#   rest      import everything else except the last event
#   last      import the last event, on its own
#   verify    check every exported event
#
# Environment:
#   BASE_URL     e.g. https://your.server (imports only)
#   ADMIN_TOKEN  admin access token (imports only)
#   PSQL         default: "psql -X -d dendrite"; remote: "ssh nightly psql -X -d dendrite"
#   WORKDIR      default: ./recovery. Use a different one for the copy and for live.
set -euo pipefail

ROOM='!m82A7i5caVq0WrL0mc:nutra.tk'
SENDER='@bot:nutra.tk'
MIN_DEPTH=4846
MAX_DEPTH=4886
# Current state when reviewed on 2026-11-30.
REVIEWED_STATE=17714
# The reviewed events in import order. The last one is imported on its own.
# shellcheck disable=SC2016 # Event IDs start with a literal $.
EXPECTED_IDS=(
	'$v4UGKzaddj2EJNrKFkuGxHBt5Ez2DS6tAxiqh-R5MZI' # 4846
	'$S6VD8UzqJMwqtfLJeehoFvHFJCZyzOVmykeDK2RMgbI' # 4847
	'$7ZvDeuwAJtUHbcIwrKTsazJHN_KjhI3MRj7g_Pov69E' # 4848
	'$r80O6YvYqL-cHufjOZg91GJX12CWTo6ecl4HiaiDTm8' # 4849
	'$duvmZL_V8zbOk2OMPW0xwWtSegSEx9ukPv-MSXrkOkk' # 4850
	'$AMOyzYW5AcFNL1Xx8jxswcXeDeqDEwPKvOgzBQvWOz0' # 4851
	'$v5tsgSritlFLRSjlncGVzTO_RvomZnpmoxxba2U_o0Q' # 4852
	'$eswMGTDCwsFIDaXtq_cMpgf_mautClgvV7KONmNo-TU' # 4853
	'$c-6-4E1tEI8I_Hln2X9DrwgZN9Q6uWJmtIgiIlJfSyk' # 4854
	'$BqZqcmWqNprTsDIVWD1ypEk58_TMD-DGBO3QodARZQQ' # 4855
	'$LNP7q4MNzWNsgZrTCtqBURpHaOW-kBchLKifGgRbQDs' # 4856
	'$-fznY79PvtXcklbKyq3AWVHJcwL5LBLBXzcTzuI7qvQ' # 4857
	'$pywKh4kosAlm-LEiCvdkANNevamYA82hm7DY1a6hDnA' # 4858
	'$Vr-gVQslphSCH5la8BluPI87MWZ20gu396gi6hcPR6Q' # 4859
	'$0cH-L5dYRuaM7elkUgXtX3yqH1YqJyDU4LXDghA00OE' # 4860
	'$02g_jQN0GwGgXes-asFsQ9v9Ne_NFgl5I2AF5aS95Do' # 4862
	'$1rA4IDbILd--0RK0QFaiPr40Tvs_2ugd8ImqYEM8yvc' # 4863
	'$lIbScu-2JKYQB5xxCb-R_DcksdTX00zUch1u1kdXZyg' # 4864
	'$j7Sy1CTgsjiL4VO88k5IkKtz3Bl68fRyI00MKLzDKBg' # 4865
	'$oAJ2wx_R3eNVg6nrhSdQfmVHs4SDdiEq4mUtPp9qNSU' # 4866
	'$a1FZpNpOKCuz9MbpiX9ML6yrGkBk6slfL78xW_38Bn0' # 4867
	'$3SYw2Iv7I0xRfi5dCfpiPxySbKDLti1h0XHoyPrCl8c' # 4868
	'$Py_RHMVlcoQXXvyWLULQe6wbR_lKzuElYCPhVAx011E' # 4869
	'$OmMUbGd5yd0Q9MGNKC3dOnMTb_M2pjifBxvGzPkIrcQ' # 4870
	'$9_m3N0RhBC5gE-xPIonlmnum1Mqw_R0I8rCkhCBaP_c' # 4871
	'$qOvyrCUQ9c9dHvtdFBBJmCu_WiZE7ztZYnUHW_4kERQ' # 4872
	'$xB9-XMYDkmnHVaAnTN-kYO04IEqvcGguRVst0S7r9ms' # 4873
	'$7WWtVcgRi16O75pv5VTIlayCOYFztVU5ANg4R5oeqi8' # 4874
	'$XYHSCMxOWdyhAEGFCyt-h6EcrCTpeZBbHa4aqiihInQ' # 4875
	'$k9M1mJ1hd6-K1Z9vtldAPvIzVafLXJaZxyiTNKnZ-qQ' # 4876
	'$F2lSX0whi7_g3o_JK39BBHsZqQWN6ebGo-T-9qON40I' # 4877
	'$qPhQ1yPy_K33quzqzagJlCn0nDzplb-VmSYFWhjgSDU' # 4878
	'$4znTDYJ8HyLB-meCnpt_t5Tb4rFX6Khcc4p65jk6H-g' # 4879
	'$2dn02O6ehbr7QQdE2Mm71hngG3VXOVXapBtHy-Mnhhc' # 4880
	'$lZHYpnF27dXc0-GwauZPQyWYXtWkBBD9XcISIs6Pi_k' # 4881
	'$MDytwn2ZXWgUcyCVHCenjUp0uKng8K-cVeFJeG1NehY' # 4882
	'$YDAQ1XiddEyitDwgRgV-M1rS17bZ66_M7A8fo1XpGpY' # 4883
	'$bPPYwdPurU43UGt_qFm2ROP13d1yeVrvZI2VMFNe0FA' # 4884
	'$66Av1Jp_Rz_ISO0cZfpGAT0vueQUgLqiwdmN98VtlI8' # 4885
	'$vqMTPH1HZ1nF1_hlDX0sdBzx4eoH2epxNfQhbAxH7DM' # 4886
)
PSQL=${PSQL:-psql -X -d dendrite}
WORKDIR=${WORKDIR:-./recovery}

die() {
	echo "STOP: $*" >&2
	exit 1
}

# SQL goes over stdin, so ssh needs no extra quoting. The session is read-only.
query() {
	# shellcheck disable=SC2086 # PSQL is a command with arguments.
	# Options with spaces would not survive ssh, so set the separator over stdin.
	printf '%s\n' '\set ON_ERROR_STOP on' "\\pset fieldsep ' '" \
		'SET default_transaction_read_only = on;' "$1" |
		$PSQL -q -A -t
}

state_snapshot() {
	query "SELECT state_snapshot_nid FROM roomserver_rooms WHERE room_id = '$ROOM';"
}

latest_events() {
	query "SELECT e.event_id FROM roomserver_rooms r
	       JOIN roomserver_events e ON e.event_nid = ANY(r.latest_event_nids)
	       WHERE r.room_id = '$ROOM';" | LC_ALL=C sort
}

# What the latest events should be after importing $1: $1 itself, plus any
# current latest event that no stored event refers to.
latest_events_after() {
	local kept
	kept=$(query "SELECT e.event_id FROM roomserver_rooms r
	       JOIN roomserver_events e ON e.event_nid = ANY(r.latest_event_nids)
	       WHERE r.room_id = '$ROOM' AND NOT EXISTS
	         (SELECT 1 FROM roomserver_previous_events p WHERE p.previous_event_id = e.event_id);") ||
		die "could not read the latest events for the expected frontier"
	printf '%s\n%s\n' "$1" "$kept" | sed '/^$/d' | LC_ALL=C sort -u
}

# Prints: rejected sent_to_output sync_row_visible (each t or f)
event_status() {
	query "SELECT e.is_rejected, e.sent_to_output,
	         EXISTS (SELECT 1 FROM syncapi_output_room_events o
	                 WHERE o.event_id = e.event_id AND NOT o.exclude_from_sync)
	       FROM roomserver_events e WHERE e.event_id = '$1';"
}

check_state() {
	local now
	now=$(state_snapshot)
	[[ $now == "$(<"$WORKDIR/baseline_state")" ]] ||
		die "current state changed: $(<"$WORKDIR/baseline_state") -> $now. If a reviewed real change explains it, see 'Stop conditions' in the runbook."
}

check_latest() {
	local now
	now=$(latest_events) || die "could not read the latest events"
	[[ $now == "$(<"$WORKDIR/baseline_latest")" ]] ||
		die "latest events differ from the baseline. If a reviewed new event explains it, see 'Stop conditions' in the runbook."
}

# Sync consumes the roomserver output separately, so wait a little for it.
wait_recovered() {
	local status=""
	for _ in $(seq 30); do
		status=$(event_status "$1")
		[[ $status == "f t t" ]] && return 0
		sleep 1
	done
	die "$1 not recovered (rejected sent visible = $status). It may have been soft-failed; check the server log."
}

import_one() {
	local id=$1 response outcome
	if [[ $(event_status "$id") == "f t t" ]]; then
		echo "already recovered: $id"
		return
	fi
	check_state
	check_latest
	# The token is passed through a file descriptor to keep it out of `ps`.
	response=$(awk -F '\t' -v id="$id" '$1 == id { sub(/^[^\t]*\t/, ""); print }' "$WORKDIR/events.tsv" |
		curl -sS --fail-with-body -X POST \
			-H @<(printf 'Authorization: Bearer %s\n' "$ADMIN_TOKEN") \
			--data-binary @- \
			"${BASE_URL%/}/_zendrite/admin/importEvents/$(jq -rn --arg r "$ROOM" '$r|@uri')") ||
		die "request failed for $id: $response"
	echo "$response" >>"$WORKDIR/import.log"
	outcome=$(jq -r '.results[0].outcome' <<<"$response")
	jq -e --arg id "$id" '(.results | length == 1) and .results[0].event_id == $id' \
		<<<"$response" >/dev/null || die "unexpected response for $id: $response"
	[[ $outcome == accepted ]] || die "$id: $response"
	wait_recovered "$id"
	check_state
	# Only the last event should change the latest events; 'last' checks that.
	[[ $id == "${EXPECTED_IDS[-1]}" ]] || check_latest
	echo "recovered: $id"
}

matches_reviewed_ids() {
	[[ $1 == "$(printf '%s\n' "${EXPECTED_IDS[@]}")" ]]
}

check_export() {
	matches_reviewed_ids "$(cut -f1 "$WORKDIR/events.tsv")" ||
		die "$WORKDIR/events.tsv does not match the reviewed event IDs"
}

need_import_setup() {
	: "${BASE_URL:?set BASE_URL}" "${ADMIN_TOKEN:?set ADMIN_TOKEN}"
	[[ -s $WORKDIR/events.tsv ]] || die "run 'export' first"
	[[ -s $WORKDIR/baseline_state && -s $WORKDIR/baseline_latest ]] || die "run 'baseline' first"
	check_export
}

for tool in curl jq awk; do
	command -v "$tool" >/dev/null || die "$tool is not installed"
done
umask 077
mkdir -p "$WORKDIR"

case ${1:-} in
baseline)
	[[ ! -e $WORKDIR/baseline_state && ! -e $WORKDIR/baseline_latest ]] ||
		die "a baseline exists in $WORKDIR; not overwriting it"
	# Query both before writing, so a failed query leaves no partial baseline.
	state=$(state_snapshot)
	latest=$(latest_events)
	[[ -n $state && -n $latest ]] || die "room not found or has no latest events"
	printf '%s\n' "$state" >"$WORKDIR/baseline_state"
	printf '%s\n' "$latest" >"$WORKDIR/baseline_latest"
	echo "current state: $(<"$WORKDIR/baseline_state")"
	[[ $(<"$WORKDIR/baseline_state") == "$REVIEWED_STATE" ]] ||
		echo "WARNING: it was $REVIEWED_STATE when reviewed. Find out why before importing."
	echo "latest events:"
	cat "$WORKDIR/baseline_latest"
	;;
export)
	[[ ! -e $WORKDIR/events.tsv ]] || die "$WORKDIR/events.tsv exists; not overwriting it"
	rows=$(query "\\pset fieldsep '\\t'
	  -- Narrow the rows before any JSON cast: event JSON elsewhere can hold
	  -- escapes that jsonb rejects.
	  WITH candidates AS MATERIALIZED (
	    SELECT e.event_id, e.depth, j.event_json
	    FROM roomserver_events e
	    JOIN roomserver_rooms r USING (room_nid)
	    JOIN roomserver_event_types t USING (event_type_nid)
	    JOIN roomserver_event_json j USING (event_nid)
	    WHERE r.room_id = '$ROOM' AND e.is_rejected AND NOT e.sent_to_output
	      AND e.depth BETWEEN $MIN_DEPTH AND $MAX_DEPTH
	      AND t.event_type = 'm.room.message')
	  SELECT event_id, event_json
	  FROM candidates
	  WHERE event_json::jsonb->>'sender' = '$SENDER'
	  ORDER BY depth, event_id;")
	matches_reviewed_ids "$(cut -f1 <<<"$rows")" ||
		die "the query did not return exactly the ${#EXPECTED_IDS[@]} reviewed events"
	printf '%s\n' "$rows" >"$WORKDIR/events.tsv"
	echo "saved ${#EXPECTED_IDS[@]} events to $WORKDIR/events.tsv (contains message content)"
	cut -f1 "$WORKDIR/events.tsv"
	;;
first)
	need_import_setup
	import_one "$(head -n1 "$WORKDIR/events.tsv" | cut -f1)"
	echo "Now check this message in a client before running 'rest'."
	;;
rest)
	need_import_setup
	mapfile -t ids < <(cut -f1 "$WORKDIR/events.tsv")
	[[ $(event_status "${ids[0]}") == "f t t" ]] || die "run 'first' first"
	read -rp "Does the first message show correctly in a client? Type yes: " answer
	[[ $answer == yes ]] || die "not confirmed"
	for id in "${ids[@]:1:${#ids[@]}-2}"; do
		import_one "$id"
	done
	echo "All but the last are recovered. Next: 'last'."
	;;
last)
	need_import_setup
	mapfile -t ids < <(cut -f1 "$WORKDIR/events.tsv")
	for id in "${ids[@]:0:${#ids[@]}-1}"; do
		[[ $(event_status "$id") == "f t t" ]] || die "$id is not recovered; run 'rest' first"
	done
	last=${ids[-1]}
	[[ $(event_status "$last") != "f t t" ]] ||
		die "$last is already recovered. Run 'verify' and inspect the room's latest events."
	check_state
	check_latest
	expected_latest=$(latest_events_after "$last")
	[[ -n $expected_latest ]] || die "could not calculate the expected latest events"
	if [[ -e $WORKDIR/expected_latest ]]; then
		[[ $(<"$WORKDIR/expected_latest") == "$expected_latest" ]] ||
			die "$WORKDIR/expected_latest differs from the current expected frontier; review before retrying"
	else
		printf '%s\n' "$expected_latest" >"$WORKDIR/expected_latest"
	fi
	echo "Before: state $(state_snapshot); latest:"
	latest_events
	echo "Expected latest afterwards:"
	echo "$expected_latest"
	read -rp "Import the last event? Type yes: " answer
	[[ $answer == yes ]] || die "not confirmed"
	import_one "$last"
	echo "After: state $(state_snapshot); latest:"
	latest_events
	if ! latest=$(latest_events); then
		die "could not query latest events after importing $last"
	fi
	[[ $latest == "$expected_latest" ]] ||
		die "$last was imported, but the latest events are not as expected. Inspect the room before resuming anything."
	;;
verify)
	[[ -s $WORKDIR/events.tsv ]] || die "run 'export' first"
	[[ -s $WORKDIR/expected_latest ]] || die "run 'last' first to save the expected latest events"
	check_export
	check_state
	if ! latest=$(latest_events); then
		die "could not query latest events during verification"
	fi
	[[ $latest == "$(<"$WORKDIR/expected_latest")" ]] ||
		die "latest events differ from the saved expected frontier"
	bad=0
	while IFS=$'\t' read -r id _; do
		status=$(event_status "$id" </dev/null)
		echo "$id rejected/sent/visible: $status"
		[[ $status == "f t t" ]] || bad=$((bad + 1))
	done <"$WORKDIR/events.tsv"
	[[ $bad == 0 ]] || die "$bad events are not recovered"
	echo "All recovered in the database. Also confirm them in a client."
	;;
*)
	sed -n '2,17p' "$0"
	exit 1
	;;
esac
