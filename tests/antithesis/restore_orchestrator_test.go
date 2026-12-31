//go:build antithesis

package antithesis_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestRestoreFinalizeRequiresDurableProof exercises the exact ambiguity that
// caused EN-3029: the same FailedPrecondition is returned after a restart both
// when finalization committed (the response was lost) and when it did not.
// The orchestrator must accept only the former, using the durable marker and
// checkpoint rather than the error text.
func TestRestoreFinalizeRequiresDurableProof(t *testing.T) {
	t.Parallel()

	script, err := filepath.Abs(filepath.Join("workload", "restore-orchestrator.sh"))
	require.NoError(t, err)
	require.FileExists(t, script)

	for _, tc := range []struct {
		name      string
		proof     string
		commandOK string
		wantPass  bool
	}{
		{name: "failed before commit", proof: "absent", commandOK: "no", wantPass: false},
		{name: "lost response after commit", proof: "present", commandOK: "no", wantPass: true},
		{name: "success without commit", proof: "absent", commandOK: "yes", wantPass: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			probe := `
source "$RESTORE_SCRIPT"
POD_PREFIX=ledger-test
k() {
  if [ "$1" != exec ]; then return 1; fi
  if [ "$PROOF" = present ]; then
    printf '{"lastAppliedIndex":42,"lastAppliedTimestamp":1}\n'
    return 0
  fi
  return 1
}
exec_ledgerctl() {
  if [ "$COMMAND_OK" = yes ]; then return 0; fi
  printf 'failed to preview restore: no backup downloaded; download a backup first\n'
  return 1
}
finalize_step
`
			cmd := exec.Command("bash", "-e", "-c", probe)
			cmd.Env = append(cmd.Environ(),
				"MODEL_RESTORE_REQ=/tmp/restore-request",
				"MODEL_RESTORE_RESP=/tmp/restore-response",
				"RESTORE_SCRIPT="+script,
				"PROOF="+tc.proof,
				"COMMAND_OK="+tc.commandOK,
			)
			err := cmd.Run()
			if tc.wantPass {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

// TestRestoreBackupGuardClassifiesOutput pins the pre-teardown backup guard:
// a completed checkpoint with files proceeds to teardown, unreadable output is
// an ordinary failed cycle, and a parsed result without files (the started-only
// output of a backup run without --sync) is reported as an invariant.
func TestRestoreBackupGuardClassifiesOutput(t *testing.T) {
	t.Parallel()

	script, err := filepath.Abs(filepath.Join("workload", "restore-orchestrator.sh"))
	require.NoError(t, err)
	require.FileExists(t, script)

	for _, tc := range []struct {
		name        string
		output      string
		wantFailure string
	}{
		{name: "completed with files", output: `{"filesUploaded":0,"totalFiles":8}`, wantFailure: "teardown"},
		{name: "started only", output: `{"jobId":7,"backupId":42}`, wantFailure: "invariant: completed checkpoint backup reported no files: "},
		{name: "unreadable", output: `{"totalFi`, wantFailure: "err"},
		{name: "empty", output: ``, wantFailure: "err"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			probe := `
source "$RESTORE_SCRIPT"
BACKUP_OUT=$(mktemp)
trap 'rm -f "$BACKUP_OUT" "$BACKUP_OUT.err"' EXIT
exec_ledgerctl() {
  case "$*" in *" --sync"*) ;; *) echo "backup without --sync: $*" >&2; return 1 ;; esac
  printf '%s' "$BACKUP_JSON"
}
exec 3>&1
teardown_cluster() { printf 'teardown' >&3; exit 0; }
CYCLE_FAILURE=err
do_one_restore >/dev/null && exit 1
printf '%s' "$CYCLE_FAILURE"
`
			cmd := exec.Command("bash", "-c", probe)
			cmd.Env = append(cmd.Environ(),
				"MODEL_RESTORE_REQ=/tmp/restore-request",
				"MODEL_RESTORE_RESP=/tmp/restore-response",
				"RESTORE_SCRIPT="+script,
				"BACKUP_JSON="+tc.output,
			)
			out, err := cmd.Output()
			require.NoError(t, err)
			require.Contains(t, string(out), tc.wantFailure)
			if tc.wantFailure == "err" {
				require.Equal(t, "err", string(out))
			}
		})
	}
}

// TestPodStopsRecordStopTimeBuckets pins the stop-time measurement: a ledger
// pod counts from its deletion request, not its grace deadline, until it is
// gone; a failed listing records nothing; other pods are ignored.
func TestPodStopsRecordStopTimeBuckets(t *testing.T) {
	t.Parallel()

	script, err := filepath.Abs(filepath.Join("workload", "restore-orchestrator.sh"))
	require.NoError(t, err)
	require.FileExists(t, script)

	requested := time.Date(2026, 12, 30, 16, 0, 0, 0, time.UTC)
	deadline := requested.Add(30 * time.Second).Format(time.RFC3339)
	outDir := t.TempDir()

	probe := `
source "$RESTORE_SCRIPT"
k() {
  [ "${LISTING:-}" != fail ] || return 1
  printf '%s' "$PODS"
}
PODS='{"items":[
  {"metadata":{"uid":"a","name":"ledger-ledger-0","deletionTimestamp":"'"$DEADLINE"'","deletionGracePeriodSeconds":30}},
  {"metadata":{"uid":"b","name":"ledger-ledger-1"}},
  {"metadata":{"uid":"c","name":"minio-0","deletionTimestamp":"'"$DEADLINE"'","deletionGracePeriodSeconds":30}}]}'
poll_pod_stops $(( REQUESTED + 1 ))
LISTING=fail poll_pod_stops $(( REQUESTED + 3 ))
PODS='{"items":[{"metadata":{"uid":"b","name":"ledger-ledger-1"}}]}'
poll_pod_stops $(( REQUESTED + 7 ))
poll_pod_stops $(( REQUESTED + 9 ))
`
	cmd := exec.Command("bash", "-e", "-c", probe)
	cmd.Env = append(cmd.Environ(),
		"MODEL_RESTORE_REQ=/tmp/restore-request",
		"MODEL_RESTORE_RESP=/tmp/restore-response",
		"RESTORE_SCRIPT="+script,
		"ANTITHESIS_OUTPUT_DIR="+outDir,
		"DEADLINE="+deadline,
		"REQUESTED="+strconv.FormatInt(requested.Unix(), 10),
	)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))

	emitted, err := os.ReadFile(filepath.Join(outDir, "sdk.jsonl"))
	require.NoError(t, err)
	require.JSONEq(t, `{"antithesis_assert":{
		"id":"ledger pod stop took 5-10s","message":"ledger pod stop took 5-10s",
		"assert_type":"always","display_type":"AlwaysOrUnreachable",
		"hit":true,"must_hit":false,"condition":true,
		"details":{"pod":"ledger-ledger-0","seconds":7},
		"location":{"class":"","function":"poll_pod_stops","file":"tests/antithesis/workload/restore-orchestrator.sh","begin_line":0,"begin_column":0}}}`,
		string(emitted))
}

func TestStopBucketBounds(t *testing.T) {
	t.Parallel()

	script, err := filepath.Abs(filepath.Join("workload", "restore-orchestrator.sh"))
	require.NoError(t, err)

	cmd := exec.Command("bash", "-e", "-c", `source "$RESTORE_SCRIPT"; for s in 0 1 2 24 25 400; do stop_bucket "$s"; done`)
	cmd.Env = append(cmd.Environ(),
		"MODEL_RESTORE_REQ=/tmp/restore-request",
		"MODEL_RESTORE_RESP=/tmp/restore-response",
		"RESTORE_SCRIPT="+script,
	)
	out, err := cmd.Output()
	require.NoError(t, err)
	require.Equal(t, `ledger pod stop took 0-2s
ledger pod stop took 0-2s
ledger pod stop took 2-5s
ledger pod stop took 10-25s
ledger pod stop took 25s or more
ledger pod stop took 25s or more
`, string(out))
}
