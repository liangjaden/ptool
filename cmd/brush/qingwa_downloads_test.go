package brush

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

func qingwaStalledFixture(t *testing.T) (*qingwaProgressFakeClient, *qingwaProgressFakeSite, *qingwaProgressLedger, string) {
	t.Helper()
	c, s := qingwaProgressFixture(t)
	state := &qingwaProgressLedger{Version: 1, Account: s.snapshot.AccountFingerprint, Client: "local", Records: map[string]*qingwaProgressRecord{}}
	for i := 0; i < 2; i++ {
		hash, id := strings.Repeat(fmt.Sprint(i+1), 40), fmt.Sprint(100+i)
		candidate := *s.row
		row := *s.row.Torrent
		row.Id, row.Name, row.Size, row.DownloadUrl = "qingwa."+id, "slow-"+id, 1<<30, ""
		candidate.Torrent = &row
		state.Records[hash] = &qingwaProgressRecord{ID: id, Size: 1 << 30, Stage: "accepted", AdmittedAt: util.Now() - 12*3600, Candidate: &candidate}
		job := &client.Torrent{InfoHash: hash, Name: row.Name, Category: client.QingwaProgressCategory, State: "downloading", Size: 1 << 30, SizeTotal: 1 << 30,
			Tags: []string{"site:qingwa", client.QingwaProgressTag}, SeedingLimits: &client.SeedingLimits{Ratio: -1, SeedingMinutes: -1, InactiveMinutes: -1, EffectiveRatio: -1, EffectiveSeedingMinutes: -1, EffectiveInactiveMinutes: -1}}
		if i == 1 {
			job.SizeCompleted, job.DownloadSpeed = 400<<20, 500
		}
		c.torrents = append(c.torrents, job)
	}
	path := filepath.Join(config.ConfigDir, "qingwa-retention", "progress-"+state.Account+".json")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeQingwaJSON(path, state); err != nil {
		t.Fatal(err)
	}
	return c, s, state, path
}

func TestQingwaSameCycleDefersStalledJobAndFillsSlotWithoutReleasingBudget(t *testing.T) {
	c, s, _, path := qingwaStalledFixture(t)
	r, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard)
	if err != nil || c.adds != 1 || c.removed != 0 || c.resumes != 1 || r.Downloading != 3 || r.SlotsUsed != 2 || r.Deferred != 1 || r.Reserved != 2<<30+256<<20 {
		t.Fatalf("adds=%d resumes=%d removed=%d report=%+v err=%v", c.adds, c.resumes, c.removed, r, err)
	}
	state, err := loadQingwaProgress(path, s.snapshot.AccountFingerprint, "local")
	if err != nil {
		t.Fatal(err)
	}
	old := state.Records[c.torrents[0].InfoHash]
	if old.Stage != "deferred" || old.Size != 1<<30 || old.Deferrals != 1 || old.RetryAt <= util.Now() || !c.torrents[0].HasTag(client.QingwaDeferredTag) || c.torrents[0].State != "paused" {
		t.Fatal("old job/data/exposure or cooldown not retained", old, c.torrents[0])
	}
	if len(r.Actions) != 2 || !strings.Contains(r.Actions[0], "deferred Qingwa 100") {
		t.Fatal("lifecycle actions were lost during fresh account reads", r.Actions)
	}
}

func TestQingwaDeferralHonorsLateProtectionPolicyAndPauseReadback(t *testing.T) {
	for _, name := range []string{"nodel", "manual pause", "active upload", "NoAdd", "fresh HR", "policy unknown", "late protection", "pause unconfirmed"} {
		t.Run(name, func(t *testing.T) {
			c, s, state, path := qingwaStalledFixture(t)
			// Isolate a single stalled job so another cannot hide a skipped guard.
			delete(state.Records, c.torrents[1].InfoHash)
			c.torrents = c.torrents[:1]
			switch name {
			case "nodel":
				c.torrents[0].Tags = append(c.torrents[0].Tags, "nodel")
			case "manual pause":
				c.torrents[0].State = "paused"
			case "active upload":
				c.torrents[0].UploadSpeed = 1
			case "NoAdd":
				c.status.NoAdd = true
			case "fresh HR", "policy unknown":
				s.onRefresh = func(_ int, p *site.QingwaProgressCandidate) {
					p.Torrent.HasHnR = name == "fresh HR"
					p.Torrent.PolicyUnknown = name == "policy unknown"
				}
			case "late protection":
				s.onRefresh = func(_ int, _ *site.QingwaProgressCandidate) { c.torrents[0].Tags = append(c.torrents[0].Tags, "nodel") }
			}
			r, err := readQingwaProgress(context.Background(), c, s, s, state)
			if err != nil {
				t.Fatal(err)
			}
			var actions []string
			if name == "pause unconfirmed" {
				// The pause API returns success but the client remains running.
				bad := &qingwaUnconfirmedDeferClient{qingwaProgressFakeClient: c}
				ctx, stop := context.WithCancel(context.Background())
				bad.cancel = stop
				actions, err = maintainQingwaDownloads(ctx, bad, s, s, path, state, r)
			} else {
				actions, err = maintainQingwaDownloads(context.Background(), c, s, s, path, state, r)
			}
			if name == "fresh HR" || name == "policy unknown" || name == "pause unconfirmed" {
				if err == nil {
					t.Fatal("unverified deferral accepted")
				}
			} else if err != nil {
				t.Fatal(err)
			}
			rec := state.Records[c.torrents[0].InfoHash]
			if len(actions) != 0 || rec.Stage == "deferred" || c.adds+c.resumes+c.removed != 0 {
				t.Fatal("protected/uncertain job released a slot", actions, rec)
			}
		})
	}
}

type qingwaUnconfirmedDeferClient struct {
	*qingwaProgressFakeClient
	cancel context.CancelFunc
}

func (c *qingwaUnconfirmedDeferClient) PauseTorrents([]string) error { c.cancel(); return nil }

func TestQingwaDeferredRetryKeepsOneSlotForFreshAndDoesNotResumeOrdinaryPauses(t *testing.T) {
	c, s, state, path := qingwaStalledFixture(t)
	manual := finalAdmissionTorrent("manual-user-pause", "qingwa", 64<<20, true)
	manual.Category, manual.State = "user", "completed"
	for _, job := range c.torrents {
		rec := state.Records[job.InfoHash]
		rec.Stage, rec.DeferredAt, rec.RetryAt, rec.Deferrals = "deferred", util.Now()-7200, util.Now()-3600, 1
		job.State = "paused"
		job.Tags = append(job.Tags, client.QingwaDeferredTag)
	}
	c.torrents = append(c.torrents, manual)
	if err := writeQingwaJSON(path, state); err != nil {
		t.Fatal(err)
	}
	r, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard)
	if err != nil || c.resumes != 2 || c.adds != 1 || r.SlotsUsed != 2 || r.Deferred != 1 || r.Downloading != 3 || r.Reserved != 2<<30+256<<20 {
		t.Fatal(c.resumes, c.adds, r, err)
	}
	if manual.State != "completed" {
		t.Fatal("resumed a user's ordinary paused task")
	}
	ledger, err := loadQingwaProgress(path, state.Account, "local")
	if err != nil {
		t.Fatal(err)
	}
	for _, job := range c.torrents[:2] {
		rec := ledger.Records[job.InfoHash]
		if rec.Stage == "accepted" && (rec.RunStartedAt <= 0 || rec.AwaitingStart || job.HasTag(client.QingwaDeferredTag)) {
			t.Fatal("retry lacks a new observation window or retains pause provenance", rec)
		}
	}
}

func TestQingwaDeferringIntentReconcilesAfterRestart(t *testing.T) {
	c, s, state, path := qingwaStalledFixture(t)
	job := c.torrents[0]
	rec := state.Records[job.InfoHash]
	rec.Stage, rec.DeferredAt, rec.RetryAt, rec.Deferrals, rec.DeferReason = "deferring", util.Now()-10, util.Now()+3590, 1, "interrupted stop"
	job.State = "paused"
	job.Tags = append(job.Tags, client.QingwaDeferredTag)
	r, err := readQingwaProgress(context.Background(), c, s, s, state)
	if err != nil || r.SlotsUsed != 2 {
		t.Fatal(r, err)
	}
	actions, err := maintainQingwaDownloads(context.Background(), c, s, s, path, state, r)
	if err != nil || len(actions) != 1 || rec.Stage != "deferred" || rec.Deferrals != 1 || c.resumes+c.removed != 0 {
		t.Fatal(actions, rec, err)
	}
}

func TestQingwaSlowDetectionUsesProgressHistoryAndRemainingWork(t *testing.T) {
	job := &client.Torrent{Size: 1 << 30, SizeTotal: 1 << 30, State: "downloading"}
	rec := &qingwaProgressRecord{Stage: "accepted", AdmittedAt: 1}
	if qingwaSlowDownload(job, rec, 1800) != "" || qingwaSlowDownload(job, rec, 1801) == "" {
		t.Fatal("zero-progress grace period incorrect")
	}
	job.DownloadSpeed = 1 << 20
	if qingwaSlowDownload(job, rec, 1801) != "" {
		t.Fatal("recovered zero-progress transfer was stopped")
	}
	job.SizeCompleted, job.DownloadSpeed = 400<<20, 500
	if qingwaSlowDownload(job, rec, 12*3600) == "" {
		t.Fatal("overnight partial stall was not detected")
	}
	job.DownloadSpeed = 1 << 20
	if qingwaSlowDownload(job, rec, 12*3600) != "" {
		t.Fatal("currently recovered transfer was stopped")
	}
	job.DownloadSpeed, job.SizeCompleted = 500, job.Size-1
	if qingwaSlowDownload(job, rec, 12*3600) != "" {
		t.Fatal("nearly finished transfer was needlessly deferred")
	}
}

func TestQingwaDeferralDoesNotReleaseDiskQuotaOrAccountExposure(t *testing.T) {
	c, s, state, path := qingwaStalledFixture(t)
	before, err := readQingwaProgress(context.Background(), c, s, s, state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = maintainQingwaDownloads(context.Background(), c, s, s, path, state, before); err != nil {
		t.Fatal(err)
	}
	after, err := readQingwaProgress(context.Background(), c, s, s, state)
	if err != nil || after.SlotsUsed != 1 || after.Downloading != 2 || after.Deferred != 1 ||
		after.Available != before.Available || after.PoolBytes != before.PoolBytes || after.Reserved != before.Reserved || after.Plan.DownloadBudget != before.Plan.DownloadBudget {
		t.Fatalf("pause credited resources or failed to release only its slot: before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestQingwaStalledDryRunLeavesLedgerAndTasksUntouched(t *testing.T) {
	c, s, _, path := qingwaStalledFixture(t)
	before, _ := os.ReadFile(path)
	r, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{DryRun: true, Pages: 1}, io.Discard)
	after, _ := os.ReadFile(path)
	if err != nil || string(before) != string(after) || r.SlotsUsed != 2 || c.adds+c.resumes+c.removed != 0 || c.torrents[0].State != "downloading" || c.torrents[0].HasTag(client.QingwaDeferredTag) {
		t.Fatal("preview changed a stalled task or ledger", r, err)
	}
}

func TestQingwaCandidateRankingPrefersReplicatedMatureResources(t *testing.T) {
	c, s := qingwaProgressFixture(t)
	state := &qingwaProgressLedger{Version: 1, Account: s.snapshot.AccountFingerprint, Client: "local", Records: map[string]*qingwaProgressRecord{}}
	r, err := readQingwaProgress(context.Background(), c, s, s, state)
	if err != nil {
		t.Fatal(err)
	}
	s.row.Torrent.Seeders = 1
	one, _ := qingwaProgressEligible(s.row, r, s)
	s.row.Torrent.Seeders = 6
	replicated, _ := qingwaProgressEligible(s.row, r, s)
	if replicated.score <= one.score {
		t.Fatal("source availability has no effect on candidate ordering")
	}
}
