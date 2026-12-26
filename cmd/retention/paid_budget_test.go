package retention

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
)

func (f *fakeSite) GetIloliRetentionBudgetedCandidates(pages int) ([]*site.Torrent, error) {
	return f.GetIloliRetentionCandidates(pages)
}

func chargedOptions() options {
	o := defaultOptions()
	o.AllowCharged, o.ChargedBudget, o.UnpostedDownload = true, 32*gib, 100*gib
	return o
}

// Set credit so the exact rational ratio calculation has the requested bytes
// of headroom after every existing debit, before admitting any new task.
func chargedCredit(s *fakeSite, o options, headroom int64) {
	s.account.DownloadedBytes = 100 * gib
	s.account.UploadedBytes = chargedUploadRoundingGuard + 15*(s.account.DownloadedBytes+chargedDownloadRoundingGuard+o.DownloadReserve+o.UnpostedDownload+headroom+1)
}

func chargedTask(size, completed int64) *client.Torrent {
	return &client.Torrent{InfoHash: strings.Repeat("a", 40), Size: size, SizeTotal: size, SizeCompleted: completed, Tags: []string{"site:ilolicon", client.RetentionTag, config.TORRENT_NODEL_TAG, config.PRIVATE_TAG, chargedRetentionTag}, Meta: map[string]int64{"id": 1, chargedRetentionMeta: 1, chargedRetentionSizeMeta: size}}
}

func TestChargedCommitmentMetadataSurvivesActualClientNameEncoding(t *testing.T) {
	task := chargedTask(27*gib, 0)
	name := client.GenerateNameWithMeta("", task.Meta)
	_, parsed := client.ParseMetaFromName(name)
	task.Meta = parsed
	if !validChargedCommitment(task) || parsed[chargedRetentionSizeMeta] != 27*gib || parsed[chargedRetentionMeta] != 1 || parsed["id"] != 1 {
		t.Fatalf("charged commitment did not survive real client metadata encoding: %v", parsed)
	}
}

func TestChargedOptInRequiresExplicitBoundedPolicy(t *testing.T) {
	for _, change := range []func(*options){
		func(o *options) { o.ChargedBudget = 0 },
		func(o *options) { o.ChargedBudget = 32*gib + 1 },
		func(o *options) { o.UnpostedDownload = -1 },
		func(o *options) { o.DownloadReserve = 100*gib - 1 },
		func(o *options) { o.RatioFloor = 14.999 },
		func(o *options) { o.RatioFloor = math.NaN() },
		func(o *options) { o.RatioFloor = math.Inf(1) },
		func(o *options) { o.FastValidation = true },
		func(o *options) { o.AllowCharged = false },
	} {
		o := chargedOptions()
		change(&o)
		if o.validate() == nil {
			t.Fatalf("unbounded or ambiguous charged policy accepted: %+v", o)
		}
	}
	if defaultOptions().validate() != nil || chargedOptions().validate() != nil {
		t.Fatal("valid free/explicit charged policy rejected")
	}
}

func TestChargedBudgetReservesBothNewFullCommitmentAndUnfinishedBytes(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	chargedCredit(s, o, 20*gib)
	snap, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	r, err := evaluateChargedBudget(snap, o)
	if err != nil || r.Hold != "" || r.RatioHeadroom != 20*gib || r.Available != 10*gib {
		t.Fatalf("unexpected strict headroom: %+v %v", r, err)
	}
	if chargedCandidateReason(10*gib, snap, o) != "" || chargedCandidateReason(10*gib+1, snap, o) == "" || chargedCandidateReason(16*gib, snap, o) == "" {
		t.Fatal("new task did not reserve both debits or lost the one-byte boundary")
	}
	snap.Torrents = append(snap.Torrents, chargedTask(10*gib, 0))
	r, err = evaluateChargedBudget(snap, o)
	if err != nil || r.Hold != "" || r.RatioHeadroom != 0 || r.Available != 0 {
		t.Fatalf("accepted task made its own guard unsafe: %+v %v", r, err)
	}
}

func TestChargedBudgetCountsEveryIloliReservationAndNeverReleasesCompletedCharges(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	chargedCredit(s, o, 60*gib)
	f.torrents = []*client.Torrent{
		chargedTask(8*gib, 8*gib),
		{Size: 7 * gib, SizeTotal: 7 * gib, SizeCompleted: 2 * gib, State: "pausedDL", Tags: []string{"site:ilolicon"}},
		{Size: 20 * gib, SizeTotal: 20 * gib, Tags: []string{"site:another"}},
	}
	snap, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	r, err := evaluateChargedBudget(snap, o)
	if err != nil || r.Committed != 8*gib || r.Unfinished != 5*gib || r.RatioHeadroom != 47*gib || r.Available != 47*gib/2 {
		t.Fatalf("completed/paused/manual commitments escaped budget: %+v %v", r, err)
	}
	f.torrents[0].SizeCompleted = 0
	r, err = evaluateChargedBudget(snap, o)
	if err != nil || r.Committed != 8*gib || r.Unfinished != 13*gib || r.RatioHeadroom != 39*gib {
		t.Fatalf("charged unfinished reservation was silently netted out: %+v %v", r, err)
	}
}

func TestChargedCapExhaustionDoesNotMakeReservedTasksUnsafe(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	chargedCredit(s, o, 200*gib)
	f.torrents = []*client.Torrent{chargedTask(32*gib, 0)}
	snap, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	r, err := evaluateChargedBudget(snap, o)
	if err != nil || r.Committed != o.ChargedBudget || r.Available != 0 || r.Hold != "" || r.RatioHeadroom <= 0 {
		t.Fatalf("cap exhaustion incorrectly marked safe existing tasks unsafe: %+v %v", r, err)
	}
}

func TestChargedMarkersCannotFallBackToFreeWhenEvidenceIsMissing(t *testing.T) {
	for _, change := range []func(*client.Torrent){
		func(t *client.Torrent) { t.Meta = nil },
		func(t *client.Torrent) {
			t.Tags = slices.DeleteFunc(t.Tags, func(tag string) bool { return tag == chargedRetentionTag })
		},
		func(t *client.Torrent) { t.Meta[chargedRetentionSizeMeta]-- },
		func(t *client.Torrent) { t.Meta[chargedRetentionMeta] = 2 },
		func(t *client.Torrent) { delete(t.Meta, "id") },
		func(t *client.Torrent) {
			t.Tags = slices.DeleteFunc(t.Tags, func(tag string) bool { return tag == "site:ilolicon" })
		},
	} {
		f, s, _ := fixture()
		o := chargedOptions()
		chargedCredit(s, o, 200*gib)
		task := chargedTask(3*gib, 3*gib)
		change(task)
		f.torrents = []*client.Torrent{task}
		snap, err := readSnapshot(f, s, s)
		if err != nil {
			t.Fatal(err)
		}
		r, err := evaluateChargedBudget(snap, o)
		if err == nil || r.Hold != "charged_commitment_unverified" || r.Available != 0 {
			t.Fatalf("incomplete charged marker silently released credit: %+v %v", r, err)
		}
	}
}

func TestChargedAdmissionStillRejectsPurchaseHRNeutralAndInvalidMultipliers(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	chargedCredit(s, o, 200*gib)
	snap, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*site.Torrent){
		func(t *site.Torrent) { t.Paid = true }, func(t *site.Torrent) { t.Bought = true },
		func(t *site.Torrent) { t.HasHnR = true }, func(t *site.Torrent) { t.Neutral = true },
		func(t *site.Torrent) { t.DownloadMultiplier = -0.01 }, func(t *site.Torrent) { t.DownloadMultiplier = 1.01 },
		func(t *site.Torrent) { t.DownloadMultiplier = math.NaN() }, func(t *site.Torrent) { t.DownloadMultiplier = math.Inf(1) },
	} {
		c := candidate(42, 3*gib)
		c.DownloadMultiplier = 0.5
		change(c)
		if candidateReason(c, snap, o) == "" {
			t.Fatalf("unsafe counted resource admitted: %+v", c)
		}
	}
	c := candidate(42, 3*gib)
	c.DownloadMultiplier = 0.3
	if candidateReason(c, snap, o) != "" || candidateReason(c, snap, defaultOptions()) == "" {
		t.Fatal("ordinary counted admission did not remain opt-in")
	}
}

func TestChargedFullSizeBudgetDoesNotDependOnPromotionDeadline(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	chargedCredit(s, o, 200*gib)
	snap, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		multiplier float64
		deadline   int64
		want       string
	}{
		{name: "ordinary counted without promotion", multiplier: 1, deadline: -1},
		{name: "ordinary counted unknown deadline", multiplier: 1, deadline: 0},
		{name: "discount ending soon", multiplier: 0.5, deadline: snap.Now + 60},
		{name: "expired discount counted in full", multiplier: 0.3, deadline: snap.Now - 60},
		{name: "free negative deadline remains invalid", multiplier: 0, deadline: -1, want: "invalid_promotion_deadline"},
		{name: "free ending soon remains ineligible", multiplier: 0, deadline: snap.Now + 60, want: "short_promotion"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := candidate(42, 3*gib)
			c.DownloadMultiplier, c.DiscountEndTime = tc.multiplier, tc.deadline
			if got := candidateReason(c, snap, o); got != tc.want {
				t.Fatalf("promotion deadline changed full-size budget admission: got=%q want=%q", got, tc.want)
			}
		})
	}
}

func TestChargedPreviewAccumulatesFullDiscountedSizes(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	chargedCredit(s, o, 200*gib)
	for id := 1; id <= 2; id++ {
		addCandidate(t, s, id, 20*gib, 20*gib, true)
		s.candidates[len(s.candidates)-1].DownloadMultiplier = 0.3
	}
	r, err := execute(context.Background(), f, s, s, o)
	if err != nil || len(r.Candidates) != 1 || !r.Candidates[0].Charged || r.ChargedPolicy.Committed != 20*gib || f.adds != 0 || s.metadataCalls != 0 {
		t.Fatalf("preview reused discounted or unreserved credit: %+v %v", r, err)
	}
}

func TestChargedApplyRechecksExactFullSizeAndFreshAccount(t *testing.T) {
	for _, mode := range []string{"exact size grows", "account credit consumed"} {
		t.Run(mode, func(t *testing.T) {
			f, s, _ := fixture()
			o := chargedOptions()
			o.Apply, o.ChargedBudget = true, 16*gib
			chargedCredit(s, o, 200*gib)
			actual := int64(8 * gib)
			if mode == "exact size grows" {
				actual = 20 * gib
			} else {
				s.onAccount = func(call int, account *nexusphp.IloliRetentionSnapshot) {
					if call == 2 {
						account.DownloadedBytes += 300 * gib
					}
				}
			}
			addCandidate(t, s, 1, 8*gib, actual, true)
			s.candidates[0].DownloadMultiplier = 0.5
			r, err := execute(context.Background(), f, s, s, o)
			if err != nil || len(r.Candidates) != 0 || f.adds != 0 {
				t.Fatalf("stale/discounted listed budget authorized full submission: %+v %v", r, err)
			}
		})
	}
}

type ambiguousChargedClient struct{ *fakeClient }

func (f ambiguousChargedClient) AddTorrent(data []byte, o *client.TorrentOption, m map[string]int64) error {
	if err := f.fakeClient.AddTorrent(data, o, m); err != nil {
		return err
	}
	return errors.New("ambiguous response after remote acceptance")
}

func TestChargedAmbiguousSubmissionStopsAndVisibleCommitmentSurvivesRestart(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	o.Apply = true
	chargedCredit(s, o, 200*gib)
	for id := 1; id <= 2; id++ {
		addCandidate(t, s, id, 20*gib, 20*gib, true)
		s.candidates[len(s.candidates)-1].DownloadMultiplier = 1
	}
	r, err := execute(context.Background(), ambiguousChargedClient{f}, s, s, o)
	if err == nil || !strings.Contains(r.Hold, "submission failed") || f.adds != 1 || len(f.torrents) != 1 || !validChargedCommitment(f.torrents[0]) {
		t.Fatalf("ambiguous submission was retried or lost its persisted commitment: %+v %v", r, err)
	}
	f.torrents[0].SizeCompleted = f.torrents[0].Size
	r, err = execute(context.Background(), f, s, s, o)
	if err != nil || f.adds != 1 || len(r.Candidates) != 0 || r.ChargedPolicy.Committed != 20*gib {
		t.Fatalf("restart/completion/site lag released the first full-size commitment: %+v %v", r, err)
	}
}

func TestChargedBatchCannotReuseCreditAfterTaskCompletesBeforeSiteAccounting(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	o.Apply = true
	chargedCredit(s, o, 40*gib)
	for id := 1; id <= 2; id++ {
		addCandidate(t, s, id, 16*gib, 16*gib, true)
		s.candidates[len(s.candidates)-1].DownloadMultiplier = 0.5
	}
	f.onStatus = func(call int, _ *client.Status) {
		if call == 3 {
			for _, torrent := range f.torrents {
				torrent.SizeCompleted = torrent.Size
			}
		}
	}
	r, err := execute(context.Background(), f, s, s, o)
	if err != nil || f.adds != 1 || len(r.Candidates) != 1 || r.ChargedPolicy.Committed != 16*gib || r.ChargedPolicy.Unfinished != 0 || r.ChargedPolicy.Available != 12*gib {
		t.Fatalf("completion and unchanged site counters reused a committed byte: %+v %v", r, err)
	}
	if !slices.Contains(f.options[0].Tags, chargedRetentionTag) || !validChargedCommitment(f.torrents[0]) {
		t.Fatal("charged protection was not persisted in the submission")
	}
}

func TestChargedBatchStopsIfPriorCommitmentDisappearsFromFreshSnapshot(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	o.Apply = true
	chargedCredit(s, o, 200*gib)
	for id := 1; id <= 2; id++ {
		addCandidate(t, s, id, 8*gib, 8*gib, true)
		s.candidates[len(s.candidates)-1].DownloadMultiplier = 1
	}
	f.onStatus = func(call int, _ *client.Status) {
		if call == 3 {
			// Strip every charged marker. The prior accepted hash ledger must
			// still notice this, even though the general pool looks free.
			for _, torrent := range f.torrents {
				torrent.Tags = slices.DeleteFunc(torrent.Tags, func(tag string) bool { return tag == chargedRetentionTag })
				delete(torrent.Meta, chargedRetentionMeta)
				delete(torrent.Meta, chargedRetentionSizeMeta)
			}
		}
	}
	r, err := execute(context.Background(), f, s, s, o)
	if err == nil || f.adds != 1 || !strings.Contains(r.Hold, "prior addition") {
		t.Fatalf("lost prior charged evidence authorized another submission: %+v %v", r, err)
	}
}

func TestChargedRatioStrictnessUnknownRankAndLargeReservationsFailClosed(t *testing.T) {
	for _, mode := range []string{"exactly floor", "below floor", "unknown rank", "huge reservations"} {
		t.Run(mode, func(t *testing.T) {
			f, s, _ := fixture()
			o := chargedOptions()
			chargedCredit(s, o, 200*gib)
			switch mode {
			case "exactly floor":
				s.account.UploadedBytes = 15 * s.account.DownloadedBytes
			case "below floor":
				s.account.UploadedBytes = 15*s.account.DownloadedBytes - 1
			case "unknown rank":
				s.account.Rank = "unverified-special-rank"
			case "huge reservations":
				o.DownloadReserve, o.UnpostedDownload = math.MaxInt64, math.MaxInt64
			}
			snap, err := readSnapshot(f, s, s)
			if err != nil {
				t.Fatal(err)
			}
			r, _ := evaluateChargedBudget(snap, o)
			if r.Hold == "" || r.Available != 0 || chargedCandidateReason(2*gib, snap, o) == "" {
				t.Fatalf("unsafe or unknown ratio policy admitted a counted task: %+v", r)
			}
		})
	}
}

func TestChargedModeFreeAdditionCannotConsumeReservedRatioHeadroom(t *testing.T) {
	f, s, _ := fixture()
	o := chargedOptions()
	chargedCredit(s, o, 20*gib)
	snap, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	if chargedPolicyCandidateReason(20*gib, false, snap, o) != "" || chargedPolicyCandidateReason(20*gib+1, false, snap, o) == "" {
		t.Fatal("free addition in a charged cycle escaped worst-case unfinished reservation")
	}
}
