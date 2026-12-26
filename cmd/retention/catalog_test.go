package retention

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
)

type sourceRangeSite struct {
	*fakeSite
	queries [][3]int64
}

type catalogMetadataSite struct {
	*fakeSite
	afterMetadata func()
}

func (p *catalogMetadataSite) GetIloliRetentionMetadata(id string) ([]byte, error) {
	contents, err := p.fakeSite.GetIloliRetentionMetadata(id)
	if p.afterMetadata != nil {
		p.afterMetadata()
	}
	return contents, err
}

func (p *sourceRangeSite) GetIloliRetentionCandidatesWithSeederRange(pages int, low, high int64) ([]*site.Torrent, error) {
	p.queries = append(p.queries, [3]int64{int64(pages), low, high})
	return p.fakeSite.GetIloliRetentionCandidates(pages)
}

func (p *sourceRangeSite) GetIloliRetentionBudgetedCandidatesWithSeederRange(pages int, low, high int64) ([]*site.Torrent, error) {
	return p.GetIloliRetentionCandidatesWithSeederRange(pages, low, high)
}

func TestCatalogReportsAllIndividuallyEligibleWithoutJointReservation(t *testing.T) {
	f, p, o := fixture()
	o.Catalog, o.PoolSize, o.MaxAdd = true, 12*gib, 1
	for id := 1; id <= 5; id++ {
		addCandidate(t, p, id, 8*gib, 8*gib, true)
	}
	r, err := execute(context.Background(), f, p, p, o)
	if err != nil || len(r.Candidates) != 5 || r.Mode != "catalog" || r.CandidateScope != "individually_eligible" {
		t.Fatalf("catalog truncated independently eligible candidates: %+v err=%v", r, err)
	}
	if f.adds != 0 || p.metadataCalls != 0 || r.PilotBytes != 0 || r.Downloading != 0 {
		t.Fatal("catalog changed the client or claimed joint reservations")
	}
	if r.FeaturedA != p.account.FeaturedA || r.FormulaE != p.account.FormulaE || r.FormulaD != p.account.FormulaD {
		t.Fatal("catalog formula context differs from the account snapshot")
	}
	for _, c := range r.Candidates {
		h, _ := nexusphp.IloliSeederFactor(c.Seeders + 1)
		wantA := 8 * h // All fixtures are older than one week and smaller than 27GiB.
		wantMarginal := r.FormulaE * math.Log1p(wantA/(r.FormulaD+r.FeaturedA))
		if math.Abs(c.FormulaAContribution-wantA) > 1e-12 || math.Abs(c.EstimatedPoints-wantMarginal) > 1e-12 || c.AgeWeeks < 19.9 {
			t.Fatalf("candidate formula did not use size, torrent age and N+1: %+v", c)
		}
		if c.MetadataVerified || c.Added || c.InfoHash != "" {
			t.Fatal("listing catalog claimed metadata evidence")
		}
	}
}

func TestCandidateIDNeverFallsBackToAnotherCandidate(t *testing.T) {
	for _, mode := range []string{"preview", "catalog", "apply"} {
		for _, id := range []string{"2", "404"} {
			t.Run(mode+id, func(t *testing.T) {
				f, p, o := fixture()
				o.CandidateID, o.Apply, o.Catalog = id, mode == "apply", mode == "catalog"
				addCandidate(t, p, 1, 12*gib, 12*gib, true)
				addCandidate(t, p, 2, 8*gib, 8*gib, true)
				r, err := execute(context.Background(), f, p, p, o)
				if err != nil {
					t.Fatal(err)
				}
				if id == "404" {
					if len(r.Candidates) != 0 || p.metadataCalls != 0 || f.adds != 0 {
						t.Fatal("missing requested ID substituted another candidate")
					}
				} else if len(r.Candidates) != 1 || r.Candidates[0].ID != id {
					t.Fatalf("exact requested ID ignored: %+v", r)
				}
			})
		}
	}
}

func TestVerifiedCatalogUsesExactMetadataAndInitialPlanningEvidenceWithoutMutation(t *testing.T) {
	f, p, o := fixture()
	o.Catalog, o.VerifyMetadata, o.CandidateID = true, true, "42"
	addCandidate(t, p, 1, 16*gib, 16*gib, true)
	addCandidate(t, p, 42, 8*gib, 9*gib+123, true)
	r, err := execute(context.Background(), f, p, p, o)
	if err != nil || len(r.Candidates) != 1 || p.metadataCalls != 1 || p.metadataIDs[0] != "42" || p.candidateCalls != 1 || p.accountCalls != 1 || f.statusCalls != 1 || f.adds != 0 || r.CandidateScope != "metadata_verified_plan_only" {
		t.Fatalf("metadata catalog was not read-only and bounded: %+v err=%v", r, err)
	}
	info, err := parsePrivateMetadata(p.metadata["ilolicon.42"])
	if err != nil {
		t.Fatal(err)
	}
	c := r.Candidates[0]
	if !c.MetadataVerified || c.Added || c.Size != info.Size || c.InfoHash != info.InfoHash {
		t.Fatalf("catalog did not expose exact metadata identity: %+v", c)
	}
	var out bytes.Buffer
	if err := printReport(&out, r, true); err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"sensitive-title", "announce", "Cookie", "Authorization"} {
		if strings.Contains(out.String(), secret) {
			t.Fatalf("catalog leaked %q", secret)
		}
	}
}

func TestVerifiedCatalogCannotUseAccountThatExpiredDuringMetadataPlanning(t *testing.T) {
	f, p, o := fixture()
	o.Catalog, o.VerifyMetadata, o.CandidateID = true, true, "42"
	addCandidate(t, p, 42, 8*gib, 8*gib, true)
	provider := &catalogMetadataSite{fakeSite: p, afterMetadata: func() { p.account.ObservedAt = time.Now().Unix() - 301 }}
	r, err := execute(context.Background(), f, provider, provider, o)
	if err == nil || r.Hold != "Iloli account evidence is stale or incomplete" || len(r.Candidates) != 0 || p.accountCalls != 1 || f.adds != 0 {
		t.Fatalf("expired planning baseline was accepted or relabeled fresh: %+v err=%v", r, err)
	}
}

func TestApplyFreshGuardsRemainSeparateFromReadOnlyMetadataPlan(t *testing.T) {
	for _, catalog := range []bool{false, true} {
		for _, reason := range []string{"seeder_range", "short_promotion", "unknown_promotion_deadline", "candidate_changed"} {
			t.Run(fmt.Sprintf("catalog=%v/%s", catalog, reason), func(t *testing.T) {
				f, p, o := fixture()
				o.Catalog, o.VerifyMetadata, o.Apply = catalog, catalog, !catalog
				o.CandidateID, o.MinSeeders, o.MaxSeeders = "42", 2, 3
				o.MinFreeRemaining = 96 * time.Hour
				addCandidate(t, p, 42, 8*gib, 8*gib, true)
				p.candidates[0].DiscountEndTime = time.Now().Add(120 * time.Hour).Unix()
				p.onCandidates = func(call int, rows []*site.Torrent) []*site.Torrent {
					if call != 2 {
						return rows
					}
					fresh := *rows[0]
					switch reason {
					case "seeder_range":
						fresh.Seeders = 4
					case "short_promotion":
						fresh.DiscountEndTime = time.Now().Add(95 * time.Hour).Unix()
					case "unknown_promotion_deadline":
						fresh.DiscountEndTime = 0
					case "candidate_changed":
						return nil
					}
					return []*site.Torrent{&fresh}
				}
				provider := &sourceRangeSite{fakeSite: p}
				r, err := execute(context.Background(), f, provider, provider, o)
				if catalog {
					// Catalog labels the initial listing as a plan only. It neither
					// promises current admission nor makes a redundant second read.
					if err != nil || r.CandidateScope != "metadata_verified_plan_only" || len(r.Candidates) != 1 || !r.Candidates[0].MetadataVerified || r.Candidates[0].Added || f.adds != 0 || p.metadataCalls != 1 || len(provider.queries) != 1 {
						t.Fatalf("catalog discarded metadata or claimed admission: %+v err=%v", r, err)
					}
					return
				}
				if err != nil || len(r.Candidates) != 0 || r.Rejected[reason] != 1 || f.adds != 0 || p.metadataCalls != 1 {
					t.Fatalf("fresh guard failed: %+v err=%v", r, err)
				}
				if len(provider.queries) != 2 || provider.queries[0] != [3]int64{3, 2, 3} || provider.queries[1] != provider.queries[0] {
					t.Fatal("initial and fresh query did not preserve both source bounds")
				}
			})
		}
	}
}

func TestApplyBindsPlannedMetadataChargedStateAndGuardDeadline(t *testing.T) {
	for _, change := range []string{"none", "hash", "size", "charged", "earlier_deadline", "unknown_deadline"} {
		t.Run(change, func(t *testing.T) {
			f, p, _ := fixture()
			o := chargedOptions()
			chargedCredit(p, o, 200*gib)
			o.Apply, o.CandidateID = true, "42"
			addCandidate(t, p, 42, 8*gib, 8*gib, true)
			info, _ := parsePrivateMetadata(p.metadata["ilolicon.42"])
			o.ExpectedInfoHash, o.ExpectedSize = info.InfoHash, info.Size
			free := false
			o.ExpectedCharged = &free
			o.FreeDeadlineNotBefore = time.Now().Add(120*time.Hour).Unix() - 120
			p.candidates[0].DiscountEndTime = o.FreeDeadlineNotBefore + 120
			if change == "hash" {
				o.ExpectedInfoHash = strings.Repeat("a", 40)
			} else if change == "size" {
				o.ExpectedSize++
			}
			p.onCandidates = func(call int, rows []*site.Torrent) []*site.Torrent {
				if call != 2 {
					return rows
				}
				fresh := *rows[0]
				switch change {
				case "charged":
					fresh.DownloadMultiplier = 1
				case "earlier_deadline":
					fresh.DiscountEndTime = o.FreeDeadlineNotBefore - 1
				case "unknown_deadline":
					fresh.DiscountEndTime = 0
				default:
					fresh.DiscountEndTime = o.FreeDeadlineNotBefore // Allow conservative countdown drift.
				}
				return []*site.Torrent{&fresh}
			}
			r, err := execute(context.Background(), f, p, p, o)
			if err != nil {
				t.Fatal(err)
			}
			if change == "none" {
				if f.adds != 1 || len(r.Candidates) != 1 || r.Candidates[0].InfoHash != o.ExpectedInfoHash || r.Candidates[0].Size != o.ExpectedSize || r.Candidates[0].Charged {
					t.Fatalf("safe bound plan not honored: %+v", r)
				}
			} else if f.adds != 0 || len(r.Candidates) != 0 || len(r.Rejected) == 0 {
				t.Fatalf("changed plan was submitted: %+v", r)
			}
		})
	}
}

func TestCatalogAndPlanOptionsFailClosed(t *testing.T) {
	for _, mutate := range []func(*options){
		func(o *options) { o.Catalog, o.Apply = true, true },
		func(o *options) { o.Catalog, o.StatusOnly = true, true },
		func(o *options) { o.VerifyMetadata = true },
		func(o *options) { o.Catalog, o.VerifyMetadata = true, true },
		func(o *options) { o.CandidateID = "0" },
		func(o *options) { o.CandidateID = "01" },
		func(o *options) { o.CandidateID = "https://secret" },
		func(o *options) { o.MaxSeeders = 6 },
		func(o *options) { o.MinSeeders, o.MaxSeeders = 4, 3 },
		func(o *options) { o.MinFreeRemaining = 23 * time.Hour },
		func(o *options) { o.ExpectedInfoHash = strings.Repeat("a", 40) },
		func(o *options) { o.ExpectedSize = 8 * gib },
		func(o *options) { value := false; o.ExpectedCharged = &value },
		func(o *options) { o.FreeDeadlineNotBefore = time.Now().Unix() },
	} {
		f, p, o := fixture()
		mutate(&o)
		if _, err := execute(context.Background(), f, p, p, o); err == nil || p.accountCalls != 0 || f.adds != 0 {
			t.Fatal("invalid catalog or plan options did not fail before network access")
		}
	}
}

func TestReadOnlyCatalogSkipsSharedLockWhileApplyAndPreviewKeepIt(t *testing.T) {
	for _, mode := range []string{"preview", "apply", "status", "catalog", "verify"} {
		o := defaultOptions()
		o.Apply, o.StatusOnly = mode == "apply", mode == "status"
		o.Catalog = mode == "catalog" || mode == "verify"
		if mode == "verify" {
			o.VerifyMetadata, o.CandidateID = true, "42"
		}
		if err := o.validate(); err != nil {
			t.Fatal(err)
		}
		if got, want := retentionClientLockRequired(o), mode == "preview" || mode == "apply"; got != want {
			t.Fatalf("mode %s shared-lock decision=%v want=%v", mode, got, want)
		}
	}
	oldCLI := cli
	defer func() { cli = oldCLI }()
	cli = defaultOptions()
	cli.Catalog, cli.Apply = true, true
	// Invalid Catalog+Apply must fail before even creating a real client; it
	// cannot use the read-only lock exemption to reach the submission path.
	err := run(&cobra.Command{}, []string{"nonexistent-client", "nonexistent-site"})
	if err == nil || !strings.Contains(err.Error(), "catalog is read-only") {
		t.Fatalf("incompatible catalog/apply escaped pre-client validation: %v", err)
	}
}

func TestPreExecutionLockFailureProducesSafeNoSubmissionReceipt(t *testing.T) {
	for _, apply := range []bool{false, true} {
		o := defaultOptions()
		o.Apply, o.JSON = apply, true
		var out bytes.Buffer
		err := reportRetentionLockFailure(&out, o)
		if err == nil || err.Error() != "shared client lock unavailable" {
			t.Fatalf("unexpected lock failure: %v", err)
		}
		var r report
		if err := json.Unmarshal(out.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		wantMode := "preview"
		if apply {
			wantMode = "apply"
		}
		if r.Mode != wantMode || r.Hold != "shared client lock unavailable" || r.Candidates == nil || len(r.Candidates) != 0 {
			t.Fatalf("lock failure lacks a complete no-submission receipt: %+v", r)
		}
	}
}
