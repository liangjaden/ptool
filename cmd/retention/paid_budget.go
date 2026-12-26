package retention

import (
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
)

const (
	chargedRetentionTag = "_retention_charged"
	// qBittorrent metadata is encoded in its name as key_value. Keys must
	// contain no underscores because the shared parser splits on underscores.
	chargedRetentionMeta     = "rcharged"
	chargedRetentionSizeMeta = "rcsize"
	maxChargedBudget         = 32 * gib
	// The live upload counter is displayed in TiB, while download is in GiB.
	// Reserve an entire last displayed unit rather than assuming exact bytes.
	chargedUploadRoundingGuard   = (1024*gib + 99) / 100
	chargedDownloadRoundingGuard = (gib + 99) / 100
)

type chargedBudgetReport struct {
	AllowCharged     bool    `json:"allow_charged"`
	RatioFloor       float64 `json:"ratio_floor"`
	DownloadReserve  int64   `json:"download_reserve_bytes"`
	UnpostedDownload int64   `json:"unposted_download_guard_bytes"`
	Budget           int64   `json:"charged_budget_bytes"`
	Committed        int64   `json:"charged_committed_bytes"`
	Unfinished       int64   `json:"iloli_unfinished_worst_case_bytes"`
	RatioHeadroom    int64   `json:"ratio_headroom_bytes"`
	Available        int64   `json:"charged_available_bytes"`
	Hold             string  `json:"hold,omitempty"`
}

func (o options) validateChargedPolicy() error {
	if !o.AllowCharged {
		if o.ChargedBudget != 0 {
			return fmt.Errorf("charged-budget requires --allow-charged")
		}
		return nil
	}
	if o.FastValidation || o.ChargedBudget <= 0 || o.ChargedBudget > maxChargedBudget || o.DownloadReserve < 100*gib || o.UnpostedDownload < 0 || o.RatioFloor < 15 || math.IsNaN(o.RatioFloor) || math.IsInf(o.RatioFloor, 0) {
		return fmt.Errorf("charged admissions require ordinary profile, explicit budget at most 32GiB, reserve at least 100GiB, explicit unposted guard and finite ratio floor at least 15")
	}
	return nil
}

func chargedMarker(t *client.Torrent) bool {
	return t != nil && (slices.Contains(t.Tags, chargedRetentionTag) || t.Meta[chargedRetentionMeta] != 0 || t.Meta[chargedRetentionSizeMeta] != 0)
}

func validChargedCommitment(t *client.Torrent) bool {
	return t != nil && t.Size > 0 && t.Size == t.SizeTotal && isIloli(t) &&
		slices.Contains(t.Tags, client.RetentionTag) && slices.Contains(t.Tags, chargedRetentionTag) &&
		slices.Contains(t.Tags, config.TORRENT_NODEL_TAG) && slices.Contains(t.Tags, config.PRIVATE_TAG) &&
		t.Meta["id"] > 0 && t.Meta[chargedRetentionMeta] == 1 && t.Meta[chargedRetentionSizeMeta] == t.SizeTotal
}

// These are the dated, known ordinary Iloli ranks. An unknown/special rank
// cannot authorize spending credit based on an assumed downgrade threshold.
func chargedRankFloor(rank string) (float64, bool) {
	known := map[string]float64{
		"平民": 0, "peasant": 0,
		"初级魔法少女": 0, "user": 0,
		"有点经验的魔法少女": 1.05, "power user": 1.05,
		"高级魔法少女": 1.55, "elite user": 1.55,
		"疯狂魔法少女": 2.05, "crazy user": 2.05,
		"超级疯狂的魔法少女": 2.55, "insane user": 2.55,
		"经验丰富的魔法少女": 3.05, "veteran user": 3.05,
		"极限魔法少女": 3.55, "extreme user": 3.55,
		"终极魔法少女": 4.05, "ultimate user": 4.05,
		"尼克斯大师": 4.55, "nexus master": 4.55,
	}
	v, ok := known[strings.ToLower(strings.TrimSpace(rank))]
	return v, ok
}

func chargedPolicyStatus(s snapshot, o options) chargedBudgetReport {
	r, _ := evaluateChargedBudget(s, o)
	return r
}

// evaluateChargedBudget never credits future uploads, estimated discounts or
// apparent site catch-up. Full charged commitments survive completion and are
// intentionally also covered by the separate unfinished reservation and the
// operator's unposted guard. This conservative stage does not release a ledger.
func evaluateChargedBudget(s snapshot, o options) (chargedBudgetReport, error) {
	r := chargedBudgetReport{AllowCharged: o.AllowCharged, RatioFloor: o.RatioFloor, DownloadReserve: o.DownloadReserve, UnpostedDownload: o.UnpostedDownload, Budget: o.ChargedBudget}
	fail := func(reason string) (chargedBudgetReport, error) {
		r.Hold = reason
		return r, fmt.Errorf("%s", reason)
	}
	if !o.AllowCharged {
		return r, nil
	}
	if o.validateChargedPolicy() != nil {
		return fail("charged_policy_unavailable")
	}
	if s.Account == nil || s.Account.UploadedBytes < 0 || s.Account.DownloadedBytes < 0 {
		return fail("charged_account_unavailable")
	}
	rankFloor, known := chargedRankFloor(s.Account.Rank)
	if !known {
		return fail("charged_rank_unverified")
	}
	r.RatioFloor = max(o.RatioFloor, rankFloor, 3.05)
	for _, t := range s.Torrents {
		if t == nil {
			return fail("charged_client_size_unavailable")
		}
		if chargedMarker(t) {
			if !validChargedCommitment(t) {
				return fail("charged_commitment_unverified")
			}
			var err error
			r.Committed, err = addSize(r.Committed, t.SizeTotal)
			if err != nil {
				return fail("charged_commitment_overflow")
			}
		}
		if !isIloli(t) {
			continue
		}
		if t.Size <= 0 || t.SizeTotal < t.Size || t.SizeCompleted < 0 || t.SizeCompleted > t.Size {
			return fail("charged_client_size_unavailable")
		}
		var err error
		r.Unfinished, err = addSize(r.Unfinished, t.SizeTotal-t.SizeCompleted)
		if err != nil {
			return fail("charged_commitment_overflow")
		}
	}
	if r.Committed > o.ChargedBudget {
		r.Hold = "charged_commitment_cap_exceeded"
		return r, nil
	}
	// Use rational arithmetic so a one-byte boundary cannot pass due to float
	// rounding. The extra byte makes the final ratio strictly exceed the floor.
	floor, ok := new(big.Rat).SetString(strconv.FormatFloat(r.RatioFloor, 'g', -1, 64))
	if !ok || floor.Sign() <= 0 {
		return fail("charged_policy_unavailable")
	}
	upload := max(int64(0), s.Account.UploadedBytes-chargedUploadRoundingGuard)
	capacity := new(big.Rat).Quo(new(big.Rat).SetInt64(upload), floor)
	maxDownload := new(big.Int).Quo(capacity.Num(), capacity.Denom())
	debits := new(big.Int).SetInt64(s.Account.DownloadedBytes)
	for _, amount := range []int64{chargedDownloadRoundingGuard, o.DownloadReserve, o.UnpostedDownload, r.Unfinished, r.Committed, 1} {
		debits.Add(debits, big.NewInt(amount))
	}
	// The conservative observed ratio must itself strictly exceed the requested
	// floor before reserving any additional counted download.
	currentDownload := new(big.Rat).SetInt64(s.Account.DownloadedBytes)
	currentDownload.Add(currentDownload, new(big.Rat).SetInt64(chargedDownloadRoundingGuard))
	if new(big.Rat).SetInt64(upload).Cmp(new(big.Rat).Mul(currentDownload, floor)) <= 0 {
		r.Hold = "charged_ratio_not_above_floor"
		return r, nil
	}
	available := new(big.Int).Sub(maxDownload, debits)
	if available.IsInt64() {
		r.RatioHeadroom = available.Int64()
	} else if available.Sign() > 0 {
		r.RatioHeadroom = math.MaxInt64
	} else {
		r.RatioHeadroom = math.MinInt64
	}
	if available.Sign() < 0 {
		r.Hold = "charged_ratio_budget_exhausted"
		return r, nil
	}
	// A new charged task initially increases both the permanent full-size
	// commitment and the separate unfinished reservation. Reserve both now so
	// the exact same policy remains safe immediately after submission.
	r.Available = min(o.ChargedBudget-r.Committed, r.RatioHeadroom/2)
	return r, nil
}

func chargedCandidateReason(size int64, s snapshot, o options) string {
	return chargedPolicyCandidateReason(size, true, s, o)
}

func chargedPolicyCandidateReason(size int64, charged bool, s snapshot, o options) string {
	if !o.AllowCharged {
		return "charged_policy_unavailable"
	}
	r, err := evaluateChargedBudget(s, o)
	if err != nil || r.Hold != "" {
		return r.Hold
	}
	available := r.Available
	if !charged {
		// Even a free addition increases the worst-case unfinished exposure.
		// Keep an existing charged sample safe if its promotion disappears.
		available = r.RatioHeadroom
	}
	if size <= 0 || size > available {
		return "charged_budget"
	}
	return ""
}

func acceptedChargedVisible(torrents []*client.Torrent, accepted map[string]int64) bool {
	for hash, size := range accepted {
		if !slices.ContainsFunc(torrents, func(t *client.Torrent) bool {
			return t != nil && strings.EqualFold(t.InfoHash, hash) && t.SizeTotal == size && validChargedCommitment(t)
		}) {
			return false
		}
	}
	return true
}
