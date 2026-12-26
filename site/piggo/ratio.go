package piggo

import (
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strings"

	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

var _ site.RatioBrushSource = (*Site)(nil)
var trafficAmount = regexp.MustCompile(`^([0-9]+)(?:\.([0-9]+))?\s*([KMGTPE]I?B|B)$`)

// The API formats global counters. Bound both rounding and ambiguous GB/GiB
// suffixes instead of treating a rounded display value as exact bytes.
func trafficBounds(text string) (int64, int64, error) {
	m := trafficAmount.FindStringSubmatch(strings.ToUpper(strings.TrimSpace(text)))
	if m == nil {
		return 0, 0, fmt.Errorf("invalid formatted account traffic")
	}
	unit := strings.ReplaceAll(m[3], "I", "")
	index := strings.Index("BKMGTPE", unit[:1])
	if index < 0 {
		return 0, 0, fmt.Errorf("invalid traffic unit")
	}
	number, ok := new(big.Rat).SetString(m[1] + "." + m[2])
	if !ok {
		return 0, 0, fmt.Errorf("invalid traffic amount")
	}
	if index == 0 && len(m[2]) == 0 {
		if !number.IsInt() || !number.Num().IsInt64() {
			return 0, 0, fmt.Errorf("traffic overflow")
		}
		v := number.Num().Int64()
		return v, v, nil
	}
	denominator := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(len(m[2]))), nil)
	quantum := new(big.Rat).SetFrac(big.NewInt(1), denominator)
	low := new(big.Rat).Sub(number, quantum)
	if low.Sign() < 0 {
		low.SetInt64(0)
	}
	high := new(big.Rat).Add(number, quantum)
	lowUnit := new(big.Int).Exp(big.NewInt(1000), big.NewInt(int64(index)), nil)
	highUnit := new(big.Int).Exp(big.NewInt(1024), big.NewInt(int64(index)), nil)
	if strings.Contains(m[3], "I") {
		lowUnit.Set(highUnit)
	}
	low.Mul(low, new(big.Rat).SetInt(lowUnit))
	high.Mul(high, new(big.Rat).SetInt(highUnit))
	lower := new(big.Int).Quo(low.Num(), low.Denom())
	upper, remainder := new(big.Int).QuoRem(high.Num(), high.Denom(), new(big.Int))
	if remainder.Sign() > 0 {
		upper.Add(upper, big.NewInt(1))
	}
	if !lower.IsInt64() || !upper.IsInt64() {
		return 0, 0, fmt.Errorf("traffic overflow")
	}
	return lower.Int64(), upper.Int64(), nil
}

func (s *Site) GetRatioBrushPolicy() (*site.RatioBrushPolicy, error) {
	if s.cfg.UsesAssessment() {
		return nil, fmt.Errorf("Piggo API ratio mode supports ordinary brushing only; new-user assessments are unsupported")
	}
	if !s.cfg.BrushRatioBased {
		return nil, fmt.Errorf("Piggo API brushing requires explicit brushRatioBased opt-in")
	}
	ratio := s.cfg.BrushAccountMinRatio
	if ratio == 0 {
		ratio = 6.5
	}
	reserve := int64(100) * 1024 * 1024 * 1024
	if s.cfg.BrushAccountDownloadReserve != "" {
		var err error
		reserve, err = util.RAMInBytes(s.cfg.BrushAccountDownloadReserve)
		if err != nil || reserve < 0 {
			return nil, fmt.Errorf("invalid account download reserve")
		}
	}
	adds := s.cfg.BrushRatioMaxAdds
	if adds == 0 {
		adds = 1
	}
	p := &site.RatioBrushPolicy{MinRatio: ratio, DownloadReserve: reserve, MaxAdds: adds}
	return p, p.Validate()
}

func (s *Site) GetRatioBrushSnapshot() (*site.RatioBrushSnapshot, error) {
	p, err := s.fetchProfile()
	if err != nil {
		return nil, err
	}
	if p.User.ID <= 0 || p.User.MailUnread.HR == nil || *p.User.MailUnread.HR < 0 {
		return nil, fmt.Errorf("Piggo account identity or H&R notification status is unavailable")
	}
	up, _, err := trafficBounds(p.User.Stats.Uploaded)
	if err != nil {
		return nil, err
	}
	_, down, err := trafficBounds(p.User.Stats.Downloaded)
	if err != nil {
		return nil, err
	}
	if up < 0 || down < 0 || up == math.MaxInt64 || down == math.MaxInt64 {
		return nil, fmt.Errorf("invalid account traffic bounds")
	}
	return &site.RatioBrushSnapshot{AccountID: fmt.Sprint(p.User.ID), UploadedLowerBound: up, DownloadedUpperBound: down, HRUnread: *p.User.MailUnread.HR, ObservedAt: util.Now()}, nil
}
