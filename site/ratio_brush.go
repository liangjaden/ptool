package site

import (
	"fmt"
	"math"
)

// RatioBrushPolicy is confined to ordinary brushing. It supplies no assessment
// targets, deadlines or H&R completion verdict.
type RatioBrushPolicy struct {
	MinRatio        float64
	DownloadReserve int64
	MaxAdds         int64
}

func (p *RatioBrushPolicy) Validate() error {
	if p == nil || p.MinRatio <= 0 || math.IsNaN(p.MinRatio) || math.IsInf(p.MinRatio, 0) || p.DownloadReserve < 0 || p.MaxAdds < 1 || p.MaxAdds > 10 {
		return fmt.Errorf("invalid account-ratio brushing policy")
	}
	return nil
}

type RatioBrushSnapshot struct {
	AccountID            string
	UploadedLowerBound   int64
	DownloadedUpperBound int64
	HRUnread             int64 // Notification count only. Zero does not prove H&R clearance.
	ObservedAt           int64
}

type RatioBrushSource interface {
	Site
	GetRatioBrushPolicy() (*RatioBrushPolicy, error)
	GetRatioBrushSnapshot() (*RatioBrushSnapshot, error)
}
