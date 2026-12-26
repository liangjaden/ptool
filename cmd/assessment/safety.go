package assessment

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

const daySeconds int64 = 86400

// A safety date is a planning target only. It never changes the site's verdict.
func safetyDate(a *site.Assessment) int64 {
	return a.EndsAt - min(7*daySeconds, (a.EndsAt-a.StartsAt)/3)
}

type safetySample struct {
	At     int64              `json:"at"`
	Values map[string]float64 `json:"values"`
}
type safetyHistory struct {
	Site    string             `json:"site"`
	Stage   string             `json:"stage"`
	End     int64              `json:"end"`
	Targets map[string]float64 `json:"targets"`
	Samples []safetySample     `json:"samples"`
}
type metricForecast struct {
	Key      string  `json:"key"`
	Current  float64 `json:"current"`
	Target   float64 `json:"target"`
	Hours    float64 `json:"hours_observed"`
	Rate     float64 `json:"per_hour"`
	Required float64 `json:"required_per_hour"`
	ETA      int64   `json:"eta,omitempty"`
	Risk     string  `json:"risk"`
}
type safetyDecision struct {
	At       int64             `json:"observed_at"`
	Safe     int64             `json:"safe_by"`
	Forecast []metricForecast  `json:"forecast"`
	Focus    string            `json:"focus,omitempty"`
	Time     *ratioObservation `json:"-"`
}

type ratioObservation struct {
	At          int64 `json:"observed_at"`
	End         int64 `json:"deadline_epoch"`
	Seed        int64 `json:"seed_seconds"`
	Down        int64 `json:"download_seconds"`
	Seeding     int   `json:"seeding"`
	Downloading int   `json:"downloading"`
	HR          int   `json:"hr"`
}

// A new transfer is charged for the entire remaining planning window. Never
// assume that an unfinished torrent will graduate to seeding before the cutoff.
func ratioSlots(s Snapshot, local int) (int, string) {
	goal, ratio, ok := s.Assessment.Requirement(site.AssessmentRequirementRatio)
	if !ok {
		return math.MaxInt, ""
	}
	other := false
	for _, v := range s.Assessment.Requirements {
		if v.Key != site.AssessmentRequirementRatio && v.Current < v.Required {
			other = true
		}
	}
	if !other {
		return 0, "only seeding time ratio remains; keep seeding without new downloads"
	}
	if s.Safety == nil || s.Safety.Time == nil {
		return 0, "missing site seeding and download times"
	}
	r := s.Safety.Time
	if r.At <= 0 || r.At > s.Now || s.Now-r.At > 2*3600 || r.Down <= 0 || r.Seed < 0 || r.Seeding < 0 || r.Downloading < 0 || r.HR != 0 ||
		r.End <= s.Now || math.Abs(float64(r.End-s.Assessment.EndsAt)) > 7200 ||
		(ratio < goal && math.Abs(float64(r.Seed)/float64(r.Down)-ratio) > .25) {
		return 0, "stale or inconsistent seeding ratio evidence"
	}
	horizon := min(safetyDate(s.Assessment), r.End-7*daySeconds) - s.Now
	if horizon <= 0 {
		return 0, "seeding ratio safety date reached"
	}
	// Conservatively charge any age of the observation at the higher activity.
	active := max(local, r.Downloading)
	capacity := (float64(r.Seed)+float64(r.Seeding)*float64(horizon))/goal - float64(r.Down) - float64(active)*float64(s.Now-r.At)
	slots := int(math.Floor(capacity/float64(horizon))) - active
	if slots <= 0 {
		return 0, "additional download would jeopardize seeding time ratio"
	}
	return slots, ""
}

func assessPace(s Snapshot, history *safetyHistory) *safetyDecision {
	a := s.Assessment
	stage := "newcomer"
	if a.Name == "UBits personal commitment" {
		stage = "commitment"
	}
	targets := map[string]float64{}
	sample := safetySample{At: s.Now, Values: map[string]float64{}}
	keys := []string{site.AssessmentRequirementUpload, site.AssessmentRequirementDownload, site.AssessmentRequirementBonus, site.AssessmentRequirementSeedHours, site.AssessmentRequirementRatio}
	for _, key := range keys {
		if required, current, present := a.Requirement(key); present {
			targets[key] = required
			sample.Values[key] = current
		}
	}
	if history.Site != s.SiteName || history.Stage != stage || history.End != a.EndsAt || len(history.Targets) != len(targets) {
		*history = safetyHistory{Site: s.SiteName, Stage: stage, End: a.EndsAt, Targets: targets}
	}
	for k, v := range targets {
		if history.Targets[k] != v {
			history.Samples = nil
			history.Targets = targets
			break
		}
	}
	var kept []safetySample
	for _, p := range history.Samples {
		if p.At >= s.Now-26*3600 && p.At >= a.StartsAt && p.At < s.Now {
			kept = append(kept, p)
		}
	}
	out := &safetyDecision{At: s.Now, Safe: safetyDate(a)}
	worst := 1.0
	for _, key := range keys {
		goal, ok := targets[key]
		if !ok {
			continue
		}
		now := sample.Values[key]
		m := metricForecast{Key: key, Current: now, Target: goal, Risk: "warming"}
		need := goal - now
		if need <= 0 {
			m.Risk = "met"
		} else {
			budget := out.Safe - s.Now
			if budget <= 0 {
				budget = a.EndsAt - s.Now
				m.Risk = "inside_buffer"
			}
			m.Required = need * 3600 / float64(max(int64(1), budget))
			if key == site.AssessmentRequirementRatio {
				m.Risk = "requires_time_budget"
			} else {
				var base safetySample
				for _, p := range kept {
					if _, exists := p.Values[key]; exists && (base.At == 0 || (s.Now-base.At < daySeconds && p.At < base.At) || (s.Now-p.At >= daySeconds && p.At > base.At)) {
						base = p
					}
				}
				if base.At > 0 && s.Now-base.At >= 3600 {
					m.Hours = float64(s.Now-base.At) / 3600
					m.Rate = (now - base.Values[key]) / m.Hours
					if m.Rate > 0 && need/m.Rate < 1e7 {
						m.ETA = s.Now + int64(math.Ceil(3600*need/m.Rate))
					}
					switch {
					case m.Hours < 24:
						m.Risk = "preliminary"
					case m.ETA == 0 || m.ETA > a.EndsAt:
						m.Risk = "deadline_risk"
					case m.ETA > out.Safe:
						m.Risk = "buffer_risk"
					default:
						m.Risk = "on_track"
					}
					if m.Hours >= 24 && m.Rate/m.Required < worst {
						worst = m.Rate / m.Required
						out.Focus = key
					}
				}
			}
		}
		out.Forecast = append(out.Forecast, m)
	}
	if len(kept) == 0 || s.Now-kept[len(kept)-1].At >= 300 {
		kept = append(kept, sample)
	}
	history.Samples = kept
	return out
}

func recordSafety(s *Snapshot, w io.Writer, write bool) error {
	a := s.Assessment
	if !a.Valid() || a.FinalizedAt > 0 || a.HistoricalSnapshot {
		return nil
	}
	if s.SiteName == "" || strings.ContainsAny(s.SiteName, "/\\") {
		return fmt.Errorf("invalid assessment site name")
	}
	dir := config.ConfigDir
	file := filepath.Join(dir, "assessment-safety-"+s.SiteName+".json")
	var history safetyHistory
	if dir != "" {
		raw, err := os.ReadFile(file)
		if err == nil {
			if json.Unmarshal(raw, &history) != nil {
				return fmt.Errorf("invalid assessment safety history")
			}
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	d := assessPace(*s, &history)
	if s.SiteName == "hdhome" && dir != "" {
		var r ratioObservation
		if data, e := os.ReadFile(filepath.Join(dir, "hdhome-time.json")); e == nil && json.Unmarshal(data, &r) == nil {
			d.Time = &r
		}
	}
	s.Safety = d
	if w != nil {
		data, err := json.Marshal(d)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "Assessment safety %s: %s\n", history.Stage, data)
		for _, m := range d.Forecast {
			if m.Risk == "deadline_risk" || m.Risk == "buffer_risk" || m.Risk == "inside_buffer" {
				fmt.Fprintf(w, "Safety warning: %s %s %s %s; observed %.3f/h, needed %.3f/h\n", s.SiteName, history.Stage, m.Key, m.Risk, m.Rate, m.Required)
			}
		}
	}
	if !write || dir == "" {
		return nil
	}
	tmp, err := os.CreateTemp(dir, ".assessment-safety-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	err = json.NewEncoder(tmp).Encode(history)
	if err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(tmp.Name(), file)
}
