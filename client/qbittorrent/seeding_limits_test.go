package qbittorrent

import (
	"encoding/json"
	"testing"
)

func TestSeedingLimitsRequireEveryConfiguredAndEffectiveField(t *testing.T) {
	fields := []string{"ratio_limit", "seeding_time_limit", "inactive_seeding_time_limit", "max_ratio", "max_seeding_time", "max_inactive_seeding_time"}
	for _, missing := range fields {
		t.Run(missing, func(t *testing.T) {
			for _, null := range []bool{false, true} {
				values := map[string]any{}
				for _, field := range fields {
					values[field] = -1
				}
				if null {
					values[missing] = nil
				} else {
					delete(values, missing)
				}
				data, err := json.Marshal(values)
				if err != nil {
					t.Fatal(err)
				}
				var info apiTorrentInfo
				if err := json.Unmarshal(data, &info); err != nil {
					t.Fatal(err)
				}
				if limits := info.ToTorrent().SeedingLimits; limits != nil {
					t.Fatalf("missing/null %s represented as known: %+v", missing, limits)
				}
			}
		})
	}
}

func TestSeedingLimitsPreserveConfiguredAndEffectiveValues(t *testing.T) {
	for _, test := range []struct {
		name, json string
		disabled   bool
	}{
		{"explicitly disabled", `{"ratio_limit":-1,"seeding_time_limit":-1,"inactive_seeding_time_limit":-1,"max_ratio":-1,"max_seeding_time":-1,"max_inactive_seeding_time":-1}`, true},
		{"inherited global disabled", `{"ratio_limit":-2,"seeding_time_limit":-1,"inactive_seeding_time_limit":-1,"max_ratio":-1,"max_seeding_time":-1,"max_inactive_seeding_time":-1}`, false},
		{"effective stop still active", `{"ratio_limit":-1,"seeding_time_limit":-1,"inactive_seeding_time_limit":-1,"max_ratio":-1,"max_seeding_time":-1,"max_inactive_seeding_time":30}`, false},
		{"zero is not disabled", `{"ratio_limit":0,"seeding_time_limit":0,"inactive_seeding_time_limit":0,"max_ratio":0,"max_seeding_time":0,"max_inactive_seeding_time":0}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var info apiTorrentInfo
			if err := json.Unmarshal([]byte(test.json), &info); err != nil {
				t.Fatal(err)
			}
			limits := info.ToTorrent().SeedingLimits
			if limits == nil || limits.Disabled() != test.disabled {
				t.Fatalf("limits=%+v want disabled=%v", limits, test.disabled)
			}
			if limits.Ratio != *info.Ratio_limit || limits.SeedingMinutes != *info.Seeding_time_limit || limits.InactiveMinutes != *info.Inactive_seeding_time_limit || limits.EffectiveRatio != *info.Max_ratio || limits.EffectiveSeedingMinutes != *info.Max_seeding_time || limits.EffectiveInactiveMinutes != *info.Max_inactive_seeding_time {
				t.Fatal("configured and effective limits were mixed")
			}
		})
	}
}
