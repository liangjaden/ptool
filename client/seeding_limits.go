package client

// SeedingLimits contains both explicit settings and their effective values.
// A missing adapter field is unknown, never evidence that a limit is disabled.
type SeedingLimits struct {
	Ratio                    float64
	SeedingMinutes           int64
	InactiveMinutes          int64
	EffectiveRatio           float64
	EffectiveSeedingMinutes  int64
	EffectiveInactiveMinutes int64
}

func (limits *SeedingLimits) Disabled() bool {
	return limits != nil && limits.Ratio == -1 && limits.SeedingMinutes == -1 && limits.InactiveMinutes == -1 &&
		limits.EffectiveRatio == -1 && limits.EffectiveSeedingMinutes == -1 && limits.EffectiveInactiveMinutes == -1
}

// ReadTorrentFresh uses a narrow query when supported. The fallback refreshes
// the adapter cache so mutation confirmation never trusts a prior snapshot.
func ReadTorrentFresh(instance Client, hash string) (*Torrent, error) {
	if fresh, ok := instance.(interface {
		GetTorrentFresh(string) (*Torrent, error)
	}); ok {
		return fresh.GetTorrentFresh(hash)
	}
	instance.PurgeCache()
	return instance.GetTorrent(hash)
}
