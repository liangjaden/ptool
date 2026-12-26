package site

import "time"

type AudiencesCooldown struct {
	Until  int64
	Reason string
}

func (e *AudiencesCooldown) Error() string {
	return "Audiences metadata cooldown until " + time.Unix(e.Until, 0).Format(time.RFC3339)
}
