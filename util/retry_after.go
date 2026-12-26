package util

import (
	"fmt"
	"net/http"
	"strconv"
	"time"
)

type RetryAfterError struct {
	Status int
	Until  int64
}

func (e *RetryAfterError) Error() string {
	return fmt.Sprintf("failed to fetch url: status=%d", e.Status)
}
func FetchStatusError(code int, header interface{ Get(string) string }) error {
	value := header.Get("Retry-After")
	if code == 429 || (code == 503 && value != "") {
		var until int64
		if n, err := strconv.ParseInt(value, 10, 32); err == nil && n > 0 {
			until = time.Now().Unix() + n
		} else if date, err := http.ParseTime(value); err == nil {
			until = date.Unix()
		}
		return &RetryAfterError{code, until}
	}
	return fmt.Errorf("failed to fetch url: status=%d", code)
}
