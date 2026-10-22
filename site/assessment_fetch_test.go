package site

import (
	"errors"
	"testing"
)

func TestAssessmentFetchErrorContainsOnlySafeCategoryAndStatus(t *testing.T) {
	for _, test := range []struct {
		kind   AssessmentFetchFailure
		status int
		want   string
	}{
		{AssessmentFetchHTTP, 503, "HTTP status 503"},
		{AssessmentFetchHTTP, -1, "HTTP failure"},
		{AssessmentFetchHTTP, 999, "HTTP failure"},
		{AssessmentFetchTimeout, 503, "timeout"},
		{AssessmentFetchContentType, 0, "invalid content-type"},
		{AssessmentFetchLogin, 200, "login required"},
		{AssessmentFetchTransport, 0, "transport error"},
		{AssessmentFetchFailure(255), 0, "transport error"},
	} {
		err := &AssessmentFetchError{Kind: test.kind, HTTPStatus: test.status}
		if got := err.Error(); got != "assessment metadata fetch failed: "+test.want || errors.Unwrap(err) != nil {
			t.Fatalf("unsafe metadata error representation: %v", err)
		}
	}
}
