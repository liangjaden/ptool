package nexusphp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/PuerkitoBio/goquery"
)

func TestAssessmentTransportDiagnosticsUseOnlyFixedCategories(t *testing.T) {
	for _, test := range []struct {
		name, want string
		err        error
	}{
		{"typed EOF without stage", "transport_eof", io.EOF},
		{"typed unexpected EOF without stage", "transport_eof", io.ErrUnexpectedEOF},
		{"wrapped EOF without stage", "transport_eof", fmt.Errorf("sensitive-marker: %w", io.ErrUnexpectedEOF)},
		{"typed timeout", "transport_timeout", context.DeadlineExceeded},
		{"plain timeout", "transport_timeout", errors.New("timeout")},
		{"dial EOF", "dial_eof", errors.New("failed to dial: EOF")},
		{"dial unexpected EOF", "dial_eof", errors.New("failed to dial: unexpected EOF")},
		{"dial deadline", "dial_timeout", errors.New("failed to dial: dial tcp 192.0.2.1:443: i/o timeout")},
		{"dial other", "dial_other", errors.New("failed to dial: sensitive-marker connection refused")},
		{"handshake EOF", "handshake_eof", errors.New("failed to handshake: EOF")},
		{"handshake unexpected EOF", "handshake_eof", errors.New("failed to handshake: unexpected EOF")},
		{"handshake timeout", "handshake_timeout", errors.New("failed to handshake: read tcp 127.0.0.1:1->127.0.0.1:2: i/o timeout")},
		{"handshake certificate", "handshake_other", errors.New("failed to handshake: x509: sensitive-marker")},
		{"pin EOF", "pin_eof", errors.New("failed to pin: failed to generate pins for example.invalid:443: EOF")},
		{"pin IPv6 EOF", "pin_eof", errors.New("failed to pin: failed to generate pins for [2001:db8::1]:443: unexpected EOF")},
		{"pin timeout", "pin_timeout", errors.New("failed to pin: failed to generate pins for example.invalid:443: dial tcp 192.0.2.1:443: i/o timeout")},
		{"pin other", "pin_other", errors.New("failed to pin: sensitive-marker")},
		{"body EOF", "body_eof", errors.New("read body: EOF")},
		{"body unexpected EOF", "body_eof", errors.New("read body: unexpected EOF")},
		{"body timeout", "body_timeout", errors.New("read body: timeout")},
		{"body other", "body_other", errors.New("read body: sensitive-marker")},
		{"wrapped handshake EOF", "handshake_eof", fmt.Errorf("sensitive-marker: %w", errors.New("failed to handshake: EOF"))},
		{"URL contains stage and EOF", "transport_other", &url.Error{Op: "Get", URL: "https://sensitive-marker.invalid/?note=failed to handshake: EOF", Err: errors.New("other")}},
		{"quoted Location contains EOF", "transport_other", errors.New(`failed to parse Location header "https://sensitive-marker.invalid/?note=failed to handshake: EOF": invalid URL`)},
		{"header contains EOF", "transport_other", errors.New("Cookie: sensitive-marker; failed to handshake: EOF")},
		{"known stage with header EOF suffix", "handshake_other", errors.New("failed to handshake: Cookie: sensitive-marker: EOF")},
		{"known stage with URL EOF suffix", "dial_other", errors.New("failed to dial: https://sensitive-marker.invalid/?note=: EOF")},
		{"pin URL instead of authority", "pin_other", errors.New("failed to pin: failed to generate pins for https://sensitive-marker.invalid:443: EOF")},
		{"pin invalid port", "pin_other", errors.New("failed to pin: failed to generate pins for example.invalid:invalid: EOF")},
		{"pin port out of range", "pin_other", errors.New("failed to pin: failed to generate pins for example.invalid:70000: EOF")},
		{"pin authority whitespace", "pin_other", errors.New("failed to pin: failed to generate pins for sensitive-marker .invalid:443: EOF")},
		{"pin reason containing header", "pin_other", errors.New("failed to pin: failed to generate pins for example.invalid:443: Cookie: sensitive-marker: EOF")},
		{"unknown wrapper EOF", "transport_other", errors.New("unknown: sensitive-marker: EOF")},
		{"untyped bare EOF", "transport_other", errors.New("EOF")},
		{"trailing text", "handshake_other", errors.New("failed to handshake: EOF sensitive-marker")},
		{"trailing whitespace", "handshake_other", errors.New("failed to handshake: EOF ")},
		{"newline", "handshake_other", errors.New("failed to handshake: EOF\n")},
		{"lowercase eof", "handshake_other", errors.New("failed to handshake: eof")},
		{"unknown timeout wording", "handshake_other", errors.New("failed to handshake: unexpected timeout")},
		{"nil", "transport_other", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := assessmentTransportFailureCategory(test.err); got != test.want {
				t.Fatalf("diagnostic category=%q want=%q", got, test.want)
			}
			err := assessmentPageFetchError(test.err, 0)
			if !strings.HasSuffix(err.Error(), "; category="+test.want) || errors.Unwrap(err) != nil {
				t.Fatalf("safe diagnostic did not erase the original chain: %v", err)
			}
			for _, secret := range []string{"sensitive-marker", "https://", "Cookie", "192.0.2.1", "127.0.0.1", "2001:db8", "example.invalid"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("safe diagnostic exposed request/transport content: %v", err)
				}
			}
		})
	}
}

func TestAssessmentEOFDiagnosticsDoNotExpandRetryPolicy(t *testing.T) {
	for _, cause := range []error{
		io.EOF, io.ErrUnexpectedEOF,
		errors.New("failed to dial: EOF"),
		errors.New("failed to handshake: EOF"),
		errors.New("failed to pin: failed to generate pins for example.invalid:443: EOF"),
		errors.New("read body: unexpected EOF"),
		errors.New("failed to handshake: x509: sensitive-marker"),
	} {
		calls := 0
		got, err := fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
			calls++
			return nil, nil, fmt.Errorf("sensitive-marker: %w", cause)
		}, false, func(time.Duration) { t.Fatal("new diagnostic must not enable retries") },
			func() { t.Fatal("new diagnostic must not reset idle connections") })
		if calls != 1 || got != nil || err == nil || errors.Unwrap(err) != nil || strings.Contains(err.Error(), "sensitive-marker") {
			t.Fatalf("diagnostic-only change altered failure behavior: calls=%d doc=%v err=%v", calls, got != nil, err)
		}
	}
}
