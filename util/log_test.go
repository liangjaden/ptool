package util

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/sagan/ptool/flags"
	log "github.com/sirupsen/logrus"
)

func TestHTTPDiagnosticLogsNeverContainCredentialsOrBodies(t *testing.T) {
	var output bytes.Buffer
	logger := log.StandardLogger()
	previousOutput, previousFormatter, previousLevel := logger.Out, logger.Formatter, logger.Level
	previousHeaders, previousBodies := flags.DumpHeaders, flags.DumpBodies
	defer func() {
		logger.SetOutput(previousOutput)
		logger.SetFormatter(previousFormatter)
		logger.SetLevel(previousLevel)
		flags.DumpHeaders, flags.DumpBodies = previousHeaders, previousBodies
	}()
	logger.SetOutput(&output)
	logger.SetFormatter(&log.JSONFormatter{})
	logger.SetLevel(log.TraceLevel)
	flags.DumpHeaders, flags.DumpBodies = true, true
	address := "https://marker-user:marker-password@example.invalid/marker-path?passkey=marker-query#marker-fragment"
	header := http.Header{
		"Cookie": {"session=marker-cookie"}, "Set-Cookie": {"session=marker-set-cookie"},
		"Authorization": {"Bearer marker-authorization"}, "Proxy-Authorization": {"marker-proxy"},
		"X-API-Key": {"marker-api-key"}, "Location": {address}, "Referer": {address},
		"Content-Type": {"text/html; charset=marker-charset"}, "Content-Length": {"123"},
	}
	req, err := http.NewRequest("POST", address, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header = header
	res := &http.Response{StatusCode: 401, Header: header}
	cause := &url.Error{Op: "POST", URL: address, Err: errors.New("marker-error-body")}
	body := []byte("<html>marker-authentication-page password=marker-body</html>")
	LogHttpRequest(req)
	LogHttpResponse(res, cause)
	LogHttpRequesyBody(req, body)
	LogHttpResponseBody(res, body)
	areq := &azuretls.Request{Method: "POST", Url: address}
	for key, values := range header {
		areq.OrderedHeaders = append(areq.OrderedHeaders, append([]string{key}, values...))
	}
	LogAzureHttpRequest(areq)
	LogAzureHttpRequesyBody(areq, body)
	LogAzureHttpResponse(&azuretls.Response{StatusCode: 401, Header: map[string][]string(header), Body: body}, cause)
	LogHttpResponse(nil, cause)
	LogAzureHttpResponse(nil, cause)
	for _, contentType := range []string{"application/json", "application/x-www-form-urlencoded", "application/x-bittorrent", "application/octet-stream", "marker-type"} {
		logBody("test body", http.Header{"Content-Type": {contentType}}, []byte("marker-private-data"))
	}
	if strings.Contains(output.String(), "marker-") {
		t.Fatalf("diagnostics leaked a marker credential: %s", output.String())
	}
	for _, want := range []string{"example.invalid", "[redacted]", "401", "text/html", "length"} {
		if !strings.Contains(output.String(), want) {
			t.Errorf("missing safe diagnostic %q", want)
		}
	}
	if req.Header.Get("Cookie") != "session=marker-cookie" {
		t.Fatal("logging mutated request credentials")
	}
}

func TestSafeHTTPErrorPreservesCancellationCategory(t *testing.T) {
	if got := safeHTTPError(context.DeadlineExceeded); got != "timeout" {
		t.Fatal(got)
	}
	if got := safeHTTPError(context.Canceled); got != "canceled" {
		t.Fatal(got)
	}
	if got := RedactURL("https://user:marker-bad@example.invalid/%zz"); strings.Contains(got, "marker") {
		t.Fatal(got)
	}
}
