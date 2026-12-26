package util

import (
	"context"
	"errors"
	"fmt"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/Noooste/azuretls-client"
	"github.com/sagan/ptool/flags"
	log "github.com/sirupsen/logrus"
)

const redactedHTTPValue = "[redacted]"

// RedactURL keeps only the HTTP origin. Credentials can occur in path segments
// as well as query parameters, fragments and userinfo; none are safe to log.
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return redactedHTTPValue
	}
	return u.Scheme + "://" + u.Host + "/" + redactedHTTPValue
}

func safeContentType(value string) string {
	contentType, _, err := mime.ParseMediaType(value)
	if err != nil {
		return "unknown"
	}
	switch contentType {
	case "application/json", "application/xml", "application/x-www-form-urlencoded",
		"multipart/form-data", "application/octet-stream", "application/x-bittorrent",
		"text/html", "text/plain", "text/xml", "text/css", "text/javascript":
		return contentType
	default:
		return "other"
	}
}

// Use a value allowlist rather than attempting to enumerate every credential
// header. Custom headers and even Content-Type parameters may contain secrets.
func safeHTTPHeaders(header http.Header) log.Fields {
	safe := log.Fields{}
	other := 0
	for key, values := range header {
		switch strings.ToLower(key) {
		case "content-type":
			if len(values) > 0 {
				safe["Content-Type"] = safeContentType(values[0])
			}
		case "content-length":
			if len(values) == 1 {
				if n, err := strconv.ParseUint(values[0], 10, 64); err == nil {
					safe["Content-Length"] = n
				}
			}
		case "cookie", "set-cookie", "authorization", "proxy-authorization":
			safe[http.CanonicalHeaderKey(key)] = redactedHTTPValue
		default:
			other++
		}
	}
	if other > 0 {
		safe["other_headers_redacted"] = other
	}
	return safe
}

func safeHTTPError(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var timeout net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout() {
		return "timeout"
	}
	// Error messages may embed request URLs, headers, or server response bodies.
	return fmt.Sprintf("transport error (%T)", err)
}

func LogHttpRequest(req *http.Request) {
	if req != nil && (flags.DumpHeaders || flags.DumpBodies) {
		address := ""
		if req.URL != nil {
			address = req.URL.String()
		}
		log.WithFields(log.Fields{"header": safeHTTPHeaders(req.Header),
			"method": req.Method, "url": RedactURL(address)}).Error("http request")
	}
}

func LogHttpResponse(res *http.Response, err error) {
	if flags.DumpHeaders || flags.DumpBodies {
		fields := log.Fields{"error": safeHTTPError(err)}
		if res != nil {
			fields["header"], fields["status"] = safeHTTPHeaders(res.Header), res.StatusCode
		}
		log.WithFields(fields).Error("http response")
	}
}

func azureRequestHeaders(req *azuretls.Request) http.Header {
	header := http.Header{}
	for _, ordered := range req.OrderedHeaders {
		if len(ordered) >= 2 {
			header[http.CanonicalHeaderKey(ordered[0])] = append([]string(nil), ordered[1:]...)
		}
	}
	return header
}

func LogAzureHttpRequest(req *azuretls.Request) {
	if req != nil && (flags.DumpHeaders || flags.DumpBodies) {
		log.WithFields(log.Fields{"header": safeHTTPHeaders(azureRequestHeaders(req)),
			"method": req.Method, "url": RedactURL(req.Url)}).Error("http request")
	}
}

func LogAzureHttpResponse(res *azuretls.Response, err error) {
	if flags.DumpHeaders || flags.DumpBodies {
		fields := log.Fields{"error": safeHTTPError(err)}
		if res != nil {
			fields["header"], fields["status"] = safeHTTPHeaders(http.Header(res.Header)), res.StatusCode
		}
		log.WithFields(fields).Error("http response")
	}
	if flags.DumpBodies && res != nil {
		logBody("http response body", http.Header(res.Header), res.Body)
	}
}

// Even apparently public JSON, HTML and torrent metadata may include session
// tokens or passkeys. Dump mode records metadata only, never body contents.
func logBody(title string, header http.Header, body []byte) {
	log.WithFields(log.Fields{"body": redactedHTTPValue, "length": len(body),
		"contentType": safeContentType(header.Get("Content-Type"))}).Error(title)
}

func LogAzureHttpRequesyBody(req *azuretls.Request, body []byte) {
	if flags.DumpBodies && req != nil {
		logBody("http request body", azureRequestHeaders(req), body)
	}
}

func LogHttpRequesyBody(req *http.Request, body []byte) {
	if flags.DumpBodies && req != nil {
		logBody("http request body", req.Header, body)
	}
}

func LogHttpResponseBody(res *http.Response, body []byte) {
	if flags.DumpBodies && res != nil {
		logBody("http response body", res.Header, body)
	}
}
