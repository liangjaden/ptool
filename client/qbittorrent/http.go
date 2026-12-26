package qbittorrent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// SetContext binds subsequent requests to the calling command. It must be set
// before using the client, not concurrently with an in-flight operation.
func (qbclient *Client) SetContext(ctx context.Context) {
	qbclient.requestContext = ctx
}

type apiStatusError struct{ status int }

func (e *apiStatusError) Error() string {
	return fmt.Sprintf("qBittorrent API status=%d", e.status)
}

// requestBytes sends exactly one HTTP request. In particular, writes are never
// retried here: a timeout can mean the server accepted a mutation already.
func (qbclient *Client) requestBytes(method, path, contentType string, body io.Reader) ([]byte, error) {
	ctx := qbclient.requestContext
	if ctx == nil {
		ctx = context.Background()
	}
	req, err := http.NewRequestWithContext(ctx, method, qbclient.ClientConfig.Url+path, body)
	if err != nil {
		return nil, fmt.Errorf("invalid qBittorrent API request")
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := qbclient.HttpClient.Do(req)
	if err != nil {
		// Preserve cancellation/timeout causes without retaining the configured
		// URL, which may contain credentials or a private reverse-proxy path.
		var urlError *url.Error
		if errors.As(err, &urlError) {
			err = urlError.Err
		}
		return nil, fmt.Errorf("qBittorrent request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnauthorized {
			qbclient.Logined = false
			qbclient.controlMajorVersion = 0
		}
		return nil, &apiStatusError{status: resp.StatusCode}
	}
	contents, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("qBittorrent response read failed: %w", err)
	}
	return contents, nil
}

// readBytes permits one authentication recovery for a read-only request. A
// second rejection is returned unchanged instead of entering a login loop.
func (qbclient *Client) readBytes(path string) ([]byte, error) {
	if err := qbclient.login(); err != nil {
		return nil, err
	}
	contents, err := qbclient.requestBytes(http.MethodGet, path, "", nil)
	var status *apiStatusError
	if !qbclient.ClientConfig.QbittorrentNoLogin && errors.As(err, &status) &&
		(status.status == http.StatusForbidden || status.status == http.StatusUnauthorized) {
		if err := qbclient.login(); err != nil {
			return nil, err
		}
		return qbclient.requestBytes(http.MethodGet, path, "", nil)
	}
	return contents, err
}

func (qbclient *Client) postBytes(path, contentType string, body io.Reader) ([]byte, error) {
	if err := qbclient.login(); err != nil {
		return nil, err
	}
	contents, err := qbclient.requestBytes(http.MethodPost, path, contentType, body)
	if err == nil && strings.TrimSpace(string(contents)) == "Fails." {
		return nil, fmt.Errorf("qBittorrent API rejected the request")
	}
	return contents, err
}

// qBittorrent 5 renamed pause/resume to stop/start. Discover the application
// major version with a read before choosing a mutation, never by trying both
// write endpoints. PurgeCache and authentication failure invalidate this hint.
func (qbclient *Client) controlEndpoint(resume bool) (string, error) {
	if qbclient.controlMajorVersion == 0 {
		version, err := qbclient.readBytes("api/v2/app/version")
		if err != nil {
			return "", fmt.Errorf("qBittorrent control version unavailable: %w", err)
		}
		major, _, ok := strings.Cut(strings.TrimPrefix(strings.TrimSpace(string(version)), "v"), ".")
		value, err := strconv.Atoi(major)
		if !ok || err != nil || value < 4 {
			return "", fmt.Errorf("unsupported qBittorrent control version")
		}
		qbclient.controlMajorVersion = value
	}
	action := "pause"
	if resume {
		action = "resume"
	}
	if qbclient.controlMajorVersion >= 5 {
		action = "stop"
		if resume {
			action = "start"
		}
	}
	return "api/v2/torrents/" + action, nil
}
