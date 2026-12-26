package qbittorrent

import (
	"github.com/sagan/ptool/client"
	"time"
)

// The observer owns a serial adapter. Copy the HTTP settings for this one
// read only. No request timeout on the shared adapter or on writes changes.
func (c *Client) ReadXseedObservation(hash string, attempt int) (*client.Torrent, error) {
	if attempt <= 0 || c.HttpClient.Timeout <= 0 || c.HttpClient.Timeout >= 90*time.Second {
		return c.GetTorrentFresh(hash)
	}
	if err := c.login(); err != nil {
		return nil, err
	}
	copyClient := *c
	httpClient := *c.HttpClient
	httpClient.Timeout = min(90*time.Second, httpClient.Timeout+time.Duration(attempt)*20*time.Second)
	copyClient.HttpClient = &httpClient
	return copyClient.GetTorrentFresh(hash)
}
