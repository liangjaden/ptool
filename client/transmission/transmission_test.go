package transmission

import (
	"testing"

	"github.com/hekmon/cunits/v2"
	transmissionrpc "github.com/hekmon/transmissionrpc/v2"
)

func TestBuildDerivativeConvertsBitSizesToBytes(t *testing.T) {
	size := cunits.ImportInByte(1024)
	percent := 0.25
	status := transmissionrpc.TorrentStatus(4) // downloading
	name := "content"
	directory := "/downloads"
	hash := "hash"
	tr := &Client{torrents: map[string]*transmissionrpc.Torrent{
		hash: {
			HashString:   &hash,
			SizeWhenDone: &size,
			PercentDone:  &percent,
			Status:       &status,
			Name:         &name,
			DownloadDir:  &directory,
		},
	}}

	tr.buildDerivative()
	if tr.unfinishedSize != 768 || tr.unfinishedDownloadingSize != 768 {
		t.Fatalf("unfinished sizes=%d/%d, want 768/768 bytes", tr.unfinishedSize, tr.unfinishedDownloadingSize)
	}
}
