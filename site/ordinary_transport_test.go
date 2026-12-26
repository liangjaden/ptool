package site

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
)

func TestOrdinarySiteTransportBoundsStalledTLSWithoutBlockingOtherSites(t *testing.T) {
	isolatedSiteSessionCache(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
	}()
	stalled := cachedTestSiteSession(t, "stalled", "https://"+listener.Addr().String(), false, 2)
	stalled.SetTimeout(120 * time.Millisecond)
	result := make(chan error, 1)
	go func() {
		_, err := stalled.Do(&azuretls.Request{Url: "https://" + listener.Addr().String()})
		result <- err
	}()
	select {
	case conn := <-accepted:
		defer conn.Close()
	case <-time.After(time.Second):
		t.Fatal("TLS request did not connect")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }))
	defer server.Close()
	healthy := cachedTestSiteSession(t, "healthy", server.URL, false, 2)
	response, err := healthy.Do(&azuretls.Request{Url: server.URL})
	if err != nil || string(response.Body) != "ok" {
		t.Fatalf("unrelated site was blocked: %v", err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("stalled TLS request succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("ordinary request exceeded its timeout")
	}
}

func TestOrdinarySiteSessionsDoNotShareCookies(t *testing.T) {
	isolatedSiteSessionCache(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/set" {
			http.SetCookie(w, &http.Cookie{Name: "account", Value: "alice", Path: "/"})
		}
		io.WriteString(w, r.Header.Get("Cookie"))
	}))
	defer server.Close()
	alice := cachedTestSiteSession(t, "alice", server.URL, false, 2)
	bob := cachedTestSiteSession(t, "bob", server.URL, false, 2)
	if _, err := alice.Do(&azuretls.Request{Url: server.URL + "/set"}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		session *azuretls.Session
		want    string
	}{{alice, "account=alice"}, {bob, ""}} {
		response, err := test.session.Do(&azuretls.Request{Url: server.URL + "/read"})
		if err != nil || string(response.Body) != test.want {
			t.Fatalf("cookie jar isolation failed: %v", err)
		}
	}
}

func TestOrdinarySiteTransportBoundsResponseBody(t *testing.T) {
	isolatedSiteSessionCache(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	session := cachedTestSiteSession(t, "body-timeout", server.URL, false, 2)
	session.SetTimeout(100 * time.Millisecond)
	started := time.Now()
	_, err := session.Do(&azuretls.Request{Url: server.URL})
	if err == nil || time.Since(started) > time.Second {
		t.Fatalf("response body was not bounded: %v", err)
	}
}
