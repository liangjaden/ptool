package site

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	standardtls "crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Noooste/azuretls-client"
	tls "github.com/Noooste/utls"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
)

func assessmentTransportTestSession(t *testing.T) *azuretls.Session {
	t.Helper()
	session := azuretls.NewSession()
	session.SetTimeout(2 * time.Second)
	if err := initAssessmentTransport(session); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		session.Transport.CloseIdleConnections()
		session.Close()
	})
	return session
}

func trustAssessmentTestServer(session *azuretls.Session, server *httptest.Server) {
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	session.Transport.TLSClientConfig = &tls.Config{RootCAs: roots}
}

func TestAssessmentTransportKeepsHTTP2ForceHTTP1AndPooledDeadlines(t *testing.T) {
	for _, forceHTTP1 := range []bool{false, true} {
		name := "HTTP2"
		wantProtocol := 2
		if forceHTTP1 {
			name, wantProtocol = "forced HTTP1", 1
		}
		t.Run(name, func(t *testing.T) {
			var connections, helloCalls, dialerCalls atomic.Int32
			type sourceHello struct {
				sni       *tls.SNIExtension
				alpn      *tls.ALPNExtension
				protocols []string
			}
			sourceHellos := make(chan sourceHello, 2)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != wantProtocol {
					t.Errorf("server protocol=%s; want HTTP/%d", r.Proto, wantProtocol)
				}
				io.WriteString(w, "ok")
			}))
			server.EnableHTTP2 = true
			server.Config.ErrorLog = log.New(io.Discard, "", 0)
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					connections.Add(1)
				}
			}
			server.StartTLS()
			t.Cleanup(server.Close)
			session := assessmentTransportTestSession(t)
			session.SetTimeout(300 * time.Millisecond)
			trustAssessmentTestServer(session, server)
			session.GetClientHelloSpec = func() *tls.ClientHelloSpec {
				helloCalls.Add(1)
				spec := azuretls.GetBrowserClientHelloFunc(azuretls.Firefox)()
				var source sourceHello
				for _, extension := range spec.Extensions {
					if sni, ok := extension.(*tls.SNIExtension); ok {
						sni.ServerName = "incorrect.invalid"
						source.sni = sni
					}
					if alpn, ok := extension.(*tls.ALPNExtension); ok {
						source.alpn, source.protocols = alpn, append([]string(nil), alpn.AlpnProtocols...)
					}
				}
				sourceHellos <- source
				return spec
			}
			session.ModifyDialer = func(dialer *net.Dialer) error {
				dialerCalls.Add(1)
				if dialer.Timeout != session.TimeOut {
					t.Error("custom dialer did not retain the session timeout")
				}
				return nil
			}
			for request := 0; request < 2; request++ {
				if request > 0 {
					// The second request must reuse a connection after the first
					// handshake's deadline has expired.
					time.Sleep(400 * time.Millisecond)
				}
				response, err := session.Do(&azuretls.Request{Url: server.URL, ForceHTTP1: forceHTTP1})
				if err != nil {
					t.Fatalf("local TLS request %d failed: %v", request, err)
				}
				if response.HttpResponse.ProtoMajor != wantProtocol || string(response.Body) != "ok" {
					t.Fatalf("unexpected TLS response: protocol=%s", response.HttpResponse.Proto)
				}
			}
			if connections.Load() != 1 || helloCalls.Load() != 1 || dialerCalls.Load() != 1 {
				t.Fatalf("one profiled TLS connection should serve both requests without pin discovery: connections=%d, client hellos=%d, dialer calls=%d", connections.Load(), helloCalls.Load(), dialerCalls.Load())
			}
			source := <-sourceHellos
			if source.sni == nil || source.alpn == nil || source.sni.ServerName != "incorrect.invalid" ||
				!slices.Equal(source.alpn.AlpnProtocols, source.protocols) {
				t.Fatal("transport modified the source ClientHello's SNI or ALPN extension")
			}
		})
	}
}

func TestAssessmentTransportBoundsAndClosesStalledHandshakes(t *testing.T) {
	for _, test := range []struct {
		name            string
		sessionTimeout  time.Duration
		requestTimeout  time.Duration
		cancelAfterDial bool
	}{
		{"session deadline", 80 * time.Millisecond, 2 * time.Second, false},
		{"earlier request deadline", 2 * time.Second, 80 * time.Millisecond, false},
		{"request cancellation", 2 * time.Second, 2 * time.Second, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { listener.Close() })
			handshakeStarted := make(chan struct{}, 4)
			closed := make(chan struct{}, 4)
			var connections atomic.Int32
			go func() {
				for {
					conn, err := listener.Accept()
					if err != nil {
						return
					}
					connections.Add(1)
					go func() {
						defer conn.Close()
						var first [1]byte
						if _, err := conn.Read(first[:]); err == nil {
							handshakeStarted <- struct{}{}
							io.Copy(io.Discard, conn)
						}
						closed <- struct{}{}
					}()
				}
			}()
			session := assessmentTransportTestSession(t)
			session.SetTimeout(test.sessionTimeout)
			ctx, cancel := context.WithTimeout(context.Background(), test.requestTimeout)
			defer cancel()
			result := make(chan error, 1)
			started := time.Now()
			go func() {
				conn, err := assessmentDialTLSContext(session)(ctx, "tcp", listener.Addr().String())
				if conn != nil {
					conn.Close()
				}
				result <- err
			}()
			select {
			case <-handshakeStarted:
			case <-time.After(time.Second):
				t.Fatal("local TLS ClientHello was not sent")
			}
			if test.cancelAfterDial {
				cancel()
			}
			select {
			case err := <-result:
				if err == nil || !strings.Contains(err.Error(), "failed to handshake:") {
					t.Fatalf("stalled TLS handshake should fail at the handshake stage: %v", err)
				}
				if test.cancelAfterDial && !errors.Is(err, context.Canceled) {
					t.Fatalf("request cancellation was not preserved: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("TLS handshake outlived its bounded request/session budget")
			}
			if time.Since(started) > time.Second || connections.Load() != 1 {
				t.Fatalf("stalled handshake opened extra connections or exceeded its budget: connections=%d", connections.Load())
			}
			select {
			case <-closed:
			case <-time.After(time.Second):
				t.Fatal("failed TLS handshake left its TCP connection open")
			}
		})
	}
}

func invalidAssessmentCertificate(t *testing.T, expired bool) standardtls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certificate := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"other.invalid"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:        true, BasicConstraintsValid: true,
	}
	if expired {
		certificate.DNSNames = nil
		certificate.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		certificate.NotBefore = time.Now().Add(-2 * time.Hour)
		certificate.NotAfter = time.Now().Add(-time.Hour)
	}
	der, err := x509.CreateCertificate(rand.Reader, certificate, certificate, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return standardtls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestAssessmentTransportVerifiesCAHostnameAndSessionInsecureSetting(t *testing.T) {
	for _, test := range []struct {
		name          string
		trust         bool
		wrongHostname bool
		expired       bool
		insecure      bool
		wantFailure   bool
	}{
		{"untrusted CA", false, false, false, false, true},
		{"trusted wrong hostname", true, true, false, false, true},
		{"trusted expired certificate", true, false, true, false, true},
		{"session insecure enabled", false, false, false, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				io.WriteString(w, "ok")
			}))
			server.Config.ErrorLog = log.New(io.Discard, "", 0)
			if test.wrongHostname || test.expired {
				server.TLS = &standardtls.Config{Certificates: []standardtls.Certificate{invalidAssessmentCertificate(t, test.expired)}}
			}
			server.StartTLS()
			t.Cleanup(server.Close)
			session := assessmentTransportTestSession(t)
			session.InsecureSkipVerify = test.insecure
			if test.trust {
				trustAssessmentTestServer(session, server)
				session.Transport.TLSClientConfig.InsecureServerNameToVerify = "other.invalid"
				session.Transport.TLSClientConfig.InsecureSkipTimeVerify = true
			} else {
				// Only the session's existing insecure setting may disable checks.
				session.Transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
			}
			if test.wrongHostname {
				session.GetClientHelloSpec = func() *tls.ClientHelloSpec {
					spec := azuretls.GetBrowserClientHelloFunc(session.Browser)()
					for _, extension := range spec.Extensions {
						if sni, ok := extension.(*tls.SNIExtension); ok {
							sni.ServerName = "other.invalid"
						}
					}
					return spec
				}
			}
			_, err := session.Do(&azuretls.Request{Url: server.URL})
			if (err != nil) != test.wantFailure {
				t.Fatalf("unexpected certificate validation result: %v", err)
			}
			if test.wrongHostname {
				var hostnameError x509.HostnameError
				if !errors.As(err, &hostnameError) {
					t.Fatalf("expected a hostname verification error: %v", err)
				}
			} else if test.expired {
				var certificateError x509.CertificateInvalidError
				if !errors.As(err, &certificateError) || certificateError.Reason != x509.Expired {
					t.Fatalf("expected a certificate validity error: %v", err)
				}
			} else if test.wantFailure {
				var authorityError x509.UnknownAuthorityError
				if !errors.As(err, &authorityError) {
					t.Fatalf("expected a CA verification error: %v", err)
				}
			}
		})
	}
}

func TestSiteTransportFactoryBoundsAllDirectSessionsAndPreservesProxy(t *testing.T) {
	isolatedSiteSessionCache(t)
	ordinary := cachedTestSiteSession(t, "ordinary", "https://ordinary.invalid/", false, 37)
	direct := cachedTestSiteSession(t, "assessment", "https://assessment.invalid/", true, 37)
	proxied, _, err := CreateSiteHttpClient(&config.SiteConfigStruct{
		Name: "proxied", Url: "https://assessment.invalid/", AssessmentOnly: true,
		Impersonate: constants.NONE, Ja3: constants.NONE, H2Fingerprint: constants.NONE,
		Proxy: "http://127.0.0.1:1", Timeout: 37,
	}, &config.ConfigStruct{})
	if err != nil {
		t.Fatal(err)
	}
	if ordinary.Transport == nil || proxied.Transport == nil || direct.Transport == nil {
		t.Fatal("all site sessions should initialize the bounded TLS transport")
	}
	if proxied.ProxyDialer == nil || direct.ProxyDialer != nil || direct == proxied || direct == ordinary {
		t.Fatal("assessment TLS setup changed proxy configuration or shared a connection pool")
	}
}

func assessmentHTTPProxy(t *testing.T, target string, stall bool) (string, *atomic.Int32) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	count := new(atomic.Int32)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				request, err := http.ReadRequest(bufio.NewReader(conn))
				if err != nil {
					return
				}
				count.Add(1)
				if request.Host != target {
					return
				}
				if stall {
					var one [1]byte
					_, _ = conn.Read(one[:])
					return
				}
				upstream, err := net.Dial("tcp", target)
				if err != nil {
					return
				}
				defer upstream.Close()
				_, _ = fmt.Fprint(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
				finished := make(chan struct{}, 2)
				go func() {
					_, _ = io.Copy(upstream, conn)
					finished <- struct{}{}
				}()
				go func() {
					_, _ = io.Copy(conn, upstream)
					finished <- struct{}{}
				}()
				<-finished
			}()
		}
	}()
	return listener.Addr().String(), count
}

func TestAssessmentTransportUsesBoundedHTTPProxyTunnel(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	t.Cleanup(server.Close)
	proxyAddress, requests := assessmentHTTPProxy(t, strings.TrimPrefix(server.URL, "https://"), false)
	session := azuretls.NewSession()
	session.SetTimeout(500 * time.Millisecond)
	if err := session.SetProxy("http://" + proxyAddress); err != nil {
		t.Fatal(err)
	}
	if err := initAssessmentTransport(session); err != nil {
		t.Fatal(err)
	}
	trustAssessmentTestServer(session, server)
	t.Cleanup(func() {
		session.Transport.CloseIdleConnections()
		session.Close()
	})
	response, err := session.Do(&azuretls.Request{Url: server.URL, ForceHTTP1: true})
	if err != nil || string(response.Body) != "ok" {
		t.Fatalf("bounded proxy request failed: response=%v err=%v", response, err)
	}
	if requests.Load() != 1 {
		t.Fatalf("expected one proxy CONNECT, got %d", requests.Load())
	}
}

func TestAssessmentTransportBoundsStalledHTTPProxy(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.StartTLS()
	t.Cleanup(server.Close)
	proxyAddress, requests := assessmentHTTPProxy(t, strings.TrimPrefix(server.URL, "https://"), true)
	session := azuretls.NewSession()
	session.SetTimeout(80 * time.Millisecond)
	if err := session.SetProxy("http://" + proxyAddress); err != nil {
		t.Fatal(err)
	}
	if err := initAssessmentTransport(session); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		session.Transport.CloseIdleConnections()
		session.Close()
	})
	started := time.Now()
	_, err := session.Do(&azuretls.Request{Url: server.URL, ForceHTTP1: true})
	if err == nil || time.Since(started) > time.Second {
		t.Fatalf("stalled proxy should fail within the request budget: err=%v elapsed=%s", err, time.Since(started))
	}
	if requests.Load() != 1 {
		t.Fatalf("expected one stalled proxy CONNECT, got %d", requests.Load())
	}
}
