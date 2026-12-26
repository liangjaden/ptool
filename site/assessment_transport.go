package site

import (
	"bufio"
	"context"
	standardtls "crypto/tls"
	"fmt"
	"net"
	stdhttp "net/http"
	"net/url"
	"time"

	"github.com/Noooste/azuretls-client"
	tls "github.com/Noooste/utls"
	xproxy "golang.org/x/net/proxy"
)

// initAssessmentTransport avoids AzureTLS's automatic pin discovery, which opens
// a second TLS connection without the request's timeout or browser ClientHello.
// Direct and proxied site sessions perform ordinary CA and hostname
// verification on the same connection used for the request. Proxy tunnels and
// target TLS use the same request-scoped deadline.
func initAssessmentTransport(session *azuretls.Session) error {
	if err := session.InitTransport(session.Browser); err != nil {
		return err
	}
	if err := initAssessmentProxyTransport(session); err != nil {
		return err
	}
	session.Transport.DialTLSContext = assessmentDialTLSContext(session)
	return nil
}

func assessmentDialTLSContext(session *azuretls.Session) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		hostname, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("failed to split addr and port: %w", err)
		}

		// fhttp does not apply TLSHandshakeTimeout to a custom DialTLSContext.
		// Share one budget across dialing and handshaking; WithTimeout also
		// respects an earlier request deadline and cancellation.
		if session.TimeOut > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, session.TimeOut)
			defer cancel()
		}
		var conn net.Conn
		if session.ProxyDialer != nil {
			conn, err = assessmentProxyDialContext(session, ctx, network, addr)
			if err != nil {
				return nil, fmt.Errorf("failed to dial through proxy: %w", err)
			}
		} else {
			dialer := &net.Dialer{Timeout: session.TimeOut, KeepAlive: 30 * time.Second}
			if session.ModifyDialer != nil {
				if err := session.ModifyDialer(dialer); err != nil {
					return nil, fmt.Errorf("failed to dial: %w", err)
				}
			}
			conn, err = dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, fmt.Errorf("failed to dial: %w", err)
			}
		}
		return assessmentTLSHandshake(ctx, session, conn, hostname)
	}
}

// initAssessmentProxyTransport validates the proxy route used by the bounded
// target dialer. AzureTLS's default proxy path performs pin discovery with a
// second direct connection and leaves HTTP CONNECT reads outside the request
// budget, so assessmentProxyDialContext owns the tunnel instead.
func initAssessmentProxyTransport(session *azuretls.Session) error {
	if session.ProxyDialer == nil || session.Proxy == "" {
		return nil
	}
	proxyURL, err := url.Parse(session.Proxy)
	if err != nil || proxyURL.Hostname() == "" {
		return fmt.Errorf("invalid site proxy")
	}
	if proxyURL.Scheme != "http" && proxyURL.Scheme != "https" &&
		proxyURL.Scheme != "socks5" && proxyURL.Scheme != "socks5h" {
		return fmt.Errorf("unsupported site proxy")
	}
	return nil
}

func assessmentProxyDialContext(session *azuretls.Session, ctx context.Context, network, target string) (net.Conn, error) {
	proxyURL, err := url.Parse(session.Proxy)
	if err != nil || proxyURL.Hostname() == "" {
		return nil, fmt.Errorf("invalid site proxy")
	}
	if session.TimeOut > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, session.TimeOut)
		defer cancel()
	}
	dialer := &net.Dialer{Timeout: session.TimeOut, KeepAlive: 30 * time.Second}
	if session.ModifyDialer != nil {
		if err := session.ModifyDialer(dialer); err != nil {
			return nil, fmt.Errorf("failed to dial proxy: %w", err)
		}
	}
	switch proxyURL.Scheme {
	case "socks5", "socks5h":
		proxyDialer, err := xproxy.FromURL(proxyURL, dialer)
		if err != nil {
			return nil, fmt.Errorf("failed to configure proxy: %w", err)
		}
		contextDialer, ok := proxyDialer.(xproxy.ContextDialer)
		if !ok {
			return nil, fmt.Errorf("proxy does not support cancellation")
		}
		return contextDialer.DialContext(ctx, network, target)
	case "http", "https":
		return assessmentHTTPConnect(ctx, dialer, proxyURL, target, session)
	default:
		return nil, fmt.Errorf("unsupported site proxy")
	}
}

func assessmentHTTPConnect(ctx context.Context, dialer *net.Dialer, proxyURL *url.URL, target string, session *azuretls.Session) (net.Conn, error) {
	proxyHost := proxyURL.Host
	if proxyURL.Port() == "" {
		port := "80"
		if proxyURL.Scheme == "https" {
			port = "443"
		}
		proxyHost = net.JoinHostPort(proxyURL.Hostname(), port)
	}
	conn, err := dialer.DialContext(ctx, "tcp", proxyHost)
	if err != nil {
		return nil, fmt.Errorf("failed to dial proxy: %w", err)
	}
	keep := false
	defer func() {
		if !keep {
			_ = conn.Close()
		}
	}()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, fmt.Errorf("failed to bound proxy connect: %w", err)
		}
	}
	if proxyURL.Scheme == "https" {
		proxyConn := standardtls.Client(conn, &standardtls.Config{
			ServerName:         proxyURL.Hostname(),
			InsecureSkipVerify: session.InsecureSkipVerify,
		})
		if err := proxyConn.HandshakeContext(ctx); err != nil {
			return nil, fmt.Errorf("failed to handshake with proxy: %w", err)
		}
		conn = proxyConn
	}
	request := &stdhttp.Request{
		Method: stdhttp.MethodConnect,
		URL:    &url.URL{Host: target},
		Host:   target,
		Header: make(stdhttp.Header),
	}
	request.Header.Set("User-Agent", session.UserAgent)
	request.Header.Set("Connection", "keep-alive")
	for key, values := range session.ProxyHeader {
		request.Header[key] = append([]string(nil), values...)
	}
	if proxyURL.User != nil {
		password, hasPassword := proxyURL.User.Password()
		if !hasPassword {
			return nil, fmt.Errorf("proxy password is empty")
		}
		request.SetBasicAuth(proxyURL.User.Username(), password)
	}
	if err := request.Write(conn); err != nil {
		return nil, fmt.Errorf("failed to connect through proxy: %w", err)
	}
	response, err := stdhttp.ReadResponse(bufio.NewReader(conn), request)
	if err != nil {
		return nil, fmt.Errorf("failed to read proxy response: %w", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != stdhttp.StatusOK {
		return nil, fmt.Errorf("proxy connect returned %s", response.Status)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, fmt.Errorf("failed to clear proxy connect deadline: %w", err)
	}
	keep = true
	return conn, nil
}

func assessmentTLSHandshake(ctx context.Context, session *azuretls.Session, conn net.Conn, hostname string) (net.Conn, error) {
	succeeded := false
	defer func() {
		if !succeeded {
			conn.Close()
		}
	}()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, fmt.Errorf("failed to handshake: %w", err)
		}
	}

	config := &tls.Config{}
	if session.Transport.TLSClientConfig != nil {
		config = session.Transport.TLSClientConfig.Clone()
	}
	config.ServerName = hostname
	config.InsecureSkipVerify = session.InsecureSkipVerify
	config.InsecureSkipTimeVerify = false
	config.InsecureServerNameToVerify = ""

	clientHello := session.GetClientHelloSpec
	if clientHello == nil {
		clientHello = azuretls.GetBrowserClientHelloFunc(session.Browser)
	}
	spec := clientHello()
	if spec == nil {
		return nil, fmt.Errorf("failed to apply preset: missing ClientHello specification")
	}
	// ApplyPreset lets SNI extensions overwrite config.ServerName. Keep
	// verification bound to the dial target, including for custom specs.
	copySpec := *spec
	copySpec.Extensions = append([]tls.TLSExtension(nil), spec.Extensions...)
	// AzureTLS v1.6.4 sets this private, plain string context key for
	// Request.ForceHTTP1. Keep its ALPN behavior without a request hook.
	forceHTTP1, _ := ctx.Value("force-http1").(bool)
	for i, extension := range copySpec.Extensions {
		switch extension := extension.(type) {
		case *tls.SNIExtension:
			copySNI := *extension
			copySNI.ServerName = hostname
			copySpec.Extensions[i] = &copySNI
		case *tls.ALPNExtension:
			if forceHTTP1 {
				copyALPN := *extension
				copyALPN.AlpnProtocols = []string{"http/1.1"}
				copySpec.Extensions[i] = &copyALPN
			}
		}
	}
	if forceHTTP1 {
		config.NextProtos = []string{"http/1.1"}
	}
	tlsConn := tls.UClient(conn, config, tls.HelloCustom)
	if err := tlsConn.ApplyPreset(&copySpec); err != nil {
		return nil, fmt.Errorf("failed to apply preset: %w", err)
	}
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to handshake: %w", err)
	}
	// A pooled connection must not retain the handshake's deadline.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, fmt.Errorf("failed to handshake: %w", err)
	}
	succeeded = true
	// fhttp recognizes *utls.Conn to read ALPN and enable its HTTP/2 path.
	return tlsConn.Conn, nil
}
