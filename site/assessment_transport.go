package site

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/Noooste/azuretls-client"
	tls "github.com/Noooste/utls"
)

// initAssessmentTransport avoids AzureTLS's automatic pin discovery, which opens
// a second TLS connection without the request's timeout or browser ClientHello.
// Direct site sessions instead perform ordinary CA and hostname verification on
// the same connection used for the request. Proxy sessions retain AzureTLS's
// original transport.
func initAssessmentTransport(session *azuretls.Session) error {
	if err := session.InitTransport(session.Browser); err != nil {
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
		dialer := &net.Dialer{Timeout: session.TimeOut, KeepAlive: 30 * time.Second}
		if session.ModifyDialer != nil {
			if err := session.ModifyDialer(dialer); err != nil {
				return nil, fmt.Errorf("failed to dial: %w", err)
			}
		}
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, fmt.Errorf("failed to dial: %w", err)
		}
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
}
