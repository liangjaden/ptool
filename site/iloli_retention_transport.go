package site

import (
	"fmt"

	azuretls "github.com/Noooste/azuretls-client"
)

// InitIloliRetentionTransport configures a caller-owned, isolated pilot session.
// It uses the existing bounded single-connection TLS handshake with ordinary
// CA and hostname checks, rather than AzureTLS's extra unbounded pin-discovery
// connection. Never apply this to a cached session shared by ordinary sites.
func InitIloliRetentionTransport(session *azuretls.Session) error {
	if session == nil || session.Proxy != "" || session.ProxyDialer != nil || session.InsecureSkipVerify {
		return fmt.Errorf("Iloli retention requires an isolated direct verified TLS session")
	}
	return initAssessmentTransport(session)
}
