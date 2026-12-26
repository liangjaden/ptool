package site

import (
	"testing"

	azuretls "github.com/Noooste/azuretls-client"
)

func TestIloliRetentionTransportRejectsProxyAndDisabledVerification(t *testing.T) {
	if err := InitIloliRetentionTransport(nil); err == nil {
		t.Fatal("nil session accepted")
	}
	for _, configure := range []func(*azuretls.Session){
		func(s *azuretls.Session) { s.Proxy = "http://proxy.invalid:8080" },
		func(s *azuretls.Session) { s.InsecureSkipVerify = true },
	} {
		session := azuretls.NewSession()
		configure(session)
		if err := InitIloliRetentionTransport(session); err == nil || session.Transport != nil {
			t.Fatal("unsupported transport was initialized")
		}
		session.Close()
	}
}
