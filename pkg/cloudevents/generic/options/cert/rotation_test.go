package cert

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestDynamicTLSConfigRetriesTransientRootCAErrorOnSameCAData(t *testing.T) {
	originalLoadRootCAs := loadRootCAs
	originalRefreshDuration := CertCallbackRefreshDuration
	CertCallbackRefreshDuration = time.Hour
	defer func() {
		loadRootCAs = originalLoadRootCAs
		CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newTestCA(t, "ca1")
	ca2PEM, ca2Key := newTestCA(t, "ca2")
	ca1Leaf := newTestLeaf(t, ca1PEM, ca1Key, "ca1-server")
	ca2Leaf := newTestLeaf(t, ca2PEM, ca2Key, "ca2-server")

	var failOnce atomic.Bool
	failOnce.Store(true)
	var ca2LoadAttempts atomic.Int64
	loadRootCAs = func(ca []byte) (*x509.CertPool, error) {
		if bytes.Equal(ca, ca2PEM) {
			ca2LoadAttempts.Add(1)
			if failOnce.Swap(false) {
				return nil, fmt.Errorf("transient system cert pool failure")
			}
		}
		return rootCAs(ca)
	}

	currentCA := ca1PEM
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := NewDynamicTLSConfig(ctx, CertConfig{CAData: ca1PEM}, func() (*CertConfig, error) {
		return &CertConfig{CAData: currentCA}, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	// Switch to ca2PEM; first attempt transiently fails in loadRootCAs.
	currentCA = ca2PEM
	if provider.refresh(ctx, false, true) {
		t.Fatal("first refresh with transient rootCAs failure returned ok=true, want false")
	}
	if _, err := ca1Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("transient rootCAs error did not retain previous CA: %v", err)
	}
	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err == nil {
		t.Fatal("unexpectedly trusted ca2 before loadRootCAs succeeded")
	}

	// Second attempt with the exact same ca2PEM bytes must retry and succeed.
	if !provider.refresh(ctx, false, true) {
		t.Fatal("second refresh with identical ca2PEM returned ok=false, want true")
	}
	if got := ca2LoadAttempts.Load(); got != 2 {
		t.Fatalf("ca2 loadRootCAs attempts = %d, want 2", got)
	}
	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("identical ca2PEM was not adopted after transient rootCAs failure cleared: %v", err)
	}
}

func TestDynamicTLSConfigEmptyCAReloadRetainsPinnedRootAndSignalsRetry(t *testing.T) {
	originalRefreshDuration := CertCallbackRefreshDuration
	CertCallbackRefreshDuration = time.Hour
	defer func() {
		CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newTestCA(t, "ca1")
	ca2PEM, ca2Key := newTestCA(t, "ca2")
	ca1Leaf := newTestLeaf(t, ca1PEM, ca1Key, "ca1-server")
	ca2Leaf := newTestLeaf(t, ca2PEM, ca2Key, "ca2-server")

	currentCA := ca1PEM
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := NewDynamicTLSConfig(ctx, CertConfig{CAData: ca1PEM}, func() (*CertConfig, error) {
		return &CertConfig{CAData: currentCA}, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	// Empty reloaded CA must NOT overwrite pinned root pool and must return ok=false for retry backoff.
	currentCA = nil
	if provider.refresh(ctx, false, true) {
		t.Fatal("refresh with empty CAData over pinned CA returned ok=true, want false")
	}
	if _, err := ca1Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("empty CAData reload wiped pinned CA: %v", err)
	}

	// Recovery to a valid new CA must succeed.
	currentCA = ca2PEM
	if !provider.refresh(ctx, false, true) {
		t.Fatal("refresh with rotated valid CAData returned ok=false, want true")
	}
	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("valid CA was not adopted after empty CAData reload: %v", err)
	}
}

func TestDynamicTLSConfigBootstrapIgnoresEmptyReloadedCA(t *testing.T) {
	originalRefreshDuration := CertCallbackRefreshDuration
	CertCallbackRefreshDuration = time.Hour
	defer func() {
		CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newTestCA(t, "ca1")
	ca1Leaf := newTestLeaf(t, ca1PEM, ca1Key, "ca1-server")
	clientCertPEM, clientKeyPEM := newTestClientCert(t, ca1PEM, ca1Key, "client-1")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := NewDynamicTLSConfig(ctx, CertConfig{
		CAData:         ca1PEM,
		ClientCertData: clientCertPEM,
		ClientKeyData:  clientKeyPEM,
	}, func() (*CertConfig, error) {
		return &CertConfig{
			CAData:         nil,
			ClientCertData: clientCertPEM,
			ClientKeyData:  clientKeyPEM,
		}, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	if _, err := ca1Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("bootstrap empty reloaded CA wiped pinned initial CA: %v", err)
	}
}

func newTestClientCert(t *testing.T, caPEM []byte, caKey *ecdsa.PrivateKey, name string) ([]byte, []byte) {
	t.Helper()

	block, _ := pem.Decode(caPEM)
	if block == nil {
		t.Fatal("failed to decode CA certificate")
	}
	ca, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func newTestCA(t *testing.T, name string) ([]byte, *ecdsa.PrivateKey) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(now.UnixNano()),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), key
}

func newTestLeaf(t *testing.T, caPEM []byte, caKey *ecdsa.PrivateKey, name string) *x509.Certificate {
	t.Helper()

	block, _ := pem.Decode(caPEM)
	if block == nil {
		t.Fatal("failed to decode CA certificate")
	}
	ca, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return leaf
}
