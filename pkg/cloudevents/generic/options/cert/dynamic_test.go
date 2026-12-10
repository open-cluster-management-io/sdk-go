package cert_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/cert"
)

type countingConnection struct {
	closeCalls atomic.Int64
}

func (c *countingConnection) Close() error {
	c.closeCalls.Add(1)
	return nil
}

type reloadConfig struct {
	mu     sync.RWMutex
	config cert.CertConfig
}

func (r *reloadConfig) set(config cert.CertConfig) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.config = config
}

func (r *reloadConfig) load() *cert.CertConfig {
	r.mu.RLock()
	defer r.mu.RUnlock()
	config := r.config
	return &config
}

func TestDynamicTLSConfigCAOnlyReloadDoesNotCloseClientConnection(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, _ := newCA(t, "ca1")
	ca2PEM, ca2Key := newCA(t, "ca2")
	ca2Leaf := newLeaf(t, ca2PEM, ca2Key, "ca2-server")

	reloads := &reloadConfig{config: cert.CertConfig{CAData: ca1PEM}}
	var reloadCalls atomic.Int64
	connection := &countingConnection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		reloadCalls.Add(1)
		return reloads.load(), nil
	}, connection)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	reloads.set(cert.CertConfig{CAData: ca2PEM})
	waitFor(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= 3
	})

	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("snapshot does not trust rotated CA: %v", err)
	}
	if got := connection.closeCalls.Load(); got != 0 {
		t.Fatalf("CA-only reload closed the client connection %d times", got)
	}
}

func TestDynamicTLSConfigClientCertReloadClosesClientConnection(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	caPEM, caKey := newCA(t, "ca")
	initialCertPEM, initialKeyPEM := newClientCert(t, caPEM, caKey, "client-1")
	rotatedCertPEM, rotatedKeyPEM := newClientCert(t, caPEM, caKey, "client-2")

	reloads := &reloadConfig{config: cert.CertConfig{
		CAData:         caPEM,
		ClientCertData: initialCertPEM,
		ClientKeyData:  initialKeyPEM,
	}}
	connection := &countingConnection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		return reloads.load(), nil
	}, connection)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	reloads.set(cert.CertConfig{
		CAData:         caPEM,
		ClientCertData: rotatedCertPEM,
		ClientKeyData:  rotatedKeyPEM,
	})
	waitFor(t, 5*time.Second, func() bool {
		return connection.closeCalls.Load() > 0
	})
}

func TestDynamicTLSConfigSnapshotLazilyReloadsCARoot(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = time.Hour
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, _ := newCA(t, "ca1")
	ca2PEM, ca2Key := newCA(t, "ca2")
	ca2Leaf := newLeaf(t, ca2PEM, ca2Key, "ca2-server")

	reloads := &reloadConfig{config: cert.CertConfig{CAData: ca1PEM}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		return reloads.load(), nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	reloads.set(cert.CertConfig{CAData: ca2PEM})
	time.Sleep(1100 * time.Millisecond)

	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("snapshot did not lazily load rotated CA: %v", err)
	}
}

func TestDynamicTLSConfigCorruptedCARetainsPreviousRoot(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newCA(t, "ca1")
	ca2PEM, ca2Key := newCA(t, "ca2")
	ca1Leaf := newLeaf(t, ca1PEM, ca1Key, "ca1-server")
	ca2Leaf := newLeaf(t, ca2PEM, ca2Key, "ca2-server")

	reloads := &reloadConfig{config: cert.CertConfig{CAData: ca1PEM}}
	var reloadCalls atomic.Int64
	connection := &countingConnection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		reloadCalls.Add(1)
		return reloads.load(), nil
	}, connection)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	reloads.set(cert.CertConfig{CAData: []byte("not a certificate")})
	waitFor(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= 3
	})
	if _, err := ca1Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("corrupted CA replaced the previous root pool: %v", err)
	}

	reloads.set(cert.CertConfig{CAData: ca2PEM})
	waitFor(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= 6
	})
	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("valid CA was not adopted after a corrupted update: %v", err)
	}
	if got := connection.closeCalls.Load(); got != 0 {
		t.Fatalf("CA reloads closed the client connection %d times", got)
	}
}

func TestDynamicTLSConfigCancelStopsReloading(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	caPEM, _ := newCA(t, "ca")
	reloads := &reloadConfig{config: cert.CertConfig{CAData: caPEM}}
	var reloadCalls atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		reloadCalls.Add(1)
		return reloads.load(), nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	waitFor(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= 3
	})
	cancel()
	time.Sleep(100 * time.Millisecond)
	stoppedAt := reloadCalls.Load()
	time.Sleep(200 * time.Millisecond)
	if got := reloadCalls.Load(); got != stoppedAt {
		t.Fatalf("reload continued after cancellation: %d -> %d", stoppedAt, got)
	}
	provider.Close()
}

func TestDynamicTLSConfigInitialClientCertLoadAdoptsReloadedCA(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = time.Hour
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newCA(t, "ca1")
	ca2PEM, ca2Key := newCA(t, "ca2")
	ca2Leaf := newLeaf(t, ca2PEM, ca2Key, "ca2-server")
	clientCertPEM, clientKeyPEM := newClientCert(t, ca1PEM, ca1Key, "client-1")

	initial := cert.CertConfig{
		CAData:         ca1PEM,
		ClientCertData: clientCertPEM,
		ClientKeyData:  clientKeyPEM,
	}
	reloaded := cert.CertConfig{
		CAData:         ca2PEM,
		ClientCertData: clientCertPEM,
		ClientKeyData:  clientKeyPEM,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, initial, func() (*cert.CertConfig, error) {
		return &reloaded, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("snapshot did not adopt the CA loaded during client certificate initialization: %v", err)
	}
}

func TestDynamicTLSConfigCloseStopsReloading(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	caPEM, _ := newCA(t, "ca")
	reloads := &reloadConfig{config: cert.CertConfig{CAData: caPEM}}
	var reloadCalls atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		reloadCalls.Add(1)
		return reloads.load(), nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	waitFor(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= 3
	})
	provider.Close()
	stoppedAt := reloadCalls.Load()
	time.Sleep(200 * time.Millisecond)
	if got := reloadCalls.Load(); got != stoppedAt {
		t.Fatalf("reload continued after Close: %d -> %d", stoppedAt, got)
	}
}

func TestDynamicTLSConfigSnapshotDoesNotReloadAfterCloseOrCancel(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = time.Hour
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newCA(t, "ca1")
	ca1Leaf := newLeaf(t, ca1PEM, ca1Key, "ca1-server")
	ca2PEM, _ := newCA(t, "ca2")

	for _, tc := range []struct {
		name string
		stop func(cancel context.CancelFunc, provider *cert.DynamicTLSConfig)
	}{
		{
			name: "after Close",
			stop: func(_ context.CancelFunc, provider *cert.DynamicTLSConfig) {
				provider.Close()
			},
		},
		{
			name: "after context cancel",
			stop: func(cancel context.CancelFunc, _ *cert.DynamicTLSConfig) {
				cancel()
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reloads := &reloadConfig{config: cert.CertConfig{CAData: ca1PEM}}
			var reloadCalls atomic.Int64
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
				reloadCalls.Add(1)
				return reloads.load(), nil
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer provider.Close()

			reloads.set(cert.CertConfig{CAData: ca2PEM})
			tc.stop(cancel, provider)
			callsBefore := reloadCalls.Load()

			time.Sleep(1100 * time.Millisecond)
			snapshot := provider.Snapshot()
			if got := reloadCalls.Load(); got != callsBefore {
				t.Fatalf("Snapshot triggered reload after shutdown: %d -> %d", callsBefore, got)
			}
			if _, err := ca1Leaf.Verify(x509.VerifyOptions{
				DNSName: "localhost",
				Roots:   snapshot.RootCAs,
			}); err != nil {
				t.Fatalf("Snapshot did not retain previous RootCAs after shutdown: %v", err)
			}
		})
	}
}

func TestDynamicTLSConfigInvalidClientCertReloadDoesNotCloseConnection(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newCA(t, "ca1")
	ca2PEM, ca2Key := newCA(t, "ca2")
	ca2Leaf := newLeaf(t, ca2PEM, ca2Key, "ca2-server")
	client1Cert, client1Key := newClientCert(t, ca1PEM, ca1Key, "client-1")
	client2Cert, client2Key := newClientCert(t, ca1PEM, ca1Key, "client-2")

	reloads := &reloadConfig{config: cert.CertConfig{
		CAData:         ca1PEM,
		ClientCertData: client1Cert,
		ClientKeyData:  client1Key,
	}}
	var reloadCalls atomic.Int64
	connection := &countingConnection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		reloadCalls.Add(1)
		return reloads.load(), nil
	}, connection)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	// Simulate a torn/mismatched client cert/key write alongside a valid CA update.
	reloads.set(cert.CertConfig{
		CAData:         ca2PEM,
		ClientCertData: client1Cert,
		ClientKeyData:  client2Key,
	})
	baseCalls := reloadCalls.Load()
	waitFor(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= baseCalls+3
	})
	if got := connection.closeCalls.Load(); got != 0 {
		t.Fatalf("invalid client cert reload closed healthy connection %d times", got)
	}
	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("valid CA update was not adopted while client cert reload failed: %v", err)
	}

	// Restoring the original valid client cert should not trigger a spurious reconnect.
	reloads.set(cert.CertConfig{
		CAData:         ca2PEM,
		ClientCertData: client1Cert,
		ClientKeyData:  client1Key,
	})
	baseCalls = reloadCalls.Load()
	waitFor(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= baseCalls+3
	})
	if got := connection.closeCalls.Load(); got != 0 {
		t.Fatalf("restoring original client cert closed healthy connection %d times", got)
	}

	// Rotating to a genuinely new valid client cert must still close the connection.
	reloads.set(cert.CertConfig{
		CAData:         ca2PEM,
		ClientCertData: client2Cert,
		ClientKeyData:  client2Key,
	})
	waitFor(t, 5*time.Second, func() bool {
		return connection.closeCalls.Load() == 1
	})
}

func TestDynamicTLSConfigRefreshBypassesCertificateCacheTTL(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 80 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newCA(t, "ca1")
	ca2PEM, ca2Key := newCA(t, "ca2")
	ca2Leaf := newLeaf(t, ca2PEM, ca2Key, "ca2-server")
	client1Cert, client1Key := newClientCert(t, ca1PEM, ca1Key, "client-1")
	client2Cert, client2Key := newClientCert(t, ca1PEM, ca1Key, "client-2")

	reloads := &reloadConfig{config: cert.CertConfig{
		CAData:         ca1PEM,
		ClientCertData: client1Cert,
		ClientKeyData:  client1Key,
	}}
	connection := &countingConnection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		return reloads.load(), nil
	}, connection)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	// Warm the 1s certificate cache via GetClientCertificate right before updating credentials.
	initialClientCert, err := provider.Snapshot().GetClientCertificate(nil)
	if err != nil {
		t.Fatal(err)
	}

	reloads.set(cert.CertConfig{
		CAData:         ca2PEM,
		ClientCertData: client2Cert,
		ClientKeyData:  client2Key,
	})

	// Must detect rotation well within the 1s certificateCache TTL.
	waitFor(t, 500*time.Millisecond, func() bool {
		return connection.closeCalls.Load() > 0
	})

	snapshot := provider.Snapshot()
	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   snapshot.RootCAs,
	}); err != nil {
		t.Fatalf("snapshot did not adopt rotated CA within cache TTL: %v", err)
	}
	rotatedClientCert, err := snapshot.GetClientCertificate(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rotatedClientCert.Certificate) == 0 || bytes.Equal(rotatedClientCert.Certificate[0], initialClientCert.Certificate[0]) {
		t.Fatal("GetClientCertificate still returned stale cached client certificate after refresh")
	}
}

func TestDynamicTLSConfigNonPositiveRefreshDurationDoesNotPanic(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 0
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	caPEM, _ := newCA(t, "ca")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, cert.CertConfig{CAData: caPEM}, func() (*cert.CertConfig, error) {
		return &cert.CertConfig{CAData: caPEM}, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	if provider.Snapshot().RootCAs == nil {
		t.Fatal("Snapshot().RootCAs = nil, want non-nil cert pool")
	}
}

func TestDynamicTLSConfigSnapshotDoesNotCloseConnectionOnClientCertRotation(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = time.Hour
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newCA(t, "ca1")
	ca2PEM, ca2Key := newCA(t, "ca2")
	ca2Leaf := newLeaf(t, ca2PEM, ca2Key, "ca2-server")
	client1Cert, client1Key := newClientCert(t, ca1PEM, ca1Key, "client-1")
	client2Cert, client2Key := newClientCert(t, ca1PEM, ca1Key, "client-2")

	reloads := &reloadConfig{config: cert.CertConfig{
		CAData:         ca1PEM,
		ClientCertData: client1Cert,
		ClientKeyData:  client1Key,
	}}
	connection := &countingConnection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		return reloads.load(), nil
	}, connection)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	initialCert, err := provider.Snapshot().GetClientCertificate(nil)
	if err != nil {
		t.Fatal(err)
	}

	reloads.set(cert.CertConfig{
		CAData:         ca2PEM,
		ClientCertData: client2Cert,
		ClientKeyData:  client2Key,
	})
	time.Sleep(1100 * time.Millisecond)

	snapshot := provider.Snapshot()
	if got := connection.closeCalls.Load(); got != 0 {
		t.Fatalf("Snapshot() lazy refresh closed active/handshaking connection %d times, want 0", got)
	}
	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   snapshot.RootCAs,
	}); err != nil {
		t.Fatalf("Snapshot() did not adopt rotated CA: %v", err)
	}
	rotatedCert, err := snapshot.GetClientCertificate(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rotatedCert.Certificate) == 0 || bytes.Equal(rotatedCert.Certificate[0], initialCert.Certificate[0]) {
		t.Fatal("Snapshot().GetClientCertificate did not return rotated client certificate")
	}
}

func TestDynamicTLSConfigStaticClientCertWithNilReload(t *testing.T) {
	caPEM, caKey := newCA(t, "ca1")
	caLeaf := newLeaf(t, caPEM, caKey, "ca1-server")
	clientCertPEM, clientKeyPEM := newClientCert(t, caPEM, caKey, "static-client")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, cert.CertConfig{
		CAData:         caPEM,
		ClientCertData: clientCertPEM,
		ClientKeyData:  clientKeyPEM,
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewDynamicTLSConfig with static client cert and nil reload failed: %v", err)
	}
	defer provider.Close()

	snapshot := provider.Snapshot()
	if _, err := caLeaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   snapshot.RootCAs,
	}); err != nil {
		t.Fatalf("Snapshot() does not trust static CA: %v", err)
	}
	gotCert, err := snapshot.GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("GetClientCertificate() failed: %v", err)
	}
	if gotCert == nil || len(gotCert.Certificate) == 0 {
		t.Fatal("GetClientCertificate() returned empty certificate")
	}

	if _, err := cert.NewDynamicTLSConfig(ctx, cert.CertConfig{
		CAData:         caPEM,
		ClientCertData: []byte("invalid cert"),
		ClientKeyData:  []byte("invalid key"),
	}, nil, nil); err == nil {
		t.Fatal("NewDynamicTLSConfig with invalid static client cert and nil reload succeeded, want error")
	}
}

func TestDynamicTLSConfigRetainsClientCertOnTransientReloadFailure(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newCA(t, "ca1")
	ca2PEM, ca2Key := newCA(t, "ca2")
	ca1Leaf := newLeaf(t, ca1PEM, ca1Key, "ca1-server")
	ca2Leaf := newLeaf(t, ca2PEM, ca2Key, "ca2-server")
	client1Cert, client1Key := newClientCert(t, ca1PEM, ca1Key, "client-1")
	client2Cert, client2Key := newClientCert(t, ca1PEM, ca1Key, "client-2")

	reloads := &reloadConfig{config: cert.CertConfig{
		CAData:         ca1PEM,
		ClientCertData: client1Cert,
		ClientKeyData:  client1Key,
	}}
	var failReload atomic.Bool
	var reloadCalls atomic.Int64
	connection := &countingConnection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		reloadCalls.Add(1)
		if failReload.Load() {
			return nil, errors.New("authority certificate file ca.crt is empty")
		}
		return reloads.load(), nil
	}, connection)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	initialCert, err := provider.Snapshot().GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("initial GetClientCertificate() failed: %v", err)
	}

	// Simulate transient reload error (e.g., 0-byte caFile or mid-write config).
	failReload.Store(true)
	baseCalls := reloadCalls.Load()
	waitFor(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= baseCalls+3
	})

	snapshot := provider.Snapshot()
	if _, err := ca1Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   snapshot.RootCAs,
	}); err != nil {
		t.Fatalf("transient reload error wiped pinned CA: %v", err)
	}
	fallbackCert, err := snapshot.GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("GetClientCertificate() failed during transient reload error: %v", err)
	}
	if len(fallbackCert.Certificate) == 0 || !bytes.Equal(fallbackCert.Certificate[0], initialCert.Certificate[0]) {
		t.Fatal("GetClientCertificate() did not retain previous valid client certificate during reload error")
	}

	// Simulate torn client cert/key write; GetClientCertificate must still return previous valid cert.
	reloads.set(cert.CertConfig{
		CAData:         ca1PEM,
		ClientCertData: client2Cert,
		ClientKeyData:  client1Key,
	})
	failReload.Store(false)
	baseCalls = reloadCalls.Load()
	waitFor(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= baseCalls+3
	})
	fallbackCert, err = provider.Snapshot().GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("GetClientCertificate() failed during torn client cert/key write: %v", err)
	}
	if len(fallbackCert.Certificate) == 0 || !bytes.Equal(fallbackCert.Certificate[0], initialCert.Certificate[0]) {
		t.Fatal("GetClientCertificate() did not retain previous valid client certificate during torn keypair")
	}
	if got := connection.closeCalls.Load(); got != 0 {
		t.Fatalf("transient reload failures closed healthy connection %d times", got)
	}

	// Recovery to rotated CA and client cert must adopt both and close the old connection once.
	reloads.set(cert.CertConfig{
		CAData:         ca2PEM,
		ClientCertData: client2Cert,
		ClientKeyData:  client2Key,
	})
	waitFor(t, 5*time.Second, func() bool {
		return connection.closeCalls.Load() == 1
	})
	snapshot = provider.Snapshot()
	if _, err := ca2Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   snapshot.RootCAs,
	}); err != nil {
		t.Fatalf("rotated CA was not adopted after transient failures: %v", err)
	}
	rotatedCert, err := snapshot.GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("GetClientCertificate() failed after recovery: %v", err)
	}
	if len(rotatedCert.Certificate) == 0 || bytes.Equal(rotatedCert.Certificate[0], initialCert.Certificate[0]) {
		t.Fatal("GetClientCertificate() did not return rotated client certificate after recovery")
	}
}

func TestDynamicTLSConfigBootstrapReloadFailureFallsBackToInitialCertAndRotates(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = time.Hour
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	caPEM, caKey := newCA(t, "ca1")
	client1Cert, client1Key := newClientCert(t, caPEM, caKey, "client-1")
	client2Cert, client2Key := newClientCert(t, caPEM, caKey, "client-2")

	reloads := &reloadConfig{config: cert.CertConfig{
		CAData:         caPEM,
		ClientCertData: client1Cert,
		ClientKeyData:  client1Key,
	}}
	var failFirst atomic.Bool
	failFirst.Store(true)
	connection := &countingConnection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, *reloads.load(), func() (*cert.CertConfig, error) {
		if failFirst.Swap(false) {
			return nil, errors.New("transient bootstrap reload error")
		}
		return reloads.load(), nil
	}, connection)
	if err != nil {
		t.Fatalf("NewDynamicTLSConfig() failed on transient bootstrap reload error: %v", err)
	}
	defer provider.Close()

	// Immediate handshake within the 1s cache TTL must still succeed using initial certs.
	gotCert, err := provider.Snapshot().GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("immediate GetClientCertificate() failed after bootstrap reload error: %v", err)
	}
	if len(gotCert.Certificate) == 0 {
		t.Fatal("immediate GetClientCertificate() returned empty certificate")
	}

	// Rotate client cert before the 1h periodic tick; retryFirst (~1s) must detect client1 -> client2
	// and close the existing connection.
	reloads.set(cert.CertConfig{
		CAData:         caPEM,
		ClientCertData: client2Cert,
		ClientKeyData:  client2Key,
	})
	waitFor(t, 5*time.Second, func() bool {
		return connection.closeCalls.Load() == 1
	})

	rotatedCert, err := provider.Snapshot().GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("GetClientCertificate() failed after rotation: %v", err)
	}
	if len(rotatedCert.Certificate) == 0 || bytes.Equal(rotatedCert.Certificate[0], gotCert.Certificate[0]) {
		t.Fatal("GetClientCertificate() did not return rotated client certificate")
	}
}

func TestDynamicTLSConfigRejectsInvalidInitialClientCertWithReload(t *testing.T) {
	caPEM, _ := newCA(t, "ca1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if _, err := cert.NewDynamicTLSConfig(ctx, cert.CertConfig{
		CAData:         caPEM,
		ClientCertData: []byte("invalid cert"),
		ClientKeyData:  []byte("invalid key"),
	}, func() (*cert.CertConfig, error) {
		return nil, errors.New("transient error")
	}, nil); err == nil {
		t.Fatal("NewDynamicTLSConfig with invalid initial client cert and non-nil reload succeeded, want error")
	}
}

func newCA(t *testing.T, name string) ([]byte, *ecdsa.PrivateKey) {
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

func newLeaf(t *testing.T, caPEM []byte, caKey *ecdsa.PrivateKey, name string) *x509.Certificate {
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
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatal(err)
	}
	return leaf
}

func newClientCert(t *testing.T, caPEM []byte, caKey *ecdsa.PrivateKey, name string) ([]byte, []byte) {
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

func waitFor(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition was not met before timeout")
}
