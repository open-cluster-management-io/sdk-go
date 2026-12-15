package grpc

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"
	"k8s.io/client-go/kubernetes/fake"

	"open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/builder"
	"open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/cert"
	grpcoptions "open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/grpc"
	sar "open-cluster-management.io/sdk-go/pkg/cloudevents/server/grpc/authz/kube"
	"open-cluster-management.io/sdk-go/pkg/server/grpc/authn"
	"open-cluster-management.io/sdk-go/pkg/server/grpc/authz"
	pbv1 "open-cluster-management.io/sdk-go/pkg/server/grpc/protobuf/v1"
)

func TestGRPCServerAndClientCARotationEndToEnd(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1 := newTestCA(t, "ca-1")
	ca2 := newTestCA(t, "ca-2")
	client1 := newTestClientCertificate(t, ca1, "client-1")
	client2 := newTestClientCertificate(t, ca2, "client-2")
	client1CertPEM, client1KeyPEM := e2EClientCertificatePEM(t, client1)
	client2CertPEM, client2KeyPEM := e2EClientCertificatePEM(t, client2)

	dir := t.TempDir()
	serving1 := newE2EServerCertificate(t, ca1)
	serving2 := newE2EServerCertificate(t, ca2)
	servingCertPath := filepath.Join(dir, "tls.crt")
	servingKeyPath := filepath.Join(dir, "tls.key")
	writeE2EFile(t, servingCertPath, serving1.certPEM)
	writeE2EFile(t, servingKeyPath, serving1.keyPEM)

	caRoot := filepath.Join(dir, "client-ca")
	writeE2ECABundleGeneration(t, caRoot, "v1", ca1.pem)
	dataLink := filepath.Join(caRoot, "..data")
	if err := os.Symlink("..v1", dataLink); err != nil {
		t.Skipf("symlinks are unavailable: %v", err)
	}
	clientCAPath := filepath.Join(caRoot, "ca.pem")
	if err := os.Symlink(filepath.Join("..data", "ca.pem"), clientCAPath); err != nil {
		t.Skipf("symlinks are unavailable: %v", err)
	}

	port := reserveLocalPort(t)
	opt := NewGRPCServerOptions()
	opt.TLSCertFile = servingCertPath
	opt.TLSKeyFile = servingKeyPath
	opt.ClientCAFile = clientCAPath
	opt.ServerBindPort = fmt.Sprintf("%d", port)
	opt.CertWatchInterval = 31 * time.Second

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	startCABundleTestServer(t, opt, func(server *GRPCServer) *GRPCServer {
		return server.
			WithRegisterFunc(registerTestGRPCService).
			WithCABundleService().
			WithAuthenticator(authn.NewMtlsAuthenticator()).
			WithUnaryAuthorizer(sar.NewSARAuthorizer(fake.NewSimpleClientset())).
			WithUnaryAuthorizer(authz.NewCABundleAuthorizer()).
			WithUnaryAuthorizer(allowAllAuthorizer{})
	})

	configPath := filepath.Join(dir, "config.yaml")
	writeE2EConfig(t, configPath, addr, ca1.pem, client1CertPEM, client1KeyPEM)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, loadedConfig, err := builder.NewConfigLoader("grpc", configPath).LoadConfigWithContext(ctx)
	if err != nil {
		t.Fatalf("LoadConfigWithContext() error = %v", err)
	}
	options, ok := loadedConfig.(*grpcoptions.GRPCOptions)
	if !ok {
		t.Fatalf("LoadConfigWithContext() returned %T, want *grpc.GRPCOptions", loadedConfig)
	}

	initialConn := pingDialerEventually(t, options.Dialer)
	waitForE2EConnectionState(t, initialConn, connectivity.Ready)

	overlapBundle := append(append([]byte(nil), ca2.pem...), ca1.pem...)
	swapE2ECABundle(t, caRoot, "v2", overlapBundle, dataLink)
	oldHash := sha256.Sum256(ca1.pem)
	changed := getCABundleFromDialerEventually(
		t,
		options.Dialer,
		&pbv1.GetCABundleRequest{IfNoneMatch: hex.EncodeToString(oldHash[:])},
		func(response *pbv1.GetCABundleResponse) bool {
			return !response.GetUnchanged() && bytes.Equal(response.GetCaBundle(), overlapBundle)
		},
	)
	unchanged := getCABundleFromDialerEventually(
		t,
		options.Dialer,
		&pbv1.GetCABundleRequest{IfNoneMatch: changed.GetHash()},
		func(response *pbv1.GetCABundleResponse) bool {
			return response.GetUnchanged() &&
				len(response.GetCaBundle()) == 0 &&
				response.GetHash() == changed.GetHash()
		},
	)
	if unchanged.GetHash() == "" {
		t.Fatal("GetCABundle() returned an empty hash for the overlap bundle")
	}

	writeE2EConfig(t, configPath, addr, overlapBundle, client1CertPEM, client1KeyPEM)
	time.Sleep(100 * time.Millisecond)
	if state := initialConn.GetState(); state != connectivity.Ready {
		t.Fatalf("CA-only config update changed the healthy connection state to %s", state)
	}
	invokePing(t, initialConn)

	writeE2EFile(t, servingCertPath, serving2.certPEM)
	writeE2EFile(t, servingKeyPath, serving2.keyPEM)
	writeE2EConfig(t, configPath, addr, overlapBundle, client2CertPEM, client2KeyPEM)
	waitForE2EConnectionState(t, initialConn, connectivity.Shutdown)

	rotatedConn := pingDialerEventually(t, options.Dialer)
	waitForE2EConnectionState(t, rotatedConn, connectivity.Ready)
	assertE2EServerServesCertificateEventually(t, addr, serving2.certificate, client2, ca2.pem)

	prunedBundle := append([]byte(nil), ca2.pem...)
	swapE2ECABundle(t, caRoot, "v3", prunedBundle, dataLink)
	pruned := getCABundleFromDialerEventually(
		t,
		options.Dialer,
		&pbv1.GetCABundleRequest{IfNoneMatch: changed.GetHash()},
		func(response *pbv1.GetCABundleResponse) bool {
			return !response.GetUnchanged() && bytes.Equal(response.GetCaBundle(), prunedBundle)
		},
	)
	getCABundleFromDialerEventually(
		t,
		options.Dialer,
		&pbv1.GetCABundleRequest{IfNoneMatch: pruned.GetHash()},
		func(response *pbv1.GetCABundleResponse) bool {
			return response.GetUnchanged() &&
				len(response.GetCaBundle()) == 0 &&
				response.GetHash() == pruned.GetHash()
		},
	)

	writeE2EConfig(t, configPath, addr, prunedBundle, client2CertPEM, client2KeyPEM)
	invokePing(t, rotatedConn)
	if err := options.Dialer.Close(); err != nil {
		t.Fatalf("close rotated connection: %v", err)
	}
	pingDialerEventually(t, options.Dialer)

	oldConn, err := grpcgo.NewClient(
		addr,
		grpcgo.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs:      e2ECertPool(t, ca2.pem),
			Certificates: []tls.Certificate{client1},
			ServerName:   "127.0.0.1",
			MinVersion:   tls.VersionTLS12,
		})),
	)
	if err != nil {
		t.Fatalf("create old-CA client: %v", err)
	}
	defer func() {
		_ = oldConn.Close()
	}()
	oldCtx, oldCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer oldCancel()
	if err := oldConn.Invoke(oldCtx, "/test/Ping", &emptypb.Empty{}, &emptypb.Empty{}); err == nil {
		t.Fatal("mTLS RPC with a CA1 client certificate succeeded after CA1 was pruned")
	}
}

type e2eServerCertificate struct {
	certificate tls.Certificate
	certPEM     []byte
	keyPEM      []byte
}

func newE2EServerCertificate(t *testing.T, ca testCA) e2eServerCertificate {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return e2eServerCertificate{
		certificate: certificate,
		certPEM:     certPEM,
		keyPEM:      keyPEM,
	}
}

func e2EClientCertificatePEM(t *testing.T, certificate tls.Certificate) ([]byte, []byte) {
	t.Helper()

	if len(certificate.Certificate) != 1 {
		t.Fatalf("client certificate contains %d chunks, want 1", len(certificate.Certificate))
	}
	key, ok := certificate.PrivateKey.(*rsa.PrivateKey)
	if !ok {
		t.Fatalf("client certificate private key has type %T, want *rsa.PrivateKey", certificate.PrivateKey)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: certificate.Certificate[0],
	})
	keyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})
	return certPEM, keyPEM
}

func writeE2EFile(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

func writeE2ECABundleGeneration(t *testing.T, root, generation string, bundle []byte) {
	t.Helper()
	generationDir := filepath.Join(root, ".."+generation)
	if err := os.MkdirAll(generationDir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeE2EFile(t, filepath.Join(generationDir, "ca.pem"), bundle)
}

func swapE2ECABundle(t *testing.T, root, generation string, bundle []byte, dataLink string) {
	t.Helper()
	writeE2ECABundleGeneration(t, root, generation, bundle)
	nextDataLink := filepath.Join(root, "..data-next")
	if err := os.Symlink(".."+generation, nextDataLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dataLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(nextDataLink, dataLink); err != nil {
		t.Fatal(err)
	}
}

func writeE2EConfig(
	t *testing.T,
	path, address string,
	caBundle, clientCert, clientKey []byte,
) {
	t.Helper()
	config := fmt.Sprintf(
		"url: %s\ncaData: %s\nclientCertData: %s\nclientKeyData: %s\n",
		address,
		base64.StdEncoding.EncodeToString(caBundle),
		base64.StdEncoding.EncodeToString(clientCert),
		base64.StdEncoding.EncodeToString(clientKey),
	)
	writeE2EFile(t, path, []byte(config))
}

func pingDialerEventually(t *testing.T, dialer *grpcoptions.GRPCDialer) *grpcgo.ClientConn {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	var lastErr error
	for {
		conn, err := dialer.Dial()
		if err == nil {
			err = invokePingWithTimeout(conn)
			if err == nil {
				return conn
			}
		}
		lastErr = err
		if closeErr := dialer.Close(); closeErr != nil {
			lastErr = fmt.Errorf("%v; close failed: %w", lastErr, closeErr)
		}
		if time.Now().After(deadline) {
			t.Fatalf("gRPC Ping did not succeed: %v", lastErr)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func invokePing(t *testing.T, conn *grpcgo.ClientConn) {
	t.Helper()
	if err := invokePingWithTimeout(conn); err != nil {
		t.Fatalf("gRPC Ping failed: %v", err)
	}
}

func invokePingWithTimeout(conn *grpcgo.ClientConn) error {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	return conn.Invoke(ctx, "/test/Ping", &emptypb.Empty{}, &emptypb.Empty{})
}

func getCABundleFromDialerEventually(
	t *testing.T,
	dialer *grpcoptions.GRPCDialer,
	request *pbv1.GetCABundleRequest,
	matched func(*pbv1.GetCABundleResponse) bool,
) *pbv1.GetCABundleResponse {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	var lastErr error
	var lastResponse *pbv1.GetCABundleResponse
	for {
		conn, err := dialer.Dial()
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			lastResponse, err = pbv1.NewCABundleServiceClient(conn).GetCABundle(ctx, request)
			cancel()
			if err == nil && matched(lastResponse) {
				return lastResponse
			}
		}
		if err != nil {
			lastErr = err
		}
		if time.Now().After(deadline) {
			if lastErr != nil {
				t.Fatalf("GetCABundle() did not return the expected response: %v", lastErr)
			}
			t.Fatalf("GetCABundle() returned an unexpected response: %#v", lastResponse)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitForE2EConnectionState(t *testing.T, conn *grpcgo.ClientConn, want connectivity.State) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn.Connect()
	for {
		state := conn.GetState()
		if state == want {
			return
		}
		if !conn.WaitForStateChange(ctx, state) {
			t.Fatalf("gRPC connection did not reach %s; state=%s", want, conn.GetState())
		}
	}
}

func assertE2EServerServesCertificateEventually(
	t *testing.T,
	addr string,
	wantCertificate tls.Certificate,
	clientCertificate tls.Certificate,
	caPEM []byte,
) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	var lastErr error
	for {
		conn, err := tls.DialWithDialer(
			&net.Dialer{Timeout: time.Second},
			"tcp",
			addr,
			&tls.Config{
				RootCAs:      e2ECertPool(t, caPEM),
				Certificates: []tls.Certificate{clientCertificate},
				ServerName:   "127.0.0.1",
				MinVersion:   tls.VersionTLS12,
			},
		)
		if err == nil {
			state := conn.ConnectionState()
			_ = conn.Close()
			if len(state.PeerCertificates) > 0 &&
				bytes.Equal(state.PeerCertificates[0].Raw, wantCertificate.Certificate[0]) {
				return
			}
			lastErr = fmt.Errorf("server certificate did not match the rotated serving leaf")
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not serve the CA2 leaf certificate: %v", lastErr)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func e2ECertPool(t *testing.T, certificates ...[]byte) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	for _, certificate := range certificates {
		if ok := pool.AppendCertsFromPEM(certificate); !ok {
			t.Fatal("failed to append certificate to pool")
		}
	}
	return pool
}
