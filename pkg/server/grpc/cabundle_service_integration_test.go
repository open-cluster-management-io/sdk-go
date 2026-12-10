package grpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	certutil "k8s.io/client-go/util/cert"

	"open-cluster-management.io/sdk-go/pkg/server/grpc/authn"
	"open-cluster-management.io/sdk-go/pkg/server/grpc/authz"
	pbv1 "open-cluster-management.io/sdk-go/pkg/server/grpc/protobuf/v1"
)

func TestCABundleServiceReturnsFullBundle(t *testing.T) {
	ca := newTestCA(t, "ca-1")
	clientCertificate := newTestClientCertificate(t, ca, "client-1")

	dir := t.TempDir()
	certPath, keyPath := writeCABundleTestServingCert(t, dir)
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, ca.pem, 0600); err != nil {
		t.Fatal(err)
	}

	port := reserveLocalPort(t)
	opt := NewGRPCServerOptions()
	opt.TLSCertFile = certPath
	opt.TLSKeyFile = keyPath
	opt.ClientCAFile = caPath
	opt.ServerBindPort = fmt.Sprintf("%d", port)
	opt.CertWatchInterval = 31 * time.Second

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	startCABundleTestServer(t, opt, func(server *GRPCServer) *GRPCServer {
		return server.
			WithCABundleService().
			WithAuthenticator(authn.NewMtlsAuthenticator()).
			WithUnaryAuthorizer(authz.NewCABundleAuthorizer())
	})
	conn := dialCABundleService(t, addr, clientCertificate)
	client := pbv1.NewCABundleServiceClient(conn)

	response := getCABundleEventually(t, client, context.Background(), &pbv1.GetCABundleRequest{})

	if response.GetUnchanged() {
		t.Fatal("GetCABundle unexpectedly reported an unchanged bundle")
	}
	if !bytes.Equal(response.GetCaBundle(), ca.pem) {
		t.Fatalf("GetCABundle returned %d bytes, want the full %d-byte CA bundle",
			len(response.GetCaBundle()), len(ca.pem))
	}
	digest := sha256.Sum256(ca.pem)
	if wantHash := hex.EncodeToString(digest[:]); response.GetHash() != wantHash {
		t.Fatalf("GetCABundle hash = %q, want %q", response.GetHash(), wantHash)
	}
}

func TestCABundleServiceReturnsUnchangedForMatchingHash(t *testing.T) {
	ca := newTestCA(t, "ca-1")
	clientCertificate := newTestClientCertificate(t, ca, "client-1")

	dir := t.TempDir()
	certPath, keyPath := writeCABundleTestServingCert(t, dir)
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, ca.pem, 0600); err != nil {
		t.Fatal(err)
	}

	port := reserveLocalPort(t)
	opt := NewGRPCServerOptions()
	opt.TLSCertFile = certPath
	opt.TLSKeyFile = keyPath
	opt.ClientCAFile = caPath
	opt.ServerBindPort = fmt.Sprintf("%d", port)
	opt.CertWatchInterval = 31 * time.Second

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	startCABundleTestServer(t, opt, func(server *GRPCServer) *GRPCServer {
		return server.
			WithCABundleService().
			WithUnaryAuthorizer(allowAllAuthorizer{})
	})
	client := pbv1.NewCABundleServiceClient(dialCABundleService(t, addr, clientCertificate))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	response, err := client.GetCABundle(ctx, &pbv1.GetCABundleRequest{})
	if err != nil {
		response = getCABundleEventually(t, client, context.Background(), &pbv1.GetCABundleRequest{})
	}

	response = getCABundleEventually(
		t,
		client,
		context.Background(),
		&pbv1.GetCABundleRequest{IfNoneMatch: response.GetHash()},
	)
	if !response.GetUnchanged() {
		t.Fatal("GetCABundle() did not report the matching bundle as unchanged")
	}
	if len(response.GetCaBundle()) != 0 {
		t.Fatalf("GetCABundle() returned %d unchanged bundle bytes, want none",
			len(response.GetCaBundle()))
	}
	digest := sha256.Sum256(ca.pem)
	if wantHash := hex.EncodeToString(digest[:]); response.GetHash() != wantHash {
		t.Fatalf("GetCABundle() unchanged hash = %q, want %q", response.GetHash(), wantHash)
	}
}

func TestGRPCServerWithCABundleServiceRequiresCABundleFile(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeCABundleTestServingCert(t, dir)

	opt := NewGRPCServerOptions()
	opt.TLSCertFile = certPath
	opt.TLSKeyFile = keyPath
	opt.ClientCAFile = ""
	opt.ServerCABundleFile = ""
	opt.ServerBindPort = "0"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := NewGRPCServer(opt).WithCABundleService().Run(ctx)
	if err == nil {
		t.Fatal("GRPCServer.Run() error = nil, want a missing CA bundle configuration error")
	}
	if !strings.Contains(err.Error(), "server CA bundle file is not configured") {
		t.Fatalf("GRPCServer.Run() error = %v, want a server CA bundle configuration error", err)
	}
}

func TestCABundleServiceUsesIndependentServerBundleAndReloadsIt(t *testing.T) {
	clientCA := newTestCA(t, "client-ca")
	clientCertificate := newTestClientCertificate(t, clientCA, "client-1")
	firstServerCA := newTestCA(t, "server-ca-1")
	secondServerCA := newTestCA(t, "server-ca-2")

	dir := t.TempDir()
	certPath, keyPath := writeCABundleTestServingCert(t, dir)
	clientCAPath := filepath.Join(dir, "client-ca.pem")
	serverCAPath := filepath.Join(dir, "server-ca.pem")
	if err := os.WriteFile(clientCAPath, clientCA.pem, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(serverCAPath, firstServerCA.pem, 0600); err != nil {
		t.Fatal(err)
	}

	port := reserveLocalPort(t)
	opt := NewGRPCServerOptions()
	opt.TLSCertFile = certPath
	opt.TLSKeyFile = keyPath
	opt.ClientCAFile = clientCAPath
	opt.ServerCABundleFile = serverCAPath
	opt.ServerBindPort = fmt.Sprintf("%d", port)
	opt.CertWatchInterval = 31 * time.Second

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	startCABundleTestServer(t, opt, func(server *GRPCServer) *GRPCServer {
		return server.
			WithCABundleService().
			WithUnaryAuthorizer(allowAllAuthorizer{})
	})
	client := pbv1.NewCABundleServiceClient(dialCABundleService(t, addr, clientCertificate))

	response := getCABundleEventually(t, client, context.Background(), &pbv1.GetCABundleRequest{})
	if !bytes.Equal(response.GetCaBundle(), firstServerCA.pem) {
		t.Fatal("GetCABundle() did not serve the configured server CA bundle")
	}
	if bytes.Equal(response.GetCaBundle(), clientCA.pem) {
		t.Fatal("GetCABundle() incorrectly served the client CA bundle")
	}

	if err := os.WriteFile(serverCAPath, secondServerCA.pem, 0600); err != nil {
		t.Fatal(err)
	}
	response = getCABundleWithBundleEventually(t, client, secondServerCA.pem)
	digest := sha256.Sum256(secondServerCA.pem)
	if wantHash := hex.EncodeToString(digest[:]); response.GetHash() != wantHash {
		t.Fatalf("GetCABundle() hash = %q, want %q", response.GetHash(), wantHash)
	}
}

func TestCABundleServiceFallbackReloadsAtomicSymlinkSwap(t *testing.T) {
	firstCA := newTestCA(t, "ca-1")
	secondCA := newTestCA(t, "ca-2")
	firstClient := newTestClientCertificate(t, firstCA, "client-1")
	secondClient := newTestClientCertificate(t, secondCA, "client-2")
	secondBundle := append(append([]byte(nil), firstCA.pem...), secondCA.pem...)

	root := t.TempDir()
	certPath, keyPath := writeCABundleTestServingCert(t, root)
	firstDir := filepath.Join(root, "..v1")
	secondDir := filepath.Join(root, "..v2")
	if err := os.Mkdir(firstDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(secondDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(firstDir, "ca.pem"), firstCA.pem, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secondDir, "ca.pem"), secondBundle, 0600); err != nil {
		t.Fatal(err)
	}

	dataLink := filepath.Join(root, "..data")
	if err := os.Symlink(filepath.Base(firstDir), dataLink); err != nil {
		t.Skipf("symlinks are unavailable: %v", err)
	}
	clientCAPath := filepath.Join(root, "ca.pem")
	if err := os.Symlink(filepath.Join("..data", "ca.pem"), clientCAPath); err != nil {
		t.Skipf("symlinks are unavailable: %v", err)
	}

	port := reserveLocalPort(t)
	opt := NewGRPCServerOptions()
	opt.TLSCertFile = certPath
	opt.TLSKeyFile = keyPath
	opt.ClientCAFile = clientCAPath
	opt.ServerBindPort = fmt.Sprintf("%d", port)
	opt.CertWatchInterval = 31 * time.Second

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	startCABundleTestServer(t, opt, func(server *GRPCServer) *GRPCServer {
		return server.
			WithCABundleService().
			WithUnaryAuthorizer(allowAllAuthorizer{})
	})
	client := pbv1.NewCABundleServiceClient(dialCABundleService(t, addr, firstClient))

	response := getCABundleEventually(t, client, context.Background(), &pbv1.GetCABundleRequest{})
	if !bytes.Equal(response.GetCaBundle(), firstCA.pem) {
		t.Fatal("GetCABundle() did not serve the initial fallback CA bundle")
	}

	nextDataLink := filepath.Join(root, "..data-next")
	if err := os.Symlink(filepath.Base(secondDir), nextDataLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dataLink); err != nil {
		t.Fatalf("remove old ..data symlink: %v", err)
	}
	if err := os.Rename(nextDataLink, dataLink); err != nil {
		t.Fatalf("simulate Kubernetes ..data symlink swap: %v", err)
	}

	restartedClient := pbv1.NewCABundleServiceClient(dialCABundleService(t, addr, secondClient))
	response = getCABundleWithBundleEventually(t, restartedClient, secondBundle)
	digest := sha256.Sum256(secondBundle)
	if wantHash := hex.EncodeToString(digest[:]); response.GetHash() != wantHash {
		t.Fatalf("GetCABundle() hash = %q, want %q", response.GetHash(), wantHash)
	}
}

func getCABundleEventually(
	t *testing.T,
	client pbv1.CABundleServiceClient,
	ctx context.Context,
	request *pbv1.GetCABundleRequest,
) *pbv1.GetCABundleResponse {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		response, err := client.GetCABundle(ctx, request)
		if err == nil {
			return response
		}
		if time.Now().After(deadline) {
			t.Fatalf("GetCABundle() did not succeed: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func getCABundleWithBundleEventually(
	t *testing.T,
	client pbv1.CABundleServiceClient,
	wantBundle []byte,
) *pbv1.GetCABundleResponse {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		response, err := client.GetCABundle(context.Background(), &pbv1.GetCABundleRequest{})
		if err == nil && bytes.Equal(response.GetCaBundle(), wantBundle) {
			return response
		}
		if time.Now().After(deadline) {
			if err != nil {
				t.Fatalf("GetCABundle() did not succeed with the expected bundle: %v", err)
			}
			t.Fatal("GetCABundle() did not return the expected bundle")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func writeCABundleTestServingCert(t *testing.T, dir string) (string, string) {
	t.Helper()
	serverCert, serverKey, err := certutil.GenerateSelfSignedCertKey(
		"localhost",
		[]net.IP{net.ParseIP("127.0.0.1")},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certPath, serverCert, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, serverKey, 0600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func startCABundleTestServer(
	t *testing.T,
	opt *GRPCServerOptions,
	configure func(*GRPCServer) *GRPCServer,
) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	server := NewGRPCServer(opt)
	if configure != nil {
		server = configure(server)
	}
	go func() {
		runErr <- server.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-runErr:
			if err != nil {
				t.Errorf("GRPCServer.Run() error = %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("GRPCServer.Run() did not stop")
		}
	})
}

func dialCABundleService(t *testing.T, addr string, certificate tls.Certificate) *grpcgo.ClientConn {
	t.Helper()
	var certificates []tls.Certificate
	if len(certificate.Certificate) > 0 {
		certificates = []tls.Certificate{certificate}
	}
	conn, err := grpcgo.NewClient(
		addr,
		grpcgo.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			Certificates:       certificates,
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS12,
		})),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	return conn
}
