package grpc

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"
	certutil "k8s.io/client-go/util/cert"

	"open-cluster-management.io/sdk-go/pkg/server/grpc/authn"
	"open-cluster-management.io/sdk-go/pkg/server/grpc/authz"
)

type testCA struct {
	cert *x509.Certificate
	key  *rsa.PrivateKey
	pem  []byte
}

func TestGRPCServerReloadsClientCAsWithoutRestart(t *testing.T) {
	ca1 := newTestCA(t, "ca-1")
	ca2 := newTestCA(t, "ca-2")
	client1 := newTestClientCertificate(t, ca1, "client-1")
	client2 := newTestClientCertificate(t, ca2, "client-2")

	dir := t.TempDir()
	serverCert, serverKey, err := certutil.GenerateSelfSignedCertKey("localhost", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(certPath, serverCert, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, serverKey, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(caPath, ca1.pem, 0600); err != nil {
		t.Fatal(err)
	}

	port := reserveLocalPort(t)
	opt := NewGRPCServerOptions()
	opt.TLSCertFile = certPath
	opt.TLSKeyFile = keyPath
	opt.ClientCAFile = caPath
	opt.ServerBindPort = fmt.Sprintf("%d", port)
	opt.CertWatchInterval = 31 * time.Second
	opt.TLSMaxVersion = "VersionTLS12"
	opt.CipherSuites = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"
	opt.Groups = "X25519"

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() {
		runErr <- NewGRPCServer(opt).
			WithRegisterFunc(registerTestGRPCService).
			WithAuthenticator(authn.NewMtlsAuthenticator()).
			WithUnaryAuthorizer(allowAllAuthorizer{}).
			Run(ctx)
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

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	conn := waitForMTLSConnection(t, addr, client1)
	state := conn.ConnectionState()
	if state.NegotiatedProtocol != "h2" {
		t.Fatalf("NegotiatedProtocol = %q, want h2", state.NegotiatedProtocol)
	}
	if state.Version != tls.VersionTLS12 {
		t.Fatalf("TLS version = %d, want TLS 1.2", state.Version)
	}
	if state.CipherSuite != tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 {
		t.Fatalf("TLS cipher suite = %d, want configured ECDHE_RSA_AES128_GCM_SHA256", state.CipherSuite)
	}
	if state.CurveID != tls.X25519 {
		t.Fatalf("TLS curve = %d, want configured X25519", state.CurveID)
	}
	if len(state.PeerCertificates) == 0 {
		t.Fatal("no serving certificate was negotiated")
	}
	_ = conn.Close()

	if err := os.WriteFile(caPath, append(ca1.pem, ca2.pem...), 0600); err != nil {
		t.Fatal(err)
	}
	waitForGRPCRPC(t, addr, client2)
	conn = waitForMTLSConnection(t, addr, client2)
	if conn.ConnectionState().NegotiatedProtocol != "h2" {
		t.Fatalf("NegotiatedProtocol after CA reload = %q, want h2", conn.ConnectionState().NegotiatedProtocol)
	}
	_ = conn.Close()

	if err := os.WriteFile(caPath, []byte("corrupted PEM"), 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	conn, err = dialMTLS(addr, client2)
	if err != nil {
		t.Fatalf("mTLS handshake with client CA 2 failed after corrupted write: %v", err)
	}
	_ = conn.Close()
	if err := callTestGRPCRPC(addr, client2); err != nil {
		t.Fatalf("gRPC call with client CA 2 failed after corrupted write: %v", err)
	}
}

type testGRPCService interface {
	Ping(context.Context, *emptypb.Empty) (*emptypb.Empty, error)
}

type testGRPCServiceImpl struct{}

func (testGRPCServiceImpl) Ping(context.Context, *emptypb.Empty) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

type allowAllAuthorizer struct{}

func (allowAllAuthorizer) AuthorizeRequest(ctx context.Context, _ any) (authz.Decision, context.Context, error) {
	return authz.DecisionAllow, ctx, nil
}

func registerTestGRPCService(server *grpcgo.Server) {
	server.RegisterService(&grpcgo.ServiceDesc{
		ServiceName: "test",
		HandlerType: (*testGRPCService)(nil),
		Methods: []grpcgo.MethodDesc{
			{
				MethodName: "Ping",
				Handler: func(
					service any,
					ctx context.Context,
					decode func(any) error,
					interceptor grpcgo.UnaryServerInterceptor,
				) (any, error) {
					request := new(emptypb.Empty)
					if err := decode(request); err != nil {
						return nil, err
					}
					if interceptor == nil {
						return service.(testGRPCService).Ping(ctx, request)
					}
					info := &grpcgo.UnaryServerInfo{Server: service, FullMethod: "/test/Ping"}
					handler := func(ctx context.Context, request any) (any, error) {
						return service.(testGRPCService).Ping(ctx, request.(*emptypb.Empty))
					}
					return interceptor(ctx, request, info, handler)
				},
			},
		},
	}, testGRPCServiceImpl{})
}

func newTestCA(t *testing.T, commonName string) testCA {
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
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testCA{
		cert: cert,
		key:  key,
		pem:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func newTestClientCertificate(t *testing.T, ca testCA, commonName string) tls.Certificate {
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
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return certificate
}

func reserveLocalPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func waitForMTLSConnection(t *testing.T, addr string, certificate tls.Certificate) *tls.Conn {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for {
		conn, err := dialMTLS(addr, certificate)
		if err == nil {
			return conn
		}
		lastErr = err
		if time.Now().After(deadline) {
			t.Fatalf("mTLS connection to %s did not succeed: %v", addr, lastErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func dialMTLS(addr string, certificate tls.Certificate) (*tls.Conn, error) {
	return tls.DialWithDialer(
		&net.Dialer{Timeout: 100 * time.Millisecond},
		"tcp",
		addr,
		&tls.Config{
			Certificates:       []tls.Certificate{certificate},
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS12,
			MaxVersion:         tls.VersionTLS12,
			CipherSuites:       []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256},
			CurvePreferences:   []tls.CurveID{tls.X25519},
			NextProtos:         []string{"h2"},
		},
	)
}

func waitForGRPCRPC(t *testing.T, addr string, certificate tls.Certificate) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for {
		lastErr = callTestGRPCRPC(addr, certificate)
		if lastErr == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("gRPC call to %s did not succeed: %v", addr, lastErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func callTestGRPCRPC(addr string, certificate tls.Certificate) error {
	conn, err := grpcgo.NewClient(
		addr,
		grpcgo.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			Certificates:       []tls.Certificate{certificate},
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS12,
		})),
	)
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	return conn.Invoke(ctx, "/test/Ping", &emptypb.Empty{}, &emptypb.Empty{})
}
