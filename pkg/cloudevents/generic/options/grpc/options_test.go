package grpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/types/known/emptypb"
	certutil "k8s.io/client-go/util/cert"
	"k8s.io/utils/ptr"

	"open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/cert"
	pbv1 "open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/grpc/protobuf/v1"
	clienttesting "open-cluster-management.io/sdk-go/pkg/testing"
)

func TestBuildGRPCOptionsFromFlags(t *testing.T) {
	cases := []struct {
		name             string
		config           string
		expectedOptions  *GRPCOptions
		expectedErrorMsg string
	}{
		{
			name:             "empty config",
			config:           "",
			expectedErrorMsg: "url is required",
		},
		{
			name:             "tls config without clientCertFile",
			config:           "{\"url\":\"test\",\"clientCertData\":\"dGVzdAo=\"}",
			expectedErrorMsg: "either both or none of clientCertFile and clientKeyFile must be set",
		},
		{
			name:             "token config without caFile",
			config:           "{\"url\":\"test\",\"token\":\"test\"}",
			expectedErrorMsg: "setting token requires authority certificates",
		},
		{
			name:   "customized options",
			config: "{\"url\":\"test\"}",
			expectedOptions: &GRPCOptions{
				Dialer: &GRPCDialer{
					URL: "test",
					KeepAliveOptions: KeepAliveOptions{
						Enable:              false,
						Time:                30 * time.Second,
						Timeout:             10 * time.Second,
						PermitWithoutStream: false,
					},
				},
			},
		},
		{
			name:   "customized options with yaml format",
			config: "url: test",
			expectedOptions: &GRPCOptions{
				Dialer: &GRPCDialer{
					URL: "test",
					KeepAliveOptions: KeepAliveOptions{
						Enable:              false,
						Time:                30 * time.Second,
						Timeout:             10 * time.Second,
						PermitWithoutStream: false,
					},
				},
			},
		},
		{
			name:   "customized options with keepalive",
			config: "{\"url\":\"test\",\"keepAliveConfig\":{\"enable\":true,\"time\":10s,\"timeout\":5s,\"permitWithoutStream\":true}}",
			expectedOptions: &GRPCOptions{
				Dialer: &GRPCDialer{
					URL: "test",
					KeepAliveOptions: KeepAliveOptions{
						Enable:              true,
						Time:                10 * time.Second,
						Timeout:             5 * time.Second,
						PermitWithoutStream: true,
					},
				},
			},
		},
		{
			name:   "customized options with ServerHealthinessTimeout",
			config: "{\"url\":\"test\",\"serverHealthinessTimeout\":\"10s\"}",
			expectedOptions: &GRPCOptions{
				Dialer: &GRPCDialer{
					URL: "test",
					KeepAliveOptions: KeepAliveOptions{
						Enable:              false,
						Time:                30 * time.Second,
						Timeout:             10 * time.Second,
						PermitWithoutStream: false,
					},
				},
				ServerHealthinessTimeout: ptr.To(10 * time.Second),
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			file, err := clienttesting.WriteToTempFile("grpc-config-test-", []byte(c.config))
			if err != nil {
				t.Fatal(err)
			}
			defer os.Remove(file.Name())

			options, err := BuildGRPCOptionsFromFlags(file.Name())
			if err != nil {
				if err.Error() != c.expectedErrorMsg {
					t.Errorf("unexpected err %v", err)
				}
			}

			if !cmp.Equal(options, c.expectedOptions, cmpopts.IgnoreUnexported(GRPCDialer{})) {
				t.Errorf("unexpected options %+v", options)
			}
		})
	}
}

func TestDialExtraDialOpts(t *testing.T) {
	cases := []struct {
		name          string
		extraDialOpts []grpc.DialOption
	}{
		{
			name: "with extra dial opts",
			extraDialOpts: []grpc.DialOption{
				grpc.WithConnectParams(grpc.ConnectParams{
					Backoff: backoff.Config{
						BaseDelay:  1 * time.Second,
						Multiplier: 1.6,
						Jitter:     0.2,
						MaxDelay:   5 * time.Second,
					},
					MinConnectTimeout: 5 * time.Second,
				}),
			},
		},
		{
			name: "without extra dial opts",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dialer := &GRPCDialer{
				URL:           "localhost:0",
				ExtraDialOpts: c.extraDialOpts,
			}

			conn, err := dialer.Dial()
			if err != nil {
				t.Fatalf("Dial() failed: %v", err)
			}
			defer conn.Close()

			if conn == nil {
				t.Fatal("Dial() returned nil connection")
			}
		})
	}
}

func TestBuildGRPCOptionsFromFlagsWithContextConfiguresDynamicCredentials(t *testing.T) {
	caPEM, _, err := certutil.GenerateSelfSignedCertKey("localhost", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	config := fmt.Sprintf(
		`{"url":"test","token":"test","caData":%q}`,
		base64.StdEncoding.EncodeToString(caPEM),
	)
	file, err := clienttesting.WriteToTempFile("grpc-config-test-", []byte(config))
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(file.Name())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	options, err := BuildGRPCOptionsFromFlagsWithContext(ctx, file.Name())
	if err != nil {
		t.Fatal(err)
	}
	if options.Dialer.TransportCredentials == nil {
		t.Fatal("TransportCredentials is nil")
	}
	if options.Dialer.TLSConfig == nil || options.Dialer.TLSConfig.RootCAs == nil {
		t.Fatal("TLSConfig initial snapshot is nil")
	}

	credentials, ok := options.Dialer.TransportCredentials.(*dynamicTLSCredentials)
	if !ok {
		t.Fatalf("TransportCredentials = %T, want *dynamicTLSCredentials", options.Dialer.TransportCredentials)
	}
	if credentials.provider == nil {
		t.Fatal("dynamic TLS credentials have no provider")
	}
	defer credentials.provider.Close()
}

func TestBuildGRPCOptionsFromFlagsWithContextLeavesInsecureClientUntransformed(t *testing.T) {
	file, err := clienttesting.WriteToTempFile("grpc-config-test-", []byte(`{"url":"test"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(file.Name())

	options, err := BuildGRPCOptionsFromFlagsWithContext(context.Background(), file.Name())
	if err != nil {
		t.Fatal(err)
	}
	if options.Dialer.TransportCredentials != nil {
		t.Fatalf("TransportCredentials = %T, want nil", options.Dialer.TransportCredentials)
	}
	if options.Dialer.TLSConfig != nil {
		t.Fatal("TLSConfig is not nil for an insecure client")
	}
}

func TestGRPCDialerCloseDoesNotStopDynamicTLSConfig(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	caPEM, _, err := certutil.GenerateSelfSignedCertKey("localhost", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var reloadCalls atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	provider, err := cert.NewDynamicTLSConfig(ctx, cert.CertConfig{CAData: caPEM}, func() (*cert.CertConfig, error) {
		reloadCalls.Add(1)
		return &cert.CertConfig{CAData: caPEM}, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	dialer := &GRPCDialer{TransportCredentials: newDynamicTLSCredentials(provider)}
	waitForCondition(t, 5*time.Second, func() bool {
		return reloadCalls.Load() >= 2
	})

	if err := dialer.Close(); err != nil {
		t.Fatal(err)
	}
	closedAt := reloadCalls.Load()
	waitForCondition(t, 5*time.Second, func() bool {
		return reloadCalls.Load() > closedAt
	})
}

type peerRecordingCEServer struct {
	pbv1.UnimplementedCloudEventServiceServer
	lastPeerCN atomic.Value
}

func (s *peerRecordingCEServer) Publish(ctx context.Context, _ *pbv1.PublishRequest) (*emptypb.Empty, error) {
	if p, ok := peer.FromContext(ctx); ok {
		if tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo); ok && len(tlsInfo.State.PeerCertificates) > 0 {
			s.lastPeerCN.Store(tlsInfo.State.PeerCertificates[0].Subject.CommonName)
		}
	}
	return &emptypb.Empty{}, nil
}

func TestGRPCDialerHandshakeSucceedsAfterClientCertRotationBeforePeriodicTick(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = time.Hour
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	caPEM, caKey := newTestCAForOptions(t, "test-ca")
	serverCertPEM, serverKeyPEM := newTestSignedCertForOptions(t, caPEM, caKey, "localhost", true)
	client1CertPEM, client1KeyPEM := newTestSignedCertForOptions(t, caPEM, caKey, "client-1", false)
	client2CertPEM, client2KeyPEM := newTestSignedCertForOptions(t, caPEM, caKey, "client-2", false)

	serverCert, err := tls.X509KeyPair(serverCertPEM, serverKeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(caPEM) {
		t.Fatal("failed to parse CA PEM")
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    clientCAs,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	})))
	ceServer := &peerRecordingCEServer{}
	pbv1.RegisterCloudEventServiceServer(srv, ceServer)
	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	clientCertFile := filepath.Join(dir, "client.crt")
	clientKeyFile := filepath.Join(dir, "client.key")
	configFile := filepath.Join(dir, "config.yaml")

	if err := os.WriteFile(caFile, caPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientCertFile, client1CertPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientKeyFile, client1KeyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	configContent := fmt.Sprintf("url: %q\ncaFile: %q\nclientCertFile: %q\nclientKeyFile: %q\n",
		lis.Addr().String(), caFile, clientCertFile, clientKeyFile)
	if err := os.WriteFile(configFile, []byte(configContent), 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	options, err := BuildGRPCOptionsFromFlagsWithContext(ctx, configFile)
	if err != nil {
		t.Fatal(err)
	}
	creds := options.Dialer.TransportCredentials.(*dynamicTLSCredentials)
	defer creds.provider.Close()
	defer options.Dialer.Close()

	// Rotate client cert on disk and wait past the 1s Snapshot lazy-refresh throttle,
	// while still well before the 1h periodic rotator tick.
	if err := os.WriteFile(clientCertFile, client2CertPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientKeyFile, client2KeyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)

	conn, err := options.Dialer.Dial()
	if err != nil {
		t.Fatalf("Dial() failed: %v", err)
	}

	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()
	if _, err := pbv1.NewCloudEventServiceClient(conn).Publish(callCtx, &pbv1.PublishRequest{}); err != nil {
		t.Fatalf("Publish() over newly dialed mTLS conn after client cert rotation failed (state=%s): %v", conn.GetState(), err)
	}
	if state := conn.GetState(); state == connectivity.Shutdown {
		t.Fatalf("connection entered Shutdown mid-handshake")
	}
	if got, _ := ceServer.lastPeerCN.Load().(string); got != "client-2" {
		t.Fatalf("server observed peer CN = %q, want %q", got, "client-2")
	}
}

func TestBuildGRPCOptionsFromFlagsWithContextRetainsPinnedCAOnTruncatedFiles(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1PEM, ca1Key := newTestCAForOptions(t, "ca1")
	ca2PEM, ca2Key := newTestCAForOptions(t, "ca2")
	ca1Leaf := newTestLeafForOptions(t, ca1PEM, ca1Key, "ca1-server")
	ca2Leaf := newTestLeafForOptions(t, ca2PEM, ca2Key, "ca2-server")

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	configFile := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(caFile, ca1PEM, 0600); err != nil {
		t.Fatal(err)
	}
	configContent := fmt.Sprintf("url: \"localhost:8443\"\ntoken: \"test-token\"\ncaFile: %q\n", caFile)
	if err := os.WriteFile(configFile, []byte(configContent), 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	options, err := BuildGRPCOptionsFromFlagsWithContext(ctx, configFile)
	if err != nil {
		t.Fatal(err)
	}
	creds := options.Dialer.TransportCredentials.(*dynamicTLSCredentials)
	defer creds.provider.Close()

	// Truncate caFile to 0 bytes; pinned ca1 must be retained.
	if err := os.WriteFile(caFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if _, err := ca1Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   creds.provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("0-byte caFile wiped pinned ca1: %v", err)
	}

	// Truncate configFile to 0 bytes; pinned ca1 must still be retained.
	if err := os.WriteFile(configFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if _, err := ca1Leaf.Verify(x509.VerifyOptions{
		DNSName: "localhost",
		Roots:   creds.provider.Snapshot().RootCAs,
	}); err != nil {
		t.Fatalf("0-byte configFile wiped pinned ca1: %v", err)
	}

	// Restore configFile and write ca2PEM; ca2 must be adopted.
	if err := os.WriteFile(caFile, ca2PEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configFile, []byte(configContent), 0600); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 5*time.Second, func() bool {
		_, err := ca2Leaf.Verify(x509.VerifyOptions{
			DNSName: "localhost",
			Roots:   creds.provider.Snapshot().RootCAs,
		})
		return err == nil
	})
}

func TestGRPCDialerDialNewIndependentAndObservesRotatedServerCert(t *testing.T) {
	caPEM, caKey := newTestCAForOptions(t, "test-ca")
	server1CertPEM, server1KeyPEM := newTestSignedCertForOptions(t, caPEM, caKey, "server-1", true)
	server2CertPEM, server2KeyPEM := newTestSignedCertForOptions(t, caPEM, caKey, "server-2", true)
	clientCertPEM, clientKeyPEM := newTestSignedCertForOptions(t, caPEM, caKey, "client-1", false)

	server1Cert, err := tls.X509KeyPair(server1CertPEM, server1KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	server2Cert, err := tls.X509KeyPair(server2CertPEM, server2KeyPEM)
	if err != nil {
		t.Fatal(err)
	}

	var activeServerCert atomic.Pointer[tls.Certificate]
	activeServerCert.Store(&server1Cert)

	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(caPEM) {
		t.Fatal("failed to parse CA PEM")
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return activeServerCert.Load(), nil
		},
		ClientCAs:  clientCAs,
		ClientAuth: tls.RequireAndVerifyClientCert,
		MinVersion: tls.VersionTLS13,
	})))
	ceServer := &peerRecordingCEServer{}
	pbv1.RegisterCloudEventServiceServer(srv, ceServer)
	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	clientCertFile := filepath.Join(dir, "client.crt")
	clientKeyFile := filepath.Join(dir, "client.key")
	configFile := filepath.Join(dir, "config.yaml")

	if err := os.WriteFile(caFile, caPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientCertFile, clientCertPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientKeyFile, clientKeyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	configContent := fmt.Sprintf("url: %q\ncaFile: %q\nclientCertFile: %q\nclientKeyFile: %q\n",
		lis.Addr().String(), caFile, clientCertFile, clientKeyFile)
	if err := os.WriteFile(configFile, []byte(configContent), 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	options, err := BuildGRPCOptionsFromFlagsWithContext(ctx, configFile)
	if err != nil {
		t.Fatal(err)
	}
	defer options.Dialer.Close()

	publishPeerCN := func(conn *grpc.ClientConn) string {
		t.Helper()
		callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
		defer callCancel()
		var connPeer peer.Peer
		if _, err := pbv1.NewCloudEventServiceClient(conn).Publish(
			callCtx, &pbv1.PublishRequest{}, grpc.Peer(&connPeer),
		); err != nil {
			t.Fatalf("Publish() failed: %v", err)
		}
		tlsInfo, ok := connPeer.AuthInfo.(credentials.TLSInfo)
		if !ok || len(tlsInfo.State.PeerCertificates) == 0 {
			t.Fatalf("missing peer TLS certificates: %#v", connPeer.AuthInfo)
		}
		return tlsInfo.State.PeerCertificates[0].Subject.CommonName
	}

	cachedConn, err := options.Dialer.Dial()
	if err != nil {
		t.Fatalf("Dial() failed: %v", err)
	}
	if got := publishPeerCN(cachedConn); got != "server-1" {
		t.Fatalf("initial cached peer CN = %q, want %q", got, "server-1")
	}

	// Rotate the server serving certificate. The cached connection keeps its handshake-time
	// certificate, whereas DialNew must perform a fresh TLS handshake and observe server-2.
	activeServerCert.Store(&server2Cert)
	if got := publishPeerCN(cachedConn); got != "server-1" {
		t.Fatalf("reused cached peer CN = %q, want %q", got, "server-1")
	}

	freshConn, err := options.Dialer.DialNew()
	if err != nil {
		t.Fatalf("DialNew() failed: %v", err)
	}
	if freshConn == cachedConn {
		t.Fatal("DialNew() returned the cached ClientConn")
	}
	if got := publishPeerCN(freshConn); got != "server-2" {
		t.Fatalf("DialNew() peer CN = %q, want %q", got, "server-2")
	}

	// Closing the uncached connection must not affect the cached connection.
	if err := freshConn.Close(); err != nil {
		t.Fatalf("freshConn.Close() failed: %v", err)
	}
	if freshConn.GetState() != connectivity.Shutdown {
		t.Fatalf("freshConn state after Close = %s, want Shutdown", freshConn.GetState())
	}
	if cachedConn.GetState() == connectivity.Shutdown {
		t.Fatal("closing DialNew() connection shut down the cached connection")
	}
	if got := publishPeerCN(cachedConn); got != "server-1" {
		t.Fatalf("cached peer CN after freshConn.Close() = %q, want %q", got, "server-1")
	}
	sameCached, err := options.Dialer.Dial()
	if err != nil {
		t.Fatalf("second Dial() failed: %v", err)
	}
	if sameCached != cachedConn {
		t.Fatal("DialNew() replaced the dialer's cached connection")
	}

	// Closing the dialer must close only the cached connection, not an active DialNew() connection.
	freshConn2, err := options.Dialer.DialNew()
	if err != nil {
		t.Fatalf("second DialNew() failed: %v", err)
	}
	defer freshConn2.Close()
	if got := publishPeerCN(freshConn2); got != "server-2" {
		t.Fatalf("second DialNew() peer CN = %q, want %q", got, "server-2")
	}
	if err := options.Dialer.Close(); err != nil {
		t.Fatalf("Dialer.Close() failed: %v", err)
	}
	if cachedConn.GetState() != connectivity.Shutdown {
		t.Fatalf("cachedConn state after Dialer.Close() = %s, want Shutdown", cachedConn.GetState())
	}
	if freshConn2.GetState() == connectivity.Shutdown {
		t.Fatal("Dialer.Close() shut down an uncached DialNew() connection")
	}
	if got := publishPeerCN(freshConn2); got != "server-2" {
		t.Fatalf("freshConn2 peer CN after Dialer.Close() = %q, want %q", got, "server-2")
	}
}

func TestGRPCDialerDialNewInsecureAndExtraDialOpts(t *testing.T) {
	dialer := &GRPCDialer{
		URL: "localhost:0",
		ExtraDialOpts: []grpc.DialOption{
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff: backoff.Config{
					BaseDelay:  time.Second,
					Multiplier: 1.6,
					Jitter:     0.2,
					MaxDelay:   5 * time.Second,
				},
				MinConnectTimeout: 5 * time.Second,
			}),
		},
	}

	conn1, err := dialer.DialNew()
	if err != nil {
		t.Fatalf("first DialNew() failed: %v", err)
	}
	defer conn1.Close()

	conn2, err := dialer.DialNew()
	if err != nil {
		t.Fatalf("second DialNew() failed: %v", err)
	}
	defer conn2.Close()

	if conn1 == conn2 {
		t.Fatal("DialNew() returned the same ClientConn across calls")
	}

	if err := dialer.Close(); err != nil {
		t.Fatalf("dialer.Close() failed: %v", err)
	}
	if conn1.GetState() == connectivity.Shutdown || conn2.GetState() == connectivity.Shutdown {
		t.Fatal("dialer.Close() shut down an uncached DialNew() connection")
	}
}

func TestBuildGRPCOptionsFromFlagsWithContextRejectsEmptyCAFileOnStartup(t *testing.T) {
	caPEM, caKey := newTestCAForOptions(t, "test-ca")
	clientCertPEM, clientKeyPEM := newTestSignedCertForOptions(t, caPEM, caKey, "client-1", false)

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	clientCertFile := filepath.Join(dir, "client.crt")
	clientKeyFile := filepath.Join(dir, "client.key")
	configFile := filepath.Join(dir, "config.yaml")

	if err := os.WriteFile(caFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientCertFile, clientCertPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientKeyFile, clientKeyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	configContent := fmt.Sprintf("url: \"localhost:8443\"\ncaFile: %q\nclientCertFile: %q\nclientKeyFile: %q\n",
		caFile, clientCertFile, clientKeyFile)
	if err := os.WriteFile(configFile, []byte(configContent), 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, err := BuildGRPCOptionsFromFlagsWithContext(ctx, configFile)
	wantErr := fmt.Sprintf("authority certificate file %s is empty", caFile)
	if err == nil || err.Error() != wantErr {
		t.Fatalf("BuildGRPCOptionsFromFlagsWithContext() err = %v, want %q", err, wantErr)
	}
}

func TestGRPCDialerDialNewSucceedsDuringTransientEmptyCAFile(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = time.Hour
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	caPEM, caKey := newTestCAForOptions(t, "test-ca")
	serverCertPEM, serverKeyPEM := newTestSignedCertForOptions(t, caPEM, caKey, "localhost", true)
	clientCertPEM, clientKeyPEM := newTestSignedCertForOptions(t, caPEM, caKey, "client-1", false)

	serverCert, err := tls.X509KeyPair(serverCertPEM, serverKeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(caPEM) {
		t.Fatal("failed to parse CA PEM")
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    clientCAs,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	})))
	ceServer := &peerRecordingCEServer{}
	pbv1.RegisterCloudEventServiceServer(srv, ceServer)
	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	clientCertFile := filepath.Join(dir, "client.crt")
	clientKeyFile := filepath.Join(dir, "client.key")
	configFile := filepath.Join(dir, "config.yaml")

	if err := os.WriteFile(caFile, caPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientCertFile, clientCertPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientKeyFile, clientKeyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	configContent := fmt.Sprintf("url: %q\ncaFile: %q\nclientCertFile: %q\nclientKeyFile: %q\n",
		lis.Addr().String(), caFile, clientCertFile, clientKeyFile)
	if err := os.WriteFile(configFile, []byte(configContent), 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	options, err := BuildGRPCOptionsFromFlagsWithContext(ctx, configFile)
	if err != nil {
		t.Fatal(err)
	}
	creds := options.Dialer.TransportCredentials.(*dynamicTLSCredentials)
	defer creds.provider.Close()
	defer options.Dialer.Close()

	// Truncate caFile to 0 bytes and wait past the 1s Snapshot lazy-refresh throttle so
	// DialNew triggers Snapshot()->refreshIfDue()->forceReload() immediately before TLS handshake.
	if err := os.WriteFile(caFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)

	conn, err := options.Dialer.DialNew()
	if err != nil {
		t.Fatalf("DialNew() failed: %v", err)
	}
	defer conn.Close()

	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()
	if _, err := pbv1.NewCloudEventServiceClient(conn).Publish(callCtx, &pbv1.PublishRequest{}); err != nil {
		t.Fatalf("Publish() over DialNew() mTLS conn failed during transient empty caFile: %v", err)
	}
	if got, _ := ceServer.lastPeerCN.Load().(string); got != "client-1" {
		t.Fatalf("server observed peer CN = %q, want %q", got, "client-1")
	}
}

func newTestCAForOptions(t *testing.T, name string) ([]byte, *ecdsa.PrivateKey) {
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

func newTestSignedCertForOptions(t *testing.T, caPEM []byte, caKey *ecdsa.PrivateKey, cn string, isServer bool) ([]byte, []byte) {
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
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	if isServer {
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		template.DNSNames = []string{"localhost"}
		template.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	} else {
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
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

func newTestLeafForOptions(t *testing.T, caPEM []byte, caKey *ecdsa.PrivateKey, cn string) *x509.Certificate {
	t.Helper()

	certPEM, _ := newTestSignedCertForOptions(t, caPEM, caKey, cn, true)
	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatal("failed to decode leaf certificate")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return leaf
}

func waitForCondition(t *testing.T, timeout time.Duration, condition func() bool) {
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
