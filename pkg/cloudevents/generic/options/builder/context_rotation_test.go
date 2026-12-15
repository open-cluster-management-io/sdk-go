package builder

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
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"

	"open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/cert"
	grpcoptions "open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/grpc"
	clienttesting "open-cluster-management.io/sdk-go/pkg/testing"
)

type rotationTestCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func TestConfigLoaderLoadConfigWithContextReloadsRotatedRootCA(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1 := newRotationTestCA(t, "ca1")
	ca2 := newRotationTestCA(t, "ca2")
	servingCertificate1 := ca1.newServerCertificate(t, "server.example")
	servingCertificate2 := ca2.newServerCertificate(t, "server.example")

	var currentServingCertificate atomic.Pointer[tls.Certificate]
	currentServingCertificate.Store(&servingCertificate1)
	serverTLSConfig := &tls.Config{
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return currentServingCertificate.Load(), nil
		},
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLSConfig)))
	defer server.Stop()
	go func() {
		_ = server.Serve(listener)
	}()

	configFile, err := clienttesting.WriteToTempFile(
		"grpc-context-rotation-test-",
		rotationConfig(listener.Addr().String(), ca1.pem),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(configFile.Name())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, loadedConfig, err := NewConfigLoader("grpc", configFile.Name()).LoadConfigWithContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	options, ok := loadedConfig.(*grpcoptions.GRPCOptions)
	if !ok {
		t.Fatalf("LoadConfigWithContext() returned %T, want *grpc.GRPCOptions", loadedConfig)
	}
	if options.Dialer.TransportCredentials == nil {
		t.Fatal("TransportCredentials is nil")
	}
	if err := options.Dialer.TransportCredentials.OverrideServerName("server.example"); err != nil {
		t.Fatal(err)
	}

	conn, err := options.Dialer.Dial()
	if err != nil {
		t.Fatal(err)
	}
	waitForGRPCConnectionState(t, conn, connectivity.Ready)

	if err := os.WriteFile(
		configFile.Name(),
		rotationConfig(listener.Addr().String(), []byte("not a certificate")),
		0o600,
	); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if state := conn.GetState(); state != connectivity.Ready {
		t.Fatalf("CA-only update changed healthy connection state to %s", state)
	}

	if err := options.Dialer.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)
	reconnected, err := options.Dialer.Dial()
	if err != nil {
		t.Fatal(err)
	}
	waitForGRPCConnectionState(t, reconnected, connectivity.Ready)

	currentServingCertificate.Store(&servingCertificate2)
	if err := os.WriteFile(
		configFile.Name(),
		rotationConfig(listener.Addr().String(), ca2.pem),
		0o600,
	); err != nil {
		t.Fatal(err)
	}
	if err := options.Dialer.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)

	options.Dialer.TransportCredentials = options.Dialer.TransportCredentials.Clone()
	rotatedConnection, err := options.Dialer.Dial()
	if err != nil {
		t.Fatal(err)
	}
	waitForGRPCConnectionState(t, rotatedConnection, connectivity.Ready)
}

func TestConfigLoaderLoadConfigWithContextReconnectsAfterClientCertificateRotation(t *testing.T) {
	originalRefreshDuration := cert.CertCallbackRefreshDuration
	cert.CertCallbackRefreshDuration = 20 * time.Millisecond
	defer func() {
		cert.CertCallbackRefreshDuration = originalRefreshDuration
	}()

	ca1 := newRotationTestCA(t, "ca1")
	ca2 := newRotationTestCA(t, "ca2")
	servingCertificate1 := ca1.newServerCertificate(t, "server.example")
	servingCertificate2 := ca2.newServerCertificate(t, "server.example")
	clientCertificate1PEM, clientKey1PEM := ca1.newClientCertificate(t, "client1")
	clientCertificate2PEM, clientKey2PEM := ca2.newClientCertificate(t, "client2")

	var currentServingCertificate atomic.Pointer[tls.Certificate]
	currentServingCertificate.Store(&servingCertificate1)
	clientCAs, err := x509.SystemCertPool()
	if err != nil {
		t.Fatal(err)
	}
	if ok := clientCAs.AppendCertsFromPEM(ca1.pem); !ok {
		t.Fatal("failed to add ca1 to server client CA pool")
	}
	if ok := clientCAs.AppendCertsFromPEM(ca2.pem); !ok {
		t.Fatal("failed to add ca2 to server client CA pool")
	}
	serverTLSConfig := &tls.Config{
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  clientCAs,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return currentServingCertificate.Load(), nil
		},
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLSConfig)))
	defer server.Stop()
	go func() {
		_ = server.Serve(listener)
	}()

	configFile, err := clienttesting.WriteToTempFile(
		"grpc-context-mtls-rotation-test-",
		mTLSRotationConfig(listener.Addr().String(), ca1.pem, clientCertificate1PEM, clientKey1PEM),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(configFile.Name())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, loadedConfig, err := NewConfigLoader("grpc", configFile.Name()).LoadConfigWithContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	options, ok := loadedConfig.(*grpcoptions.GRPCOptions)
	if !ok {
		t.Fatalf("LoadConfigWithContext() returned %T, want *grpc.GRPCOptions", loadedConfig)
	}
	if err := options.Dialer.TransportCredentials.OverrideServerName("server.example"); err != nil {
		t.Fatal(err)
	}

	conn, err := options.Dialer.Dial()
	if err != nil {
		t.Fatal(err)
	}
	waitForGRPCConnectionState(t, conn, connectivity.Ready)

	currentServingCertificate.Store(&servingCertificate2)
	if err := os.WriteFile(
		configFile.Name(),
		mTLSRotationConfig(listener.Addr().String(), ca2.pem, clientCertificate2PEM, clientKey2PEM),
		0o600,
	); err != nil {
		t.Fatal(err)
	}

	waitForGRPCConnectionState(t, conn, connectivity.Shutdown)
	reconnected, err := options.Dialer.Dial()
	if err != nil {
		t.Fatal(err)
	}
	waitForGRPCConnectionState(t, reconnected, connectivity.Ready)
}

func newRotationTestCA(t *testing.T, commonName string) rotationTestCA {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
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
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return rotationTestCA{
		cert: parsed,
		key:  key,
		pem:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func (ca rotationTestCA) newServerCertificate(t *testing.T, serverName string) tls.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: serverName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{serverName},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return certificate
}

func (ca rotationTestCA) newClientCertificate(t *testing.T, commonName string) ([]byte, []byte) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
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
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func rotationConfig(address string, caPEM []byte) []byte {
	return []byte(fmt.Sprintf(
		"url: %s\ntoken: test\ncaData: %s\n",
		address,
		base64.StdEncoding.EncodeToString(caPEM),
	))
}

func mTLSRotationConfig(address string, caPEM, clientCertificatePEM, clientKeyPEM []byte) []byte {
	return []byte(fmt.Sprintf(
		"url: %s\ncaData: %s\nclientCertData: %s\nclientKeyData: %s\n",
		address,
		base64.StdEncoding.EncodeToString(caPEM),
		base64.StdEncoding.EncodeToString(clientCertificatePEM),
		base64.StdEncoding.EncodeToString(clientKeyPEM),
	))
}

func waitForGRPCConnectionState(t *testing.T, conn *grpc.ClientConn, want connectivity.State) {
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
