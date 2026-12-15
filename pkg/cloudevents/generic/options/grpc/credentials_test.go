package grpc

import (
	"context"
	"net"
	"testing"

	certutil "k8s.io/client-go/util/cert"

	"open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/cert"
)

func TestDynamicTLSCredentialsCloneAndOverrideServerName(t *testing.T) {
	caPEM, _, err := certutil.GenerateSelfSignedCertKey("localhost", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, cert.CertConfig{CAData: caPEM}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	credentials := newDynamicTLSCredentials(provider)
	if err := credentials.OverrideServerName("server.example"); err != nil {
		t.Fatal(err)
	}

	clone, ok := credentials.Clone().(*dynamicTLSCredentials)
	if !ok {
		t.Fatalf("Clone() returned %T", credentials.Clone())
	}
	if clone.provider != provider {
		t.Fatal("Clone() did not share the DynamicTLSConfig provider")
	}
	if got := clone.Info().ServerName; got != "server.example" {
		t.Fatalf("Info() server name = %q, want %q", got, "server.example")
	}
}

func TestDynamicTLSCredentialsRejectsServerHandshake(t *testing.T) {
	caPEM, _, err := certutil.GenerateSelfSignedCertKey("localhost", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	provider, err := cert.NewDynamicTLSConfig(ctx, cert.CertConfig{CAData: caPEM}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()

	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	if _, _, err := newDynamicTLSCredentials(provider).ServerHandshake(server); err == nil {
		t.Fatal("ServerHandshake() unexpectedly succeeded")
	}
}
