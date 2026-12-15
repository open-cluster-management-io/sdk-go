package grpc

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	sar "open-cluster-management.io/sdk-go/pkg/cloudevents/server/grpc/authz/kube"
	"open-cluster-management.io/sdk-go/pkg/server/grpc/authn"
	"open-cluster-management.io/sdk-go/pkg/server/grpc/authz"
	pbv1 "open-cluster-management.io/sdk-go/pkg/server/grpc/protobuf/v1"
)

func TestCABundleServiceDeniesUnauthenticatedRequestWithoutAuthenticators(t *testing.T) {
	ca := newTestCA(t, "server-ca")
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
	opt.ClientCAFile = ""
	opt.ServerCABundleFile = caPath
	opt.ServerBindPort = fmt.Sprintf("%d", port)
	opt.CertWatchInterval = 31 * time.Second

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	startCABundleTestServer(t, opt, func(server *GRPCServer) *GRPCServer {
		return server.
			WithCABundleService().
			WithUnaryAuthorizer(authz.NewCABundleAuthorizer())
	})
	client := pbv1.NewCABundleServiceClient(dialCABundleService(t, addr, tls.Certificate{}))

	err := waitForCABundleStatusCode(t, client, codes.PermissionDenied)
	if !strings.Contains(err.Error(), "unauthenticated request for CA bundle") {
		t.Fatalf("GetCABundle() error = %q, want descriptive unauthenticated reason", err.Error())
	}
}

func TestCABundleServiceAllowsTokenWithEitherAuthorizerOrder(t *testing.T) {
	for _, cabundleFirst := range []bool{true, false} {
		name := "SAR first"
		if cabundleFirst {
			name = "CABundleAuthorizer first"
		}
		t.Run(name, func(t *testing.T) {
			ca := newTestCA(t, "server-ca")
			dir := t.TempDir()
			certPath, keyPath := writeCABundleTestServingCert(t, dir)
			caPath := filepath.Join(dir, "ca.pem")
			if err := os.WriteFile(caPath, ca.pem, 0600); err != nil {
				t.Fatal(err)
			}

			kubeClient := fake.NewSimpleClientset()
			kubeClient.PrependReactor(
				"create",
				"tokenreviews",
				func(action clienttesting.Action) (bool, runtime.Object, error) {
					return true, &authenticationv1.TokenReview{
						Status: authenticationv1.TokenReviewStatus{
							Authenticated: true,
							User: authenticationv1.UserInfo{
								Username: "test-user",
							},
						},
					}, nil
				},
			)

			port := reserveLocalPort(t)
			opt := NewGRPCServerOptions()
			opt.TLSCertFile = certPath
			opt.TLSKeyFile = keyPath
			opt.ClientCAFile = ""
			opt.ServerCABundleFile = caPath
			opt.ServerBindPort = fmt.Sprintf("%d", port)
			opt.CertWatchInterval = 31 * time.Second

			cabundleAuthorizer := authz.NewCABundleAuthorizer()
			sarAuthorizer := sar.NewSARAuthorizer(kubeClient)
			var authorizers []authz.UnaryAuthorizer
			if cabundleFirst {
				authorizers = []authz.UnaryAuthorizer{cabundleAuthorizer, sarAuthorizer}
			} else {
				authorizers = []authz.UnaryAuthorizer{sarAuthorizer, cabundleAuthorizer}
			}

			addr := fmt.Sprintf("127.0.0.1:%d", port)
			startCABundleTestServer(t, opt, func(server *GRPCServer) *GRPCServer {
				server = server.
					WithCABundleService().
					WithAuthenticator(authn.NewTokenAuthenticator(kubeClient))
				for _, authorizer := range authorizers {
					server = server.WithUnaryAuthorizer(authorizer)
				}
				return server
			})
			client := pbv1.NewCABundleServiceClient(dialCABundleService(t, addr, tls.Certificate{}))
			ctx := metadata.AppendToOutgoingContext(
				context.Background(),
				"authorization",
				"Bearer test-token",
			)

			response := getCABundleEventually(t, client, ctx, &pbv1.GetCABundleRequest{})
			if response.GetHash() == "" || len(response.GetCaBundle()) == 0 {
				t.Fatal("GetCABundle() did not return the authenticated bundle")
			}
		})
	}
}

func waitForCABundleStatusCode(
	t *testing.T,
	client pbv1.CABundleServiceClient,
	want codes.Code,
) error {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, err := client.GetCABundle(context.Background(), &pbv1.GetCABundleRequest{})
		if status.Code(err) == want {
			return err
		}
		if time.Now().After(deadline) {
			t.Fatalf("GetCABundle() status = %v, want %v", status.Code(err), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
