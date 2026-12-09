package grpc

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pbv1 "open-cluster-management.io/sdk-go/pkg/server/grpc/protobuf/v1"
)

func TestCABundleServiceReturnsUnavailableForEmptySnapshot(t *testing.T) {
	service := &cabundleService{watcher: &CABundleWatcher{}}

	_, err := service.GetCABundle(context.Background(), &pbv1.GetCABundleRequest{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("GetCABundle() status = %v, want %v", status.Code(err), codes.Unavailable)
	}
}
