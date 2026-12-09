package authz_test

import (
	"context"
	"testing"

	"open-cluster-management.io/sdk-go/pkg/server/grpc/authn"
	"open-cluster-management.io/sdk-go/pkg/server/grpc/authz"
	pbv1 "open-cluster-management.io/sdk-go/pkg/server/grpc/protobuf/v1"
)

func TestCABundleAuthorizer(t *testing.T) {
	tests := []struct {
		name     string
		req      any
		ctx      context.Context
		decision authz.Decision
		wantErr  bool
	}{
		{
			name:     "non-CABundle request has no opinion",
			req:      &struct{}{},
			ctx:      context.Background(),
			decision: authz.DecisionNoOpinion,
		},
		{
			name:     "CABundle request without identity is denied",
			req:      &pbv1.GetCABundleRequest{},
			ctx:      context.Background(),
			decision: authz.DecisionDeny,
			wantErr:  true,
		},
		{
			name:     "typed nil CABundle request without identity is denied",
			req:      (*pbv1.GetCABundleRequest)(nil),
			ctx:      context.Background(),
			decision: authz.DecisionDeny,
			wantErr:  true,
		},
		{
			name: "CABundle request with user is allowed",
			req:  &pbv1.GetCABundleRequest{},
			ctx: context.WithValue(
				context.Background(),
				authn.ContextUserKey,
				"test-user",
			),
			decision: authz.DecisionAllow,
		},
		{
			name: "CABundle request with groups is allowed",
			req:  &pbv1.GetCABundleRequest{},
			ctx: context.WithValue(
				context.Background(),
				authn.ContextGroupsKey,
				[]string{"test-group"},
			),
			decision: authz.DecisionAllow,
		},
	}

	authorizer := authz.NewCABundleAuthorizer()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			decision, _, err := authorizer.AuthorizeRequest(tt.ctx, tt.req)
			if (err != nil) != tt.wantErr {
				t.Fatalf("AuthorizeRequest() error = %v, wantErr %v", err, tt.wantErr)
			}
			if decision != tt.decision {
				t.Fatalf("AuthorizeRequest() decision = %v, want %v", decision, tt.decision)
			}
		})
	}
}
