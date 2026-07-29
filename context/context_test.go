package context

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"
)

func TestInjectExtractRoundTrip(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(context.Context) context.Context
		checkNs string
		checkRK string
		checkOK string
	}{
		{
			name: "WithObjectKey sets routeKey and objectKey same",
			setup: func(ctx context.Context) context.Context {
				return WithObjectKey(ctx, "user-123")
			},
			checkNs: "",
			checkRK: "user-123",
			checkOK: "user-123",
		},
		{
			name: "WithNsAndObjectKey sets namespace and objectKey",
			setup: func(ctx context.Context) context.Context {
				return WithNsAndObjectKey(ctx, "game", "user-123")
			},
			checkNs: "game",
			checkRK: "user-123",
			checkOK: "user-123",
		},
		{
			name: "WithRouteAndObjectKey sets different keys",
			setup: func(ctx context.Context) context.Context {
				return WithRouteAndObjectKey(ctx, "route-1", "user-123")
			},
			checkNs: "",
			checkRK: "route-1",
			checkOK: "user-123",
		},
		{
			name: "WithNsRouteAndObjectKey sets all fields",
			setup: func(ctx context.Context) context.Context {
				return WithNsRouteAndObjectKey(ctx, "game", "route-1", "user-123")
			},
			checkNs: "game",
			checkRK: "route-1",
			checkOK: "user-123",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := tt.setup(context.Background())

			// Test direct extraction
			if ns := GetNamespace(ctx); ns != tt.checkNs {
				t.Errorf("GetNamespace() = %q, want %q", ns, tt.checkNs)
			}
			if rk := GetRouteKey(ctx); rk != tt.checkRK {
				t.Errorf("GetRouteKey() = %q, want %q", rk, tt.checkRK)
			}
			if ok := GetObjectKey(ctx); ok != tt.checkOK {
				t.Errorf("GetObjectKey() = %q, want %q", ok, tt.checkOK)
			}

			// Test combined extraction
			rk, ok := GetRouteAndObjectKey(ctx)
			if rk != tt.checkRK || ok != tt.checkOK {
				t.Errorf("GetRouteAndObjectKey() = (%q, %q), want (%q, %q)", rk, ok, tt.checkRK, tt.checkOK)
			}
		})
	}
}

func TestMetadataInjectExtract(t *testing.T) {
	// Create context with values
	ctx := context.Background()
	ctx = WithNsRouteAndObjectKey(ctx, "game", "route-1", "user-123")

	// Inject to metadata
	ctx = InjectToMetadata(ctx)

	// Verify outgoing metadata
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		t.Fatal("expected outgoing metadata")
	}

	if v := md.Get(MDKeyNamespace); len(v) == 0 || v[0] != "game" {
		t.Errorf("namespace in metadata = %v, want [game]", v)
	}
	if v := md.Get(MDKeyRouteKey); len(v) == 0 || v[0] != "route-1" {
		t.Errorf("routeKey in metadata = %v, want [route-1]", v)
	}
	if v := md.Get(MDKeyObjectKey); len(v) == 0 || v[0] != "user-123" {
		t.Errorf("objectKey in metadata = %v, want [user-123]", v)
	}
}

func TestExtractFromMetadata(t *testing.T) {
	// Create incoming metadata (simulating server side)
	md := metadata.Pairs(
		MDKeyNamespace, "game",
		MDKeyRouteKey, "route-1",
		MDKeyObjectKey, "user-123",
	)
	ctx := metadata.NewIncomingContext(context.Background(), md)

	// Extract from metadata
	ctx = ExtractFromMetadata(ctx)

	// Verify values in context
	if ns := GetNamespace(ctx); ns != "game" {
		t.Errorf("GetNamespace() = %q, want %q", ns, "game")
	}
	if rk := GetRouteKey(ctx); rk != "route-1" {
		t.Errorf("GetRouteKey() = %q, want %q", rk, "route-1")
	}
	if ok := GetObjectKey(ctx); ok != "user-123" {
		t.Errorf("GetObjectKey() = %q, want %q", ok, "user-123")
	}
}

func TestExtractFromMetadata_EmptyContext(t *testing.T) {
	ctx := context.Background()
	ctx = ExtractFromMetadata(ctx)

	// Should return empty values, not panic
	if ns := GetNamespace(ctx); ns != "" {
		t.Errorf("GetNamespace() = %q, want empty", ns)
	}
	if rk := GetRouteKey(ctx); rk != "" {
		t.Errorf("GetRouteKey() = %q, want empty", rk)
	}
}

func TestGetRouteAndObjectKeyFromMetadata(t *testing.T) {
	// Test with only routeKey
	md := metadata.Pairs(MDKeyRouteKey, "route-1")
	ctx := metadata.NewIncomingContext(context.Background(), md)

	rk, ok := GetRouteAndObjectKeyFromMetadata(ctx)
	if rk != "route-1" || ok != "route-1" {
		t.Errorf("GetRouteAndObjectKeyFromMetadata() = (%q, %q), want (%q, %q)", rk, ok, "route-1", "route-1")
	}

	// Test with both
	md = metadata.Pairs(MDKeyRouteKey, "route-1", MDKeyObjectKey, "user-123")
	ctx = metadata.NewIncomingContext(context.Background(), md)

	rk, ok = GetRouteAndObjectKeyFromMetadata(ctx)
	if rk != "route-1" || ok != "user-123" {
		t.Errorf("GetRouteAndObjectKeyFromMetadata() = (%q, %q), want (%q, %q)", rk, ok, "route-1", "user-123")
	}
}

func TestWithHostID(t *testing.T) {
	ctx := WithHostID(context.Background(), "server-1")
	if h := GetHostID(ctx); h != "server-1" {
		t.Errorf("GetHostID() = %q, want %q", h, "server-1")
	}
}

func TestWithRetry(t *testing.T) {
	ctx := context.Background()
	if IsRetry(ctx) {
		t.Errorf("IsRetry() = true for fresh context")
	}

	ctx = WithRetry(ctx)
	if !IsRetry(ctx) {
		t.Errorf("IsRetry() = false after WithRetry()")
	}
}

func TestAttachObject(t *testing.T) {
	obj := &struct{ name string }{name: "test"}
	ctx := AttachObject(context.Background(), obj)

	got := GetObject(ctx)
	if got != obj {
		t.Errorf("GetObject() = %v, want %v", got, obj)
	}
}
