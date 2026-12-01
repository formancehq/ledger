package grpc

import (
	"fmt"

	ggrpc "google.golang.org/grpc"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// StreamAuthHandler owns the authorization of one streaming RPC. It receives
// the peer context established by the common interceptor and may replace the
// stream context. Cleanup runs after the RPC handler returns.
type StreamAuthHandler struct {
	FullMethod string
	Authorize  func(ggrpc.ServerStream, internalauth.AuthConfig, bool, *commonpb.MethodAuthPolicy) (ggrpc.ServerStream, func(), error)
}

type streamAuthRegistry struct {
	handlers map[string]StreamAuthHandler
}

func newStreamAuthRegistry(handlers ...StreamAuthHandler) (*streamAuthRegistry, error) {
	registry := &streamAuthRegistry{handlers: make(map[string]StreamAuthHandler, len(handlers))}
	for _, handler := range handlers {
		if err := registry.register(handler); err != nil {
			return nil, err
		}
	}

	return registry, nil
}

func defaultStreamAuthRegistry() *streamAuthRegistry {
	registry, err := newStreamAuthRegistry(newSubscribeLogsStreamAuthHandler())
	if err != nil {
		panic(err) // Fixed in-package registration is an invariant.
	}

	return registry
}

func (registry *streamAuthRegistry) register(handler StreamAuthHandler) error {
	if handler.FullMethod == "" || handler.Authorize == nil {
		return fmt.Errorf("invalid streaming authentication handler for %q", handler.FullMethod)
	}
	if _, err := commonpb.RPCAuthPolicyForMethod(handler.FullMethod); err != nil {
		return fmt.Errorf("streaming authentication handler for %q: %w", handler.FullMethod, err)
	}
	if _, exists := registry.handlers[handler.FullMethod]; exists {
		return fmt.Errorf("duplicate streaming authentication handler for %q", handler.FullMethod)
	}
	registry.handlers[handler.FullMethod] = handler

	return nil
}

func (registry *streamAuthRegistry) handler(fullMethod string) (StreamAuthHandler, bool) {
	if registry == nil {
		return StreamAuthHandler{}, false
	}
	handler, ok := registry.handlers[fullMethod]

	return handler, ok
}
