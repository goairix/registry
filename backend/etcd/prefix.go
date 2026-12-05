package etcd

import (
	"fmt"
	"path"
	"strings"

	"github.com/goairix/registry"
)

func prefix(scope registry.Scope) (string, error) {
	namespace := scope.Namespace
	switch scope.Protocol {
	case registry.HTTP:
		if namespace == "" {
			namespace = "services"
		}
	case registry.GRPC:
		if namespace == "" {
			namespace = "grpc"
		}
	default:
		return "", fmt.Errorf("unsupported registry protocol %q", scope.Protocol)
	}
	for _, part := range strings.Split(namespace, "/") {
		if part == "." || part == ".." {
			return "", fmt.Errorf("invalid namespace %q", namespace)
		}
	}
	dir := path.Clean("/" + namespace)
	if dir == "/" {
		return "", fmt.Errorf("empty registry namespace %q", namespace)
	}
	return dir + "/", nil
}

func validSegment(s string) bool {
	return strings.TrimSpace(s) != "" && !strings.Contains(s, "/") && s != "." && s != ".."
}

// ValidatePrefixes checks the effective HTTP and gRPC namespaces on a single etcd cluster.
func ValidatePrefixes(httpPrefix, grpcPrefix string) error {
	h, err := prefix(registry.Scope{Namespace: httpPrefix, Protocol: registry.HTTP})
	if err != nil {
		return err
	}
	g, err := prefix(registry.Scope{Namespace: grpcPrefix, Protocol: registry.GRPC})
	if err != nil {
		return err
	}
	if strings.HasPrefix(h, g) || strings.HasPrefix(g, h) {
		return fmt.Errorf("HTTP namespace %q overlaps gRPC namespace %q", h, g)
	}
	return nil
}
