package etcd

import (
	"fmt"
	"path"
	"strings"

	"github.com/goairix/registry"
)

// Wire prefixes are opaque etcd bytes. Retain the legacy HTTP SDK's trailing-slash
// rule and the RPC namespace's single leading and trailing separators.
func prefix(scope registry.Scope) (string, error) {
	ns := scope.Namespace
	switch scope.Protocol {
	case registry.HTTP:
		if ns == "" {
			return "/services/", nil
		}
		if strings.HasSuffix(ns, "/") {
			return ns, nil
		}
		return ns + "/", nil
	case registry.GRPC:
		ns = strings.Trim(ns, "/")
		if ns == "" {
			ns = "grpc"
		}
		return "/" + ns + "/", nil
	default:
		return "", fmt.Errorf("unsupported registry protocol %q", scope.Protocol)
	}
}

func validSegment(s string) bool {
	return strings.TrimSpace(s) != "" && !strings.Contains(s, "/") && s != "." && s != ".."
}

// ValidatePrefixes checks the effective HTTP and gRPC namespaces on a single etcd cluster.
func ValidatePrefixes(httpPrefix, grpcPrefix string) error {
	h, _ := prefix(registry.Scope{Namespace: httpPrefix, Protocol: registry.HTTP})
	g, _ := prefix(registry.Scope{Namespace: grpcPrefix, Protocol: registry.GRPC})
	// A deployment may contain mixed versions that normalize configured directories.
	for _, ns := range []string{h, g} {
		for _, segment := range strings.Split(ns, "/") {
			if segment == "." || segment == ".." {
				return fmt.Errorf("invalid namespace %q", ns)
			}
		}
	}
	h = path.Clean("/" + h)
	g = path.Clean("/" + g)
	if h == "/" || h == g || strings.HasPrefix(h, g+"/") || strings.HasPrefix(g, h+"/") {
		return fmt.Errorf("HTTP namespace %q overlaps gRPC namespace %q", h, g)
	}
	return nil
}
