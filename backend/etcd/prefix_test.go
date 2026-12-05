package etcd

import "testing"

func TestValidatePrefixes(t *testing.T) {
	for _, tc := range []struct {
		http, grpc string
		conflict   bool
	}{
		{"", "", false}, {"services", "/services/", true}, {"/services/", "/services/grpc/", true},
		{"/services/http", "/services", true}, {"/services", "/services-v2", false}, {"/", "grpc", true},
		{"//services//api/", "services/api", true}, {"", "services/blue", true}, {"grpc", "", true}, {"http", "////", false}, {"/grpc/files", "////", true},
	} {
		if got := ValidatePrefixes(tc.http, tc.grpc); (got != nil) != tc.conflict {
			t.Errorf("%q %q: %v", tc.http, tc.grpc, got)
		}
	}
}
