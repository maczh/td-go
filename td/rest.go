package td

import (
	"github.com/maczh/td-go/v3/rest"
)

// RESTClient creates a CGO-free TDengine REST SQL client. The endpoint should
// be the adapter base URL, for example http://127.0.0.1:6041.
func RESTClient(endpoint, user, password string) *rest.Client {
	return &rest.Client{BaseURL: endpoint, User: user, Password: password}
}
