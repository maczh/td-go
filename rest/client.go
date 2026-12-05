// Package rest implements TDengine's HTTP REST SQL endpoint.
package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

const maxResponseBytes = 64 << 20
const maxSQLBytes = 16 << 20

// Client calls /rest/sql on a TDengine 2.x-compatible adapter.
type Client struct {
	BaseURL  string
	User     string
	Password string
	HTTP     *http.Client
}

// Response is the common REST SQL envelope. Data keeps server JSON values
// untouched so callers can apply TDengine type conversion themselves.
type Response struct {
	Code       int     `json:"code"`
	Desc       string  `json:"desc"`
	ColumnMeta [][]any `json:"column_meta"`
	Data       [][]any `json:"data"`
	Rows       int     `json:"rows"`
}

// Query executes SQL through TDengine's REST endpoint.
func (c *Client) Query(ctx context.Context, sql string) (Response, error) {
	if strings.TrimSpace(sql) == "" {
		return Response{}, fmt.Errorf("rest: empty SQL")
	}
	if len(sql) > maxSQLBytes {
		return Response{}, fmt.Errorf("rest: SQL exceeds %d bytes", maxSQLBytes)
	}
	base := strings.TrimRight(c.BaseURL, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/rest/sql", bytes.NewBufferString(sql))
	if err != nil {
		return Response{}, fmt.Errorf("rest: request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain")
	req.SetBasicAuth(c.User, c.Password)
	h := c.HTTP
	if h == nil {
		h = http.DefaultClient
	}
	res, err := h.Do(req)
	if err != nil {
		return Response{}, fmt.Errorf("rest: request: %w", err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
	if err != nil {
		return Response{}, fmt.Errorf("rest: read response: %w", err)
	}
	if len(body) > maxResponseBytes {
		return Response{}, fmt.Errorf("rest: response exceeds %d bytes", maxResponseBytes)
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return Response{}, fmt.Errorf("rest: HTTP %s: %s", res.Status, strings.TrimSpace(string(body)))
	}
	var out Response
	if err := json.Unmarshal(body, &out); err != nil {
		return Response{}, fmt.Errorf("rest: decode response: %w", err)
	}
	if out.Code != 0 {
		return out, fmt.Errorf("rest: TDengine code %d: %s", out.Code, out.Desc)
	}
	return out, nil
}

// Exec executes a non-row SQL statement and returns the server-reported row count.
func (c *Client) Exec(ctx context.Context, sql string) (int64, error) {
	r, err := c.Query(ctx, sql)
	if err != nil {
		return 0, err
	}
	return int64(r.Rows), nil
}
