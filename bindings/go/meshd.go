package meshcore

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
)

var errUnavailable = errors.New("core unavailable")

// Optional observations return nil when the host has no available daemon.
func (c *Client) read(ctx context.Context, path string) (map[string]json.RawMessage, error) {
	var result map[string]json.RawMessage
	err := c.call(ctx, path, nil, &result)
	if errors.Is(err, errUnavailable) {
		return nil, nil
	}
	return result, err
}
func (c *Client) Status(ctx context.Context) (map[string]json.RawMessage, error) {
	return c.read(ctx, "/v1/status")
}
func (c *Client) Loads(ctx context.Context) (map[string]json.RawMessage, error) {
	return c.read(ctx, "/v1/loads")
}
func (c *Client) Peers(ctx context.Context) (map[string]json.RawMessage, error) {
	return c.read(ctx, "/v1/peers")
}
func (c *Client) Owner(ctx context.Context, role string) (map[string]json.RawMessage, error) {
	return c.read(ctx, "/v1/owner?role="+url.QueryEscape(role))
}

type SendRequest struct {
	Peer    string      `json:"peer"`
	Service string      `json:"service"`
	TaskID  string      `json:"task_id"`
	Body    interface{} `json:"body"`
}

func (c *Client) Send(ctx context.Context, input SendRequest) (json.RawMessage, error) {
	var result json.RawMessage
	err := c.call(ctx, "/v1/send", input, &result)
	return result, err
}
