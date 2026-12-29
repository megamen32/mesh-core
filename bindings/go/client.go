// Package meshcore calls the same-user private Rust singleton.
// Authorization and discovery remain the authenticated product edge's job.
package meshcore

import (
 "bytes"
 "context"
 "encoding/json"
 "errors"
 "io"
 "net"
 "net/http"
 "path/filepath"
 "time"
)

type Client struct { http *http.Client }
type RouteInput struct {
 LocalHostID string `json:"local_host_id"`
 KnownHosts []string `json:"known_hosts"`
 Hosts interface{} `json:"hosts,omitempty"`
 RequestID *string `json:"request_id,omitempty"`
 OriginHost *string `json:"origin_host,omitempty"`
 HopCount *uint8 `json:"hop_count,omitempty"`
}
type Route struct {
 RequestID string `json:"request_id"`
 OriginHost string `json:"origin_host"`
 HopCount uint8 `json:"hop_count"`
 Hosts []string `json:"hosts"`
}
func New(socket string) (*Client, error) {
 if !filepath.IsAbs(socket) { return nil, errors.New("absolute core socket required") }
 transport := &http.Transport{DisableKeepAlives:true, MaxConnsPerHost:8,
  DialContext:func(ctx context.Context, _, _ string)(net.Conn,error){ return (&net.Dialer{Timeout:3*time.Second}).DialContext(ctx,"unix",socket) }}
 return &Client{http:&http.Client{Transport:transport,Timeout:3*time.Second,
  CheckRedirect:func(_ *http.Request,_ []*http.Request)error{return http.ErrUseLastResponse}}},nil
}
func(c *Client) Normalize(ctx context.Context, input RouteInput)(Route,error) {
 var result Route
 if input.KnownHosts==nil { input.KnownHosts=[]string{} }
 err := c.call(ctx, "/v1/normalize", input, &result)
 return result, err
}

// Withdraw asks the domain not to give this node a role for the period: the
// service behind it cannot do the work. A later call replaces the period and
// zero ends it. The daemon refuses a period longer than ten minutes.
func(c *Client) Withdraw(ctx context.Context, period time.Duration) error {
 var result struct{}
 return c.call(ctx, "/v1/withdraw", map[string]int64{"for_ms": period.Milliseconds()}, &result)
}

// Ready vouches for the service behind this node for the period. Call it again
// before the period ends: silence after the first call takes the roles away
// until the next one, which is how a service that hangs as a whole loses them.
// After restartAfter of silence the daemon ends the calling process, if that is
// the one that started it, and its manager starts it again. Zero asks for none
// and ends an earlier request: each call sets both periods anew.
func(c *Client) Ready(ctx context.Context, period, restartAfter time.Duration) error {
 var result struct{}
 input := map[string]int64{"for_ms": period.Milliseconds()}
 if restartAfter > 0 { input["restart_after_ms"] = restartAfter.Milliseconds() }
 return c.call(ctx, "/v1/ready", input, &result)
}

func(c *Client) call(ctx context.Context, path string, input, result interface{}) error {
 // Serialize before I/O; credentials and mutable caller state never enter the core.
 body,err:=json.Marshal(input); if err!=nil{return errors.New("invalid core input")}
 if len(body)>128*1024{return errors.New("bounded core request exceeded")}
 method:=http.MethodPost; if input==nil { method=http.MethodGet; body=nil }
 request,err:=http.NewRequestWithContext(ctx,method,"http://mesh-core"+path,bytes.NewReader(body));if err!=nil{return err}
 request.Header.Set("Content-Type","application/json")
 response,err:=c.http.Do(request);if err!=nil{return errUnavailable};defer response.Body.Close()
 data,err:=io.ReadAll(io.LimitReader(response.Body,1024*1024+1));if err!=nil{return errors.New("core response incomplete")}
 if len(data)>1024*1024{return errors.New("bounded core response exceeded")}
 if input==nil && (response.StatusCode==400 || response.StatusCode==404 || response.StatusCode==503) { return errUnavailable }
 if response.StatusCode!=http.StatusOK{return errors.New("core request rejected")}
 if json.Unmarshal(data,result)!=nil{return errors.New("invalid core response")};return nil
}
