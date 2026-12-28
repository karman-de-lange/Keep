package ewelink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

// CloudPush is one device report from the cloud socket. Params is the
// object the device sent. Online is set when the report carries presence.
type CloudPush struct {
	ID     string
	Params json.RawMessage
	Online *bool
}

// DialCloud opens one cloud socket, asks each real device for its state,
// and reads until the socket fails or ctx is cancelled. ready runs after
// the handshake. The thing list is not fetched here: eWeLink counts every
// HTTP call toward the monthly quota, and a push is how a change arrives.
func DialCloud(ctx context.Context, s *Store, ready func(), out chan<- CloudPush) error {
	if s == nil || s.AT == "" {
		return fmt.Errorf("eWeLink websocket: not signed in")
	}
	if s.AppID == "" {
		return fmt.Errorf("eWeLink websocket: no app id, run: keep login")
	}
	key := s.userAPIKey()
	if key == "" {
		return fmt.Errorf("eWeLink websocket: no user apikey, run: keep list")
	}
	host, port, err := dispatch(ctx, *s)
	if err != nil {
		return err
	}
	conn, err := dialWS(ctx, host, port)
	if err != nil {
		return err
	}
	defer conn.Close()
	return runCloud(ctx, conn, *s, key, ready, out)
}

func dispatchEndpoint(region string) (string, error) {
	switch region {
	case "cn":
		return "https://cn-dispa.coolkit.cn/dispatch/app", nil
	case "as":
		return "https://as-dispa.coolkit.cc/dispatch/app", nil
	case "us":
		return "https://us-dispa.coolkit.cc/dispatch/app", nil
	case "eu":
		return "https://eu-dispa.coolkit.cc/dispatch/app", nil
	default:
		return "", fmt.Errorf("unknown eWeLink region %q", region)
	}
}

func dispatch(ctx context.Context, s Store) (host, port string, err error) {
	u, err := dispatchEndpoint(s.Region)
	if err != nil {
		return "", "", err
	}
	return dispatchAt(ctx, u, s.AT)
}

func dispatchAt(ctx context.Context, endpoint, token string) (host, port string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := &http.Client{Timeout: 20 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return "", "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return "", "", err
	}
	if res.StatusCode == http.StatusUnauthorized {
		return "", "", fmt.Errorf("%w, run: keep login", ErrToken)
	}
	var data struct {
		Error  int    `json:"error"`
		Reason string `json:"reason"`
		Domain string `json:"domain"`
		Port   int    `json:"port"`
	}
	if err := json.Unmarshal(b, &data); err != nil {
		return "", "", fmt.Errorf("eWeLink dispatch: %s", bytes.TrimSpace(b))
	}
	if data.Error == 401 || data.Error == 402 {
		return "", "", fmt.Errorf("%w, run: keep login", ErrToken)
	}
	if data.Error != 0 || data.Domain == "" || data.Port == 0 {
		msg := data.Reason
		if msg == "" {
			msg = "no socket address"
		}
		return "", "", fmt.Errorf("eWeLink dispatch: %s (%d)", msg, data.Error)
	}
	return data.Domain, fmt.Sprintf("%d", data.Port), nil
}

func runCloud(ctx context.Context, conn *wsConn, s Store, key string, ready func(), out chan<- CloudPush) error {
	// Cancelling the caller closes the socket, which is what unblocks a read.
	// The child is cancelled when this session ends, so the watcher does not
	// outlive the connection.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		<-ctx.Done()
		conn.Close()
	}()
	every, err := handshake(ctx, conn, s, key, out)
	if err != nil {
		return err
	}
	if ready != nil {
		ready()
	}
	go pingText(ctx, conn, every)
	// Queries go out while the read loop runs. Writing every query first
	// and reading after fills the socket and the server stops answering.
	go func() {
		if err := queryAll(ctx, conn, s, key); err != nil && ctx.Err() == nil {
			conn.Close()
		}
	}()
	// A quiet socket is fine when the server asked for no ping. When it did,
	// a missed pong means the link is dead and the next read should fail.
	var wait time.Duration
	if every > 0 {
		wait = every + 30*time.Second
	}
	for {
		raw, err := conn.readText(wait)
		if err != nil {
			return wrapNet(err)
		}
		if string(raw) == "pong" {
			continue
		}
		push, ok := parseCloud(raw)
		if !ok {
			continue
		}
		if err := emitPush(ctx, out, push); err != nil {
			return err
		}
	}
}

func handshake(ctx context.Context, conn *wsConn, s Store, key string, out chan<- CloudPush) (time.Duration, error) {
	raw, err := userOnline(s, key)
	if err != nil {
		return 0, err
	}
	if err := conn.WriteText(raw); err != nil {
		return 0, wrapNet(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		wait := time.Until(deadline)
		if wait <= 0 {
			return 0, fmt.Errorf("eWeLink websocket: no answer")
		}
		msg, err := conn.readText(wait)
		if err != nil {
			return 0, wrapNet(err)
		}
		if string(msg) == "pong" {
			continue
		}
		if push, ok := parseCloud(msg); ok {
			if err := emitPush(ctx, out, push); err != nil {
				return 0, err
			}
			continue
		}
		return parseHandshake(msg)
	}
}

func userOnline(s Store, apikey string) ([]byte, error) {
	now := time.Now()
	return json.Marshal(struct {
		Action    string `json:"action"`
		Version   int    `json:"version"`
		TS        int64  `json:"ts"`
		AT        string `json:"at"`
		UserAgent string `json:"userAgent"`
		APIKey    string `json:"apikey"`
		AppID     string `json:"appid"`
		Nonce     string `json:"nonce"`
		Sequence  string `json:"sequence"`
	}{
		Action:    "userOnline",
		Version:   8,
		TS:        now.Unix(),
		AT:        s.AT,
		UserAgent: "app",
		APIKey:    apikey,
		AppID:     s.AppID,
		Nonce:     randomString(8),
		Sequence:  fmt.Sprintf("%d", now.UnixMilli()),
	})
}

func parseHandshake(raw []byte) (time.Duration, error) {
	var resp struct {
		Error  int    `json:"error"`
		Reason string `json:"reason"`
		Config struct {
			HB       *int `json:"hb"`
			Interval int  `json:"hbInterval"`
		} `json:"config"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return 0, fmt.Errorf("eWeLink websocket: %s", bytes.TrimSpace(raw))
	}
	if resp.Error == 401 || resp.Error == 402 {
		return 0, fmt.Errorf("%w, run: keep login", ErrToken)
	}
	if resp.Error != 0 {
		msg := resp.Reason
		if msg == "" {
			msg = "handshake failed"
		}
		return 0, fmt.Errorf("eWeLink websocket: %s (%d)", msg, resp.Error)
	}
	// hb 0 means the server does not want a text ping. A missing hb uses
	// the documented default. The client adds 7 seconds to the interval
	// the server names.
	if resp.Config.HB != nil && *resp.Config.HB == 0 {
		return 0, nil
	}
	n := resp.Config.Interval
	if n <= 0 {
		n = 90
	}
	return time.Duration(n+7) * time.Second, nil
}

func queryAll(ctx context.Context, conn *wsConn, s Store, key string) error {
	n := 0
	for _, d := range s.Devices {
		if d.ID == "" || d.Route == RouteButton || d.Route == RouteVirtual {
			continue
		}
		if n > 0 {
			t := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			case <-t.C:
			}
		}
		n++
		raw, err := queryDevice(d, key, fmt.Sprintf("%d", time.Now().UnixMilli()))
		if err != nil {
			return err
		}
		if err := conn.WriteText(raw); err != nil {
			return wrapNet(err)
		}
	}
	return nil
}

func queryDevice(d Device, userKey, seq string) ([]byte, error) {
	key := d.APIKey
	if key == "" {
		key = userKey
	}
	return json.Marshal(struct {
		Action    string   `json:"action"`
		APIKey    string   `json:"apikey"`
		Self      string   `json:"selfApikey"`
		DeviceID  string   `json:"deviceid"`
		Params    []string `json:"params"`
		UserAgent string   `json:"userAgent"`
		Sequence  string   `json:"sequence"`
	}{
		Action:    "query",
		APIKey:    key,
		Self:      userKey,
		DeviceID:  d.ID,
		Params:    []string{},
		UserAgent: "app",
		Sequence:  seq,
	})
}

func pingText(ctx context.Context, conn *wsConn, every time.Duration) {
	if every <= 0 {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := conn.WriteText([]byte("ping")); err != nil {
				return
			}
		}
	}
}

func parseCloud(raw []byte) (CloudPush, bool) {
	if string(raw) == "pong" {
		return CloudPush{}, false
	}
	var m struct {
		Action   string          `json:"action"`
		DeviceID string          `json:"deviceid"`
		Params   json.RawMessage `json:"params"`
		Error    int             `json:"error"`
	}
	if json.Unmarshal(raw, &m) != nil || m.DeviceID == "" || m.Error != 0 {
		return CloudPush{}, false
	}
	if m.Action == "sysmsg" {
		on, ok := reportedOnline(m.Params)
		if !ok {
			return CloudPush{ID: m.DeviceID}, true
		}
		return CloudPush{ID: m.DeviceID, Online: &on}, true
	}
	if len(m.Params) == 0 || m.Params[0] != '{' {
		return CloudPush{}, false
	}
	// A state report is the device answering. The thing list can be months
	// stale while the quota is used up, and that report often has no
	// online field. An explicit online value still wins.
	on, ok := reportedOnline(m.Params)
	if !ok {
		on = true
	}
	return CloudPush{ID: m.DeviceID, Params: m.Params, Online: &on}, true
}

// reportedOnline reads a presence value. ok is false when the report
// does not say. A number is the same flag some firmware sends as 0 or 1.
func reportedOnline(params json.RawMessage) (bool, bool) {
	var m map[string]json.RawMessage
	if json.Unmarshal(params, &m) != nil {
		return false, false
	}
	raw, found := m["online"]
	if !found {
		return false, false
	}
	var v bool
	if json.Unmarshal(raw, &v) == nil {
		return v, true
	}
	var n int
	if json.Unmarshal(raw, &n) == nil && (n == 0 || n == 1) {
		return n == 1, true
	}
	return false, false
}

func emitPush(ctx context.Context, out chan<- CloudPush, p CloudPush) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case out <- p:
		return nil
	}
}

func wrapNet(err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return err
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("eWeLink websocket: closed")
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return fmt.Errorf("eWeLink websocket: no answer")
	}
	return err
}
