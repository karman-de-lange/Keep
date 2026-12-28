package ewelink

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDispatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer token" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		fmt.Fprint(w, `{"error":0,"reason":"ok","domain":"eu-pconnect.coolkit.cc","port":8080}`)
	}))
	defer srv.Close()
	host, port, err := dispatchAt(context.Background(), srv.URL, "token")
	if err != nil || host != "eu-pconnect.coolkit.cc" || port != "8080" {
		t.Fatalf("%s %s %v", host, port, err)
	}
	u, err := dispatchEndpoint("eu")
	if err != nil || u != "https://eu-dispa.coolkit.cc/dispatch/app" {
		t.Fatalf("%s %v", u, err)
	}
	_, _, err = dispatchAt(context.Background(), srv.URL, "other")
	if !errors.Is(err, ErrToken) {
		t.Fatal(err)
	}
}

func TestHandshakeInterval(t *testing.T) {
	every, err := parseHandshake([]byte(`{"error":0,"config":{"hb":1,"hbInterval":145}}`))
	if err != nil || every != 152*time.Second {
		t.Fatalf("%v %v", every, err)
	}
	every, err = parseHandshake([]byte(`{"error":0}`))
	if err != nil || every != 97*time.Second {
		t.Fatalf("default %v %v", every, err)
	}
	every, err = parseHandshake([]byte(`{"error":0,"config":{"hb":0}}`))
	if err != nil || every != 0 {
		t.Fatalf("off %v %v", every, err)
	}
	_, err = parseHandshake([]byte(`{"error":401,"reason":"token"}`))
	if !errors.Is(err, ErrToken) {
		t.Fatal(err)
	}
	_, err = parseHandshake([]byte(`{"error":406,"reason":"Authentication Failed"}`))
	if err == nil || errors.Is(err, ErrToken) || !strings.Contains(err.Error(), "406") {
		t.Fatal(err)
	}
}

func TestParseCloud(t *testing.T) {
	push, ok := parseCloud([]byte(`{"action":"update","deviceid":"p","params":{"switch":"on"}}`))
	if !ok || push.ID != "p" || !strings.Contains(string(push.Params), "on") || push.Online == nil || !*push.Online {
		t.Fatalf("%+v %v", push, ok)
	}
	push, ok = parseCloud([]byte(`{"action":"sysmsg","deviceid":"p","params":{"online":false}}`))
	if !ok || push.Online == nil || *push.Online || len(push.Params) != 0 {
		t.Fatalf("%+v", push)
	}
	push, ok = parseCloud([]byte(`{"action":"update","deviceid":"p","params":{"online":false,"switch":"on"}}`))
	if !ok || push.Online == nil || *push.Online {
		t.Fatalf("explicit offline %+v", push)
	}
	push, ok = parseCloud([]byte(`{"action":"update","deviceid":"p","params":{"online":0}}`))
	if !ok || push.Online == nil || *push.Online {
		t.Fatalf("numeric offline %+v", push)
	}
	push, ok = parseCloud([]byte(`{"action":"update","deviceid":"p","params":{"online":1}}`))
	if !ok || push.Online == nil || !*push.Online {
		t.Fatalf("numeric online %+v", push)
	}
	push, ok = parseCloud([]byte(`{"error":0,"deviceid":"p","params":{"power":1}}`))
	if !ok || push.ID != "p" || push.Online == nil || !*push.Online {
		t.Fatalf("query %+v %v", push, ok)
	}
	if _, ok := parseCloud([]byte("pong")); ok {
		t.Fatal("pong")
	}
	if _, ok := parseCloud([]byte(`{"error":504,"deviceid":"p"}`)); ok {
		t.Fatal("error")
	}
	if _, ok := parseCloud([]byte(`{"error":0,"config":{"hb":1}}`)); ok {
		t.Fatal("handshake")
	}
}

func TestUserAPIKey(t *testing.T) {
	if got := (Store{APIKey: "a", Devices: []Device{{APIKey: "b"}}}).userAPIKey(); got != "a" {
		t.Fatalf("account %s", got)
	}
	if got := (Store{Devices: []Device{{}, {APIKey: "b"}}}).userAPIKey(); got != "b" {
		t.Fatalf("device %s", got)
	}
}

func TestCloudSession(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	errc := make(chan error, 1)
	go func() {
		errc <- serveFakeCloud(server)
	}()
	ws, err := clientUpgrade(client, "cloud.test:8080", "/api/ws")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := make(chan CloudPush, 4)
	ready := make(chan struct{}, 1)
	s := Store{
		AT: "token", AppID: "app", APIKey: "user",
		Devices: []Device{
			{ID: "plug", APIKey: "owner", Route: RouteCloud},
			{ID: "btn", Route: RouteButton},
		},
	}
	runErr := make(chan error, 1)
	go func() {
		runErr <- runCloud(ctx, ws, s, s.userAPIKey(), func() { ready <- struct{}{} }, out)
	}()
	select {
	case <-ready:
	case err := <-runErr:
		t.Fatalf("session: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case p := <-out:
		if p.ID != "plug" || !strings.Contains(string(p.Params), `"on"`) {
			t.Fatalf("%+v", p)
		}
	case err := <-runErr:
		t.Fatalf("session: %v", err)
	case <-ctx.Done():
		t.Fatal("no push")
	}
	cancel()
	<-runErr
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

func serveFakeCloud(conn net.Conn) error {
	r := bufio.NewReader(conn)
	var key string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		if line == "\r\n" || line == "\n" {
			break
		}
		name, value, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(name), "Sec-WebSocket-Key") {
			key = strings.TrimSpace(value)
		}
	}
	if key == "" {
		return fmt.Errorf("no websocket key")
	}
	var resp strings.Builder
	resp.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	resp.WriteString("Upgrade: websocket\r\n")
	resp.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&resp, "Sec-WebSocket-Accept: %s\r\n\r\n", wsAccept(key))
	if _, err := conn.Write([]byte(resp.String())); err != nil {
		return err
	}
	sc := &wsConn{c: conn, r: r}
	raw, err := sc.readText(5 * time.Second)
	if err != nil {
		return err
	}
	var hello struct {
		Action    string `json:"action"`
		Version   int    `json:"version"`
		APIKey    string `json:"apikey"`
		AppID     string `json:"appid"`
		UserAgent string `json:"userAgent"`
		Nonce     string `json:"nonce"`
	}
	if err := json.Unmarshal(raw, &hello); err != nil {
		return err
	}
	if hello.Action != "userOnline" || hello.Version != 8 || hello.APIKey != "user" || hello.AppID != "app" || hello.UserAgent != "app" || len(hello.Nonce) != 8 {
		return fmt.Errorf("hello %s", raw)
	}
	if err := writeServerText(conn, []byte(`{"error":0,"config":{"hb":0}}`)); err != nil {
		return err
	}
	raw, err = sc.readText(5 * time.Second)
	if err != nil {
		return err
	}
	var q struct {
		Action string   `json:"action"`
		ID     string   `json:"deviceid"`
		Params []string `json:"params"`
		Self   string   `json:"selfApikey"`
		APIKey string   `json:"apikey"`
	}
	if json.Unmarshal(raw, &q) != nil || q.Action != "query" || q.ID != "plug" || q.Params == nil || len(q.Params) != 0 || q.Self != "user" || q.APIKey != "owner" {
		return fmt.Errorf("query %s", raw)
	}
	time.Sleep(150 * time.Millisecond)
	if _, _, _, err := sc.readFrame(20 * time.Millisecond); err == nil {
		return fmt.Errorf("queried a button")
	}
	return writeServerText(conn, []byte(`{"action":"update","deviceid":"plug","params":{"switch":"on"}}`))
}

func TestWSPong(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	client := &wsConn{c: a, r: bufio.NewReader(a)}
	server := &wsConn{c: b, r: bufio.NewReader(b)}
	done := make(chan error, 1)
	go func() {
		_, err := client.readText(2 * time.Second)
		done <- err
	}()
	if err := writeServerFrame(b, 0x9, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	_, op, p, err := server.readFrame(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if op != 0xA || string(p) != "hi" {
		t.Fatalf("pong %x %q", op, p)
	}
	a.Close()
	<-done
}

func writeServerText(conn net.Conn, p []byte) error {
	return writeServerFrame(conn, 0x1, p)
}

func writeServerFrame(conn net.Conn, op byte, p []byte) error {
	frame := []byte{0x80 | op, byte(len(p))}
	frame = append(frame, p...)
	_, err := conn.Write(frame)
	return err
}
