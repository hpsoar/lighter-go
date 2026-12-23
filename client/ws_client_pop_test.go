package client

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// newPOPTestWSServer starts a local WebSocket server that echoes the given
// X-Amz-Cf-Pop header in the handshake response (an empty pop omits it).
func newPOPTestWSServer(t *testing.T, pop string) (string, *int32) {
	t.Helper()
	var upgrades int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hdr := http.Header{}
		if pop != "" {
			hdr.Set("X-Amz-Cf-Pop", pop)
		}
		up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		c, err := up.Upgrade(w, r, hdr)
		if err != nil {
			return
		}
		atomic.AddInt32(&upgrades, 1)
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/stream", &upgrades
}

func TestWSClientHandshakePOPRequirement(t *testing.T) {
	cases := []struct {
		name     string
		pop      string
		required string
		wantErr  bool
	}{
		{"NRT family accepted", "NRT12-P8", "NRT*", false},
		{"NRT57 accepted", "NRT57-P11", "NRT*", false},
		{"SIN rejected", "SIN3-P2", "NRT*", true},
		{"missing header rejected", "", "NRT*", true},
		{"exact POP accepted", "NRT12-P8", "NRT12-P8", false},
		{"exact POP rejects sibling", "NRT57-P2", "NRT12-P8", true},
		{"unconfigured accepts NRT", "NRT12-P8", "", false},
		{"unconfigured accepts SIN", "SIN3-P2", "", false},
		{"unconfigured accepts missing header", "", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wsURL, _ := newPOPTestWSServer(t, tc.pop)
			cfg := DefaultWSConfig()
			cfg.URL = wsURL
			cfg.PingInterval = time.Hour
			cfg.RequiredPOP = tc.required
			ws := NewWSClient(cfg)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			err := ws.Connect(ctx)
			if tc.wantErr {
				if err == nil {
					_ = ws.Disconnect()
					t.Fatalf("Connect succeeded for pop=%q required=%q, want error", tc.pop, tc.required)
				}
				if ws.IsConnected() {
					t.Fatal("rejected handshake must not mark client connected")
				}
				return
			}
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			if !ws.IsConnected() {
				t.Fatal("accepted handshake must mark client connected")
			}
			_ = ws.Disconnect()
		})
	}
}

func TestWSClientUsesConfiguredNetDialContext(t *testing.T) {
	wsURL, _ := newPOPTestWSServer(t, "NRT12-P8")
	var dialed atomic.Value
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	cfg := DefaultWSConfig()
	cfg.URL = wsURL
	cfg.PingInterval = time.Hour
	cfg.RequiredPOP = "NRT*"
	cfg.NetDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialed.Store(addr)
		return dialer.DialContext(ctx, network, addr)
	}
	ws := NewWSClient(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := ws.Connect(ctx); err != nil {
		t.Fatalf("Connect with NetDialContext: %v", err)
	}
	defer ws.Disconnect()
	got, _ := dialed.Load().(string)
	if got == "" {
		t.Fatal("configured NetDialContext was not called")
	}
	if !strings.HasPrefix(got, "127.0.0.1:") {
		t.Fatalf("NetDialContext addr=%q want local test server", got)
	}
}

func TestWSClientHandshakePOPRejectedClosesConnection(t *testing.T) {
	wsURL, upgrades := newPOPTestWSServer(t, "SIN3-P2")
	cfg := DefaultWSConfig()
	cfg.URL = wsURL
	cfg.PingInterval = time.Hour
	cfg.RequiredPOP = "NRT*"
	ws := NewWSClient(cfg)
	if err := ws.Connect(context.Background()); err == nil {
		_ = ws.Disconnect()
		t.Fatal("Connect succeeded against SIN POP, want error")
	}
	// The failed connection must be closed (server observes EOF) and the
	// client must not expose a connection.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(upgrades) > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if ws.conn != nil || ws.isConnected {
		t.Fatal("rejected handshake left connection state behind")
	}
}

func TestWSPOPMatches(t *testing.T) {
	for _, tc := range []struct {
		required string
		pop      string
		want     bool
	}{
		{"", "", true},
		{"", "SIN3-P2", true},
		{"NRT*", "NRT12-P8", true},
		{"NRT*", "NRT", false},
		{"NRT*", "SIN3-P2", false},
		{"NRT*", "", false},
		{"NRT12-P8", "NRT12-P8", true},
		{"NRT12-P8", "NRT12-P9", false},
		{" NRT* ", " NRT12-P8 ", true},
	} {
		if got := wsPOPMatches(tc.required, tc.pop); got != tc.want {
			t.Errorf("wsPOPMatches(%q, %q)=%v want %v", tc.required, tc.pop, got, tc.want)
		}
	}
}
