package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

const serverURL = "wss://ws.foxpipe.com/ws/"

// const serverURL = "ws://localhost:8085/ws/"

// StatEntry represents one processed request stats for TUI
type StatEntry struct {
	Duration time.Duration
	Recv     int // bytes received from remote (request body)
	Sent     int // bytes sent back (response body)
}

type ForwardingInfo struct {
	Remote string
	Local  string
}

type StatsRenderer struct {
	updates        chan StatEntry
	redraw         chan struct{}
	quit           chan struct{}
	active         atomic.Int32
	forwardingInfo atomic.Value
	localEndpoint  string
}

func NewStatsRenderer(buffer int, localEndpoint string) *StatsRenderer {
	renderer := &StatsRenderer{
		updates:       make(chan StatEntry, buffer),
		redraw:        make(chan struct{}, 1),
		quit:          make(chan struct{}),
		localEndpoint: localEndpoint,
	}
	renderer.forwardingInfo.Store(ForwardingInfo{})
	return renderer
}

func (r *StatsRenderer) Close() { close(r.quit) }

func humanDuration(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%dµs", d.Microseconds())
	}
	if d < time.Second {
		return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
	}
	return fmt.Sprintf("%.2fs", float64(d)/float64(time.Second))
}

func (r *StatsRenderer) drawScreen(total int, rows []StatEntry) {
	// ANSI clear screen and move cursor home
	fmt.Print("\033[2J\033[H")
	fmt.Println("Fox Pipe")
	fmt.Println("https://foxpipe.com")
	fmt.Println()

	info := r.forwardingInfo.Load().(ForwardingInfo)
	if info.Remote != "" {
		fmt.Printf("Forwarding %s -> %s\n", info.Remote, info.Local)
		fmt.Println()
	}

	fmt.Printf("Requests: %d\n", total)
	fmt.Printf("Active data connections: %d\n", r.active.Load())
	fmt.Println()
	fmt.Println("#   EXEC TIME   RECV (bytes)   SENT (bytes)")
	fmt.Println("-------------------------------------------")
	for i := 0; i < len(rows); i++ {
		idx := total - len(rows) + i + 1
		if idx < 1 {
			idx = i + 1
		}
		fmt.Printf("%-3d %-11s %-14d %-12d\n", idx, humanDuration(rows[i].Duration), rows[i].Recv, rows[i].Sent)
	}
	fmt.Println()
	fmt.Println("Press Ctrl+C to exit")
}

func (r *StatsRenderer) Run(ctx context.Context) {
	const maxRows = 10
	var (
		list  []StatEntry
		total int
	)
	// initial draw
	r.drawScreen(total, list)
	for {
		select {
		case <-ctx.Done():
			// Restore cursor to next line and exit
			fmt.Println("\nExiting...")
			return
		case <-r.quit:
			fmt.Println("\nRenderer stopped")
			return
		case <-r.redraw:
			r.drawScreen(total, list)
		case s := <-r.updates:
			total++
			list = append(list, s)
			if len(list) > maxRows {
				list = list[len(list)-maxRows:]
			}
			r.drawScreen(total, list)
		}
	}
}

func (r *StatsRenderer) triggerRedraw() {
	select {
	case r.redraw <- struct{}{}:
	default:
	}
}

func (r *StatsRenderer) IncrementActive() {
	r.active.Add(1)
	r.triggerRedraw()
}

func (r *StatsRenderer) DecrementActive() {
	r.active.Add(-1)
	r.triggerRedraw()
}

func (r *StatsRenderer) SetForwarding(remote string) {
	if remote == "" {
		r.forwardingInfo.Store(ForwardingInfo{})
	} else {
		r.forwardingInfo.Store(ForwardingInfo{
			Remote: remote,
			Local:  r.localEndpoint,
		})
	}
	r.triggerRedraw()
}

// RequestData mirrors backend/src/main/scala/com/foxpipe/RequestData.scala JSON via Codecs
// - method: string
// - url: encoded URL string
// - headers: map[string]string
// - data: []byte encoded as base64 string
// Note: using struct tags to match field names exactly.
type RequestData struct {
	Method  string            `json:"method"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
	Data    ByteArray         `json:"data"`
}

// ResponseData mirrors backend/src/main/scala/com/foxpipe/ResponseData.scala
// - status: int
// - headers: map[string]string
// - data: []byte encoded as base64 string
// Field names must match exactly.
type ResponseData struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
	Data    ByteArray         `json:"data"`
}

// ControlMessage carries control events such as request notifications and tunnel readiness messages.
type ControlMessage struct {
	Type      string `json:"messageType"`
	RequestID string `json:"requestId,omitempty"`
	PublicURL string `json:"publicUrl,omitempty"`
}

// API models for /api/tunnels
type userTunnelDTO struct {
	ID        string `json:"id"`
	Subdomain string `json:"subdomain"`
	PublicURL string `json:"publicUrl"`
	CreatedAt string `json:"createdAt"`
}

type controlTunnelsMessage struct {
	Type    string          `json:"messageType"`
	Tunnels []userTunnelDTO `json:"tunnels"`
}

// ByteArray encodes as base64 JSON string for transport efficiency and interop.
// It also tolerates numeric JSON array input during decoding for backward compatibility.
type ByteArray []byte

func (b ByteArray) MarshalJSON() ([]byte, error) {
	// Encode as base64 string
	s := base64.StdEncoding.EncodeToString(b)
	return json.Marshal(s)
}

func (b *ByteArray) UnmarshalJSON(data []byte) error {
	// First, try numeric array
	var ints []int
	if err := json.Unmarshal(data, &ints); err == nil {
		bb := make([]byte, len(ints))
		for i, v := range ints {
			bb[i] = byte(v)
		}
		*b = ByteArray(bb)
		return nil
	}
	// Fallback to base64 string
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		decoded, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return err
		}
		*b = ByteArray(decoded)
		return nil
	}
	return fmt.Errorf("invalid byte array JSON format")
}

func main() {
	// Handle "auth" command: foxpipe auth <token>
	args := os.Args[1:]
	if len(args) > 0 && args[0] == "auth" {
		if len(args) < 2 {
			log.Fatalf("Usage: foxpipe auth <token>")
		}
		token := args[1]
		if err := saveToken(token); err != nil {
			log.Fatalf("Failed to save token: %v", err)
		}
		fmt.Println("Token saved successfully")
		return
	}

	// Handle "http" command: foxpipe http <port>
	var (
		port  int
		token string
		err   error
	)

	// Support both "http" command and legacy positional args
	if len(args) > 0 && args[0] == "http" {
		if len(args) < 2 {
			log.Fatalf("Usage: foxpipe http <port>")
		}
		if p, err := parseInt(args[1]); err != nil {
			log.Fatalf("Invalid port: %v", err)
		} else {
			port = p
		}
	} else {
		// Legacy support: foxpipe <port> [key]
		flag.IntVar(&port, "port", 0, "Local port to forward requests to (required)")
		flag.StringVar(&token, "key", "", "Tunnel key (deprecated, use 'foxpipe auth <token>')")
		flag.Parse()

		legacyArgs := flag.Args()
		if port == 0 && len(legacyArgs) > 0 {
			if p, err := parseInt(legacyArgs[0]); err == nil {
				port = p
			}
		}
		if token == "" && len(legacyArgs) > 1 {
			token = legacyArgs[1]
		}
	}

	if port == 0 {
		log.Fatalf("Missing port (use 'foxpipe http <port>' or --port)")
	}

	// Get token from config if not provided (for legacy support)
	if token == "" {
		token, err = getToken()
		if err != nil {
			log.Fatalf("Error: %v\n\nPlease run 'foxpipe auth <token>' first to save your token.", err)
		}
	}

	fmt.Printf("Starting foxpipe tunnel: port=%d\n", port)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Force-exit fallback: if shutdown takes too long after first Ctrl+C, exit the process.
	go func() {
		<-ctx.Done()
		// give up to 2 seconds for graceful shutdown, then force exit
		timer := time.NewTimer(2 * time.Second)
		<-timer.C
		fmt.Println("\nForce exiting due to shutdown timeout...")
		os.Exit(0)
	}()
	// If user presses Ctrl+C again, exit immediately.
	forceCh := make(chan os.Signal, 1)
	signal.Notify(forceCh, syscall.SIGINT)
	go func() {
		<-forceCh
		fmt.Println("\nForce exiting now...")
		os.Exit(130)
	}()

	// Start interactive renderer
	localEndpoint := fmt.Sprintf("http://localhost:%d", port)
	renderer := NewStatsRenderer(100, localEndpoint)
	go renderer.Run(ctx)

	// Fetch available tunnels for the user and select one
	tunnelID, selectedPublicURL, err := selectUserTunnel(serverURL, token)
	if err != nil {
		log.Fatalf("Failed to get user tunnels: %v", err)
	}
	// Immediately show forwarding info based on selected tunnel
	if selectedPublicURL != "" {
		renderer.SetForwarding(selectedPublicURL)
	}
	// Clear the selection prompts and show the TUI immediately
	renderer.triggerRedraw()

	wsURL := serverURL + token + "/" + tunnelID
	dialer := websocket.DefaultDialer

	// Reconnect loop with fixed 100ms delay
	reconnectDelay := 100 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}

		conn, _, err := dialer.Dial(wsURL, nil)
		if err != nil {
			// Don't exit on dial error; retry shortly
			log.Printf("websocket dial failed: %v; retrying in %s", err, reconnectDelay)
			select {
			case <-time.After(reconnectDelay):
			case <-ctx.Done():
				return
			}
			continue
		}

		// Ensure the blocking ReadMessage unblocks on Ctrl+C
		go func(c *websocket.Conn) {
			<-ctx.Done()
			_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(1*time.Second))
			_ = c.Close()
		}(conn)

		// Reader loop for a single connection
		for {
			select {
			case <-ctx.Done():
				_ = conn.Close()
				return
			default:
			}

			// Read next message
			mt, message, err := conn.ReadMessage()
			if err != nil {
				// If context canceled, exit quietly
				if ctx.Err() != nil {
					_ = conn.Close()
					return
				}
				// If server closed or network error, reconnect
				if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) || strings.Contains(err.Error(), "use of closed network connection") || strings.Contains(strings.ToLower(err.Error()), "closed") {
					log.Printf("websocket connection closed: %v; reconnecting...", err)
					_ = conn.Close()
					break // break inner loop to reconnect
				}
				// Unexpected error: log and reconnect instead of fatal
				log.Printf("websocket read failed: %v; reconnecting...", err)
				_ = conn.Close()
				break
			}
			if mt != websocket.TextMessage {
				continue
			}

			var ctrl ControlMessage
			if err := json.Unmarshal(message, &ctrl); err != nil {
				payload := string(message)
				if len(payload) > 256 {
					payload = payload[:256] + "..."
				}
				log.Printf("invalid control message json: %v payload=%s", err, payload)
				continue
			}

			switch ctrl.Type {
			case "ready":
				publicURL := ctrl.PublicURL
				if publicURL == "" {
					publicURL = fmt.Sprintf("https://%s.foxpipe.com", token)
				} else if !strings.HasPrefix(publicURL, "http://") && !strings.HasPrefix(publicURL, "https://") {
					publicURL = "https://" + publicURL
				}
				renderer.SetForwarding(publicURL)
			case "request":
				if ctrl.RequestID == "" {
					log.Printf("control message missing requestId")
					continue
				}
				requestID := ctrl.RequestID
				go func(id string) {
					if err := handleDataTunnel(ctx, dialer, token, tunnelID, port, renderer, id); err != nil && !errors.Is(err, context.Canceled) {
						log.Printf("request %s failed: %v", id, err)
					}
				}(requestID)
			default:
				log.Printf("unknown control message type=%s", ctrl.Type)
			}
		}

		// Delay before reconnecting (fixed delay)
		select {
		case <-time.After(reconnectDelay):
		case <-ctx.Done():
			return
		}
	}
}

func parseInt(s string) (int, error) {
	var p int
	_, err := fmt.Sscanf(s, "%d", &p)
	return p, err
}

// selectUserTunnel connects to /ws/{token} to retrieve tunnels list and returns selected tunnel ID and public URL.
func selectUserTunnel(wsBase, token string) (string, string, error) {
	url := wsBase + token
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		return "", "", fmt.Errorf("ws dial for tunnels: %w", err)
	}
	defer conn.Close()
	// Read one message with tunnels
	_, data, err := conn.ReadMessage()
	if err != nil {
		return "", "", fmt.Errorf("read tunnels message: %w", err)
	}
	var msg controlTunnelsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return "", "", fmt.Errorf("parse tunnels message: %w", err)
	}
	if strings.ToLower(msg.Type) != "tunnels" {
		return "", "", fmt.Errorf("unexpected message type: %s", msg.Type)
	}
	tunnels := msg.Tunnels
	if len(tunnels) == 0 {
		return "", "", fmt.Errorf("no tunnels available for this user")
	}
	if len(tunnels) == 1 {
		t := tunnels[0]
		fmt.Printf("Using tunnel: %s (%s)\n", t.Subdomain, t.ID)
		// ensure public URL is filled; derive if missing
		pub := t.PublicURL
		if pub == "" && t.Subdomain != "" {
			pub = "https://" + t.Subdomain + ".foxpipe.com"
		}
		return t.ID, pub, nil
	}
	// Multiple tunnels: prompt user
	fmt.Println("Multiple tunnels available. Please choose:")
	for i, t := range tunnels {
		fmt.Printf("  %d) %s \n", i+1, t.PublicURL)
	}
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("Enter number (or Ctrl+C to cancel): ")
		line, _ := reader.ReadString('\n')
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		idx, err := parseInt(line)
		if err != nil || idx < 1 || idx > len(tunnels) {
			fmt.Println("Invalid selection, try again.")
			continue
		}
		chosen := tunnels[idx-1]
		fmt.Printf("Using tunnel: %s (%s)\n", chosen.Subdomain, chosen.ID)
		pub := chosen.PublicURL
		if pub == "" && chosen.Subdomain != "" {
			pub = "https://" + chosen.Subdomain + ".foxpipe.com"
		}
		return chosen.ID, pub, nil
	}
}

// sendStat attempts to send a stat update without blocking; drops if no listener or shutting down.
func sendStat(ctx context.Context, r *StatsRenderer, s StatEntry) {
	select {
	case r.updates <- s:
		return
	case <-ctx.Done():
		return
	default:
		// drop to avoid blocking during shutdown
	}
}

func sendJSON(conn *websocket.Conn, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return conn.WriteMessage(websocket.TextMessage, b)
}

func handleDataTunnel(ctx context.Context, dialer *websocket.Dialer, token string, tunnelID string, port int, renderer *StatsRenderer, requestID string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	dataURL := serverURL + token + "/" + tunnelID + "/" + requestID
	conn, _, err := dialer.DialContext(ctx, dataURL, nil)
	if err != nil {
		return fmt.Errorf("data websocket dial %s: %w", requestID, err)
	}

	renderer.IncrementActive()
	done := make(chan struct{})
	go func(c *websocket.Conn) {
		select {
		case <-ctx.Done():
			_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(1*time.Second))
			_ = c.Close()
		case <-done:
		}
	}(conn)

	defer func() {
		close(done)
		_ = conn.Close()
		renderer.DecrementActive()
	}()

	mt, message, err := conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("data websocket read request %s: %w", requestID, err)
	}
	if mt != websocket.TextMessage {
		return fmt.Errorf("data websocket unexpected message type %d for %s", mt, requestID)
	}

	var req RequestData
	if err := json.Unmarshal(message, &req); err != nil {
		return fmt.Errorf("data websocket invalid request payload for %s: %w", requestID, err)
	}

	start := time.Now()
	resp, err := forwardHTTP(ctx, port, &req)
	if err != nil {
		// Return a 502 with error text to keep protocol moving
		errBytes := []byte(err.Error())
		sendStat(ctx, renderer, StatEntry{Duration: time.Since(start), Recv: len(req.Data), Sent: len(errBytes)})
		errPayload := ResponseData{
			Status:  502,
			Headers: map[string]string{"Content-Type": "text/plain"},
			Data:    ByteArray(errBytes),
		}
		_ = sendJSON(conn, errPayload)
		return nil
	}

	if err := sendJSON(conn, *resp); err != nil {
		return fmt.Errorf("data websocket send response %s: %w", requestID, err)
	}
	sendStat(ctx, renderer, StatEntry{Duration: time.Since(start), Recv: len(req.Data), Sent: len(resp.Data)})

	return nil
}

func forwardHTTP(ctx context.Context, port int, req *RequestData) (*ResponseData, error) {
	// Build absolute URL to localhost:port using the path/query from req.URL
	u, err := url.Parse(req.URL)
	if err != nil || u.Scheme == "" && !strings.HasPrefix(req.URL, "/") {
		// Treat as path-only
		u = &url.URL{Path: req.URL}
	}
	// Always override to http://localhost:port
	u.Scheme = "http"
	u.Host = fmt.Sprintf("localhost:%d", port)

	httpReq, err := http.NewRequestWithContext(ctxWithTimeout(ctx, 10*time.Second), req.Method, u.String(), bytes.NewReader(req.Data))
	if err != nil {
		return nil, err
	}

	// Apply headers
	for k, v := range req.Headers {
		if k == "Host" {
			// Preserve host if provided; otherwise http will set from URL host
			httpReq.Host = v
			continue
		}
		httpReq.Header.Set(k, v)
	}

	client := &http.Client{}
	httpResp, err := client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer httpResp.Body.Close()

	body, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return nil, err
	}

	// Flatten response headers to map[string]string using comma-joined values
	respHeaders := make(map[string]string, len(httpResp.Header))
	for k, vals := range httpResp.Header {
		respHeaders[k] = strings.Join(vals, ", ")
	}

	return &ResponseData{
		Status:  httpResp.StatusCode,
		Headers: respHeaders,
		Data:    ByteArray(body),
	}, nil
}

func ctxWithTimeout(parent context.Context, d time.Duration) context.Context {
	ctx, _ := context.WithTimeout(parent, d)
	return ctx
}

// Separate tiny wrappers to avoid importing extra packages by name in the top of file
func ioReadAll(r interface{ Read([]byte) (int, error) }) ([]byte, error) {
	// Minimal reimplementation to avoid depending on io.ReadAll in older Go versions if needed
	// But Go 1.21 has io.ReadAll; still, we keep custom to ensure portability.
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, err := r.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
		}
		if err != nil {
			if err.Error() == "EOF" || strings.Contains(err.Error(), "EOF") {
				return buf, nil
			}
			return buf, err
		}
	}
}
