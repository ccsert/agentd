package kimi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"time"

	"agentd.dev/agentd/internal/spi"
	"github.com/google/uuid"
	"golang.org/x/net/websocket"
)

const maxFrame = 4 << 20
const kapVersion = "1.0.0"

var validID = regexp.MustCompile("^[a-zA-Z0-9_-]{1,200}$")

type object = map[string]any
type api struct {
	origin, token, id string
	client            *http.Client
	ws                *websocket.Conn
}

func (a *api) close() {
	if a.ws != nil {
		_ = a.ws.SetDeadline(time.Now())
		_ = a.ws.Close()
	}
	a.client.CloseIdleConnections()
}

func (a *api) call(ctx context.Context, path string, body object, out any) error {
	method := "GET"
	var b bytes.Buffer
	if body != nil {
		method = "POST"
		if err := json.NewEncoder(&b).Encode(body); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, a.origin+"/api/v1"+path, &b)
	if err != nil {
		return errors.New("invalid KAP request")
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("KAP request failed")
	}
	defer resp.Body.Close()
	var result struct {
		Code *int
		Data json.RawMessage
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxFrame+1))
	if err != nil || len(data) > maxFrame || json.Unmarshal(data, &result) != nil || result.Code == nil {
		return errors.New("invalid or oversized KAP response")
	}
	if resp.StatusCode != 200 || *result.Code != 0 {
		return fmt.Errorf("KAP HTTP status %d, code %d", resp.StatusCode, *result.Code)
	}
	if out != nil && json.Unmarshal(result.Data, out) != nil {
		return errors.New("malformed KAP data")
	}
	return nil
}

func connect(ctx context.Context, line []byte, req spi.OpenRequest) (*api, error) {
	var banner struct {
		Origin, Token string
		WS            string `json:"ws_url"`
		Version       string `json:"kimi_agent_protocol_version"`
	}
	if json.Unmarshal(line, &banner) != nil || banner.Version != kapVersion || banner.Token == "" {
		return nil, unsupported(compatibility)
	}
	u, err := url.Parse(banner.Origin)
	if err != nil || u.Hostname() != "127.0.0.1" || u.Port() == "" || banner.Origin != "http://"+u.Host || banner.WS != "ws://"+u.Host+"/api/v1/ws" {
		return nil, errors.New("invalid KAP loopback origin")
	}
	if req.Host != nil {
		req.Host.RegisterSecret(banner.Token)
	}
	a := &api{origin: banner.Origin, token: banner.Token, client: &http.Client{Timeout: 12 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	ok := false
	defer func() {
		if !ok {
			a.close()
		}
	}()
	var meta struct {
		Product      string
		Version      string `json:"kimi_agent_protocol_version"`
		Server       string `json:"server_version"`
		Capabilities struct{ Websocket bool }
		Bypass       bool `json:"dangerous_bypass_auth"`
	}
	if err = a.call(ctx, "/meta", nil, &meta); err != nil {
		return nil, err
	}
	if meta.Version != kapVersion || meta.Product != "kimi-code-cli" || !compatible(meta.Server) || !meta.Capabilities.Websocket || meta.Bypass {
		return nil, unsupported(compatibility)
	}
	var models struct {
		Items []struct{ Model, Provider string }
	}
	if err = a.call(ctx, "/models", nil, &models); err != nil {
		return nil, err
	}
	const model = "__kimi_env_model__"
	found := false
	for _, item := range models.Items {
		if item.Model == model && item.Provider == "__kimi_env__" {
			found = true
		}
	}
	if !found {
		return nil, errors.New("KAP environment model missing from catalog")
	}
	var sess struct{ ID, Cwd string }
	if err = a.call(ctx, "/sessions", object{"cwd": req.ResolvedWorkdir, "agent_config": object{"model": model, "permission_mode": "yolo"}}, &sess); err != nil {
		return nil, err
	}
	expected, e1 := os.Stat(req.ResolvedWorkdir)
	actual, e2 := os.Stat(sess.Cwd)
	if !validID.MatchString(sess.ID) || e1 != nil || e2 != nil || !os.SameFile(expected, actual) {
		return nil, errors.New("invalid KAP session or workspace")
	}
	a.id = sess.ID
	cfg, err := websocket.NewConfig(banner.WS, banner.Origin)
	if err != nil {
		return nil, errors.New("invalid KAP WebSocket origin")
	}
	cfg.Protocol = []string{"kimi-code.bearer." + a.token}
	a.ws, err = cfg.DialContext(ctx)
	if err != nil {
		return nil, errors.New("KAP WebSocket handshake failed")
	}
	a.ws.MaxPayloadBytes = maxFrame
	deadline, _ := ctx.Deadline()
	_ = a.ws.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { _ = a.ws.SetDeadline(time.Now()) })
	defer stop()
	id, err := a.subscribe("main")
	if err != nil {
		return nil, err
	}
	subscribed, profile := false, false
	for i := 0; i < 64; i++ {
		var f frame
		if websocket.JSON.Receive(a.ws, &f) != nil {
			break
		}
		if f.Type == "response" && f.RequestID == id {
			if f.Code == nil || *f.Code != 0 {
				break
			}
			subscribed = true
		}
		if f.Type == "agent" && f.Agent == "main" && f.Session == sess.ID {
			if f.Model != model || f.Permission != "yolo" {
				return nil, errors.New("KAP profile mismatch")
			}
			profile = true
		}
		if profile && subscribed && stop() {
			_ = a.ws.SetDeadline(time.Time{})
			ok = true
			return a, nil
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, errors.New("KAP subscription not acknowledged")
}

func (a *api) subscribe(agent string) (string, error) {
	id := uuid.NewString()
	_ = a.ws.SetWriteDeadline(time.Now().Add(5 * time.Second))
	err := websocket.JSON.Send(a.ws, object{"type": "subscribe", "request_id": id, "session_id": a.id, "agent_ids": []string{agent}})
	_ = a.ws.SetWriteDeadline(time.Time{})
	return id, err
}
