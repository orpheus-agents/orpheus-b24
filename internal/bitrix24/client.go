// Package bitrix24 implements the Bitrix24 Messenger bot API.
package bitrix24

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/orpheus-agents/orpheus-b24/internal/config"
)

type Client struct {
	base, token string
	BotType     string
	ID          int64
	Portal      string
	http        *http.Client
	*portalLimits
}

// Portals creates clients on the configuration goroutine. Keep the same
// registry on reload so validation and live polling use the same quota.
type Portals map[string]*portalLimits

type portalLimits struct {
	mu      sync.Mutex
	next    time.Time
	gap     time.Duration
	blocked map[string]time.Time
}

var webhookPath = regexp.MustCompile("^/rest/[0-9]+/[a-zA-Z0-9_-]+/?$")

func New(webhook, token string, id int64) (*Client, error) {
	return Portals{}.New(webhook, token, id)
}

func (portals Portals) New(webhook, token string, id int64) (*Client, error) {
	u, e := url.Parse(webhook)
	if e != nil || u.Scheme != "https" || config.NormalizeHost(u) != nil || u.User != nil || u.RawQuery != "" || u.RawPath != "" || strings.Contains(u.EscapedPath(), "%") || !webhookPath.MatchString(u.Path) || strings.TrimSpace(token) == "" || id <= 0 || u.ForceQuery || strings.Contains(webhook, "#") {
		return nil, errors.New("invalid Bitrix24 webhook, token or bot ID")
	}
	u.Host = strings.ToLower(u.Host)
	if portals[u.Host] == nil {
		portals[u.Host] = &portalLimits{gap: 500 * time.Millisecond, blocked: make(map[string]time.Time)}
	}
	return &Client{
		BotType: "bot", base: strings.TrimRight(u.String(), "/") + "/imbot.v2.",
		token: token, ID: id, Portal: u.Host, portalLimits: portals[u.Host],
		http: &http.Client{Timeout: 20 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}, nil
}

func (c *Client) Source() string { return fmt.Sprintf("%s/%d", c.Portal, c.ID) }

type Error struct {
	Code   string
	Status int
	Retry  time.Duration
}

func (e *Error) Error() string {
	if e.Status == 0 {
		return "Bitrix24: " + e.Code
	}
	return fmt.Sprintf("Bitrix24 HTTP %d: %s", e.Status, e.Code)
}

func (e *Error) Fatal() bool {
	switch e.Code {
	case "INVALID_HTTPS", "BOT_NOT_FOUND", "BOT_OWNERSHIP_ERROR", "BOT_TOKEN_NOT_SPECIFIED", "BOT_ID_ERROR", "APP_ID_ERROR":
		return true
	}
	return e.Status == http.StatusUnauthorized
}

func (e *Error) queryTimedOut() bool {
	return e.Status == http.StatusServiceUnavailable && e.Code == "BITRIX_REST_V3_EXCEPTION_LIMITER_QUERYTIMELIMITEXCEPTION"
}

func (e *Error) methodLimited() bool {
	return e.Code == "OPERATION_TIME_LIMIT" || e.Code == "BITRIX_REST_V3_EXCEPTION_RATELIMITEXCEPTION"
}

// A throttle confirms rejection. Retry-After alone says nothing about delivery.
func (e *Error) RateLimited() bool {
	return e.Status == http.StatusTooManyRequests || e.Code == "QUERY_LIMIT_EXCEEDED" || e.methodLimited()
}

var safeCode = regexp.MustCompile("^[A-Za-z0-9_]{1,90}$")
var ErrUnconfirmed = errors.New("Bitrix24 response unconfirmed")
var errPageTooLarge = errors.New("Bitrix24 event page exceeds 16 MiB")
var errPageTimeout = errors.New("Bitrix24 event page exceeded the client deadline")

// Retry a read only when the portal may recover without a configuration change.
func Retryable(err error) bool {
	if errors.Is(err, ErrUnconfirmed) {
		return true
	}
	e, ok := errors.AsType[*Error](err)
	return ok && !e.Fatal() && (e.Retry > 0 || e.Status == http.StatusRequestTimeout || e.Status >= 500)
}

// Reserve a slot without sleeping. A blocked method must not hold up the
// sender or prevent the database from discarding a queued reply on /new.
func (c *Client) reserve(method string) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	next := c.next
	if until := c.blocked[c.base+method]; until.After(next) {
		next = until
	}
	if now.Before(next) {
		return next
	}
	c.next = now.Add(c.gap)
	return time.Time{}
}

func waitUntil(ctx context.Context, next time.Time) error {
	if delay := time.Until(next); delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return ctx.Err()
}

// Before a nonblocking send reservation, let the preceding API call's slot
// expire. Longer portal cooldowns belong to the outbox, outside this wait.
func (c *Client) waitSendGap(ctx context.Context) error {
	c.mu.Lock()
	next := c.next
	c.mu.Unlock()
	if time.Until(next) > c.gap {
		return nil
	}
	return waitUntil(ctx, next)
}

func (c *Client) call(ctx context.Context, method string, args map[string]any, dst any) error {
	for {
		next := c.reserve(method)
		if next.IsZero() {
			return c.do(ctx, method, args, dst)
		}
		if err := waitUntil(ctx, next); err != nil {
			return err
		}
	}
}

// do consumes a slot reserved by call or ReserveSend.
func (c *Client) do(ctx context.Context, method string, args map[string]any, dst any) error {
	args["botId"] = c.ID
	args["botToken"] = c.token
	data, err := json.Marshal(args)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", c.base+method, bytes.NewReader(data))
	if err != nil {
		return errors.New("invalid Bitrix24 request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	res, err := c.http.Do(req)
	// Neither the URL (webhook) nor the HTTP body may enter logs.
	if err != nil {
		if _, badCert := errors.AsType[*tls.CertificateVerificationError](err); badCert || errors.Is(err, http.ErrSchemeMismatch) {
			return &Error{Code: "INVALID_HTTPS"}
		}
		if method == "Event.get" && errors.Is(err, context.DeadlineExceeded) {
			return errPageTimeout
		}
		return ErrUnconfirmed
	}
	defer func() { _ = res.Body.Close() }()
	var envelope struct {
		Result json.RawMessage
		Error  string
	}
	const limit = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	pageTimeout := method == "Event.get" && errors.Is(err, context.DeadlineExceeded)
	if res.StatusCode == http.StatusOK && method == "Event.get" && len(raw) > limit {
		return errPageTooLarge
	}
	// A broken connection can recover. A complete login page or a
	// malformed bot card means validation cannot succeed at this URL.
	if res.StatusCode == http.StatusOK && err != nil {
		if pageTimeout {
			return errPageTimeout
		}
		return ErrUnconfirmed
	}
	valid := err == nil && len(raw) <= limit && json.Unmarshal(raw, &envelope) == nil
	if res.StatusCode == http.StatusOK && !valid {
		return invalidReply(method)
	}
	if res.StatusCode != 200 || envelope.Error != "" {
		e := &Error{Status: res.StatusCode, Code: envelope.Error}
		if !safeCode.MatchString(e.Code) {
			e.Code = "HTTP_ERROR"
		}
		slowBody := pageTimeout && res.StatusCode == http.StatusServiceUnavailable
		switch {
		case e.methodLimited():
			e.Retry = 5 * time.Minute
		case e.RateLimited():
			e.Retry = 2 * time.Second
		}
		if e.Status == http.StatusServiceUnavailable || e.Retry > 0 {
			if h := res.Header.Get("Retry-After"); h != "" {
				if sec, err := strconv.ParseUint(h, 10, 32); err == nil && sec > 0 {
					e.Retry = time.Duration(sec) * time.Second
				} else if date, err := http.ParseTime(h); err == nil && time.Until(date) > 0 {
					e.Retry = time.Until(date)
				}
			}
		}
		if e.Retry > 0 {
			c.mu.Lock()
			until := time.Now().Add(e.Retry)
			if !e.RateLimited() || e.methodLimited() {
				if key := c.base + method; until.After(c.blocked[key]) {
					c.blocked[key] = until
				}
			} else if until.After(c.next) {
				c.next = until
			}
			c.mu.Unlock()
		}
		if slowBody {
			return errPageTimeout
		}
		return e
	}
	if len(envelope.Result) == 0 || string(envelope.Result) == "null" || json.Unmarshal(envelope.Result, dst) != nil {
		return invalidReply(method)
	}
	return nil
}

func invalidReply(method string) error {
	if method == "Bot.get" {
		return &Error{Status: http.StatusOK, Code: "INVALID_BOT_RESPONSE"}
	}
	// A malformed send receipt does not prove that the message failed.
	return ErrUnconfirmed
}

func (c *Client) Validate(ctx context.Context) error {
	var result struct {
		Bot struct {
			ID              int64
			EventMode, Type string
		}
	}
	if err := c.call(ctx, "Bot.get", map[string]any{}, &result); err != nil {
		return err
	}
	if result.Bot.ID != c.ID || result.Bot.EventMode != "fetch" || result.Bot.Type != c.BotType {
		return errors.New("expected owned bot with matching ID, configured type and eventMode fetch")
	}
	return nil
}

const MaxPageSize = 100

type Page struct {
	Events     []Event
	NextOffset int64
	HasMore    bool
}

func (c *Client) Fetch(ctx context.Context, offset int64, limit int) (Page, error) {
	if limit < 1 || limit > MaxPageSize {
		return Page{}, errors.New("invalid event page limit")
	}
	// Only the next offset acknowledges a page. Shrink the same request
	// without skipping events or raising the response size limit.
	for ; ; limit /= 2 {
		var p Page
		err := c.call(ctx, "Event.get", map[string]any{"offset": offset, "limit": limit, "withUserEvents": false}, &p)
		if cancelled := ctx.Err(); cancelled != nil {
			return Page{}, cancelled
		}
		if err == nil || limit == 1 {
			return p, err
		}
		if !errors.Is(err, errPageTooLarge) && !errors.Is(err, errPageTimeout) {
			if apiErr, ok := errors.AsType[*Error](err); !ok || !apiErr.queryTimedOut() {
				return p, err
			}
		}
		// call waits for the method cooldown without blocking outgoing messages.
		slog.Warn("retrying smaller event page", "limit", limit/2, "reason", err)
	}
}

func (p Page) Validate(offset int64) error {
	if offset < 0 || p.Events == nil || p.NextOffset < offset || (len(p.Events) == 0) != (p.NextOffset == offset) {
		return errors.New("invalid event page")
	}
	for _, e := range p.Events {
		if e.EventID <= 0 || e.EventID >= p.NextOffset || e.Type == "" || len(e.Data) == 0 {
			return errors.New("invalid event cursor")
		}
	}
	return nil
}

type Outgoing struct {
	DialogID, Text     string
	ReplyID, CommandID int64
	TemplateID         string
}

// Chat.User.list has no pagination. Only positively identified members
// can receive a mention. A missing member or lookup failure stays plain text.
func (c *Client) MemberName(ctx context.Context, dialog string, id int64) string {
	if id <= 0 || id == c.ID || !strings.HasPrefix(dialog, "chat") {
		return ""
	}
	var users []struct {
		ID                     int64
		Name, Type             string
		Active, Bot, Connector bool
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	args := map[string]any{"dialogId": dialog, "limit": 200, "order": map[string]string{"lastSendMessageId": "DESC"}}
	err := c.call(ctx, "Chat.User.list", args, &users)
	if c.waitSendGap(ctx) != nil || err != nil {
		return ""
	}
	for _, u := range users {
		if u.ID == id && u.Active && !u.Bot && !u.Connector && u.Type == "user" {
			return strings.TrimSpace(u.Name)
		}
	}
	return ""
}

func UsesCommandAnswer(dialog string, commandID int64) bool {
	// Command.answer can silently drop group replies after ten minutes.
	return commandID > 0 && !strings.HasPrefix(dialog, "chat")
}

func sendMethod(m Outgoing) string {
	if UsesCommandAnswer(m.DialogID, m.CommandID) {
		return "Command.answer"
	}
	return "Chat.Message.send"
}

// ReserveSend returns zero when the caller can send immediately.
func (c *Client) ReserveSend(m Outgoing) time.Time { return c.reserve(sendMethod(m)) }

func (c *Client) SendReserved(ctx context.Context, m Outgoing) (int64, error) {
	method := sendMethod(m)
	fields := map[string]any{"message": m.Text, "urlPreview": false}
	args := map[string]any{"dialogId": m.DialogID, "fields": fields}
	if method == "Command.answer" {
		args["commandId"] = m.CommandID
		args["messageId"] = m.ReplyID
		var r struct{ Result bool }
		if err := c.do(ctx, method, args, &r); err != nil {
			return 0, err
		}
		if !r.Result {
			return 0, ErrUnconfirmed
		}
		return 0, nil
	}
	if m.TemplateID != "" {
		fields["templateId"] = m.TemplateID
	}
	if m.ReplyID > 0 {
		fields["replyId"] = m.ReplyID
	}
	var result struct{ ID int64 }
	if err := c.do(ctx, method, args, &result); err != nil {
		return 0, err
	}
	if result.ID <= 0 {
		return 0, ErrUnconfirmed
	}
	return result.ID, nil
}

// Download follows only a same-portal HTTPS file URL, with no redirects.
func (c *Client) Download(ctx context.Context, id, limit int64) ([]byte, error) {
	if limit <= 0 || limit > 100<<20 || id <= 0 {
		return nil, ErrUnconfirmed
	}
	var file struct{ DownloadURL string }
	if err := c.call(ctx, "File.download", map[string]any{"fileId": id}, &file); err != nil {
		return nil, err
	}
	u, err := url.Parse(file.DownloadURL)
	if err != nil || u.Scheme != "https" || u.User != nil || config.NormalizeHost(u) != nil || !strings.EqualFold(u.Host, c.Portal) {
		return nil, ErrUnconfirmed
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, ErrUnconfirmed
	}
	response, err := c.http.Do(req)
	if err != nil {
		return nil, ErrUnconfirmed
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, ErrUnconfirmed
	}
	if response.ContentLength > limit {
		return nil, &http.MaxBytesError{Limit: limit}
	}
	data, err := io.ReadAll(http.MaxBytesReader(nil, response.Body, limit))
	if size, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return nil, size
	}
	if err != nil {
		return nil, ErrUnconfirmed
	}
	return data, nil
}

// Never delay a reply or polling to send a best-effort indicator.
func (c *Client) Notify(ctx context.Context, dialog string) {
	const method = "Chat.InputAction.notify"
	if !c.reserve(method).IsZero() {
		return
	}
	var result json.RawMessage
	_ = c.do(ctx, method, map[string]any{"dialogId": dialog, "statusMessageCode": "IMBOT_AGENT_ACTION_GENERATING", "duration": 25}, &result)
}
