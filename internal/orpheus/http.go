// Package orpheus sends the Bitrix24 connector's durable jobs to Orpheus.
package orpheus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/config"
	api "github.com/orpheus-agents/orpheus/client"
)

// Operation is stored before a POST, without headers and credentials.
type Operation struct {
	Key                    uuid.UUID
	Namespace, ExternalKey string
	SessionID, RunID       uuid.UUID
	Body                   []byte
}

type Client struct {
	api, stream *api.Client
}

func ValidateAPIKey(key string) error {
	if strings.TrimSpace(key) == "" || strings.IndexFunc(key, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0 {
		return errors.New("invalid ORPHEUS_API_KEY: expected a nonblank key without control characters")
	}
	return nil
}

func New(endpoint, secret string) (*Client, error) {
	if err := ValidateAPIKey(secret); err != nil {
		return nil, err
	}
	base, err := url.ParseRequestURI(endpoint)
	if err != nil || config.NormalizeHost(base) != nil || (base.Scheme != "https" && base.Scheme != "http") || base.User != nil || base.RawQuery != "" || base.ForceQuery || strings.Contains(endpoint, "#") {
		return nil, errors.New("invalid Orpheus configuration")
	}
	transport := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client, err := api.NewClient(base.String(), api.WithHTTPClient(transport), api.WithRequestEditorFn(func(_ context.Context, req *http.Request) error {
		req.Header.Set("Authorization", "Bearer "+secret)
		// Only the durable dialog operation may replay a POST.
		req.GetBody = nil
		return nil
	}))
	if err != nil {
		return nil, errors.New("invalid Orpheus settings")
	}
	// The stream has its own heartbeat timeout instead of a request deadline.
	stream := *client
	stream.Client = &http.Client{CheckRedirect: transport.CheckRedirect}
	return &Client{api: client, stream: &stream}, nil
}

type Error struct {
	Status int
	Code   string
}

func (e *Error) Error() string { return fmt.Sprintf("Orpheus returned %d (%s)", e.Status, e.Code) }

// Rejected identifies a definitive client error. A timeout, rate limit or
// busy session may resolve without a change to the original request.
func Rejected(err error) bool {
	e, ok := errors.AsType[*Error](err)
	return ok && e.Status >= 400 && e.Status < 500 && e.Status != 408 && e.Status != 429 && e.Code != "session_busy"
}

var serviceCode = regexp.MustCompile("^[a-z][a-z0-9_]{0,100}$")
var errResponse = errors.New("inconsistent Orpheus response")

// SafeCode never exposes raw harness output or credentials in a chat.
func SafeCode(code string) string {
	if serviceCode.MatchString(code) {
		return code
	}
	return ""
}

func responseError(res *http.Response) error {
	var problem api.ErrorResponse
	code := "unexpected_response"
	if json.NewDecoder(io.LimitReader(res.Body, 65536)).Decode(&problem) == nil && serviceCode.MatchString(problem.Error.Code) {
		code = problem.Error.Code
	}
	return &Error{Status: res.StatusCode, Code: code}
}

func read(res *http.Response, err error, dst any, expected ...int) error {
	if err != nil {
		return err
	}
	err = decodeResponse(res, dst, expected)
	_ = res.Body.Close()
	return err
}

func decodeResponse(res *http.Response, dst any, expected []int) error {
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return responseError(res)
	}
	if !slices.Contains(expected, res.StatusCode) {
		return errResponse
	}
	const maxReply = 32 << 20
	b, err := io.ReadAll(io.LimitReader(res.Body, maxReply+1))
	if err != nil {
		return err
	}
	if len(b) > maxReply {
		return errResponse
	}
	return json.Unmarshal(b, dst)
}

func (c *Client) Submit(ctx context.Context, op Operation) (a api.Accepted, err error) {
	if op.Key == uuid.Nil || !json.Valid(op.Body) || (op.RunID != uuid.Nil && op.SessionID == uuid.Nil) {
		return a, errors.New("incomplete persisted request")
	}
	r, err := c.post(ctx, op)
	if err = read(r, err, &a, http.StatusAccepted); err != nil {
		return a, err
	}
	if a.MessageID == uuid.Nil || !op.matches(a.SessionID, a.RunID) {
		return api.Accepted{}, errResponse
	}
	return a, nil
}

func (c *Client) post(ctx context.Context, op Operation) (*http.Response, error) {
	key := op.Key.String()
	data := bytes.NewReader(op.Body)
	const jsonType = "application/json"
	switch {
	case op.RunID != uuid.Nil:
		return c.api.SendMessageWithBody(ctx, op.SessionID, op.RunID, &api.SendMessageParams{IdempotencyKey: &key}, jsonType, data)
	case op.SessionID != uuid.Nil:
		return c.api.CreateRunWithBody(ctx, op.SessionID, &api.CreateRunParams{IdempotencyKey: &key}, jsonType, data)
	default:
		return c.api.CreateSessionWithBody(ctx, &api.CreateSessionParams{IdempotencyKey: &key}, jsonType, data)
	}
}

func (op Operation) matches(session, run uuid.UUID) bool {
	return session != uuid.Nil && run != uuid.Nil && (op.SessionID == uuid.Nil || op.SessionID == session) && (op.RunID == uuid.Nil || op.RunID == run)
}

func (c *Client) Run(ctx context.Context, session, run uuid.UUID) (v api.Run, err error) {
	r, err := c.api.GetRun(ctx, session, run)
	err = read(r, err, &v, http.StatusOK)
	if err == nil && (v.ID != run || v.SessionID != session || !v.Status.Valid()) {
		err = errResponse
	}
	return v, err
}

func (c *Client) Cancel(ctx context.Context, session, run uuid.UUID) (v api.Cancelled, err error) {
	r, err := c.api.CancelRun(ctx, session, run)
	err = read(r, err, &v, http.StatusOK, http.StatusAccepted)
	if err == nil && (v.RunID != run || !v.Status.Valid()) {
		err = errResponse
	}
	return v, err
}

type page[T any] struct {
	Items []T             `json:"items"`
	Tail  json.RawMessage `json:"next_cursor"`
}

// Require one complete page. An ambiguous match must never select a run to cancel.
func (result page[T]) single() (*T, error) {
	if string(result.Tail) != "null" || result.Items == nil || len(result.Items) > 1 {
		return nil, errResponse
	}
	if len(result.Items) == 0 {
		return nil, nil
	}
	return &result.Items[0], nil
}

func (c *Client) FindRun(ctx context.Context, op Operation) (*api.Run, error) {
	if op.Namespace == "" || op.ExternalKey == "" || op.Key == uuid.Nil || op.RunID != uuid.Nil {
		return nil, errors.New("missing run identity")
	}
	fingerprint := op.Key.String()
	query := api.ListAllRunsParams{InputFingerprint: &fingerprint, Namespace: &op.Namespace, ExternalKey: &op.ExternalKey, Limit: new(2)}
	r, err := c.api.ListAllRuns(ctx, &query)
	var runs page[api.Run]
	if err := read(r, err, &runs, http.StatusOK); err != nil {
		return nil, err
	}
	run, err := runs.single()
	if run != nil && (!run.Status.Valid() || !op.matches(run.SessionID, run.ID) || run.InputFingerprint == nil || *run.InputFingerprint != fingerprint) {
		return nil, errResponse
	}
	return run, err
}

func (c *Client) FindMessage(ctx context.Context, op Operation) (*api.Message, error) {
	if op.RunID == uuid.Nil || op.SessionID == uuid.Nil || op.Key == uuid.Nil {
		return nil, errors.New("missing clarification identity")
	}
	fingerprint := op.Key.String()
	query := api.GetHistoryParams{RunID: &op.RunID, MessageExternalKey: &fingerprint, Limit: new(2)}
	r, err := c.api.GetHistory(ctx, op.SessionID, &query)
	var messages page[api.MessageItem]
	if err := read(r, err, &messages, http.StatusOK); err != nil {
		return nil, err
	}
	row, err := messages.single()
	if row == nil {
		return nil, err
	}
	m := &row.Message
	if row.Type != "message" || m.Role != api.User || !op.matches(m.SessionID, m.RunID) || m.ID == uuid.Nil || m.ExternalKey == nil || *m.ExternalKey != fingerprint {
		return nil, errResponse
	}
	return m, nil
}

func (c *Client) Session(ctx context.Context, id uuid.UUID) (api.Session, error) {
	var s api.Session
	res, err := c.api.GetSession(ctx, id)
	if err := read(res, err, &s, http.StatusOK); err != nil {
		return s, err
	}
	if s.ID != id {
		return api.Session{}, errResponse
	}
	return s, nil
}
