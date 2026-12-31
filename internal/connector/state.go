package connector

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/config"
	"github.com/orpheus-agents/orpheus-b24/internal/localize"
	"github.com/orpheus-agents/orpheus-b24/internal/orpheus"
	"github.com/orpheus-agents/orpheus-b24/internal/sandbox"
	api "github.com/orpheus-agents/orpheus/client"
)

type queuedMessage struct {
	Received int64
	Context  []record `json:",omitempty"`
	Input    bitrix24.Input
}

// A request owns a nonempty, ordered batch. Retry policy applies to the whole batch.
type request struct {
	Messages    []queuedMessage
	WaitForEnd  bool
	Transferred bool
}

type record struct {
	Role, Text  string
	Name        string  `json:",omitempty"`
	Sent        int64   `json:",omitempty"`
	Files       []int64 `json:",omitempty"`
	ID, Author  int64
	Turn        int64
	AnswerOrder int64 `json:",omitempty"`
}

type answerPart struct {
	ID    uuid.UUID
	Index int
	Text  string
}

// Orpheus can amend an answer and repeat its last part in final_message.
func (s *state) addAnswer(m api.Message) {
	if strings.TrimSpace(m.Text) == "" {
		return
	}
	index := math.MaxInt
	if m.Position != nil {
		index = m.Position.ItemIndex
	}
	text := strings.ReplaceAll(m.Text, "\x00", "�")
	for i := range s.Answers {
		part := &s.Answers[i]
		if part.ID == m.ID {
			part.Text = text
			if m.Position != nil {
				part.Index = index
			}
			return
		}
	}
	s.Answers = append(s.Answers, answerPart{ID: m.ID, Index: index, Text: text})
}

func (s *state) answerText(final *api.Message) string {
	if final != nil {
		s.addAnswer(*final)
	}
	slices.SortStableFunc(s.Answers, func(a, b answerPart) int { return cmp.Compare(a.Index, b.Index) })
	parts := make([]string, len(s.Answers))
	for i, part := range s.Answers {
		parts[i] = part.Text
	}
	return strings.Join(parts, "\n\n")
}

type submission struct {
	ContextTokens  int
	ContextAuthors []int64           `json:",omitempty"`
	Import         *sandbox.Manifest `json:",omitempty"`
	Op             orpheus.Operation
	Request        request
	Version        string
	Target         config.Target
	MaxTokens      int64
	Attempts       int
	Unsent         bool // Only true until the first dispatch transaction commits.
}

type follow struct {
	MessageID      uuid.UUID
	Request        request
	Op             orpheus.Operation
	Version        string
	Delivery       api.MessageDeliveryStatus
	Reason         string
	ReceiptOnly    bool
	LookupAttempts int
	Withdrawn      bool
	Checked        bool
}

func confirmed(m api.Message) bool {
	return m.DeliveryStatus != nil && (*m.DeliveryStatus == api.MessageDeliveryStatusDelivered || *m.DeliveryStatus == api.MessageDeliveryStatusRejected)
}

// Both the stream and the history lookup can confirm a clarification.
func (f *follow) receipt(m api.Message) {
	f.MessageID = m.ID
	f.Delivery = *m.DeliveryStatus
	f.Reason = ""
	if m.Error != nil {
		f.Reason = m.Error.Code
	}
}

type state struct {
	Workflow, Dialog  string
	Choice            config.Target
	Generation        int64
	Turn              int64
	Version           string
	Session           uuid.UUID
	Run               uuid.UUID `json:",omitzero"`
	Status            api.RunStatus
	Stopped           bool
	Cursor            int64
	Tokens, RunTokens int64
	LastRun           uuid.UUID
	LastRunTokens     int64
	MaxTokens         int64
	Profile           string
	LastProgress      uuid.UUID
	Answers           []answerPart
	Completion        *api.Run `json:",omitempty"`
	Anchor            int64
	History           []record
	Discussion        []record `json:",omitempty"`
	budget            int
	Queue             []request
	Pending           *submission
	Follow            []follow
	Cancel            *orpheus.Operation
	CancelChecks      int
	CancelRequested   bool
}

func (s *state) active() bool { return s.Run != uuid.Nil }

// A finished run can retain its ID while we collect the remaining answer parts.
func (s *state) canReportProgress() bool {
	return s.active() && s.Cancel == nil && s.Status != api.RunStatusFinalizing &&
		s.Status != api.RunStatusCancelling && len(s.Answers) == 0
}

func (s *state) hasWork() bool {
	return s.active() || s.Pending != nil || s.Cancel != nil || len(s.Queue) > 0 ||
		slices.ContainsFunc(s.Follow, func(f follow) bool { return !f.Withdrawn })
}

func (s *state) dropSession() {
	s.Session = uuid.Nil
	s.Completion = nil
	s.Cursor = 0
	s.Version = ""
	s.Tokens = 0
	s.RunTokens = 0
	s.LastRun = uuid.Nil
	s.LastRunTokens = 0
	s.MaxTokens = 0
	s.Profile = ""
}

func (s *state) remember(rec record) {
	// Receipts may arrive out of order, including progress already published
	// before the final answer was assembled.
	i := len(s.History)
	for i > 0 {
		prev := s.History[i-1]
		if prev.Turn < rec.Turn || prev.Turn == rec.Turn && (prev.Role != "previous_agent_answer" ||
			rec.Role == "previous_agent_answer" && prev.AnswerOrder <= rec.AnswerOrder) {
			break
		}
		i--
	}
	s.History = slices.Insert(s.History, i, rec)
	s.History = fitContext(s.History, s.budget)
}

func (s *state) key() string { return s.Workflow + "/" + s.Dialog }

// Keep the original key for stream and history receipts, never for a new POST.
func (s *state) trackReceipt(p *submission, messageID uuid.UUID) {
	op := p.Op
	op.Body = nil
	s.Follow = append(s.Follow, follow{MessageID: messageID, Op: op, Request: p.Request, Version: p.Version})
}

func (s *state) stop(reset bool) {
	if s.Cancel == nil && s.Completion == nil {
		if s.active() {
			s.Cancel = &orpheus.Operation{SessionID: s.Session, RunID: s.Run}
		} else if s.Pending != nil && !s.Pending.Unsent && s.Pending.Op.RunID == uuid.Nil {
			op := s.Pending.Op
			op.Body = nil
			s.Cancel = &op
		}
	}
	s.Queue = nil
	if reset {
		s.Follow = nil
	} else {
		// Keep receipts for history only. A stopped clarification must
		// never become a new task, even if its POST is still in flight.
		if p := s.Pending; p != nil && !p.Unsent && p.Op.RunID != uuid.Nil {
			s.trackReceipt(p, uuid.Nil)
		}
		for i := range s.Follow {
			s.Follow[i].Withdrawn = true
		}
	}
	// Keep only a run creation awaiting acceptance. A clarification targets
	// an existing run and its late acknowledgement must not restore it.
	if p := s.Pending; !reset && p != nil && p.Op.RunID == uuid.Nil && s.Cancel != nil && p.Op.Key == s.Cancel.Key {
		s.Pending.Op.Body = nil
	} else {
		s.Pending = nil
	}
	// /stop keeps the binding until the stream or the cancellation lookup wins.
	if reset {
		s.Run = uuid.Nil
		s.Answers = nil
		s.LastProgress = uuid.Nil
		s.Choice = config.Target{}
		s.Generation++
		s.Anchor = 0
		s.History = nil
		s.Discussion = nil
		s.dropSession()
		s.Status = ""
	}
}

func (s *state) reusable(w *config.Workflow) bool {
	return s.Session != uuid.Nil && s.Version == w.Version && s.Tokens < w.MaxTokens
}

// Return the number of queue entries consumed, including rejected inputs.
// A batch requeued after a transfer already occupies a single entry.
func (s *state) prepare(w *config.Workflow, portal string, lang *localize.Catalog, canImport bool) (*submission, string, int) {
	req, take := s.batch(w)
	count := req.fileCount()
	if count > 0 && w.BeforeRun == "" {
		return nil, lang.Text("files_disabled"), take
	}
	if count > w.Files.MaxCount {
		return nil, lang.Format("files_limit", localize.Data{Limit: int64(w.Files.MaxCount)}), take
	}
	target, problem := s.selectTarget(w, req.Messages[0].Input.Text)
	if problem != "" {
		return nil, lang.Text(problem), 1
	}
	reusable := s.reusable(w)
	if s.active() {
		canContinue := reusable && !s.Stopped
		if !canContinue || s.Status != api.RunStatusRunning || count > 0 && (!canImport || req.WaitForEnd) {
			if count > 0 && !req.WaitForEnd {
				// Freeze the batch across reloads. A starting run can still
				// receive it once the sandbox is ready.
				starting := s.Status == api.RunStatusAccepted || s.Status == api.RunStatusStarting
				req.WaitForEnd = !starting || !canContinue || !canImport
				s.Queue = slices.Replace(s.Queue, 0, take, req)
			}
			return nil, "", 0
		}
	} else if !reusable {
		s.dropSession()
	}
	op := orpheus.Operation{
		Key: uuid.New(), SessionID: s.Session, RunID: s.Run,
		Namespace:   "bitrix24/" + w.ID,
		ExternalKey: fmt.Sprintf("%s/%d/%s/%d", portal, w.Bot.ID, s.key(), s.Generation),
	}
	p := &submission{Unsent: true, Op: op, Request: req, Version: w.Version, Target: target, MaxTokens: w.MaxTokens, ContextTokens: w.ContextTokens}
	rows := s.inputRows(w, req)
	for len(rows) > 0 {
		messages, manifest := p.renderMessages(w, portal, op.Key.String(), s.Dialog, rows, s.active())
		if len(messages) == 0 {
			break
		}
		if problem := p.encode(w, messages, manifest); problem != "" {
			return nil, lang.Text(problem), take
		}
		if len(p.Op.Body) <= 1<<20 {
			return p, "", take
		}
		// JSON escaping can exceed the estimate. Retry with only the requests.
		reduced := slices.DeleteFunc(rows, func(r record) bool { return r.Role != "request" })
		if len(reduced) == len(rows) {
			break
		}
		rows = reduced
	}
	return nil, lang.Text("too_large"), take
}

func (p *submission) encode(w *config.Workflow, messages []api.TextMessage, manifest sandbox.Manifest) string {
	op := &p.Op
	key := op.Key.String()
	var body any
	if op.RunID != uuid.Nil {
		body = api.SendMessage{Messages: messages}
		if len(manifest.Files) > 0 {
			p.Import = &manifest
		}
	} else {
		var env *map[string]string
		if w.BeforeRun != "" {
			data, err := json.Marshal(manifest)
			if err != nil {
				return "files_failed"
			}
			env = &map[string]string{"B24_INPUT_MANIFEST": string(data)}
		}
		var services *[]string
		if len(manifest.Files) > 0 {
			services = &[]string{w.Files.Service}
		}
		if op.SessionID != uuid.Nil {
			body = api.CreateRun{Messages: messages, InputFingerprint: &key, Env: env, Services: services}
		} else {
			body = api.CreateSession{
				Namespace: &op.Namespace, ExternalKey: &op.ExternalKey, AllowMultipleRuns: new(true),
				InputFingerprint: &key, Messages: messages, Env: env, Services: services,
				Configuration: sessionConfig(w, p.Target),
			}
		}
	}
	data, err := json.Marshal(body)
	if err != nil {
		return "request_failed"
	}
	op.Body = data
	return ""
}

func sessionConfig(w *config.Workflow, target config.Target) api.ConfigurationInput {
	box := api.SandboxInput{Template: target.Template}
	if len(w.EnvFrom) > 0 {
		box.EnvFrom = &w.EnvFrom
	}
	if len(w.Services) > 0 {
		box.Services = &w.Services
	}
	var hooks *api.HooksInput
	if w.BeforeRun != "" {
		hooks = &api.HooksInput{BeforeRun: &w.BeforeRun, TimeoutSeconds: &w.HookTimeout}
	}
	return api.ConfigurationInput{
		Agent:   api.AgentInput{Profile: target.Profile, Instructions: &w.Instructions},
		Sandbox: box,
		Hooks:   hooks,
		Limits:  &api.LimitsInput{RunTimeoutSeconds: &w.Timeout, MaxSessionTokens: &w.MaxTokens},
	}
}

func requestText(m bitrix24.Input) string {
	if m.Reply <= 0 || m.Quote == "" {
		return m.Text
	}
	quote, _ := json.Marshal(m.Quote)
	return fmt.Sprintf("%s\n\n> Quoted message %d, author %d: %s", m.Text, m.Reply, m.ReplyAuthor, quote)
}

func (s *state) accept(p *submission, a api.Accepted) {
	s.Pending = nil
	if p.Op.RunID != uuid.Nil {
		s.trackReceipt(p, a.MessageID)
		return
	}
	s.Session = a.SessionID
	s.Run = a.RunID
	s.Turn++
	s.Status = api.RunStatusAccepted
	s.Stopped = false
	s.Version = p.Version
	s.Profile = p.Target.Profile
	s.Choice = p.Target
	s.MaxTokens = p.MaxTokens
	s.RunTokens = 0
	s.LastProgress = uuid.Nil
	s.Answers = nil
	s.Anchor = p.Request.Messages[0].Input.ID
	s.rememberRequest(p.Request)
}

func (s *state) observeRun(r api.Run) {
	s.Status = r.Status
	s.Stopped = r.StopReason != nil && *r.StopReason != ""
	s.account(&s.RunTokens, r.Usage.TotalTokens)
}

func (s *state) account(previous *int64, total int64) {
	if total > *previous {
		s.Tokens += total - *previous
		*previous = total
	}
}

func limitNotice(r api.Run) string {
	if r.Status == api.RunStatusCancelled && r.StopReason != nil {
		switch *r.StopReason {
		case api.RunTimeout:
			return "timeout"
		case api.TokenLimit:
			return "budget"
		}
	}
	return ""
}

func (s *state) finish(r api.Run, lang *localize.Catalog) string {
	stopping := s.Cancel != nil && s.Cancel.RunID == r.ID && s.Cancel.SessionID == r.SessionID
	if stopping {
		s.clearCancel()
	}
	s.observeRun(r)
	if !terminal(r.Status) {
		return ""
	}
	if s.Completion != nil {
		if r.FinalMessage == nil {
			r.FinalMessage = s.Completion.FinalMessage
		}
		s.Completion = nil
	}
	s.LastRun, s.LastRunTokens = r.ID, s.RunTokens
	s.Run = uuid.Nil
	if r.Error != nil && (r.Error.Code == "context_lost" || r.Error.Code == "sandbox_lost") || r.StopReason != nil && *r.StopReason == "token_limit" {
		s.dropSession()
	}
	answer := s.answerText(r.FinalMessage)
	if r.Status == api.RunStatusFailed {
		return answer
	}
	if r.Status == api.RunStatusCancelled {
		if notice := limitNotice(r); notice != "" {
			return lang.Format(notice, localize.Data{Answer: answer})
		}
		if answer != "" || stopping {
			return answer
		}
		return lang.Text("cancelled")
	}
	if answer != "" {
		return answer
	}
	return lang.Text("empty")
}

func (s *state) selectTarget(w *config.Workflow, text string) (config.Target, string) {
	base := config.Target{Profile: w.Profile, Template: w.Template}
	if s.Choice.Profile != "" {
		if !slices.Contains(w.Targets(), s.Choice) {
			return config.Target{}, "target_removed"
		}
		return s.Choice, ""
	}
	if len(w.ProfileByTag) == 0 {
		return base, ""
	}
	var selected config.Target
	for _, tag := range bitrix24.Tags(text) {
		target, found := w.ProfileByTag[tag]
		if !found {
			continue
		}
		if selected.Profile != "" && selected != target {
			return config.Target{}, "conflicting_tags"
		}
		selected = target
	}
	if selected.Profile != "" {
		return selected, ""
	}
	return base, ""
}
