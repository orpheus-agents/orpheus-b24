package bitrix24

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBotAndSending(t *testing.T) {
	const template = "982330fc-3ab5-4c80-a69b-e495de900a60"
	var reply string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data map[string]any
		if !strings.HasPrefix(r.URL.Path, "/rest/1/test_webhook/imbot.v2.") || r.Method != "POST" || json.NewDecoder(r.Body).Decode(&data) != nil || data["botToken"] != "private" || data["botId"] != float64(42) {
			t.Error("wrong credentials or method")
		}
		fields, _ := data["fields"].(map[string]any)
		switch {
		case strings.HasSuffix(r.URL.Path, "Command.answer"):
			if _, found := fields["templateId"]; found || data["commandId"] != float64(51) {
				t.Error("unexpected command parameters")
			}
		case strings.HasSuffix(r.URL.Path, "Chat.Message.send"):
			if fields["templateId"] != template {
				t.Error("lost message templateId")
			}
		}
		_, _ = fmt.Fprint(w, reply)
	}))
	defer srv.Close()
	cl, err := New(srv.URL+"/rest/1/test_webhook/", "private", 42)
	if err != nil {
		t.Fatal(err)
	}
	cl.http.Transport = srv.Client().Transport
	cl.gap = 0
	ctx := context.Background()
	reply = `{"result":{"bot":{"id":42,"type":"bot"}}}`
	if cl.Validate(ctx) == nil {
		t.Fatal("short bot card accepted")
	}
	reply = `{"result":{"bot":{"id":42,"type":"bot","eventMode":"fetch"}}}`
	if e := cl.Validate(ctx); e != nil {
		t.Fatal(e)
	}
	reply = `{"result":{"bot":{"id":42,"type":"supervisor","eventMode":"fetch"}}}`
	if cl.Validate(ctx) == nil {
		t.Fatal("unconfigured supervisor")
	}
	cl.BotType = "supervisor"
	if err := cl.Validate(ctx); err != nil {
		t.Fatal(err)
	}
	reply = `{"result":{"id":55}}`
	msg := Outgoing{DialogID: "chat1", ReplyID: 7, Text: "text", TemplateID: template}
	if id, err := cl.SendReserved(ctx, msg); err != nil || id != 55 {
		t.Fatal(id, err)
	}
	reply = `{"result":{"result":true}}`
	msg.DialogID = "7"
	msg.CommandID = 51
	if id, err := cl.SendReserved(ctx, msg); err != nil || id != 0 {
		t.Fatal(id, err)
	}
	reply = `{"error":"QUERY_LIMIT_EXCEEDED","error_description":"private"}`
	_, err = cl.SendReserved(ctx, msg)
	if e, ok := errors.AsType[*Error](err); !ok || e.Retry < time.Second || strings.Contains(err.Error(), "private") {
		t.Fatal(err)
	}
}

func TestInvalidHTTPSStopsBotChecks(t *testing.T) {
	for _, mode := range []string{"plain-http", "untrusted-certificate"} {
		t.Run(mode, func(t *testing.T) {
			srv := httptest.NewUnstartedServer(http.NotFoundHandler())
			srv.Config.ErrorLog = log.New(io.Discard, "", 0)
			if mode == "plain-http" {
				srv.Start()
			} else {
				srv.StartTLS()
			}
			defer srv.Close()
			c, err := New("https://"+srv.Listener.Addr().String()+"/rest/1/private/", "token", 42)
			if err != nil {
				t.Fatal(err)
			}
			c.gap = 0
			err = c.Validate(t.Context())
			if Retryable(err) || err == nil || !strings.Contains(err.Error(), "HTTPS") || strings.Contains(err.Error(), "private") {
				t.Fatal("bot validation", err)
			}
			_, err = c.Fetch(t.Context(), 0, MaxPageSize)
			if e, ok := errors.AsType[*Error](err); !ok || !e.Fatal() {
				t.Fatal("polling", err)
			}
		})
	}
}

func TestForwardDoesNotAddressBot(t *testing.T) {
	for _, chat := range []string{`"type":"chat","dialogId":"chat8"`, `"type":"private","dialogId":"3"`} {
		for _, kind := range []string{Add, Edit, Command} {
			for _, forwarded := range []string{"null", `{"id":"7/4","userId":11}`} {
				raw := fmt.Sprintf(`{"bot":{"id":42},"user":{"id":3},"chat":{"id":8,%s},"command":{"id":1,"command":"stop"},"message":{"id":5,"chatId":8,"authorId":3,"text":"[USER=42]Bot[/USER] /stop","params":{"REPLY_ID":"7","FILE_ID":["6"]},"forward":%s}}`, chat, forwarded)
				if _, ok := (Event{Type: kind, Data: json.RawMessage(raw)}).Decode(42); ok != (forwarded == "null") {
					t.Errorf("unexpected routing for %s, %s, forward=%s", chat, kind, forwarded)
				}
			}
		}
	}
}
func TestDecode(t *testing.T) {
	for _, tc := range []struct {
		text    string
		mention bool
	}{
		{"[USER=42]Bot[/USER] hi", true}, {"[USER=420]Bot[/USER]", false}, {"[code][USER=42]Bot[/USER][/code]", false}, {">>[user=42]bot[/user]", false}, {"[USER=all]all[/USER]", false},
	} {
		evt := Event{Type: Add, Data: json.RawMessage(fmt.Sprintf(`{"bot":{"id":42},"user":{"id":3},"message":{"chatId":8,"id":5,"authorId":3,"text":%q,"params":{"FILE_ID":["45",23],"REPLY_ID":"900"}},"chat":{"id":8,"dialogId":"chat8","type":"chat"}}`, tc.text))}
		m, ok := evt.Decode(42)
		if !ok || m.Mention != tc.mention || m.Reply != 900 || len(m.Files) != 2 || m.Files[0] != 45 {
			t.Fatal(m)
		}
		if _, ok := evt.Decode(99); ok {
			t.Fatal("wrong bot")
		}
		evt.Data = json.RawMessage(strings.Replace(string(evt.Data), "chat8", "chat9", 1))
		if _, ok := evt.Decode(42); ok {
			t.Fatal("wrong destination")
		}
	}
}
func TestParts(t *testing.T) {
	for _, n := range []int{19999, 20000, 20001, 40001} {
		txt := strings.Repeat("ё", n-1) + "🙂"
		parts := Parts(txt, nil)
		if strings.Join(parts, "") != txt || len(parts) != (n+19999)/20000 {
			t.Fatal(n)
		}
	}
	if strings.Contains(Parts("[USER=all]Все[/USER] [SEND=/stop]", nil)[0], "[") {
		t.Fatal("active markup")
	}
}

func TestReplyUsesOriginalChatOnly(t *testing.T) {
	for _, chat := range []int64{7, 8} {
		raw := fmt.Sprintf(`{"bot":{"id":42},"user":{"id":10},"chat":{"id":7,"dialogId":"chat7","type":"chat"},"message":{"id":53,"chatId":7,"authorId":10,"text":"more","params":{"REPLY_ID":50}},"additionalMessages":[{"id":50,"chatId":%d,"authorId":42,"text":"answer"}]}`, chat)
		in, ok := (Event{Type: Add, Data: json.RawMessage(raw)}).Decode(42)
		if !ok || in.Dialog != "chat7" || (in.ReplyAuthor == 42) != (chat == 7) || (in.Quote == "answer") != (chat == 7) {
			t.Fatal(in)
		}
	}
}

func TestServiceUnavailableRetryAfter(t *testing.T) {
	for _, header := range []string{"10", time.Now().Add(time.Minute).UTC().Format(http.TimeFormat), "invalid", ""} {
		t.Run(header, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", header)
				http.Error(w, "maintenance", http.StatusServiceUnavailable)
			}))
			defer srv.Close()
			c, err := New(srv.URL+"/rest/1/test/", "test", 42)
			if err != nil {
				t.Fatal(err)
			}
			c.http.Transport = srv.Client().Transport
			_, err = c.SendReserved(t.Context(), Outgoing{DialogID: "1", Text: "one"})
			e, ok := errors.AsType[*Error](err)
			if !ok || e.Status != http.StatusServiceUnavailable {
				t.Fatal(err)
			}
			switch header {
			case "10":
				if e.Retry != 10*time.Second {
					t.Fatal("ignored delay", e.Retry)
				}
			case "", "invalid":
				if e.Retry != 0 {
					t.Fatal("unexpected delay", e.Retry)
				}
			default:
				if e.Retry < 30*time.Second || e.Retry > time.Minute {
					t.Fatal("ignored date", e.Retry)
				}
			}
		})
	}
}

func TestPortalLimits(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "Event.get") {
			w.Header().Set("Retry-After", "240")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":"BITRIX_REST_V3_EXCEPTION_RATELIMITEXCEPTION"}`)
			return
		}
		w.Header().Set("Retry-After", "90")
		w.WriteHeader(http.StatusServiceUnavailable)
		if strings.Contains(r.URL.Path, "/first/") {
			_, _ = io.WriteString(w, `{"error":"OPERATION_TIME_LIMIT"}`)
		} else {
			_, _ = io.WriteString(w, `{"error":"QUERY_LIMIT_EXCEEDED"}`)
		}
	}))
	defer srv.Close()
	portals := Portals{}
	client := func(host, hook string, id int64) *Client {
		c, err := portals.New(host+"/rest/1/"+hook+"/", "test", id)
		if err != nil {
			t.Fatal(err)
		}
		c.http.Transport = srv.Client().Transport
		return c
	}
	a := client(srv.URL, "first", 1)
	b := client(srv.URL, "second", 2)
	other := client("https://other.invalid", "first", 3)
	msg := Outgoing{DialogID: "1", Text: "ready"}
	a.gap = time.Minute
	if !a.ReserveSend(msg).IsZero() || time.Until(b.reserve("Event.get")) < 50*time.Second || !other.ReserveSend(msg).IsZero() {
		t.Fatal("request gap must cover exactly one portal")
	}
	a.next, a.gap, other.gap, other.next = time.Time{}, 0, 0, time.Time{}
	if _, err := b.Fetch(t.Context(), 0, MaxPageSize); err == nil {
		t.Fatal("expected a REST 3.0 resource limit")
	}
	if delay := time.Until(b.reserve("Event.get")); delay < 230*time.Second || delay > 240*time.Second {
		t.Fatal("ignored REST 3.0 Retry-After", delay)
	}
	if !a.reserve("Event.get").IsZero() || !b.ReserveSend(msg).IsZero() {
		t.Fatal("REST 3.0 resource limit paused another webhook or method")
	}
	if _, err := a.SendReserved(t.Context(), msg); err == nil {
		t.Fatal("expected a method cooldown")
	}
	same := client(srv.URL, "first", 4)
	if time.Until(same.ReserveSend(msg)) < time.Minute || !a.reserve("Event.get").IsZero() || !b.ReserveSend(msg).IsZero() {
		t.Fatal("method cooldown must cover only the same webhook and method")
	}
	if _, err := b.SendReserved(t.Context(), msg); err == nil {
		t.Fatal("expected a portal cooldown")
	}
	if time.Until(a.reserve("Event.get")) < time.Minute || !other.reserve("Event.get").IsZero() {
		t.Fatal("request cooldown must cover exactly one portal")
	}
}

func TestMethodCooldown(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "Event.get") {
			_, _ = fmt.Fprint(w, `{"result":{"events":[],"nextOffset":0}}`)
			return
		}
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = fmt.Fprint(w, `{"error":"OPERATION_TIME_LIMIT"}`)
	}))
	defer srv.Close()
	c, err := New(srv.URL+"/rest/1/test/", "test", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = srv.Client().Transport
	c.gap = 0
	msg := Outgoing{DialogID: "1", Text: "one"}
	if !c.ReserveSend(msg).IsZero() {
		t.Fatal("unexpected cooldown")
	}
	_, err = c.SendReserved(t.Context(), msg)
	if e, ok := errors.AsType[*Error](err); !ok || e.Retry != 5*time.Minute {
		t.Fatal(err)
	}
	if time.Until(c.ReserveSend(msg)) < 4*time.Minute {
		t.Fatal("message method not paused")
	}
	if !c.ReserveSend(Outgoing{CommandID: 1, DialogID: "12"}).IsZero() {
		t.Fatal("unrelated method blocked")
	}

	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if _, err := c.Fetch(ctx, 0, MaxPageSize); err != nil {
		t.Fatal(err)
	}
}

func TestFatalBotErrors(t *testing.T) {
	for _, code := range []string{"BOT_ID_ERROR", "APP_ID_ERROR", "BOT_NOT_FOUND", "BOT_OWNERSHIP_ERROR", "BOT_TOKEN_NOT_SPECIFIED"} {
		if !(&Error{Code: code, Status: 400}).Fatal() {
			t.Error(code)
		}
	}
	if (&Error{Code: "MESSAGE_EMPTY", Status: 400}).Fatal() {
		t.Fatal("rejected message stopped connector")
	}
}

func TestInvalidWebhook(t *testing.T) {
	for _, url := range []string{"http://portal.invalid/rest/1/key", "https://user@a.invalid/rest/1/key", "https://a.invalid/rest/1/key?", "https://a.invalid/rest/1/key#", "https://a.invalid/rest/1/key?test=1", "https://a.invalid/rest/1/%61bc", "https://a.invalid/rest/1/secret/extra"} {
		if _, err := New(url, "private", 42); err == nil {
			t.Error("accepted invalid URL")
		}
	}
}
func TestPortalIdentity(t *testing.T) {
	for _, host := range []string{"example.org:", "example.org:0", "example.org:65536", "example.org:99999"} {
		if _, err := New("https://"+host+"/rest/1/test/", "test", 42); err == nil {
			t.Errorf("accepted %q", host)
		}
	}
	for host, want := range map[string]string{
		"EXAMPLE.org:443": "example.org", "example.org": "example.org", "example.org:00443": "example.org",
		"example.org:8443": "example.org:8443", "[::1]:443": "[::1]", "[::1]:9443": "[::1]:9443",
	} {
		c, err := New("https://"+host+"/rest/1/test/", "test", 42)
		if err != nil || c.Portal != want {
			t.Errorf("portal %q expected %q, err=%v", host, want, err)
		}
	}
}

func TestFetchAndDecode(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Offset, Limit, BotID int64
			BotToken             string
			WithUserEvents       *bool
		}
		if r.URL.Path != "/rest/1/demo/imbot.v2.Event.get" || json.NewDecoder(r.Body).Decode(&in) != nil || in.Offset != 33 || in.Limit != 100 || in.BotID != 42 || in.BotToken != "bot" || in.WithUserEvents == nil || *in.WithUserEvents {
			t.Error("unexpected poll")
		}
		_, _ = fmt.Fprint(w, `{"result":{"events":[{"eventId":33,"type":"ONIMBOTV2COMMANDADD","data":{"bot":{"id":42},"command":{"id":7,"command":"/help"},"user":{"id":11},"chat":{"id":5,"type":"private","dialogId":"11"},"message":{"id":6,"chatId":5,"authorId":11,"text":"/help"}}}],"nextOffset":34,"hasMore":false}}`)
	}))
	defer server.Close()
	c, err := New(server.URL+"/rest/1/demo/", "bot", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = server.Client().Transport
	for _, limit := range []int{0, MaxPageSize + 1} {
		if _, err := c.Fetch(t.Context(), 33, limit); err == nil {
			t.Fatalf("accepted invalid page limit %d", limit)
		}
	}
	page, err := c.Fetch(t.Context(), 33, MaxPageSize)
	if err != nil || page.Validate(33) != nil || page.NextOffset != 34 || len(page.Events) != 1 {
		t.Fatal(page, err)
	}
	input, ok := page.Events[0].Decode(42)
	if !ok || input.Action != "help" || input.CommandID != 7 || input.Author != 11 || input.Dialog != "11" {
		t.Fatal(input)
	}
}
func TestInvalidPage(t *testing.T) {
	for _, p := range []Page{{}, {Events: []Event{}, NextOffset: 12}, {Events: []Event{{EventID: 11, Type: Add}}, NextOffset: 12}, {Events: []Event{{EventID: 12, Type: Add, Data: json.RawMessage("{}")}}, NextOffset: 12}} {
		if p.Validate(11) == nil {
			t.Error("invalid page accepted")
		}
	}
	if (Page{Events: []Event{}, NextOffset: 11}).Validate(11) != nil {
		t.Error("idle poll rejected")
	}
}

func TestGroupCommandUsesOrdinaryReply(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data struct {
			DialogID string
			Fields   struct {
				ReplyID int64
				Message string
			}
			CommandID, MessageID *int64
		}
		if !strings.HasSuffix(r.URL.Path, "/imbot.v2.Chat.Message.send") ||
			json.NewDecoder(r.Body).Decode(&data) != nil || data.DialogID != "chat7" ||
			data.Fields.ReplyID != 87 || data.Fields.Message != "ready" || data.CommandID != nil || data.MessageID != nil {
			t.Error("expected a regular group reply to the command")
		}
		_, _ = fmt.Fprint(w, `{"result":{"id":12}}`)
	}))
	defer srv.Close()
	c, err := New(srv.URL+"/rest/1/test/", "test", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = srv.Client().Transport
	id, err := c.SendReserved(t.Context(), Outgoing{DialogID: "chat7", CommandID: 21, ReplyID: 87, Text: "ready"})
	if err != nil || id != 12 {
		t.Fatal(id, err)
	}
}

func TestExcludeServiceAccounts(t *testing.T) {
	for _, name := range []string{`"connector":true,"bot":false`, `"type":"bot"`, `"type":"connector"`, `"bot":true`, `"active":false`} {
		for _, kind := range []string{Add, Edit, Delete, Command} {
			data := fmt.Sprintf(`{"bot":{"id":42},"user":{"id":3,%s},"message":{"chatId":8,"id":5,"authorId":3,"text":"[USER=42]Bot[/USER] hi"},"command":{"id":1,"command":"stop"},"messageId":5,"chat":{"id":8,"dialogId":"chat8","type":"chat"}}`, name)
			if _, ok := (Event{Type: kind, Data: json.RawMessage(data)}).Decode(42); ok {
				t.Errorf("accepted %s for %s", kind, name)
			}
		}
	}
}

func TestMentionsOutsideQuotes(t *testing.T) {
	sep := strings.Repeat("-", 54)
	const tag = "[USER=42]Bot [Test][/USER]"
	for input, want := range map[string]bool{
		"summary\n------\n" + tag:                                true,
		sep + "\r\n" + tag + "\r\n" + sep:                        false,
		sep + "\n" + tag + "\n" + sep + "\n" + tag:               true,
		"[quote]" + tag + "[/quote]":                             false,
		"[quote]\n" + tag + "\n[/quote]":                         false,
		"[QUOTE=author]\r\n" + tag + "\r\n[/QUOTE]":              false,
		"[code]\n" + tag + "\n[/code]":                           false,
		"[code]\n" + tag:                                         false,
		"[quote]\n" + tag:                                        false,
		"[quote]outer [quote]inner[/quote]\n" + tag + "[/quote]": false,
		"[QUOTE=author]\r\n[quote=other]inner[/quote]\r\n" + tag: false,
		"[quote][code][/quote][/code]" + tag + "[/quote]":        false,
		"[quote][quote]" + tag + "[/quote][/quote] " + tag:       true,
		"[code][quote][/code] " + tag:                            true,
		"[/quote] " + tag:                                        true,
		"[quote]\nexample\n[/quote]\n" + tag:                     true,
		"[code]\nexample\n[/code]\n" + tag:                       true,
		">> " + tag:                                              false,
	} {
		if addressed(input, 42) != want {
			t.Errorf("wrong mention for %q", input)
		}
	}
}

func TestSmallerFetchPreservesOffset(t *testing.T) {
	var sizes []int
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p struct{ Offset, Limit int }
		if json.NewDecoder(r.Body).Decode(&p) != nil || p.Offset != 41 {
			t.Error("wrong offset")
		}
		sizes = append(sizes, p.Limit)
		if p.Limit > 50 {
			// The page is valid JSON but larger than the read limit.
			_, _ = fmt.Fprint(w, `{"result":{"events":[],"nextOffset":41}}`)
			padding := strings.Repeat(" ", 1<<16)
			for range 256 {
				if _, err := fmt.Fprint(w, padding); err != nil {
					return
				}
			}
			return
		}
		_, _ = fmt.Fprint(w, `{"result":{"events":[{"eventId":41,"type":"ONIMBOTV2JOINCHAT","data":{}}],"nextOffset":42}}`)
	}))
	defer srv.Close()
	c, err := New(srv.URL+"/rest/1/test/", "test", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = srv.Client().Transport
	c.gap = 0
	page, err := c.Fetch(t.Context(), 41, MaxPageSize)
	if err != nil || page.Validate(41) != nil || page.NextOffset != 42 || fmt.Sprint(sizes) != "[100 50]" {
		t.Fatal(page, err, sizes)
	}
}

func TestFetchReducesLimitAfterQueryTimeout(t *testing.T) {
	var sizes []int
	var retryAt time.Time
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p struct{ Offset, Limit int }
		if json.NewDecoder(r.Body).Decode(&p) != nil || p.Offset != 41 {
			t.Error("acknowledged an uncommitted page")
		}
		sizes = append(sizes, p.Limit)
		if p.Limit > 12 {
			retryAt = time.Now().Add(time.Second)
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprint(w, `{"error":"BITRIX_REST_V3_EXCEPTION_LIMITER_QUERYTIMELIMITEXCEPTION"}`)
			return
		}
		if time.Now().Before(retryAt) {
			t.Error("ignored Retry-After")
		}
		_, _ = fmt.Fprint(w, `{"result":{"events":[{"eventId":41,"type":"ONIMBOTV2JOINCHAT","data":{}}],"nextOffset":42}}`)
	}))
	defer srv.Close()
	c, err := New(srv.URL+"/rest/1/test/", "test", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = srv.Client().Transport
	c.gap = 0
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// A previous database timeout has already lowered the starting limit.
	page, err := c.Fetch(ctx, 41, 25)
	if err != nil || page.Validate(41) != nil || page.NextOffset != 42 || len(page.Events) != 1 || fmt.Sprint(sizes) != "[25 12]" {
		t.Fatal(page, err, sizes)
	}
}

func TestFetchClientDeadline(t *testing.T) {
	for _, tc := range []string{"headers", "body", "503-body", "cancel"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			limits := make(chan int, 8)
			var retryAt time.Time
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var p struct{ Offset, Limit int }
				if json.NewDecoder(r.Body).Decode(&p) != nil || p.Offset != 41 {
					t.Error("changed the offset after a timeout")
				}
				limits <- p.Limit
				if time.Now().Before(retryAt) {
					t.Error("ignored Retry-After on a stalled response")
				}
				if p.Limit == 100 {
					switch tc {
					case "body":
						w.WriteHeader(http.StatusOK)
						w.(http.Flusher).Flush()
					case "503-body":
						retryAt = time.Now().Add(time.Second)
						w.Header().Set("Retry-After", "1")
						w.WriteHeader(http.StatusServiceUnavailable)
						w.(http.Flusher).Flush()
					case "cancel":
						cancel()
					}
					<-r.Context().Done()
					return
				}
				_, _ = fmt.Fprint(w, `{"result":{"events":[{"eventId":41,"type":"ONIMBOTV2JOINCHAT","data":{}}],"nextOffset":42}}`)
			}))
			defer srv.Close()
			c, err := New(srv.URL+"/rest/1/test/", "test", 42)
			if err != nil {
				t.Fatal(err)
			}
			c.http.Transport = srv.Client().Transport
			c.http.Timeout = 300 * time.Millisecond
			c.gap = 0
			page, err := c.Fetch(ctx, 41, MaxPageSize)
			if tc == "cancel" {
				if !errors.Is(err, context.Canceled) || len(limits) != 1 {
					t.Fatal("expected cancellation without a retry", err, len(limits))
				}
				return
			}
			if err != nil || page.Validate(41) != nil || page.NextOffset != 42 || len(limits) != 2 || <-limits != 100 || <-limits != 50 {
				t.Fatal("failed to retry the same page at half size", page, err)
			}
		})
	}
}

func TestFetchStopsShrinkingAtOneOrUnrelatedError(t *testing.T) {
	for _, tc := range []struct{ code, limits string }{
		{"BITRIX_REST_V3_EXCEPTION_LIMITER_QUERYTIMELIMITEXCEPTION", "[100 50 25 12 6 3 1]"},
		{"TEMPORARY_FAILURE", "[100]"},
		{"QUERY_LIMIT_EXCEEDED", "[100]"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			var sizes []int
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var p struct{ Offset, Limit int }
				if json.NewDecoder(r.Body).Decode(&p) != nil || p.Offset != 41 || p.Limit < 1 {
					t.Error("invalid retry request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				sizes = append(sizes, p.Limit)
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = fmt.Fprintf(w, `{"error":%q}`, tc.code)
			}))
			defer srv.Close()
			c, err := New(srv.URL+"/rest/1/test/", "test", 42)
			if err != nil {
				t.Fatal(err)
			}
			c.http.Transport = srv.Client().Transport
			c.gap = 0
			_, err = c.Fetch(t.Context(), 41, MaxPageSize)
			if e, ok := errors.AsType[*Error](err); !ok || e.Code != tc.code || fmt.Sprint(sizes) != tc.limits {
				t.Fatal(err, sizes)
			}
		})
	}
}

func TestQueryTimeoutCooldownOnlyBlocksPolling(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "90")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprint(w, `{"error":"BITRIX_REST_V3_EXCEPTION_LIMITER_QUERYTIMELIMITEXCEPTION"}`)
	}))
	defer srv.Close()
	c, err := New(srv.URL+"/rest/1/test/", "test", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = srv.Client().Transport
	c.gap = 0
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := c.Fetch(ctx, 41, MaxPageSize); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("expected interruption during polling cooldown", err)
	}
	if time.Until(c.reserve("Event.get")) < time.Minute || !c.ReserveSend(Outgoing{}).IsZero() {
		t.Fatal("expected only Event.get to wait for the remaining cooldown")
	}
}

func TestRetryableBotCheck(t *testing.T) {
	for _, err := range []error{ErrUnconfirmed, &Error{Status: 503}, &Error{Status: 408}, &Error{Status: 429, Retry: time.Second}} {
		if !Retryable(err) {
			t.Errorf("temporary failure %v", err)
		}
	}
	for _, err := range []error{context.Canceled, &Error{Status: 401}, &Error{Status: 403, Code: "BOT_OWNERSHIP_ERROR"}, &Error{Status: 400, Code: "BOT_NOT_FOUND"}} {
		if Retryable(err) {
			t.Errorf("unexpected retry %v", err)
		}
	}
}

func TestBotCheckDistinguishesInvalidBodyFromInterruption(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
		retry      bool
	}{
		{"login", "<html>private</html>", 200, false},
		{"empty", "{}", 200, false},
		{"null", `{"result":null}`, 200, false},
		{"shape", `{"result":"private"}`, 200, false},
		{"malformed", `{"result":`, 200, false},
		{"interrupted", `{"result":`, 200, true},
		{"outage", "<html>private</html>", 503, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.name == "interrupted" {
					w.Header().Set("Content-Length", "1000")
				}
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			c, err := New(srv.URL+"/rest/1/private/", "private", 42)
			if err != nil {
				t.Fatal(err)
			}
			c.http.Transport = srv.Client().Transport
			err = c.Validate(t.Context())
			if err == nil || Retryable(err) != tc.retry || strings.Contains(err.Error(), "private") {
				t.Fatal(err)
			}
			if tc.status == http.StatusOK {
				_, err = c.SendReserved(t.Context(), Outgoing{DialogID: "12", Text: "test"})
				if !errors.Is(err, ErrUnconfirmed) {
					t.Fatal("ambiguous send", err)
				}
			}
		})
	}
}

func TestOrdinaryTags(t *testing.T) {
	for _, s := range []string{"https://test/#deep", "[quote][quote]#deep[/quote] #fast[/quote]", "[code] #deep [/code]", "` #deep `", "[see #deep](url)", "text#fast", "\\#fast", "[USER=10]#fast[/USER]"} {
		if tags := Tags(s); len(tags) > 0 {
			t.Fatal(s, tags)
		}
	}
	if tags := Tags("x #FAST, #deep."); len(tags) != 2 || tags[0] != "fast" || tags[1] != "deep" {
		t.Fatal(tags)
	}
}

func TestOnlyProseCanRoute(t *testing.T) {
	const mention = "[USER=42]Bot[/USER]"
	for _, body := range []string{
		"~~~go\n#fast " + mention + "\n~~~",
		"``example ` #fast " + mention + "``",
		"[see #fast " + mention + "](https://example.org)",
		"> #fast " + mention,
		"    #fast " + mention,
		"[URL=https://example.org]#fast " + mention + "[/URL]",
	} {
		if addressed(body, 42) || len(Tags(body)) != 0 {
			t.Errorf("routed %q", body)
		}
	}
	for _, body := range []string{"#FAST", "x (#fast)", "**#fast**", "[USER=42]Bot[/USER] #fast", "[quote] #other [/quote] #fast", "x\u00a0#fast…"} {
		if got := Tags(body); len(got) != 1 || got[0] != "fast" {
			t.Errorf("%q: %v", body, got)
		}
	}
}

func TestOpeningIgnoresMarkdown(t *testing.T) {
	for _, body := range []string{"    Orpheus do it", "> Orpheus do it", "\nOrpheus do it", "`code` Orpheus", "[quote]Orpheus[/quote]", "[Orpheus](https://example.org)"} {
		if Opening(body) != "" {
			t.Errorf("accepted %q", body)
		}
	}
	if got := Opening(" Orpheus, run\nnext"); got != "Orpheus, run" {
		t.Fatal(got)
	}
}

func TestDownloadUsesOnlyThePortal(t *testing.T) {
	var link string
	var hits int
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "File.download") {
			_, _ = fmt.Fprintf(w, `{"result":{"downloadUrl":%q}}`, link)
			return
		}
		hits++
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/ok", http.StatusFound)
			return
		}
		if r.URL.Path == "/chunked" {
			w.(http.Flusher).Flush()
		}
		_, _ = io.WriteString(w, "data")
	}))
	defer srv.Close()
	c, err := New(srv.URL+"/rest/1/test/", "secret", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = srv.Client().Transport
	c.gap = 0
	for _, link = range []string{"http://test.invalid", "https://other.invalid/file", srv.URL + "/redirect"} {
		if _, err := c.Download(t.Context(), 9, 10); err == nil {
			t.Fatal(link)
		}
	}
	if hits != 1 {
		t.Fatal("redirect followed")
	}
	for _, link = range []string{srv.URL + "/ok", srv.URL + "/chunked"} {
		_, err := c.Download(t.Context(), 9, 3)
		if size, ok := errors.AsType[*http.MaxBytesError](err); !ok || size.Limit != 3 {
			t.Fatal("missing explicit size rejection", err)
		}
	}
	if data, err := c.Download(t.Context(), 9, 4); err != nil || string(data) != "data" {
		t.Fatal(err)
	}
}

func TestNotify(t *testing.T) {
	calls := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			DialogID, StatusMessageCode string
			Duration                    int
		}
		if !strings.HasSuffix(r.URL.Path, "Chat.InputAction.notify") || json.NewDecoder(r.Body).Decode(&payload) != nil || payload.DialogID != "chat7" || payload.StatusMessageCode != "IMBOT_AGENT_ACTION_GENERATING" || payload.Duration != 25 {
			t.Error("wrong indicator")
		}
		calls++
		_, _ = io.WriteString(w, `{"result":{"result":true}}`)
	}))
	defer srv.Close()
	cl, err := New(srv.URL+"/rest/1/test/", "secret", 42)
	if err != nil {
		t.Fatal(err)
	}
	cl.http.Transport = srv.Client().Transport
	cl.gap = time.Minute
	cl.Notify(t.Context(), "chat7")
	cl.Notify(t.Context(), "chat7")
	if calls != 1 {
		t.Fatal("indicator exceeded rate limit")
	}
}

func TestMemberName(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			DialogID     string
			BotID, Limit int
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || !strings.HasSuffix(r.URL.Path, "/imbot.v2.Chat.User.list") || req.BotID != 42 || req.Limit != 200 {
			t.Error("unexpected membership request")
		}
		if req.DialogID != "chat7" {
			http.Error(w, "unavailable", http.StatusForbidden)
			return
		}
		_, _ = fmt.Fprint(w, `{"result":[
			{"id":1,"name":"A","active":true,"type":"user"},
			{"id":2,"name":"B","active":true,"type":"bot","bot":true},
			{"id":3,"name":"C","active":true,"type":"user","connector":true},
			{"id":4,"name":"D","active":false,"type":"user"}]}`)
	}))
	defer srv.Close()
	c, err := New(srv.URL+"/rest/1/test/", "test", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = srv.Client().Transport
	c.gap = 0
	if c.MemberName(t.Context(), "chat7", 1) != "A" || c.MemberName(t.Context(), "chat8", 1) != "" {
		t.Fatal("wrong membership")
	}
	for _, id := range []int64{2, 3, 4, 5, 42} {
		if c.MemberName(t.Context(), "chat7", id) != "" {
			t.Fatal("unexpected recipient", id)
		}
	}
}

func TestMemberLookupLeavesSendSlot(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"result":[{"id":1,"name":"A","active":true,"type":"user"}]}`)
	}))
	defer server.Close()
	c, err := New(server.URL+"/rest/1/test/", "test", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = server.Client().Transport
	c.gap = 100 * time.Millisecond
	if c.MemberName(t.Context(), "chat7", 1) != "A" {
		t.Fatal("member not found")
	}
	if next := c.ReserveSend(Outgoing{DialogID: "chat7"}); !next.IsZero() {
		t.Fatal("lookup consumed the send slot")
	}
}

func TestSendGapSkipsCooldownAndHonorsCancellation(t *testing.T) {
	c := &Client{portalLimits: &portalLimits{gap: time.Second, next: time.Now().Add(time.Minute)}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.waitSendGap(ctx); err != nil || time.Until(c.ReserveSend(Outgoing{})) < 30*time.Second {
		t.Fatal("long cooldown should stay with the outbox")
	}
	c.next = time.Now().Add(c.gap)
	if !errors.Is(c.waitSendGap(ctx), context.Canceled) || c.ReserveSend(Outgoing{}).IsZero() {
		t.Fatal("cancelled wait consumed or cleared a slot")
	}
}

func TestMemberLookupRateLimit(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":"QUERY_LIMIT_EXCEEDED"}`)
	}))
	defer server.Close()
	c, err := New(server.URL+"/rest/1/test/", "test", 42)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = server.Client().Transport
	if c.MemberName(t.Context(), "chat7", 1) != "" || time.Until(c.ReserveSend(Outgoing{DialogID: "chat7"})) < 30*time.Second {
		t.Fatal("expected plain text and a deferred send")
	}
}
