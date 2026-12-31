package sandbox

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	sdk "github.com/abox-dev/sdk/packages/go-sdk"
)

func TestImportReceipt(t *testing.T) {
	var receipt importReceipt
	if receipt.confirmed(sdk.CommandResult{}, nil) {
		t.Fatal("empty stream confirmed an import")
	}
	receipt.read([]byte("O"))
	if receipt.confirmed(sdk.CommandResult{}, nil) {
		t.Fatal("partial confirmation")
	}
	receipt.read([]byte("K\n"))
	if !receipt.confirmed(sdk.CommandResult{}, nil) {
		t.Fatal("missed split confirmation")
	}
	if receipt.confirmed(sdk.CommandResult{ExitCode: 1}, nil) || receipt.confirmed(sdk.CommandResult{}, context.Canceled) {
		t.Fatal("accepted failed command")
	}
	receipt.read(bytes.Repeat([]byte("x"), 1024))
	if receipt.confirmed(sdk.CommandResult{}, nil) || len(receipt) > len(importOK)+1 {
		t.Fatal("unexpected output must be rejected and bounded")
	}
}

func TestImportProtocol(t *testing.T) {
	m := Manifest{MaxFile: 4, MaxBatch: 5, Files: []File{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5}}}
	var out bytes.Buffer
	write := func(_ context.Context, b []byte) (int, error) { return out.Write(b) }
	get := func(_ context.Context, id, limit int64) ([]byte, error) {
		switch id {
		case 1:
			return nil, &http.MaxBytesError{Limit: limit}
		case 3:
			if limit != 1 {
				t.Fatal("batch limit not applied")
			}
		case 4:
			return []byte("x"), nil
		case 5:
			t.Fatal("downloaded after exhausting batch limit")
		}
		return []byte("test"), nil
	}
	if err := transfer(t.Context(), m, get, func() bool { return true }, write); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []int64{-1, 4, -1, 1, -1} {
		var size int64
		if err := binary.Read(&out, binary.BigEndian, &size); err != nil || size != expected {
			t.Fatal("wrong file frame", size, err)
		}
		if size > 0 {
			out.Next(int(size))
		}
	}
	if out.Len() != 0 {
		t.Fatal("unexpected file bytes")
	}
	out.Reset()
	if transfer(t.Context(), m, get, func() bool { return false }, write) == nil || out.Len() != 0 {
		t.Fatal("wrote after cancellation")
	}
	failed := func(context.Context, int64, int64) ([]byte, error) { return nil, io.ErrUnexpectedEOF }
	if transfer(t.Context(), m, failed, func() bool { return true }, write) == nil || out.Len() != 0 {
		t.Fatal("accepted a failed transfer")
	}
}

func TestTransferRechecksDuringAndAfterWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunk = 128 << 10
		m := Manifest{MaxFile: 3 * chunk, MaxBatch: 3 * chunk, Files: []File{{ID: 1}}}
		get := func(context.Context, int64, int64) ([]byte, error) { return make([]byte, m.MaxFile), nil }
		for _, slow := range []bool{true, false} {
			written := 0
			write := func(_ context.Context, b []byte) (int, error) {
				written += len(b)
				if slow && written > 8 {
					time.Sleep(time.Second)
				}
				return len(b), nil
			}
			current := func() bool { return written <= 8 }
			if transfer(t.Context(), m, get, current, write) == nil {
				t.Fatal("cancelled import allowed manifest publication")
			}
			if slow && written != 8+chunk {
				t.Fatal("continued writing after cancellation", written)
			}
		}
	})
}

// Lose the output stream before the SDK learns the PID. The Python process
// can still be waiting for input, so it must be stopped by its launch tag.
func TestImportCleansUpDisconnectedCommand(t *testing.T) {
	started, killed := make(chan string, 1), make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/sandboxes/box", "/sandboxes/box/connect":
			_, _ = io.WriteString(w, `{"sandboxID":"box","state":"running","envdVersion":"1.0","templateID":"test"}`)
		case "/process.Process/Start":
			// A Connect streaming request has a five-byte frame header.
			var req struct{ Tag string }
			if _, err := io.CopyN(io.Discard, r.Body, 5); err != nil || json.NewDecoder(r.Body).Decode(&req) != nil {
				t.Error("invalid start request")
			}
			started <- req.Tag
			w.Header().Set("Content-Type", "application/connect+json")
			w.WriteHeader(http.StatusOK)
		case "/process.Process/SendSignal":
			var req struct {
				Process struct{ Tag string }
				Signal  string
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Signal != "SIGNAL_SIGKILL" {
				t.Error("missing kill signal", err)
			}
			killed <- req.Process.Tag
			_, _ = io.WriteString(w, "{}")
		default:
			t.Error("unexpected request", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := sdk.NewClient(sdk.WithAPIKey("mock"), sdk.WithAPIURL(server.URL), sdk.WithSandboxURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	a := Access{client: client}
	if err := a.Import(ctx, Workspace{ID: "box", Dir: "/workspace"}, Manifest{Batch: "batch"}, nil, func() bool { return true }); !errors.Is(err, ErrTransfer) {
		t.Fatal("broken stream confirmed an import", err)
	}
	if len(started) != 1 || len(killed) != 1 {
		t.Fatal("orphaned command", len(started), len(killed))
	}
	if tag := <-started; tag == "" || tag != <-killed {
		t.Fatal("cleanup did not target the original command")
	}
}
