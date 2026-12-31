package sandbox

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path"
	"time"

	sdk "github.com/abox-dev/sdk/packages/go-sdk"
	"github.com/google/uuid"
)

// Import uses only file bytes and a manifest. Portal credentials never enter
// the command environment, its arguments or the conversation.
type Download func(context.Context, int64, int64) ([]byte, error)
type Access struct{ client *sdk.Client }

func Open() (*Access, error) {
	if os.Getenv("AGENTBOX_API_KEY") == "" {
		return nil, nil
	}
	c, err := sdk.NewClient()
	if err != nil {
		return nil, errors.New("invalid AgentBox configuration")
	}
	return &Access{client: c}, nil
}

type Workspace struct {
	ID, Dir string
}

var ErrTransfer = errors.New("sandbox file transfer unavailable")

// A stream can close without a process exit event. Require the hook's
// confirmation after it publishes the manifest, even on a zero exit code.
const importOK = "OK\n"

type importReceipt []byte

func (r *importReceipt) read(chunk []byte) {
	// One extra byte is enough to reject unexpected output.
	n := min(len(chunk), len(importOK)+1-len(*r))
	*r = append(*r, chunk[:n]...)
}

func (r *importReceipt) confirmed(result sdk.CommandResult, err error) bool {
	return err == nil && result.ExitCode == 0 && string(*r) == importOK
}

func (a *Access) Import(ctx context.Context, target Workspace, m Manifest, get Download, current func() bool) error {
	if !path.IsAbs(target.Dir) || target.ID == "" || !current() {
		return ErrTransfer
	}
	info, err := a.client.Sandboxes.Info(ctx, target.ID)
	if err != nil || info.State != sdk.SandboxRunning || info.SandboxID != target.ID || !current() {
		return ErrTransfer
	}
	box, err := a.client.Sandboxes.Connect(ctx, target.ID, &sdk.ConnectSandboxOptions{Timeout: max(time.Minute, time.Until(info.EndAt).Truncate(time.Second))})
	if err != nil || box.ID != target.ID || !current() {
		return ErrTransfer
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	// A broken stream can close Done before reporting the PID or exit.
	// Use a fresh tag for each attempt, even when retrying the same batch.
	tag := uuid.NewString()
	var receipt importReceipt
	h, err := box.Commands.Start(ctx, "python3", &sdk.CommandOptions{
		Tag:   tag,
		Args:  []string{"-I", "-c", script, "import"},
		Cwd:   target.Dir,
		Env:   map[string]string{"B24_INPUT_MANIFEST": string(data), "ORPHEUS_WORKSPACE_PATH": target.Dir},
		Stdin: true, Streaming: &sdk.CommandStreamingOptions{}, OnStdout: receipt.read,
	})
	if err == nil {
		defer func() { _ = h.Close() }()
		if err := transfer(ctx, m, get, current, h.Write); err == nil && h.CloseStdin(ctx) == nil {
			result, err := h.Wait(ctx)
			if receipt.confirmed(result, err) {
				return nil
			}
		}
	}
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = box.Commands.Kill(stop, 0, tag)
	return ErrTransfer
}

func transfer(ctx context.Context, m Manifest, get Download, current func() bool, write func(context.Context, []byte) (int, error)) error {
	remaining := m.MaxBatch
	for _, file := range m.Files {
		limit := min(remaining, m.MaxFile)
		if ctx.Err() != nil || !current() {
			return ErrTransfer
		}
		// A signed length of -1 marks a skipped file. Zero is an empty file.
		size := int64(-1)
		var data []byte
		if limit > 0 {
			b, err := get(ctx, file.ID, limit)
			if _, oversized := errors.AsType[*http.MaxBytesError](err); err != nil && !oversized {
				return ErrTransfer
			}
			if err == nil && int64(len(b)) <= limit {
				data, size = b, int64(len(b))
			}
		}
		if ctx.Err() != nil || !current() {
			return ErrTransfer
		}
		checked := time.Now()
		header := binary.BigEndian.AppendUint64(nil, uint64(size))
		if n, err := write(ctx, header); err != nil || n != len(header) {
			return ErrTransfer
		}
		remaining -= int64(len(data))
		for len(data) > 0 {
			if ctx.Err() != nil {
				return ErrTransfer
			}
			if time.Since(checked) >= time.Second {
				if !current() {
					return ErrTransfer
				}
				checked = time.Now()
			}
			chunk := data[:min(len(data), 128<<10)]
			if n, err := write(ctx, chunk); err != nil || n != len(chunk) {
				return ErrTransfer
			}
			data = data[len(chunk):]
		}
	}
	// Closing stdin lets the hook publish the manifest.
	if ctx.Err() != nil || !current() {
		return ErrTransfer
	}
	return nil
}
