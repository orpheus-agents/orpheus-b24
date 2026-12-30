package orpheus

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/orpheus-agents/orpheus-b24/internal/config"
	api "github.com/orpheus-agents/orpheus/client"
)

// Limit catalog responses after decompression, including chunked responses.
type catalogHTTP struct{ api.HttpRequestDoer }

var errCatalogRead = errors.New("interrupted catalog read")

type catalogBody struct{ io.ReadCloser }

func (b catalogBody) Read(buf []byte) (int, error) {
	n, err := b.ReadCloser.Read(buf)
	if err != nil && err != io.EOF {
		if _, oversized := errors.AsType[*http.MaxBytesError](err); !oversized {
			// A reset after HTTP 200 is transient. A complete but malformed
			// JSON document can also yield unexpected EOF in the decoder.
			return n, errCatalogRead
		}
	}
	return n, err
}

func (h catalogHTTP) Do(r *http.Request) (*http.Response, error) {
	res, err := h.HttpRequestDoer.Do(r)
	if err == nil {
		res.Body = catalogBody{http.MaxBytesReader(nil, res.Body, 1<<20)}
	}
	return res, err
}

func catalogError(err error) (error, bool) {
	if e, ok := errors.AsType[*api.ProfileTemplateError](err); ok {
		return e, false
	}
	if e, ok := errors.AsType[*api.CatalogResponseError](err); ok {
		retry := e.StatusCode >= 500 || e.StatusCode == 408 || e.StatusCode == 429 || errors.Is(e, errCatalogRead)
		return errors.New(e.Error()), retry
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok || errors.Is(err, http.ErrSchemeMismatch) {
		return errors.New("verify Orpheus TLS and URL scheme"), false
	}
	return errors.New("cannot reach Orpheus catalog"), true
}

// CheckWorkflows verifies each distinct pair once per pass. The caller decides
// whether a temporarily unavailable catalog should delay startup.
func (c *Client) CheckWorkflows(ctx context.Context, r *config.Routes) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	client := *c.api
	client.Client = catalogHTTP{client.Client}
	type pair struct{ profile, template string }
	ids := slices.Sorted(maps.Keys(r.ByID))
	results := make(map[pair]*error)
	// Each pair takes two HTTP calls. Share identical checks and cap
	// concurrent lookups across the entire catalog pass.
	var workers sync.WaitGroup
	slots := make(chan struct{}, 4)
	for _, id := range ids {
		w := r.ByID[id]
		key := pair{w.Profile, w.Template}
		if results[key] != nil {
			continue
		}
		var result error
		results[key] = &result
		slots <- struct{}{}
		workers.Go(func() {
			defer func() { <-slots }()
			if result = ctx.Err(); result == nil {
				result = client.ValidateProfileTemplate(ctx, key.profile, key.template)
			}
		})
	}
	workers.Wait()
	var failures []error
	retry := true
	for _, id := range ids {
		w := r.ByID[id]
		if result := *results[pair{w.Profile, w.Template}]; result != nil {
			err, transient := catalogError(result)
			retry = retry && transient
			failures = append(failures, fmt.Errorf("workflow %q (%s, %s): %w", id, w.Profile, w.Template, err))
		}
	}
	return retry && len(failures) > 0, errors.Join(failures...)
}
