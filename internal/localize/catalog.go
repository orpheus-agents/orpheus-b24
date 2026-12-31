// Package localize formats connector notices. User and agent text stays unchanged.
package localize

import (
	"embed"
	"fmt"
	"os"

	"github.com/nicksnyder/go-i18n/v2/i18n"
	"golang.org/x/text/language"
)

//go:embed en.json ru.json
var files embed.FS

type Catalog struct{ messages *i18n.Localizer }

// Load selects one language at startup, including commands outside a workflow.
func Load() (*Catalog, error) {
	lang, set := os.LookupEnv("B24_LANGUAGE")
	if !set {
		lang = "en"
	}
	if lang != "en" && lang != "ru" {
		return nil, fmt.Errorf("B24_LANGUAGE must be en or ru")
	}
	bundle := i18n.NewBundle(language.Make(lang))
	if _, err := bundle.LoadMessageFileFS(files, lang+".json"); err != nil {
		return nil, err
	}
	return &Catalog{i18n.NewLocalizer(bundle, lang)}, nil
}

type Data struct {
	UserID                              int64
	Chat, Profile, Status, Answer, Code string
	Tokens, Limit                       int64
}

// Templates and message IDs ship together. No user-provided template is executed.
func (c *Catalog) Format(id string, data Data) string {
	return c.messages.MustLocalize(&i18n.LocalizeConfig{MessageID: id, TemplateData: data})
}

func (c *Catalog) Text(id string) string { return c.Format(id, Data{}) }

// Use only the validated code. Orpheus error details may contain private data.
func (c *Catalog) Failure(fallback, code string) string {
	id := fallback
	switch code {
	case "validation_error":
		id = "invalid_request"
	case "unknown_profile", "unknown_template", "unknown_service", "service_not_found":
		id = "missing_setting"
	case "unauthorized":
		id = "connector_access"
	case "authentication_failed", "credentials_unavailable":
		id = "agent_access"
	case "context_lost", "sandbox_lost":
		id = "session_lost"
	case "sandbox_provision_timeout", "sandbox_resume_timeout":
		id = "sandbox_timeout"
	case "environment_unavailable", "hook_environment_unavailable":
		id = "environment_unavailable"
	case "hook_timeout":
		id = "hook_timeout"
	case "hook_failed", "hook_launch_failed", "hook_result_unavailable":
		id = "hook_failed"
	case "harness_failed":
		id = "agent_failed"
	}
	return c.Format(id, Data{Code: code})
}
