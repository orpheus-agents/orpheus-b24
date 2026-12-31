package bitrix24

import (
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/yuin/goldmark/ast"
	ext "github.com/yuin/goldmark/extension/ast"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

const messageLimit = 20000

// Treat agent output as text. Neutralize executable Bitrix BB codes.
var activeTags = regexp.MustCompile(`(?i)\[/?(?:user|chat|send|put|call|icon|img|url|context|disk|file|attach|command)(?:[=\s\]]|$)`)

func neutralize(text string) string {
	return activeTags.ReplaceAllStringFunc(text, func(tag string) string { return "［" + tag[1:] })
}

// Only an explicit opening tag in the original answer may request a mention.
// Strip it from the queued text even when the recipient is unavailable.
var address = regexp.MustCompile(`(?i)^\[user=([1-9][0-9]{0,18})\]([^\[\]［\r\n]{1,120})\[/user\]`)

func StartsWithMention(raw string) bool {
	return address.MatchString(raw)
}

// FormatAddressed preserves the exact display name and its separator.
func FormatAddressed(raw string) (int64, string, string) {
	m := address.FindStringSubmatch(raw)
	if m == nil {
		return 0, "", Format(raw)
	}
	id, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, "", Format(raw)
	}
	rest := raw[len(m[0]):]
	body := strings.TrimLeft(rest, " \t\r\n")
	separator := rest[:len(rest)-len(body)]
	if utf8.RuneCountInString(raw) <= messageLimit {
		rendered := separator + Format(body)
		if utf8.RuneCountInString(m[0])+utf8.RuneCountInString(rendered) <= messageLimit {
			return id, m[2], m[2] + rendered
		}
	}
	return id, m[2], m[2] + neutralize(rest)
}

func userTag(id int64, name string) string {
	return "[USER=" + strconv.FormatInt(id, 10) + "]" + name + "[/USER]"
}

// Build the only active tag permitted in a reply using the verified name.
func Mention(body string, id int64, name string) string {
	rest, ok := strings.CutPrefix(body, name)
	if !ok || id <= 0 || name == "" || strings.ContainsAny(name, "[]\r\n\x00") {
		return body
	}
	text := userTag(id, name) + rest
	if utf8.RuneCountInString(text) > messageLimit {
		return body
	}
	return text
}

// The plain text already includes the name. Reserve only the tag on part one.
func Parts(text string, mentionID *int64) []string {
	text = neutralize(text)
	runes := []rune(strings.ReplaceAll(text, "\x00", "�"))
	limit := messageLimit
	if mentionID != nil {
		limit -= len(userTag(*mentionID, ""))
	}
	var parts []string
	for len(runes) > 0 {
		n := min(len(runes), limit)
		limit = messageLimit
		parts = append(parts, string(runes[:n]))
		runes = runes[n:]
	}
	return parts
}

// Format converts supported Markdown without interpreting commands in the
// result. Preserve the source if rendering would lose content or split a tag.
func Format(body string) string {
	if utf8.RuneCountInString(body) > messageLimit {
		return neutralize(body)
	}
	src := []byte(body)
	doc := markdown.Parser().Parse(text.NewReader(src))
	var out strings.Builder
	supported := true
	_ = ast.Walk(doc, func(n ast.Node, enter bool) (ast.WalkStatus, error) {
		if enter && n.Type() == ast.TypeBlock && n.PreviousSibling() != nil {
			out.WriteByte('\n')
			if n.HasBlankPreviousLines() {
				out.WriteByte('\n')
			}
		}
		var tag string
		switch v := n.(type) {
		case *ast.Document, *ast.Paragraph:
		case *ast.Heading:
			tag = "b"
		case *ast.Emphasis:
			tag = "i"
			if v.Level == 2 {
				tag = "b"
			}
		case *ext.Strikethrough:
			tag = "s"
		case *ast.CodeSpan:
			tag = "code"
		case *ast.CodeBlock, *ast.FencedCodeBlock:
			if enter {
				out.WriteString("[code]")
				out.Write(n.Lines().Value(src))
				out.WriteString("[/code]")
			}
		case *ast.Text:
			if enter {
				raw := v.Value(src)
				if _, code := v.Parent().(*ast.CodeSpan); !code {
					raw = util.UnescapePunctuations(raw)
				}
				out.Write(raw)
				if v.SoftLineBreak() || v.HardLineBreak() {
					out.WriteByte('\n')
				}
			}
		case *ast.AutoLink:
			if enter {
				out.Write(v.Label(src))
			}
		default:
			supported = false
			return ast.WalkStop, nil
		}
		if tag != "" {
			out.WriteByte('[')
			if !enter {
				out.WriteByte('/')
			}
			out.WriteString(tag)
			out.WriteByte(']')
		}
		return ast.WalkContinue, nil
	})
	rendered := out.String()
	if !supported || rendered == "" || utf8.RuneCountInString(rendered) > messageLimit {
		return neutralize(body)
	}
	return neutralize(rendered)
}
