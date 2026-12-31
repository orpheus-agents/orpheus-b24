package bitrix24

import (
	"regexp"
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

func Parts(text string) []string {
	text = neutralize(text)
	runes := []rune(strings.ReplaceAll(text, "\x00", "�"))
	var parts []string
	for len(runes) > 0 {
		n := min(len(runes), messageLimit)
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
