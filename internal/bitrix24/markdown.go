package bitrix24

import (
	"bytes"
	"regexp"
	"strconv"
	"strings"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	"github.com/yuin/goldmark/text"
)

var markdown = goldmark.New(goldmark.WithExtensions(extension.Strikethrough, extension.Linkify))

// Keep native BB markup separate from Markdown. A quoted name, URL or
// code sample must never become a workflow trigger or a profile selection.
var bbLink = regexp.MustCompile(`(?is)\[url(?:=[^]]*)?\].*?(?:\[/url\]|\z)`)
var profileTag = regexp.MustCompile(`^(?:\()?#([A-Za-z][A-Za-z0-9_-]*)[.,:;!?…\p{Pe}\p{Pf}]*$`)

func prose(body string) string {
	source := []byte(bbLink.ReplaceAllString(blocks.ReplaceAllString(body, " "), " "))
	root := markdown.Parser().Parse(text.NewReader(source))
	// Keep offsets so that text on either side of code or links stays separate.
	plain := bytes.Repeat([]byte{' '}, len(source))
	for i, c := range source {
		if c == '\n' || c == '\r' {
			plain[i] = c
		}
	}
	_ = ast.Walk(root, func(n ast.Node, in bool) (ast.WalkStatus, error) {
		if !in {
			return ast.WalkContinue, nil
		}
		switch v := n.(type) {
		case *ast.CodeBlock, *ast.FencedCodeBlock, *ast.Blockquote, *ast.CodeSpan, *ast.Link, *ast.AutoLink, *ast.Image, *ast.RawHTML, *ast.HTMLBlock:
			return ast.WalkSkipChildren, nil
		case *ast.Text:
			copy(plain[v.Segment.Start:v.Segment.Stop], source[v.Segment.Start:v.Segment.Stop])
		}
		return ast.WalkContinue, nil
	})
	return string(plain)
}

// Route cues share the same quote nesting and mention rules.
func cues(body string, bot int64) (string, bool) {
	plain := prose(body)
	id := strconv.FormatInt(bot, 10)
	depth, last := 0, 0
	var out strings.Builder
	mentioned := false
	for _, m := range quoteOrMention.FindAllStringSubmatchIndex(plain, -1) {
		if depth == 0 {
			out.WriteString(plain[last:m[0]])
			out.WriteByte(' ')
		}
		switch {
		case m[2] >= 0:
			if bot > 0 && depth == 0 && plain[m[2]:m[3]] == id {
				mentioned = true
			}
		case strings.EqualFold(plain[m[0]:m[1]], "[/quote]"):
			depth = max(0, depth-1)
		default:
			depth++
		}
		last = m[1]
	}
	if depth == 0 {
		out.WriteString(plain[last:])
	}
	return out.String(), mentioned
}

// Only the opening paragraph can address a bot by name. Do not strip
// markup from the start of the line and promote the text following it.
func Opening(body string) string {
	src := []byte(body)
	first := markdown.Parser().Parse(text.NewReader(src)).FirstChild()
	p, ok := first.(*ast.Paragraph)
	if !ok || strings.Trim(string(src[:p.Pos()]), " \t") != "" {
		return ""
	}
	segment := p.Lines().At(0)
	line := strings.TrimRight(string(segment.Value(src)), "\r\n")
	if strings.HasPrefix(line, "[") || strings.HasPrefix(line, "`") {
		return ""
	}
	return line
}

func Tags(body string) []string {
	raw, _ := cues(body, 0)
	var tags []string
	for word := range strings.FieldsSeq(raw) {
		if match := profileTag.FindStringSubmatch(word); match != nil {
			tags = append(tags, strings.ToLower(match[1]))
		}
	}
	return tags
}
