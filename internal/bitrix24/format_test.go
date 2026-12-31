package bitrix24

import (
	"strings"
	"testing"
)

func TestSafeFormatting(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{"# Result\n**bold** and `let x`\n```go\nadd(1)\n```", "[b]Result[/b]\n[b]bold[/b] and [code]let x[/code]\n[code]add(1)\n[/code]"},
		{"**Price: `100` RUB**", "[b]Price: [code]100[/code] RUB[/b]"},
		{"**report `x.csv` and *summary***", "[b]report [code]x.csv[/code] and [i]summary[/i][/b]"},
		{"\\*\\*literal\\*\\*", "**literal**"},
		{"~~was **closed**~~", "[s]was [b]closed[/b][/s]"},
		{"``a ` b``", "[code]a ` b[/code]"},
		{"~~~go\nx := \"**code**\"\n~~~", "[code]x := \"**code**\"\n[/code]"},
		{"first\n\nsecond", "first\n\nsecond"},
		{"[report](https://example.org/a)", "[report](https://example.org/a)"},
		{"**open", "**open"},
		{"- one\n- two", "- one\n- two"},
	} {
		if got := Format(tc.body); got != tc.want {
			t.Errorf("%q => %q, want %q", tc.body, got, tc.want)
		}
	}
	for _, raw := range []string{"[USER=all]all[/USER] [SEND=/stop]", "\\[USER=42]name[/USER]", "`[DISK=123]`", "[put=/new]reset[/put]", "[URL=https://example.org]a[/URL]"} {
		if got := Format(raw); activeTags.MatchString(got) {
			t.Errorf("active code in %q", got)
		}
	}
	for _, n := range []int{19996, 20000} {
		long := "**" + strings.Repeat("ё", n) + "**"
		if Format(long) != long {
			t.Fatal("split BB code")
		}
	}
}
