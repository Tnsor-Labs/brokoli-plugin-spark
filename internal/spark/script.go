package spark

import (
	"strings"
	"unicode"
)

// split divides a script into its statements, without the semicolons, by the
// rules of Spark: a backslash escapes a quote, and a comment may have others in
// it. A part that has nothing but comments is left out. A block of Spark's SQL
// scripting, which starts with BEGIN, is one statement up to the end.
func split(script string) (statements []string) {
	start, first := 0, "" // where the statement starts, and its first word
	end := func(i int) {
		if first != "" {
			statements = append(statements, strings.TrimSpace(script[start:i]))
		}
		start, first = i+1, ""
	}
	for i := 0; i < len(script); {
		switch c := script[i]; {
		case strings.HasPrefix(script[i:], "--"):
			i = after(script, i, "\n")
		case strings.HasPrefix(script[i:], "/*"):
			i = comment(script, i)
		case c == ';':
			end(i)
			i++
		case c == '\'' || c == '"' || c == '`':
			i = quoted(script, i)
			first += "'"
		case unicode.IsSpace(rune(c)):
			i++
		default:
			from := i
			for i++; i < len(script) && isLetter(script[i]) && isLetter(c); i++ {
			}
			if first == "" {
				first = script[from:i]
				if strings.EqualFold(first, "BEGIN") {
					i = len(script)
				}
			}
		}
	}
	end(len(script))
	for i, s := range statements {
		if strings.HasSuffix(s, ";") { // of a block
			statements[i] = strings.TrimSpace(strings.TrimSuffix(s, ";"))
		}
	}
	return statements
}

func isLetter(c byte) bool { return c == '_' || c|0x20 >= 'a' && c|0x20 <= 'z' }

// quoted is the place behind the text or name that starts at i.
func quoted(s string, i int) int {
	quote := s[i]
	for i++; i < len(s); i++ {
		switch {
		case s[i] == '\\' && quote != '`':
			i++
		case s[i] == quote:
			return i + 1 // a doubled quote starts the next text at once
		}
	}
	return len(s)
}

// comment is the place behind the comment that starts at i.
func comment(s string, i int) int {
	depth := 0
	for i < len(s) {
		switch {
		case strings.HasPrefix(s[i:], "/*"):
			depth, i = depth+1, i+2
		case strings.HasPrefix(s[i:], "*/"):
			depth, i = depth-1, i+2
			if depth == 0 {
				return i
			}
		default:
			i++
		}
	}
	return len(s)
}

// after is the place behind the next mark, or the end.
func after(s string, from int, mark string) int {
	if i := strings.Index(s[from:], mark); i >= 0 {
		return from + i + len(mark)
	}
	return len(s)
}
