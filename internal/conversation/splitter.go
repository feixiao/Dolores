// Package conversation implements sentence splitting, text cleaning, and the voice pipeline.
package conversation

import (
	"strings"
	"unicode"
)

// Common English abbreviations that should not trigger sentence splits on '.'.
var commonAbbreviations = map[string]struct{}{
	"mr": {}, "mrs": {}, "ms": {}, "dr": {}, "prof": {},
	"sr": {}, "jr": {}, "st": {}, "vs": {}, "etc": {},
	"no": {}, "fig": {}, "eg": {}, "ie": {}, "e.g": {}, "i.e": {},
	"u.s": {}, "u.k": {}, "a.m": {}, "p.m": {}, "inc": {}, "ltd": {},
}

// SentenceSplitter incrementally splits streaming Chinese/English LLM output into
// speakable sentences/clauses, supporting early first-clause splitting for low TTFA
// while avoiding false splits on decimals, abbreviations, URLs, and ellipses.
type SentenceSplitter struct {
	maxLen              int
	firstClauseMinRunes int

	buf          []rune
	firstEmitted bool
}

// NewSentenceSplitter creates a SentenceSplitter with the given max rune length per segment.
func NewSentenceSplitter(maxLen int) *SentenceSplitter {
	if maxLen <= 0 {
		maxLen = 200
	}
	return &SentenceSplitter{
		maxLen:              maxLen,
		firstClauseMinRunes: 6,
	}
}

// Reset clears internal buffering state for a new turn.
func (s *SentenceSplitter) Reset() {
	s.buf = s.buf[:0]
	s.firstEmitted = false
}

// Push appends a streaming text delta and returns zero or more complete sentences/clauses.
func (s *SentenceSplitter) Push(delta string) []string {
	if delta == "" {
		return nil
	}
	s.buf = append(s.buf, []rune(delta)...)
	return s.drain(false)
}

// Flush returns any remaining buffered text at end-of-stream.
func (s *SentenceSplitter) Flush() string {
	var parts []string
	parts = append(parts, s.drain(true)...)
	if len(s.buf) > 0 {
		if rem := strings.TrimSpace(string(s.buf)); rem != "" {
			parts = append(parts, rem)
		}
		s.buf = s.buf[:0]
	}
	return strings.TrimSpace(strings.Join(parts, " "))
}

// Split splits a complete text into sentences in one shot.
func (s *SentenceSplitter) Split(text string) []string {
	s.Reset()
	if strings.TrimSpace(text) == "" {
		return nil
	}
	out := s.Push(text)
	if tail := s.Flush(); tail != "" {
		out = append(out, tail)
	}
	return out
}

func (s *SentenceSplitter) drain(eof bool) []string {
	var out []string
	for len(s.buf) > 0 {
		cut := s.findSplitIndex(eof)
		if cut <= 0 {
			break
		}
		seg := strings.TrimSpace(string(s.buf[:cut]))
		rem := copy(s.buf, s.buf[cut:])
		s.buf = s.buf[:rem]
		if seg != "" {
			out = append(out, seg)
			s.firstEmitted = true
		}
	}
	return out
}

func (s *SentenceSplitter) findSplitIndex(eof bool) int {
	n := len(s.buf)
	for i := 0; i < n; i++ {
		r := s.buf[i]

		// Always split on newline if there is text before it.
		if r == '\n' {
			if strings.TrimSpace(string(s.buf[:i])) != "" {
				return i + 1
			}
			continue
		}

		// Strong Chinese terminators.
		if r == '。' || r == '！' || r == '？' {
			return consumeTrailingQuotes(s.buf, i+1)
		}

		// First-clause early split on soft clause punctuation to minimize TTFA.
		if !s.firstEmitted && isClausePunct(r) {
			if countNonSpaceRunes(s.buf[:i]) >= s.firstClauseMinRunes {
				if r == ',' || r == ';' || r == ':' {
					// Avoid splitting inside numbers like 1,000 or URLs like http://
					if isInsideNumberOrURL(s.buf, i) {
						continue
					}
				}
				return i + 1
			}
		}

		// Strong ASCII terminators.
		if r == '!' || r == '?' {
			// Consume repeated punctuation like "!!" or "?!"
			if i+1 < n && (s.buf[i+1] == '!' || s.buf[i+1] == '?') {
				continue
			}
			return consumeTrailingQuotes(s.buf, i+1)
		}

		if r == '.' {
			// Wait for 1 rune of lookahead when streaming so we can distinguish
			// "3." + "14", "example." + "com", or ".." + "." from true sentence end.
			if !eof && i == n-1 {
				return -1
			}
			if shouldSkipDot(s.buf, i) {
				continue
			}
			return consumeTrailingQuotes(s.buf, i+1)
		}

		// Enforce maxLen fallback split at a sensible boundary.
		if i+1 >= s.maxLen {
			if soft := findBacktrackBoundary(s.buf[:i+1]); soft > 0 {
				return soft
			}
			return i + 1
		}
	}
	return -1
}

func isClausePunct(r rune) bool {
	switch r {
	case '，', '；', '：', '、', ',', ';', ':':
		return true
	default:
		return false
	}
}

func countNonSpaceRunes(rs []rune) int {
	c := 0
	for _, r := range rs {
		if !unicode.IsSpace(r) {
			c++
		}
	}
	return c
}

func consumeTrailingQuotes(buf []rune, idx int) int {
	for idx < len(buf) {
		switch buf[idx] {
		case '"', '\'', '”', '’', '」', '』', ')', '）':
			idx++
		default:
			return idx
		}
	}
	return idx
}

func shouldSkipDot(buf []rune, i int) bool {
	n := len(buf)
	// Ellipsis ("..." or "..")
	if (i > 0 && buf[i-1] == '.') || (i+1 < n && buf[i+1] == '.') {
		return true
	}
	// Decimal or version number ("3.14", "v1.2")
	if i > 0 && unicode.IsDigit(buf[i-1]) && i+1 < n && unicode.IsDigit(buf[i+1]) {
		return true
	}
	// URL or domain ("https://example.com/a", "foo.bar"): no whitespace after dot and next rune is letter/digit/slash.
	if i+1 < n && !unicode.IsSpace(buf[i+1]) && buf[i+1] != '"' && buf[i+1] != '\'' && buf[i+1] != ')' && buf[i+1] != '”' {
		if unicode.IsLetter(buf[i+1]) || unicode.IsDigit(buf[i+1]) || buf[i+1] == '/' {
			return true
		}
	}
	// Check if token before dot is a URL prefix or known abbreviation.
	tokStart := i
	for tokStart > 0 && !unicode.IsSpace(buf[tokStart-1]) {
		tokStart--
	}
	token := strings.ToLower(string(buf[tokStart:i]))
	if strings.HasPrefix(token, "http://") || strings.HasPrefix(token, "https://") || strings.HasPrefix(token, "www") {
		return true
	}
	cleanTok := strings.TrimLeft(token, `("'([`)
	if _, ok := commonAbbreviations[cleanTok]; ok {
		return true
	}
	return false
}

func isInsideNumberOrURL(buf []rune, i int) bool {
	r := buf[i]
	if r == ',' && i > 0 && unicode.IsDigit(buf[i-1]) && i+1 < len(buf) && unicode.IsDigit(buf[i+1]) {
		return true
	}
	if r == ':' && i+2 < len(buf) && buf[i+1] == '/' && buf[i+2] == '/' {
		return true
	}
	return false
}

func findBacktrackBoundary(seg []rune) int {
	for i := len(seg) - 1; i >= len(seg)/2; i-- {
		if isClausePunct(seg[i]) || unicode.IsSpace(seg[i]) {
			return i + 1
		}
	}
	return -1
}
