package conversation

import (
	"regexp"
	"strings"
)

var (
	reFencedCode   = regexp.MustCompile("(?s)```.*?```")
	reInlineCode   = regexp.MustCompile("`([^`]*)`")
	reMarkdownLink = regexp.MustCompile(`!?\[([^\]]*)\]\([^)]*\)`)
	reURL          = regexp.MustCompile(`(?i)\b(?:https?://|www\.)\S+`)
	reHeading      = regexp.MustCompile(`(?m)^\s*#{1,6}\s+`)
	reBlockquote   = regexp.MustCompile(`(?m)^\s*>\s?`)
	reListBullet   = regexp.MustCompile(`(?m)^\s*[-*+]\s+`)
)

// TextCleaner normalizes LLM markdown text into speakable plain text for TTS
// by stripping code blocks, markdown syntax, URLs, and emojis while preserving
// meaningful prose and symbols (such as currency and math signs).
type TextCleaner struct{}

// NewTextCleaner creates a new text cleaner.
func NewTextCleaner() *TextCleaner {
	return &TextCleaner{}
}

// Clean strips Markdown, fenced code blocks, URLs, and emojis for TTS synthesis.
func (c *TextCleaner) Clean(text string) string {
	if text == "" {
		return ""
	}

	// Remove fenced code blocks completely; unwrap inline code backticks.
	text = reFencedCode.ReplaceAllString(text, " ")
	text = reInlineCode.ReplaceAllString(text, "$1")

	// Convert markdown links/images [label](url) -> label.
	text = reMarkdownLink.ReplaceAllString(text, "$1")

	// Strip bare URLs.
	text = reURL.ReplaceAllString(text, " ")

	// Strip markdown block prefixes (keep heading/list text).
	text = reHeading.ReplaceAllString(text, "")
	text = reBlockquote.ReplaceAllString(text, "")
	text = reListBullet.ReplaceAllString(text, "")

	// Strip emphasis markers.
	text = strings.ReplaceAll(text, "**", "")
	text = strings.ReplaceAll(text, "__", "")
	text = strings.ReplaceAll(text, "~~", "")
	text = strings.ReplaceAll(text, "*", "")

	// Strip emojis.
	text = removeEmojis(text)

	// Collapse whitespace.
	text = strings.Join(strings.Fields(text), " ")
	return strings.TrimSpace(text)
}

func removeEmojis(text string) string {
	var b strings.Builder
	b.Grow(len(text))
	for _, r := range text {
		if !isEmojiRune(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func isEmojiRune(r rune) bool {
	switch {
	case r >= 0x1F300 && r <= 0x1FAFF: // Misc Symbols & Pictographs, Emoticons, Transport, Supplemental
		return true
	case r >= 0x2600 && r <= 0x27BF: // Misc symbols & Dingbats
		return true
	case r >= 0xFE00 && r <= 0xFE0F: // Variation selectors
		return true
	case r == 0x200D || r == 0x20E3: // ZWJ / Combining enclosing keycap
		return true
	case r >= 0x1F1E6 && r <= 0x1F1FF: // Regional indicator flags
		return true
	default:
		return false
	}
}
