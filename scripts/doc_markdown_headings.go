package main

import (
	"bytes"
	"regexp"
)

var (
	docATXHeading    = regexp.MustCompile(`^#{1,6}(?:[ \t]|$)`)
	docSetextHeading = regexp.MustCompile(`^(?:=+|-+)[ \t]*$`)
	docThematicBreak = regexp.MustCompile(`^(?:\*(?:[ \t]*\*){2,}|-(?:[ \t]*-){2,}|_(?:[ \t]*_){2,})[ \t]*$`)
	docListMarker    = regexp.MustCompile(`^(?:[-+*]|[0-9]{1,9}[.)]) +`)
	docHTMLRawTag    = regexp.MustCompile(`(?i)^<(?:script|pre|style|textarea)(?:[ >]|$)`)
	docHTMLRawEnd    = regexp.MustCompile(`(?i)</(?:script|pre|style|textarea)>`)
	docHTMLBlockTag  = regexp.MustCompile(`(?i)^</?(?:address|article|aside|base|basefont|blockquote|body|caption|center|col|colgroup|dd|details|dialog|dir|div|dl|dt|fieldset|figcaption|figure|footer|form|frame|frameset|h[1-6]|head|header|hr|html|iframe|legend|li|link|main|menu|menuitem|nav|noframes|ol|optgroup|option|p|param|search|section|summary|table|tbody|td|tfoot|th|thead|title|tr|track|ul)(?: |/?>|$)`)
	docHTMLTag       = regexp.MustCompile(`^(?:</[a-zA-Z][a-zA-Z0-9-]* *>|<[a-zA-Z][a-zA-Z0-9-]*(?: +[a-zA-Z_:][a-zA-Z0-9_.:-]*(?: *= *(?:[^ "'=<>\x60]+|'[^']*'|"[^"]*"))?)* */?>) *$`)
)

type markdownHTMLBlock struct {
	end        string
	untilBlank bool
	endPattern *regexp.Regexp
}

func (block markdownHTMLBlock) active() bool {
	return block.end != "" || block.untilBlank || block.endPattern != nil
}

func (block markdownHTMLBlock) finished(line []byte) bool {
	switch {
	case block.untilBlank:
		return len(bytes.TrimSpace(line)) == 0
	case block.endPattern != nil:
		return block.endPattern.Match(line)
	default:
		return bytes.Contains(line, []byte(block.end))
	}
}

// markdownHeadingLines identifies source lines of ATX and Setext headings.
// The issue key scan still examines the original bytes, including code blocks.
func markdownHeadingLines(source []byte) map[int]bool {
	headings := make(map[int]bool)
	paragraphStart := 0
	// A zero indent marks a blockquote; a positive indent marks a list item.
	var containers []int
	var fence []byte
	var htmlBlock markdownHTMLBlock
lines:
	for number := 1; len(source) > 0; number++ {
		line, rest, _ := bytes.Cut(source, []byte("\n"))
		source = rest
		line = expandMarkdownTabs(bytes.TrimSuffix(line, []byte("\r")))
		for index, indent := range containers {
			content, ok := continueMarkdownContainer(line, indent)
			if !ok {
				if len(fence) == 0 && !htmlBlock.active() && paragraphStart > 0 && markdownLazyContinuation(line) {
					continue lines
				}
				containers = containers[:index]
				fence, htmlBlock, paragraphStart = nil, markdownHTMLBlock{}, 0

				break
			}
			line = content
		}
		if len(fence) > 0 {
			if content, _, ok := markdownBlock(line); ok && bytes.HasPrefix(content, fence) &&
				len(bytes.Trim(bytes.TrimLeft(content, string(fence[0])), " \t")) == 0 {
				fence = nil
			}

			continue
		}
		if htmlBlock.active() {
			if htmlBlock.finished(line) {
				htmlBlock = markdownHTMLBlock{}
			}

			continue
		}

		// Containers can be nested in either order. New containers interrupt
		// the paragraph and their markers are not part of the heading.
		for {
			content, indent, ok := markdownBlock(line)
			if !ok {
				break
			}
			if quoted, ok := stripMarkdownQuoteMarker(content); ok {
				containers = append(containers, 0)
				line, paragraphStart = quoted, 0

				continue
			}
			if paragraphStart > 0 && docSetextHeading.Match(content) || docThematicBreak.Match(content) {
				break
			}
			padding := markdownListPadding(content, paragraphStart > 0)
			if padding == 0 {
				break
			}
			containers = append(containers, indent+padding)
			line, paragraphStart = content[padding:], 0
		}

		content, _, block := markdownBlock(line)
		if block {
			htmlBlock = beginMarkdownHTML(content, paragraphStart > 0)
			if htmlBlock.active() {
				paragraphStart = 0
				if htmlBlock.finished(content) {
					htmlBlock = markdownHTMLBlock{}
				}

				continue
			}
		}
		switch {
		case len(bytes.TrimSpace(line)) == 0:
			paragraphStart = 0
		case block && paragraphStart > 0 && docSetextHeading.Match(content):
			for titleLine := paragraphStart; titleLine < number; titleLine++ {
				headings[titleLine] = true
			}
			paragraphStart = 0
		case block && docThematicBreak.Match(content):
			paragraphStart = 0
		case block && docATXHeading.Match(content):
			headings[number] = true
			paragraphStart = 0
		case block:
			fence = markdownFence(content)
			switch {
			case len(fence) > 0:
				paragraphStart = 0
			case paragraphStart == 0:
				paragraphStart = number
			}
		}
	}

	return headings
}

// Paragraph text can omit a quote or list prefix. A new block cannot.
func markdownLazyContinuation(line []byte) bool {
	if len(bytes.TrimSpace(line)) == 0 {
		return false
	}
	content, _, block := markdownBlock(line)
	_, quoted := stripMarkdownQuoteMarker(content)

	return !block || (!quoted && !docATXHeading.Match(content) && !docThematicBreak.Match(content) &&
		!beginMarkdownHTML(content, true).active() && len(markdownFence(content)) == 0 &&
		markdownListPadding(content, true) == 0)
}

// HTML is opaque to Markdown block parsing. Only its boundaries matter here;
// ticket keys inside it are still scanned in the original source.
func beginMarkdownHTML(content []byte, interrupt bool) markdownHTMLBlock {
	if len(content) == 0 || content[0] != '<' {
		return markdownHTMLBlock{}
	}
	switch {
	case bytes.HasPrefix(content, []byte("<!--")):
		return markdownHTMLBlock{end: "-->"}
	case bytes.HasPrefix(content, []byte("<?")):
		return markdownHTMLBlock{end: "?>"}
	case bytes.HasPrefix(content, []byte("<![CDATA[")):
		return markdownHTMLBlock{end: "]]>"}
	case len(content) > 2 && content[1] == '!' && content[2] >= 'A' && content[2] <= 'Z':
		return markdownHTMLBlock{end: ">"}
	}
	if docHTMLRawTag.Match(content) {
		return markdownHTMLBlock{endPattern: docHTMLRawEnd}
	}
	if docHTMLBlockTag.Match(content) || !interrupt && docHTMLTag.Match(content) {
		return markdownHTMLBlock{untilBlank: true}
	}

	return markdownHTMLBlock{}
}

func markdownListPadding(content []byte, interrupt bool) int {
	marker := docListMarker.Find(content)
	if len(marker) == 0 {
		return 0
	}
	symbol := bytes.TrimRight(marker, " ")
	if interrupt && (len(content) == len(marker) ||
		len(symbol) > 1 && !bytes.Equal(bytes.TrimLeft(symbol[:len(symbol)-1], "0"), []byte("1"))) {
		return 0 // An interrupting list needs content and must start at one if ordered.
	}
	if len(marker)-len(symbol) >= 5 {
		return len(symbol) + 1 // The remaining spaces belong to the item.
	}

	return len(marker)
}

func continueMarkdownContainer(line []byte, indent int) ([]byte, bool) {
	content, padding, block := markdownBlock(line)
	if indent == 0 {
		if !block {
			return nil, false
		}

		return stripMarkdownQuoteMarker(content)
	}
	if padding >= indent {
		return line[indent:], true
	}

	return line, len(bytes.TrimSpace(line)) == 0
}

func markdownBlock(line []byte) (content []byte, indent int, block bool) {
	content = bytes.TrimLeft(line, " ")
	indent = len(line) - len(content)

	return content, indent, indent <= 3
}

func stripMarkdownQuoteMarker(line []byte) ([]byte, bool) {
	if len(line) == 0 || line[0] != '>' {
		return nil, false
	}
	line = line[1:]
	if len(line) > 0 && line[0] == ' ' {
		line = line[1:]
	}

	return line, true
}

func expandMarkdownTabs(line []byte) []byte {
	if bytes.IndexByte(line, '\t') < 0 {
		return line
	}
	expanded := make([]byte, 0, len(line))
	for _, char := range line {
		if char == '\t' {
			expanded = append(expanded, "    "[:4-len(expanded)%4]...)
		} else {
			expanded = append(expanded, char)
		}
	}

	return expanded
}

func markdownFence(line []byte) []byte {
	if len(line) == 0 || line[0] != '`' && line[0] != '~' {
		return nil
	}
	width := 1
	for width < len(line) && line[width] == line[0] {
		width++
	}
	if width < 3 || line[0] == '`' && bytes.IndexByte(line[width:], '`') >= 0 {
		return nil
	}

	return line[:width]
}
