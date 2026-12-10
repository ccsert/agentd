package cli

import (
	"io"
	"strings"
	"unicode"

	"golang.org/x/text/width"
)

type uiTable struct {
	ui   terminalUI
	rows [][]string
}

func (t *uiTable) header(labels ...string) {
	for i, label := range labels {
		labels[i] = t.ui.paint(bold, label)
	}
	t.rows = append(t.rows, labels)
}

func (t *uiTable) row(values ...string) {
	for i, value := range values {
		values[i] = terminalCell(value)
	}
	t.rows = append(t.rows, values)
}

func (t *uiTable) field(label, value string) {
	t.row(t.ui.paint(bold, label), value)
}

// textCell is for untrusted table data. Styling, when needed, is then applied
// explicitly at the call site.
func textCell(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, plainTerminalText(s))
}

var cellWhitespace = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ")

func terminalCell(s string) string { return cellWhitespace.Replace(s) }

func displayWidth(s string) int {
	n := 0
	for _, r := range plainTerminalText(s) {
		if unicode.IsControl(r) || unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Me, r) || unicode.Is(unicode.Cf, r) {
			continue
		}
		switch width.LookupRune(r).Kind() {
		case width.EastAsianWide, width.EastAsianFullwidth:
			n += 2
		default:
			n++
		}
	}
	return n
}

func (t *uiTable) writeTo(out io.Writer) error {
	var widths []int
	for _, row := range t.rows {
		for len(widths) < len(row) {
			widths = append(widths, 0)
		}
		for i, cell := range row {
			widths[i] = max(widths[i], displayWidth(cell))
		}
	}
	var result strings.Builder
	for _, row := range t.rows {
		for i, cell := range row {
			result.WriteString(cell)
			if i+1 < len(row) {
				result.WriteString(strings.Repeat(" ", widths[i]-displayWidth(cell)+2))
			}
		}
		result.WriteByte('\n')
	}
	_, err := io.WriteString(out, result.String())
	return err
}

func writeTablePage(out io.Writer, t *uiTable, cursor string) error {
	if err := t.writeTo(out); err != nil {
		return err
	}
	if cursor != "" {
		_, err := io.WriteString(out, t.ui.text("Next cursor: ", "下一页游标: ")+t.ui.paint(dim, textCell(cursor))+"\n")
		return err
	}
	return nil
}
