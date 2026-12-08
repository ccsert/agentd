package core

import (
	"encoding/json"
	"errors"
	"math/big"
	"strings"
)

type outputJSON struct {
	kind   string
	text   string
	truth  bool
	number outputDecimal
	array  []outputJSON
	object map[string]outputJSON
}

func readOutputJSON(raw string) (outputJSON, error) {
	if !json.Valid([]byte(raw)) {
		return outputJSON{}, errors.New("invalid JSON")
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	return decodeOutputJSON(decoder, 0)
}

func decodeOutputJSON(decoder *json.Decoder, depth int) (outputJSON, error) {
	if depth > 128 {
		return outputJSON{}, errors.New("JSON exceeds nesting limit")
	}
	token, err := decoder.Token()
	if err != nil {
		return outputJSON{}, err
	}
	switch value := token.(type) {
	case string:
		return outputJSON{kind: "string", text: value}, nil
	case json.Number:
		return outputJSON{kind: "number", number: parseOutputDecimal(value.String())}, nil
	case bool:
		return outputJSON{kind: "boolean", truth: value}, nil
	case nil:
		return outputJSON{kind: "null"}, nil
	case json.Delim:
		if value == '[' {
			out := outputJSON{kind: "array"}
			for decoder.More() {
				child, err := decodeOutputJSON(decoder, depth+1)
				if err != nil {
					return outputJSON{}, err
				}
				out.array = append(out.array, child)
			}
			_, err := decoder.Token()
			return out, err
		}
		out := outputJSON{kind: "object", object: make(map[string]outputJSON)}
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return outputJSON{}, err
			}
			child, err := decodeOutputJSON(decoder, depth+1)
			if err != nil {
				return outputJSON{}, err
			}
			out.object[key.(string)] = child
		}
		_, err := decoder.Token()
		return out, err
	}
	return outputJSON{}, errors.New("invalid JSON value")
}

// Store the significant digits and decimal point position separately. This
// compares JSON numbers exactly without expanding arbitrarily large exponents.
type outputDecimal struct {
	sign   int
	digits string
	point  *big.Int
}

func parseOutputDecimal(raw string) outputDecimal {
	sign := 1
	if tail, negative := strings.CutPrefix(raw, "-"); negative {
		sign, raw = -1, tail
	}
	point := new(big.Int)
	if i := strings.IndexAny(raw, "eE"); i >= 0 {
		_, _ = point.SetString(raw[i+1:], 10)
		raw = raw[:i]
	}
	whole, fraction, _ := strings.Cut(raw, ".")
	digits := whole + fraction
	nonzero := strings.TrimLeft(digits, "0")
	if nonzero == "" {
		return outputDecimal{}
	}
	point.Add(point, big.NewInt(int64(len(whole)-len(digits)+len(nonzero))))
	return outputDecimal{sign: sign, digits: strings.TrimRight(nonzero, "0"), point: point}
}

func (n outputDecimal) integer() bool {
	return n.sign == 0 || n.point.Cmp(big.NewInt(int64(len(n.digits)))) >= 0
}

func (n outputDecimal) compare(other outputDecimal) int {
	if n.sign != other.sign {
		return n.sign - other.sign
	}
	if n.sign == 0 {
		return 0
	}
	if order := n.point.Cmp(other.point); order != 0 {
		return n.sign * order
	}
	return n.sign * strings.Compare(n.digits, other.digits)
}

func equalOutputJSON(left, right outputJSON) bool {
	if left.kind != right.kind {
		return false
	}
	switch left.kind {
	case "number":
		return left.number.compare(right.number) == 0
	case "string":
		return left.text == right.text
	case "boolean":
		return left.truth == right.truth
	case "array":
		if len(left.array) != len(right.array) {
			return false
		}
		for i, value := range left.array {
			if !equalOutputJSON(value, right.array[i]) {
				return false
			}
		}
	case "object":
		if len(left.object) != len(right.object) {
			return false
		}
		for name, value := range left.object {
			if !equalOutputJSON(value, right.object[name]) {
				return false
			}
		}
	}
	return true
}
