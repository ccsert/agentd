package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	maxOutputSchemaBytes      = 128 << 10
	maxStructuredSummaryBytes = 256 << 10
	maxStructuredPayloadBytes = 64 << 10
)

type outputSchema struct {
	deny       bool
	types      []string
	required   []string
	properties map[string]*outputSchema
	additional *outputSchema
	items      *outputSchema
	enum       []outputJSON
	constant   *outputJSON
	bounds     []outputBound
	anyOf      []*outputSchema
	oneOf      []*outputSchema
}

type outputBound struct {
	keyword string
	value   outputDecimal
}

func parseRunOutputSchema(raw string) (*outputSchema, error) {
	if raw == "" {
		return nil, nil
	}
	if len(raw) > maxOutputSchemaBytes {
		return nil, errors.New("output_schema_json exceeds 128 KiB")
	}
	value, err := readOutputJSON(raw)
	if err != nil || value.kind != "object" {
		return nil, errors.New("output_schema_json must be a JSON object schema")
	}
	return compileOutputSchema(value)
}

func compileOutputSchema(value outputJSON) (*outputSchema, error) {
	schema := &outputSchema{}
	if value.kind == "boolean" {
		schema.deny = !value.truth
		return schema, nil
	}
	if value.kind != "object" {
		return nil, errors.New("expected an object or boolean schema")
	}
	for _, keyword := range slices.Sorted(maps.Keys(value.object)) {
		child := value.object[keyword]
		var err error
		switch keyword {
		case "type":
			schema.types, err = outputTypes(child)
		case "required":
			schema.required, err = schemaStrings(child)
		case "properties":
			schema.properties, err = schemaProperties(child)
		case "additionalProperties":
			schema.additional, err = compileOutputSchema(child)
		case "items":
			schema.items, err = compileOutputSchema(child)
		case "enum":
			if child.kind != "array" || len(child.array) == 0 {
				err = errors.New("expected a nonempty array")
			} else {
				schema.enum = child.array
			}
		case "const":
			schema.constant = &child
		case "minimum", "maximum", "minLength", "maxLength", "minItems", "maxItems":
			if child.kind != "number" || (keyword != "minimum" && keyword != "maximum" &&
				(child.number.sign < 0 || !child.number.integer())) {
				err = errors.New("invalid numeric bound")
			} else {
				schema.bounds = append(schema.bounds, outputBound{keyword: keyword, value: child.number})
			}
		case "anyOf":
			schema.anyOf, err = schemaAlternatives(child)
		case "oneOf":
			schema.oneOf, err = schemaAlternatives(child)
		}
		if err != nil {
			return nil, fmt.Errorf("output schema %s: %w", keyword, err)
		}
	}
	return schema, nil
}

func outputTypes(value outputJSON) ([]string, error) {
	types := []string{value.text}
	if value.kind == "array" {
		var err error
		types, err = schemaStrings(value)
		if err != nil {
			return nil, err
		}
	}
	if len(types) == 0 {
		return nil, errors.New("expected at least one schema type")
	}
	for _, kind := range types {
		switch kind {
		case "object", "array", "string", "number", "integer", "boolean", "null":
		default:
			return nil, errors.New("unknown schema type")
		}
	}
	return types, nil
}

func schemaStrings(value outputJSON) ([]string, error) {
	if value.kind != "array" {
		return nil, errors.New("expected an array of strings")
	}
	items := make([]string, 0, len(value.array))
	seen := make(map[string]struct{}, len(value.array))
	for _, item := range value.array {
		if _, duplicate := seen[item.text]; item.kind != "string" || duplicate {
			return nil, errors.New("expected unique strings")
		}
		seen[item.text] = struct{}{}
		items = append(items, item.text)
	}
	return items, nil
}

func schemaProperties(value outputJSON) (map[string]*outputSchema, error) {
	if value.kind != "object" {
		return nil, errors.New("expected a properties object")
	}
	properties := make(map[string]*outputSchema, len(value.object))
	for _, name := range slices.Sorted(maps.Keys(value.object)) {
		schema, err := compileOutputSchema(value.object[name])
		if err != nil {
			return nil, err
		}
		properties[name] = schema
	}
	return properties, nil
}

func schemaAlternatives(value outputJSON) ([]*outputSchema, error) {
	if value.kind != "array" || len(value.array) == 0 {
		return nil, errors.New("expected a nonempty array of schemas")
	}
	schemas := make([]*outputSchema, 0, len(value.array))
	for _, child := range value.array {
		schema, err := compileOutputSchema(child)
		if err != nil {
			return nil, err
		}
		schemas = append(schemas, schema)
	}
	return schemas, nil
}

var errOutputValidationLimit = errors.New("structured output exceeded validation work limit")

func (s *outputSchema) validate(value outputJSON, budget *int) error {
	*budget--
	if *budget < 0 {
		return errOutputValidationLimit
	}
	if s.deny {
		return errors.New("value is disallowed by the schema")
	}
	if len(s.types) > 0 && !s.matchesType(value) {
		return fmt.Errorf("expected type %s", strings.Join(s.types, " or "))
	}
	if s.constant != nil && !equalOutputJSON(value, *s.constant) {
		return errors.New("value does not match const")
	}
	if len(s.enum) > 0 && !slices.ContainsFunc(s.enum, func(candidate outputJSON) bool {
		return equalOutputJSON(value, candidate)
	}) {
		return errors.New("value does not match enum")
	}
	for _, bound := range s.bounds {
		if err := bound.validate(value); err != nil {
			return err
		}
	}
	switch value.kind {
	case "object":
		if err := s.validateProperties(value.object, budget); err != nil {
			return err
		}
	case "array":
		if s.items != nil {
			for index, item := range value.array {
				if err := s.items.validate(item, budget); err != nil {
					return fmt.Errorf("item %d: %w", index, err)
				}
			}
		}
	}
	if err := validateAlternatives(s.anyOf, value, budget, false); err != nil {
		return err
	}
	return validateAlternatives(s.oneOf, value, budget, true)
}

func (s *outputSchema) matchesType(value outputJSON) bool {
	return slices.Contains(s.types, value.kind) ||
		value.kind == "number" && slices.Contains(s.types, "integer") && value.number.integer()
}

func (s *outputSchema) validateProperties(object map[string]outputJSON, budget *int) error {
	for _, required := range s.required {
		if _, ok := object[required]; !ok {
			return fmt.Errorf("missing required property %q", required)
		}
	}
	if len(s.properties) == 0 && s.additional == nil {
		return nil
	}
	for _, name := range slices.Sorted(maps.Keys(object)) {
		property := s.properties[name]
		if property == nil {
			property = s.additional
		}
		if property != nil {
			if err := property.validate(object[name], budget); err != nil {
				return fmt.Errorf("property %q: %w", name, err)
			}
		}
	}
	return nil
}

func (bound outputBound) validate(value outputJSON) error {
	var number outputDecimal
	switch bound.keyword {
	case "minimum", "maximum":
		if value.kind != "number" {
			return nil
		}
		number = value.number
	case "minLength", "maxLength":
		if value.kind != "string" {
			return nil
		}
		number = parseOutputDecimal(strconv.Itoa(utf8.RuneCountInString(value.text)))
	case "minItems", "maxItems":
		if value.kind != "array" {
			return nil
		}
		number = parseOutputDecimal(strconv.Itoa(len(value.array)))
	}
	order := number.compare(bound.value)
	if strings.HasPrefix(bound.keyword, "min") && order < 0 || strings.HasPrefix(bound.keyword, "max") && order > 0 {
		return fmt.Errorf("value violates %s", bound.keyword)
	}
	return nil
}

func validateAlternatives(alternatives []*outputSchema, value outputJSON, budget *int, exclusive bool) error {
	if len(alternatives) == 0 {
		return nil
	}
	matches := 0
	for _, schema := range alternatives {
		err := schema.validate(value, budget)
		if errors.Is(err, errOutputValidationLimit) {
			return err
		}
		if err == nil {
			matches++
			if !exclusive {
				return nil
			}
			if matches > 1 {
				return errors.New("value matches multiple oneOf alternatives")
			}
		}
	}
	if matches == 0 {
		if exclusive {
			return errors.New("value does not match any oneOf alternatives")
		}
		return errors.New("value does not match any anyOf alternatives")
	}
	return nil
}

func (s *outputSchema) validateSummary(summary string, redactor *Redactor) (*pb.StructuredOutputResult, string) {
	result := &pb.StructuredOutputResult{Validated: true}
	start, end := outputJSONRange(summary)
	payload, changed := redactor.scrubJSON(summary[start:end])
	if changed {
		summary = summary[:start] + payload + summary[end:]
	}
	value, err := readOutputJSON(payload)
	if err != nil {
		result.ValidationError = "final summary does not contain a valid JSON payload"
		return result, summary
	}
	var compact bytes.Buffer
	if json.Compact(&compact, []byte(payload)) == nil && compact.Len() <= maxStructuredPayloadBytes {
		result.JsonPayload = compact.String()
	}
	budget := 250000
	if err := s.validate(value, &budget); err != nil {
		result.ValidationError = truncateOutputError(scrub(redactor, err.Error()))
	} else {
		result.Valid = true
	}
	return result, summary
}

func truncateOutputError(message string) string {
	if len(message) <= 2048 {
		return message
	}
	end := 2048
	for !utf8.RuneStart(message[end]) {
		end--
	}
	return strings.Clone(message[:end])
}

func outputJSONRange(summary string) (int, int) {
	if trimmed := strings.TrimSpace(summary); trimmed != "" && json.Valid([]byte(trimmed)) {
		start := strings.Index(summary, trimmed)
		return start, start + len(trimmed)
	}
	if start, end := lastFencedJSONRange(summary); end > start {
		return start, end
	}
	return lastBalancedJSONRange(summary)
}

func lastFencedJSONRange(summary string) (int, int) {
	var lastStart, lastEnd int
	var start, fence int
	var jsonFence bool
	offset := 0
	for line := range strings.SplitSeq(summary, "\n") {
		if fence == 0 {
			if idx := strings.Index(line, "```"); idx >= 0 {
				tail := line[idx:]
				count := len(tail) - len(strings.TrimLeft(tail, "`"))
				tag := strings.TrimSpace(tail[count:])
				fence = count
				jsonFence = tag == "" || strings.EqualFold(tag, "json")
				start = offset + len(line) + 1
			}
		} else {
			trimmed := strings.TrimSpace(line)
			count := len(trimmed) - len(strings.TrimLeft(trimmed, "`"))
			if count >= fence && trimmed[count:] == "" {
				if jsonFence && offset > start {
					if cand := strings.TrimSpace(summary[start:offset]); cand != "" && json.Valid([]byte(cand)) {
						rel := strings.Index(summary[start:offset], cand)
						lastStart, lastEnd = start+rel, start+rel+len(cand)
					}
				}
				fence = 0
			}
		}
		offset += len(line) + 1
	}
	return lastStart, lastEnd
}

func lastBalancedJSONRange(summary string) (int, int) {
	var lastStart, lastEnd int
	for i := 0; i < len(summary); i++ {
		open := summary[i]
		if open != '{' && open != '[' {
			continue
		}
		end := matchJSONContainer(summary, i)
		if end > i && json.Valid([]byte(summary[i:end])) {
			lastStart, lastEnd = i, end
			i = end - 1
		}
	}
	return lastStart, lastEnd
}

func matchJSONContainer(s string, start int) int {
	depth := 0
	inString := false
	escaped := false
	for i := start; i < len(s); i++ {
		c := s[i]
		if inString {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			depth++
		case '}', ']':
			depth--
			if depth == 0 {
				return i + 1
			}
		}
	}
	return 0
}
