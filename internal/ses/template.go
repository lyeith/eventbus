package ses

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

var sesSubstitution = regexp.MustCompile(`\{\{\{?\s*([^{}]+?)\s*\}?\}\}`)

// This is an optional capture view. The request and original template data stay
// intact; unsupported rich Handlebars expressions do not change API acceptance.
func sesRenderTemplate(template SESTemplate, values map[string]any) (map[string]any, error) {
	result := map[string]any{}
	for field, text := range map[string]string{"subject": template.SubjectPart, "text": template.TextPart, "html": template.HtmlPart} {
		var renderErr error
		rendered := sesSubstitution.ReplaceAllStringFunc(text, func(match string) string {
			parts := sesSubstitution.FindStringSubmatch(match)
			path := strings.TrimSpace(parts[1])
			if strings.ContainsAny(path, "#/@() \t") {
				renderErr = fmt.Errorf("capture view does not render rich Handlebars expression %q", path)
				return match
			}
			var value any = values
			for _, component := range strings.Split(path, ".") {
				object, ok := value.(map[string]any)
				if !ok {
					renderErr = fmt.Errorf("capture substitution %q is unavailable", path)
					return match
				}
				value, ok = object[component]
				if !ok {
					renderErr = fmt.Errorf("capture substitution %q is unavailable", path)
					return match
				}
			}
			if value == nil {
				return ""
			}
			return fmt.Sprint(value)
		})
		if renderErr != nil {
			return nil, renderErr
		}
		result[field] = rendered
	}
	return result, nil
}

// Decode with the native JSON number limits first. UseNumber alone would
// accept overflow, even in a duplicate field later hidden by another value.
func sesTemplateData(api, field, data string) (map[string]any, *sesAPIError) {
	const invalidJSON = " must be valid JSON of at most 262144 characters"
	if utf8.RuneCountInString(data) > 262144 {
		return nil, sesInvalid(api, field+invalidJSON)
	}
	var values map[string]any
	err := json.Unmarshal([]byte(data), &values)
	if _, malformed := err.(*json.SyntaxError); malformed {
		return nil, sesInvalid(api, field+invalidJSON)
	}
	if err == nil && hasTemplateNumber(values) {
		values = exactTemplateValues(data)
	}
	if err != nil || values == nil {
		return nil, sesInvalid(api, field+" must be a JSON object")
	}
	return values, nil
}

// Reconstruct a detached view of already accepted data without rounding
// numeric identifiers. Local tracking can safely bind its own marker here.
func exactTemplateValues(data string) map[string]any {
	var values map[string]any
	decoder := json.NewDecoder(strings.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&values); err != nil {
		return nil
	}
	return values
}

func hasTemplateNumber(value any) bool {
	switch v := value.(type) {
	case float64:
		return true
	case map[string]any:
		for _, item := range v {
			if hasTemplateNumber(item) {
				return true
			}
		}
	case []any:
		for _, item := range v {
			if hasTemplateNumber(item) {
				return true
			}
		}
	}
	return false
}
