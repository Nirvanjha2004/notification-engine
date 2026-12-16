package template

import (
	"fmt"
	"regexp"
	"strings"
)

var placeholderRegex = regexp.MustCompile(`\{\{\s*([a-zA-Z0-9_.-]+)\s*\}\}`)

// Renderer renders notification templates by replacing {{key}} placeholders.
// In Phase 3, this interface will be backed by a gRPC client to template-svc.
type Renderer interface {
	Render(subjectTmpl, bodyTmpl string, vars map[string]string) (subject string, body string, err error)
}

// LocalRenderer performs in-process placeholder substitution for Phase 1 & 2.
type LocalRenderer struct{}

// NewLocalRenderer creates a new LocalRenderer.
func NewLocalRenderer() *LocalRenderer {
	return &LocalRenderer{}
}

// Render substitutes {{variable}} placeholders in subjectTmpl and bodyTmpl.
// Returns an error if any placeholder referenced in the template is missing from vars.
func (r *LocalRenderer) Render(subjectTmpl, bodyTmpl string, vars map[string]string) (string, string, error) {
	subject, err := renderString(subjectTmpl, vars)
	if err != nil {
		return "", "", fmt.Errorf("render subject: %w", err)
	}
	body, err := renderString(bodyTmpl, vars)
	if err != nil {
		return "", "", fmt.Errorf("render body: %w", err)
	}
	return subject, body, nil
}

func renderString(tmpl string, vars map[string]string) (string, error) {
	if tmpl == "" {
		return "", nil
	}
	var missing []string
	seenMissing := make(map[string]struct{})

	result := placeholderRegex.ReplaceAllStringFunc(tmpl, func(match string) string {
		submatches := placeholderRegex.FindStringSubmatch(match)
		if len(submatches) < 2 {
			return match
		}
		key := submatches[1]
		val, ok := vars[key]
		if !ok {
			if _, exists := seenMissing[key]; !exists {
				seenMissing[key] = struct{}{}
				missing = append(missing, key)
			}
			return match
		}
		return val
	})

	if len(missing) > 0 {
		return "", fmt.Errorf("missing template variables: %s", strings.Join(missing, ", "))
	}
	return result, nil
}
