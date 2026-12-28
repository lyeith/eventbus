package ssm

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

type parameterError struct{ code, message string }

func (err *parameterError) Error() string { return err.code + ": " + err.message }

func newParameterError(code, message string) error {
	return &parameterError{code: code, message: message}
}

func validateParameterName(name string) (string, error) {
	return validateHierarchy(strings.TrimSpace(name))
}

// A path allows root and one trailing separator. The remaining levels
// follow the same rules as a parameter name.
func validateParameterPath(path string) (string, error) {
	path = strings.TrimSpace(path)
	if path == "/" {
		return path, nil
	}
	if !strings.HasPrefix(path, "/") {
		return "", newParameterError("ValidationException", "Path must begin with /")
	}
	return validateHierarchy(strings.TrimSuffix(path, "/"))
}

// Fixture queries also accept an empty root and ignore trailing slashes.
// The native adapter requires an explicit path and validates each level.
func fixturePath(path string) string {
	path = strings.TrimRight(strings.TrimSpace(path), "/")
	if path == "" {
		return "/"
	}
	return path
}

func validateHierarchy(name string) (string, error) {
	if len(name) == 0 || len(name) > 1011 {
		return "", newParameterError("ValidationException", "Name must contain 1 to 1011 characters")
	}
	for _, character := range name {
		if !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' || strings.ContainsRune("_.-/", character)) {
			return "", newParameterError("ValidationException", "Name contains an invalid character")
		}
	}
	if strings.HasSuffix(name, "/") || strings.Contains(name, "//") {
		return "", newParameterError("ValidationException", "Name must identify a parameter, not an empty hierarchy level")
	}
	if strings.Count(strings.TrimPrefix(name, "/"), "/") >= 15 {
		return "", newParameterError("HierarchyLevelLimitExceededException", "A parameter hierarchy can contain at most 15 levels")
	}
	return name, nil
}

// Split the wire selector only. The store validates names for all callers.
func parameterSelector(input string) (name string, version int64, selector string, err error) {
	input = strings.TrimSpace(input)
	if strings.HasPrefix(input, "arn:") {
		return "", 0, "", newParameterError("ValidationException", "Shared and ARN parameter selectors are not supported")
	}
	name = input
	if before, after, found := strings.Cut(input, ":"); found {
		name, selector = before, ":"+after
		for _, digit := range after {
			if digit < '0' || digit > '9' {
				return "", 0, "", newParameterError("ValidationException", "Only numeric version selectors are supported; labels are not supported")
			}
		}
		version, err = strconv.ParseInt(after, 10, 64)
		if err != nil || version <= 0 {
			return "", 0, "", newParameterError("ValidationException", "Only positive numeric version selectors are supported; labels are not supported")
		}
	}
	return name, version, selector, nil
}

func parameterErrorCode(err error) (string, string) {
	var validation *parameterError
	if errors.As(err, &validation) {
		return validation.code, validation.message
	}
	for _, native := range []error{errParameterAlreadyExists, errParameterNotFound, errParameterVersionNotFound, errHierarchyTypeMismatch, errInvalidNextToken} {
		if errors.Is(err, native) {
			return native.Error(), native.Error()
		}
	}
	return "InternalServerError", fmt.Sprint(err)
}
