package compiler

import "fmt"

// Diagnostic is one static-validation finding.
// Error renders it as "PF001: file:line:column: field: message".
type Diagnostic struct {
	Code, Message, File, Field string
	Line, Column               int
}

// Error implements the error interface.
func (d Diagnostic) Error() string {
	return fmt.Sprintf("%s: %s:%d:%d: %s: %s", d.Code, d.File, d.Line, d.Column, d.Field, d.Message)
}
