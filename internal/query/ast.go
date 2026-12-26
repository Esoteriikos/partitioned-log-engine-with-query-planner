// Package query parses the filter language into an expression tree.
//
//	service = "api" AND status >= 500 AND ts >= "now-1h"
//	  AND msg CONTAINS "timeout" AND NOT (region IN ("eu-1", "eu-2"))
//
// Operators: = != < <= > >= IN CONTAINS, combined with AND, OR, NOT and
// parentheses. Literals are double-quoted strings, numbers, true, false and
// null. A string compared against the timestamp field is parsed as a time
// (RFC 3339, a date, or now±duration) at parse time.
package query

import (
	"fmt"
	"strconv"
	"strings"
)

// Op is a comparison operator.
type Op int

const (
	OpEq Op = iota
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
)

func (o Op) String() string {
	return [...]string{"=", "!=", "<", "<=", ">", ">="}[o]
}

// LitKind tags a Literal.
type LitKind int

const (
	LitString LitKind = iota
	LitInt
	LitFloat
	LitBool
	LitNull
)

// Literal is a constant in the query.
type Literal struct {
	Kind LitKind
	S    string
	I    int64
	F    float64
	B    bool
}

// IsNumeric reports whether the literal is a number.
func (l Literal) IsNumeric() bool { return l.Kind == LitInt || l.Kind == LitFloat }

// Num returns the literal as a float64.
func (l Literal) Num() float64 {
	if l.Kind == LitInt {
		return float64(l.I)
	}
	return l.F
}

// Canonical matches segment.Value.Canonical for dictionary lookups.
func (l Literal) Canonical() string {
	switch l.Kind {
	case LitString:
		return l.S
	case LitInt:
		return strconv.FormatInt(l.I, 10)
	case LitFloat:
		if l.F == float64(int64(l.F)) {
			return strconv.FormatInt(int64(l.F), 10)
		}
		return strconv.FormatFloat(l.F, 'g', -1, 64)
	case LitBool:
		if l.B {
			return "true"
		}
		return "false"
	}
	return "null"
}

func (l Literal) String() string {
	if l.Kind == LitString {
		return strconv.Quote(l.S)
	}
	return l.Canonical()
}

// Expr is a node of the filter tree.
type Expr interface {
	String() string
}

// And matches when every child matches.
type And struct{ Children []Expr }

// Or matches when any child matches.
type Or struct{ Children []Expr }

// Not inverts its child.
type Not struct{ X Expr }

// Cmp compares a field with a literal.
type Cmp struct {
	Field string
	Op    Op
	Value Literal
}

// In matches when the field equals any of the values.
type In struct {
	Field  string
	Values []Literal
}

// Contains matches when the field's string value contains Needle.
type Contains struct {
	Field  string
	Needle string
}

// All matches every row (the empty query).
type All struct{}

func (a *And) String() string {
	parts := make([]string, len(a.Children))
	for i, c := range a.Children {
		parts[i] = c.String()
	}
	return "(" + strings.Join(parts, " AND ") + ")"
}

func (o *Or) String() string {
	parts := make([]string, len(o.Children))
	for i, c := range o.Children {
		parts[i] = c.String()
	}
	return "(" + strings.Join(parts, " OR ") + ")"
}

func (n *Not) String() string { return "NOT " + n.X.String() }
func (c *Cmp) String() string { return fmt.Sprintf("%s %s %s", c.Field, c.Op, c.Value) }
func (c *Contains) String() string {
	return fmt.Sprintf("%s CONTAINS %s", c.Field, strconv.Quote(c.Needle))
}
func (*All) String() string { return "*" }
func (i *In) String() string {
	parts := make([]string, len(i.Values))
	for k, v := range i.Values {
		parts[k] = v.String()
	}
	return fmt.Sprintf("%s IN (%s)", i.Field, strings.Join(parts, ", "))
}

// Fields lists the distinct field names an expression refers to.
func Fields(e Expr) []string {
	seen := map[string]bool{}
	var out []string
	var walk func(Expr)
	walk = func(e Expr) {
		switch n := e.(type) {
		case *And:
			for _, c := range n.Children {
				walk(c)
			}
		case *Or:
			for _, c := range n.Children {
				walk(c)
			}
		case *Not:
			walk(n.X)
		case *Cmp:
			if !seen[n.Field] {
				seen[n.Field] = true
				out = append(out, n.Field)
			}
		case *In:
			if !seen[n.Field] {
				seen[n.Field] = true
				out = append(out, n.Field)
			}
		case *Contains:
			if !seen[n.Field] {
				seen[n.Field] = true
				out = append(out, n.Field)
			}
		}
	}
	walk(e)
	return out
}
