package query

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
)

type tokKind int

const (
	tEOF tokKind = iota
	tIdent
	tString
	tNumber
	tOp // = != < <= > >=
	tLParen
	tRParen
	tComma
	tAnd
	tOr
	tNot
	tIn
	tContains
)

type token struct {
	kind tokKind
	text string
	pos  int
}

type lexer struct {
	s   string
	pos int
}

func (l *lexer) next() (token, error) {
	for l.pos < len(l.s) && unicode.IsSpace(rune(l.s[l.pos])) {
		l.pos++
	}
	if l.pos >= len(l.s) {
		return token{kind: tEOF, pos: l.pos}, nil
	}
	start := l.pos
	c := l.s[l.pos]
	switch {
	case c == '(':
		l.pos++
		return token{tLParen, "(", start}, nil
	case c == ')':
		l.pos++
		return token{tRParen, ")", start}, nil
	case c == ',':
		l.pos++
		return token{tComma, ",", start}, nil
	case c == '"' || c == '\'':
		quote := c
		l.pos++
		var sb strings.Builder
		for l.pos < len(l.s) && l.s[l.pos] != quote {
			if l.s[l.pos] == '\\' && l.pos+1 < len(l.s) {
				n, err := unescape(&sb, l.s[l.pos:])
				if err != nil {
					return token{}, fmt.Errorf("%w at %d", err, l.pos)
				}
				l.pos += n
				continue
			}
			sb.WriteByte(l.s[l.pos])
			l.pos++
		}
		if l.pos >= len(l.s) {
			return token{}, fmt.Errorf("unterminated string at %d", start)
		}
		l.pos++
		return token{tString, sb.String(), start}, nil
	case c == '=' || c == '!' || c == '<' || c == '>':
		l.pos++
		if l.pos < len(l.s) && l.s[l.pos] == '=' {
			l.pos++
		}
		op := l.s[start:l.pos]
		if op == "!" {
			return token{}, fmt.Errorf("bad operator at %d", start)
		}
		if op == "==" {
			op = "="
		}
		return token{tOp, op, start}, nil
	case c == '-' || c == '+' || c == '.' || (c >= '0' && c <= '9'):
		for l.pos < len(l.s) && (strings.IndexByte("0123456789.eE+-", l.s[l.pos]) >= 0) {
			l.pos++
		}
		return token{tNumber, l.s[start:l.pos], start}, nil
	case c == '_' || c == '*' || unicode.IsLetter(rune(c)):
		for l.pos < len(l.s) && (l.s[l.pos] == '_' || l.s[l.pos] == '.' || l.s[l.pos] == '-' || l.s[l.pos] == '*' || l.s[l.pos] == '+' || unicode.IsLetter(rune(l.s[l.pos])) || unicode.IsDigit(rune(l.s[l.pos]))) {
			l.pos++
		}
		word := l.s[start:l.pos]
		switch strings.ToUpper(word) {
		case "AND":
			return token{tAnd, word, start}, nil
		case "OR":
			return token{tOr, word, start}, nil
		case "NOT":
			return token{tNot, word, start}, nil
		case "IN":
			return token{tIn, word, start}, nil
		case "CONTAINS":
			return token{tContains, word, start}, nil
		}
		return token{tIdent, word, start}, nil
	}
	return token{}, fmt.Errorf("unexpected character %q at %d", c, start)
}

// Options controls how literals against the timestamp field are read.
type Options struct {
	TSField string
	Now     time.Time
}

type parser struct {
	toks []token
	i    int
	opts Options
}

// Parse parses a filter. The empty string and "*" mean match everything.
func Parse(src string, opts Options) (Expr, error) {
	if opts.TSField == "" {
		opts.TSField = "ts"
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	if strings.TrimSpace(src) == "" || strings.TrimSpace(src) == "*" {
		return &All{}, nil
	}
	lx := &lexer{s: src}
	var toks []token
	for {
		t, err := lx.next()
		if err != nil {
			return nil, err
		}
		toks = append(toks, t)
		if t.kind == tEOF {
			break
		}
	}
	p := &parser{toks: toks, opts: opts}
	e, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != tEOF {
		return nil, fmt.Errorf("unexpected %q at %d", p.peek().text, p.peek().pos)
	}
	return e, nil
}

func (p *parser) peek() token { return p.toks[p.i] }
func (p *parser) advance() token {
	t := p.toks[p.i]
	if p.i < len(p.toks)-1 {
		p.i++
	}
	return t
}

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	children := []Expr{left}
	for p.peek().kind == tOr {
		p.advance()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		children = append(children, right)
	}
	if len(children) == 1 {
		return left, nil
	}
	return &Or{Children: children}, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	children := []Expr{left}
	for p.peek().kind == tAnd {
		p.advance()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		children = append(children, right)
	}
	if len(children) == 1 {
		return left, nil
	}
	return &And{Children: children}, nil
}

func (p *parser) parseUnary() (Expr, error) {
	t := p.peek()
	switch t.kind {
	case tNot:
		p.advance()
		x, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &Not{X: x}, nil
	case tLParen:
		p.advance()
		e, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.peek().kind != tRParen {
			return nil, fmt.Errorf("expected ) at %d", p.peek().pos)
		}
		p.advance()
		return e, nil
	case tIdent:
		return p.parsePredicate()
	}
	return nil, fmt.Errorf("unexpected %q at %d", t.text, t.pos)
}

func (p *parser) parsePredicate() (Expr, error) {
	field := p.advance().text
	t := p.advance()
	switch t.kind {
	case tOp:
		lit, err := p.parseLiteral(field)
		if err != nil {
			return nil, err
		}
		var op Op
		switch t.text {
		case "=":
			op = OpEq
		case "!=":
			op = OpNe
		case "<":
			op = OpLt
		case "<=":
			op = OpLe
		case ">":
			op = OpGt
		case ">=":
			op = OpGe
		}
		return &Cmp{Field: field, Op: op, Value: lit}, nil
	case tContains:
		v := p.advance()
		if v.kind != tString && v.kind != tIdent && v.kind != tNumber {
			return nil, fmt.Errorf("CONTAINS needs a string at %d", v.pos)
		}
		return &Contains{Field: field, Needle: v.text}, nil
	case tIn:
		if p.advance().kind != tLParen {
			return nil, fmt.Errorf("IN needs ( at %d", t.pos)
		}
		var vals []Literal
		for {
			lit, err := p.parseLiteral(field)
			if err != nil {
				return nil, err
			}
			vals = append(vals, lit)
			n := p.advance()
			if n.kind == tRParen {
				break
			}
			if n.kind != tComma {
				return nil, fmt.Errorf("expected , or ) at %d", n.pos)
			}
		}
		return &In{Field: field, Values: vals}, nil
	}
	return nil, fmt.Errorf("expected operator after %q at %d", field, t.pos)
}

func (p *parser) parseLiteral(field string) (Literal, error) {
	t := p.advance()
	isTS := field == p.opts.TSField
	switch t.kind {
	case tString:
		if isTS {
			if ms, ok := segment.ParseTimeLiteral(t.text, p.opts.Now); ok {
				return Literal{Kind: LitInt, I: ms}, nil
			}
			return Literal{}, fmt.Errorf("bad time %q at %d", t.text, t.pos)
		}
		return Literal{Kind: LitString, S: t.text}, nil
	case tNumber:
		if isTS {
			if ms, ok := segment.ParseTimeLiteral(t.text, p.opts.Now); ok {
				return Literal{Kind: LitInt, I: ms}, nil
			}
		}
		if i, err := strconv.ParseInt(t.text, 10, 64); err == nil {
			return Literal{Kind: LitInt, I: i}, nil
		}
		f, err := strconv.ParseFloat(t.text, 64)
		if err != nil {
			return Literal{}, fmt.Errorf("bad number %q at %d", t.text, t.pos)
		}
		return Literal{Kind: LitFloat, F: f}, nil
	case tIdent:
		switch strings.ToLower(t.text) {
		case "true":
			return Literal{Kind: LitBool, B: true}, nil
		case "false":
			return Literal{Kind: LitBool, B: false}, nil
		case "null":
			return Literal{Kind: LitNull}, nil
		}
		if isTS {
			if ms, ok := segment.ParseTimeLiteral(t.text, p.opts.Now); ok {
				return Literal{Kind: LitInt, I: ms}, nil
			}
		}
		return Literal{}, fmt.Errorf("unexpected word %q at %d (strings need quotes)", t.text, t.pos)
	}
	return Literal{}, fmt.Errorf("expected a value at %d", t.pos)
}

// unescape writes what the escape at the start of s stands for and returns
// its length. It knows the escapes of JSON and of Go, so a string quoted by
// either means the same here. Any other character stands for itself.
func unescape(sb *strings.Builder, s string) (int, error) {
	if !strings.ContainsRune("abfnrtvxuU01234567", rune(s[1])) {
		sb.WriteByte(s[1])
		return 2, nil
	}
	if s[1] == 'u' { // JSON writes characters past U+FFFF as two of these
		hi, err1 := hex4(s, 0)
		lo, err2 := hex4(s, 6)
		if r := utf16.DecodeRune(hi, lo); err1 == nil && err2 == nil && r != unicode.ReplacementChar {
			sb.WriteRune(r)
			return 12, nil
		}
		if err1 == nil && utf16.IsSurrogate(hi) { // half a pair, which JSON readers replace
			sb.WriteRune(unicode.ReplacementChar)
			return 6, nil
		}
	}
	r, multibyte, tail, err := strconv.UnquoteChar(s, '"')
	if err != nil {
		return 0, fmt.Errorf("bad escape %q", s[:min(len(s), 6)])
	}
	if multibyte {
		sb.WriteRune(r)
	} else {
		sb.WriteByte(byte(r))
	}
	return len(s) - len(tail), nil
}

// hex4 reads a \uXXXX escape at s[at:].
func hex4(s string, at int) (rune, error) {
	if len(s) < at+6 || s[at] != '\\' || s[at+1] != 'u' {
		return 0, strconv.ErrSyntax
	}
	n, err := strconv.ParseUint(s[at+2:at+6], 16, 32)
	return rune(n), err
}
