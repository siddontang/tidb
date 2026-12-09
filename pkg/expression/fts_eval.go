// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package expression

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/util/collate"
)

// This file evaluates MATCH ... AGAINST row by row inside TiDB with the
// semantics of the MySQL 8.0 InnoDB built-in full-text parser. It is used
// outside Starter deployment mode, where FULLTEXT indexes are metadata only
// and no native full-text engine exists.
//
// A row matches when the InnoDB full-text index over the matched columns
// would return it, using the InnoDB defaults:
//   - words are maximal runs of letters, digits and '_' (BMP characters only),
//     apostrophes and other punctuation separate words;
//   - only words of innodb_ft_min_token_size (3) to innodb_ft_max_token_size
//     (84) characters that are not in the default InnoDB stopword list
//     (compared case-insensitively, accent-sensitively) are indexed, so other
//     words never match a term;
//   - words compare by the collation of the first matched column, after
//     lowercasing unless the collation is binary;
//   - a phrase matches consecutive words of a single column; leading
//     non-indexed words of the phrase are ignored, later ones must match.
//
// Boolean mode follows the InnoDB query grammar (fts0blex.l / fts0pars.y),
// including its evaluation order inside a group: optional and '<' '>' items
// first, then '+' items, then '-' items, while '+'/'-' applied to a term that
// splits into several words (for example "+john.smith") act in place.
// Natural language mode matches rows containing any query word or phrase.
// The relevance value is an approximation; only zero versus non-zero is exact.

const (
	ftsMinTokenSize = 3
	ftsMaxTokenSize = 84
	// ftsMaxNestingDepth bounds parenthesized nesting to keep recursion bounded.
	ftsMaxNestingDepth = 64
	// ftsTermWeight and ftsRankAdjust approximate the InnoDB ranking: each
	// occurrence of a matched word contributes a small positive weight, and
	// the '>' '<' '~' operators move the rank by one.
	ftsTermWeight = 0.1
	ftsRankAdjust = 1.0
	// ftsMinRank is returned for a matched row whose computed rank is 0, so
	// that a matched row is always truthy, as InnoDB does.
	ftsMinRank = 1e-9
)

// ftsStopwordSet is INFORMATION_SCHEMA.INNODB_FT_DEFAULT_STOPWORD.
var ftsStopwordSet = func() map[string]struct{} {
	set := make(map[string]struct{})
	for _, w := range []string{
		"a", "about", "an", "are", "as", "at", "be", "by", "com", "de", "en", "for", "from", "how", "i",
		"in", "is", "it", "la", "of", "on", "or", "that", "the", "this", "to", "was", "what", "when",
		"where", "who", "will", "with", "und", "www",
	} {
		set[w] = struct{}{}
	}
	return set
}()

type ftsOperator uint8

const (
	ftsOpNone   ftsOperator = iota // no operator: optional
	ftsOpExist                     // '+': required
	ftsOpIgnore                    // '-': excluded
	ftsOpNegate                    // '~': rank only
	ftsOpIncr                      // '>': optional, rank up
	ftsOpDecr                      // '<': optional, rank down
)

type ftsNodeKind uint8

const (
	ftsNodeTerm ftsNodeKind = iota
	ftsNodePhrase
	ftsNodeGroup
)

type ftsNode struct {
	kind ftsNodeKind
	op   ftsOperator
	// inPlace is set for the words of a term that splits into several words.
	// InnoDB applies their operator immediately instead of deferring '+' and
	// '-' items to the end of the group.
	inPlace bool

	// ftsNodeTerm
	word     string
	wildcard bool
	key      string

	// ftsNodePhrase: phraseKeys are the phrase words starting from the first
	// indexable one; the phrase matches nothing when no word is indexable.
	phraseWords []string
	phraseKeys  []string

	// ftsNodeGroup
	children []*ftsNode
}

// ftsQuery is a parsed and compiled AGAINST string.
type ftsQuery struct {
	root      *ftsNode
	hasPhrase bool
	matcher   *ftsWordMatcher
}

// ftsWordMatcher compares words the way an InnoDB full-text index of the
// given collation does.
type ftsWordMatcher struct {
	collator  collate.Collator
	lowercase bool
}

func newFTSWordMatcher(collation string) *ftsWordMatcher {
	m := &ftsWordMatcher{
		collator: collate.GetCollator(collation),
		// InnoDB lowercases words unless the collation is binary, in which
		// case the search is case-sensitive.
		lowercase: collation != charset.CollationBin && !strings.HasSuffix(collation, "_bin"),
	}
	return m
}

func (m *ftsWordMatcher) key(word string) string {
	if m.lowercase {
		word = strings.ToLower(word)
	}
	return string(m.collator.Key(word))
}

// ftsIndexable reports whether InnoDB would put the word into the index.
func ftsIndexable(word string) bool {
	n := utf8.RuneCountInString(word)
	if n < ftsMinTokenSize || n > ftsMaxTokenSize {
		return false
	}
	_, isStopword := ftsStopwordSet[strings.ToLower(word)]
	return !isStopword
}

// isFTSWordRune follows true_word_char() of the InnoDB built-in parser:
// letters, digits and '_'. Characters outside the BMP have no ctype in MySQL
// and act as separators.
func isFTSWordRune(r rune, size int) bool {
	if r == utf8.RuneError && size <= 1 {
		return false
	}
	if r == '_' {
		return true
	}
	if r > 0xFFFF {
		return false
	}
	return unicode.IsLetter(r) || unicode.IsDigit(r)
}

// ftsSplitWords splits s into words with the InnoDB built-in parser rules.
func ftsSplitWords(s string) []string {
	var words []string
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if !isFTSWordRune(r, size) {
			i += size
			continue
		}
		j := i + size
		for j < len(s) {
			r, size = utf8.DecodeRuneInString(s[j:])
			if !isFTSWordRune(r, size) {
				break
			}
			j += size
		}
		words = append(words, s[i:j])
		i = j
	}
	return words
}

type ftsLexTokenKind uint8

const (
	ftsTokEOF ftsLexTokenKind = iota
	ftsTokOper
	ftsTokNumb
	ftsTokTerm
	ftsTokText
)

type ftsLexToken struct {
	kind ftsLexTokenKind
	oper byte
	text string
}

func (t ftsLexToken) describe() string {
	switch t.kind {
	case ftsTokEOF:
		return "$end"
	case ftsTokOper:
		return "'" + string(t.oper) + "'"
	case ftsTokNumb:
		return "FTS_NUMB"
	case ftsTokTerm:
		return "FTS_TERM"
	default:
		return "FTS_TEXT"
	}
}

// ftsLex tokenizes a search string like the InnoDB flex scanners: the longest
// match wins, ties go to the earlier rule, and a byte matched by no rule is
// skipped.
func ftsLex(s string, booleanMode bool) []ftsLexToken {
	isTermByte := func(c byte) bool {
		if booleanMode {
			// [^" \n*()+\-<>~@%]
			return !strings.ContainsRune("\" \n*()+-<>~@%", rune(c))
		}
		// [^" \n\%]
		return !strings.ContainsRune("\" \n%", rune(c))
	}
	isOperByte := func(c byte) bool {
		if booleanMode {
			return strings.ContainsRune("*()+-<>~@", rune(c))
		}
		return c == '*'
	}
	runLen := func(i int, pred func(byte) bool) int {
		j := i
		for j < len(s) && pred(s[j]) {
			j++
		}
		return j - i
	}

	var tokens []ftsLexToken
	for i := 0; i < len(s); {
		// Rules in InnoDB declaration order; the first rule wins a tie.
		wsLen := runLen(i, func(c byte) bool { return c == ' ' || c == '\t' })
		operLen := 0
		if isOperByte(s[i]) {
			operLen = 1
		}
		numbLen := 0
		if booleanMode {
			numbLen = runLen(i, func(c byte) bool { return c >= '0' && c <= '9' })
		}
		termLen := runLen(i, isTermByte)
		textLen := 0
		if s[i] == '"' {
			if end := strings.IndexAny(s[i+1:], "\"\n"); end >= 0 && s[i+1+end] == '"' {
				textLen = end + 2
			}
		}
		newlineLen := 0
		if s[i] == '\n' {
			newlineLen = 1
		}

		var lengths [6]int
		if booleanMode {
			lengths = [6]int{wsLen, operLen, numbLen, termLen, textLen, newlineLen}
		} else {
			// fts0tlex.l has no number rule, and its text rule precedes the term rule.
			lengths = [6]int{wsLen, operLen, 0, textLen, termLen, newlineLen}
		}
		best := 0
		for rule := 1; rule < len(lengths); rule++ {
			if lengths[rule] > lengths[best] {
				best = rule
			}
		}
		n := lengths[best]
		if n == 0 {
			i++
			continue
		}
		lexeme := s[i : i+n]
		i += n
		switch {
		case best == 0 || best == 5:
			// whitespace and newline are ignored
		case best == 1:
			tokens = append(tokens, ftsLexToken{kind: ftsTokOper, oper: lexeme[0]})
		case best == 2:
			tokens = append(tokens, ftsLexToken{kind: ftsTokNumb, text: lexeme})
		case booleanMode && best == 3, !booleanMode && best == 4:
			tokens = append(tokens, ftsLexToken{kind: ftsTokTerm, text: lexeme})
		default:
			tokens = append(tokens, ftsLexToken{kind: ftsTokText, text: lexeme})
		}
	}
	return append(tokens, ftsLexToken{kind: ftsTokEOF})
}

type ftsParser struct {
	tokens []ftsLexToken
	pos    int
}

func (p *ftsParser) peek() ftsLexToken {
	return p.tokens[p.pos]
}

func (p *ftsParser) next() ftsLexToken {
	t := p.tokens[p.pos]
	if t.kind != ftsTokEOF {
		p.pos++
	}
	return t
}

func (p *ftsParser) isOper(c byte) bool {
	t := p.peek()
	return t.kind == ftsTokOper && t.oper == c
}

func ftsSyntaxError(t ftsLexToken) error {
	return errFTSSyntax.FastGenByArgs("syntax error, unexpected " + t.describe())
}

func ftsPrefixOperator(c byte) (ftsOperator, bool) {
	switch c {
	case '+':
		return ftsOpExist, true
	case '-':
		return ftsOpIgnore, true
	case '~':
		return ftsOpNegate, true
	case '>':
		return ftsOpIncr, true
	case '<':
		return ftsOpDecr, true
	}
	return ftsOpNone, false
}

// parseList parses expr_lst. It returns the items and whether any expression
// was seen; a group that saw only empty expressions still exists in InnoDB
// and matches no row.
func (p *ftsParser) parseList(depth int) (items []*ftsNode, seen bool, err error) {
	if depth > ftsMaxNestingDepth {
		return nil, false, ErrNotSupportedYet.GenWithStackByArgs("MATCH...AGAINST search string nested too deeply")
	}
	for {
		t := p.peek()
		switch {
		case t.kind == ftsTokEOF:
			if depth > 0 {
				return nil, false, ftsSyntaxError(t)
			}
			return items, seen, nil
		case t.kind == ftsTokOper && t.oper == ')':
			if depth == 0 {
				return nil, false, ftsSyntaxError(t)
			}
			return items, seen, nil
		}

		op := ftsOpNone
		if t.kind == ftsTokOper {
			if prefix, ok := ftsPrefixOperator(t.oper); ok {
				op = prefix
				p.next()
				t = p.peek()
			}
		}
		var nodes []*ftsNode
		switch {
		case t.kind == ftsTokOper && t.oper == '(':
			p.next()
			children, childSeen, err := p.parseList(depth + 1)
			if err != nil {
				return nil, false, err
			}
			p.next() // ')'
			if childSeen {
				nodes = []*ftsNode{{kind: ftsNodeGroup, op: op, children: children}}
			}
		case t.kind == ftsTokText:
			p.next()
			if p.isOper('@') {
				p.next()
				if p.peek().kind != ftsTokNumb {
					return nil, false, ftsSyntaxError(p.peek())
				}
				return nil, false, ErrNotSupportedYet.GenWithStackByArgs("MATCH...AGAINST proximity search ('@' distance) without a native full-text index")
			}
			// fts_ast_create_node_text ignores "" (two bytes, both quotes).
			if len(t.text) > 2 {
				nodes = []*ftsNode{{kind: ftsNodePhrase, op: op, phraseWords: ftsSplitWords(t.text[1 : len(t.text)-1])}}
			}
		case t.kind == ftsTokTerm || t.kind == ftsTokNumb || (t.kind == ftsTokOper && t.oper == '*'):
			// term: FTS_TERM | FTS_NUMB | '*' term
			for p.isOper('*') {
				p.next()
			}
			t = p.next()
			if t.kind != ftsTokTerm && t.kind != ftsTokNumb {
				return nil, false, ftsSyntaxError(t)
			}
			wildcard := false
			if p.isOper('*') {
				p.next()
				wildcard = true
			}
			nodes = ftsTermNodes(t.text, op, wildcard)
		default:
			return nil, false, ftsSyntaxError(t)
		}
		seen = true
		items = append(items, nodes...)
	}
}

// ftsTermNodes follows fts_ast_create_node_term: the term text is split into
// words, words after the first are dropped when shorter than the minimum
// token size, any word longer than the maximum is dropped, and the wildcard
// applies to the last word.
func ftsTermNodes(text string, op ftsOperator, wildcard bool) []*ftsNode {
	var nodes []*ftsNode
	for _, w := range ftsSplitWords(text) {
		n := utf8.RuneCountInString(w)
		if (len(nodes) > 0 && n < ftsMinTokenSize) || n > ftsMaxTokenSize {
			continue
		}
		nodes = append(nodes, &ftsNode{kind: ftsNodeTerm, op: op, word: w})
	}
	if len(nodes) > 0 {
		nodes[len(nodes)-1].wildcard = wildcard
	}
	if len(nodes) > 1 {
		for _, n := range nodes {
			n.inPlace = true
		}
	}
	return nodes
}

// ValidateFTSSearchStringForTiDBEvaluation reports whether MATCH ... AGAINST
// with the given search string and modifier can be evaluated in TiDB, i.e.
// returns the syntax error MySQL would report for an invalid boolean-mode
// search string, or an error for constructs that are not supported.
func ValidateFTSSearchStringForTiDBEvaluation(search string, modifier ast.FulltextSearchModifier) error {
	if modifier.WithQueryExpansion() {
		return errFTSQueryExpansion()
	}
	p := &ftsParser{tokens: ftsLex(search, modifier.IsBooleanMode())}
	_, _, err := p.parseList(0)
	return err
}

func errFTSQueryExpansion() error {
	return ErrNotSupportedYet.GenWithStackByArgs("MATCH...AGAINST WITH QUERY EXPANSION without a native full-text index")
}

// compileFTSQuery parses an AGAINST string for the given modifier and
// prepares it for matching words of the given collation.
func compileFTSQuery(search string, modifier ast.FulltextSearchModifier, collation string) (*ftsQuery, error) {
	if modifier.WithQueryExpansion() {
		return nil, errFTSQueryExpansion()
	}
	booleanMode := modifier.IsBooleanMode()
	p := &ftsParser{tokens: ftsLex(search, booleanMode)}
	items, _, err := p.parseList(0)
	if err != nil {
		return nil, err
	}
	q := &ftsQuery{
		root:    &ftsNode{kind: ftsNodeGroup, children: items},
		matcher: newFTSWordMatcher(collation),
	}
	q.prepare(q.root)
	return q, nil
}

func (q *ftsQuery) prepare(n *ftsNode) {
	switch n.kind {
	case ftsNodeTerm:
		n.key = q.matcher.key(n.word)
	case ftsNodePhrase:
		q.hasPhrase = true
		for i, w := range n.phraseWords {
			if n.phraseKeys == nil && !ftsIndexable(w) {
				continue
			}
			if n.phraseKeys == nil {
				n.phraseKeys = make([]string, 0, len(n.phraseWords)-i)
			}
			n.phraseKeys = append(n.phraseKeys, q.matcher.key(w))
		}
	case ftsNodeGroup:
		for _, c := range n.children {
			q.prepare(c)
		}
	}
}

// ftsDocument holds the words of one row, i.e. of all matched columns.
type ftsDocument struct {
	// indexed counts the indexable words by collation key.
	indexed map[string]int
	// columns keeps the keys of all words of each column for phrase matching.
	columns [][]string
}

func (q *ftsQuery) newDocument(values []string) *ftsDocument {
	doc := &ftsDocument{indexed: make(map[string]int)}
	for _, v := range values {
		words := ftsSplitWords(v)
		var keys []string
		if q.hasPhrase {
			keys = make([]string, 0, len(words))
		}
		for _, w := range words {
			key := q.matcher.key(w)
			if ftsIndexable(w) {
				doc.indexed[key]++
			}
			if q.hasPhrase {
				keys = append(keys, key)
			}
		}
		if q.hasPhrase {
			doc.columns = append(doc.columns, keys)
		}
	}
	return doc
}

// match returns the approximate relevance of the row whose matched column
// values are given (NULL columns omitted); 0 means the row does not match.
func (q *ftsQuery) match(values []string) float64 {
	doc := q.newDocument(values)
	matched, rank := q.evalGroup(q.root, doc)
	if !matched {
		return 0
	}
	if rank == 0 {
		return ftsMinRank
	}
	return rank
}

// evalGroup evaluates the items of a group in InnoDB order (see
// fts_ast_visit): optional, '<', '>' and '~' items and in-place words first,
// then the deferred '+' items, then the deferred '-' items.
func (q *ftsQuery) evalGroup(g *ftsNode, doc *ftsDocument) (matched bool, rank float64) {
	// requiredSeen is query->multi_exist: the first '+' item replaces the
	// result with its own matches, later ones intersect with it.
	requiredSeen := false
	apply := func(op ftsOperator, itemMatched bool, itemRank float64) {
		switch op {
		case ftsOpNone, ftsOpIncr, ftsOpDecr:
			if itemMatched {
				matched = true
				rank += itemRank
				if op == ftsOpIncr {
					rank += ftsRankAdjust
				} else if op == ftsOpDecr {
					rank -= ftsRankAdjust
				}
			}
		case ftsOpExist:
			if requiredSeen {
				matched = matched && itemMatched
			} else {
				matched = itemMatched
			}
			requiredSeen = true
			if itemMatched {
				rank += itemRank
			}
		case ftsOpIgnore:
			if itemMatched {
				matched = false
			}
		case ftsOpNegate:
			if itemMatched {
				rank -= ftsRankAdjust
			}
		}
	}
	for _, item := range g.children {
		if item.inPlace || (item.op != ftsOpExist && item.op != ftsOpIgnore) {
			m, r := q.evalItem(item, doc)
			apply(item.op, m, r)
		}
	}
	for _, deferredOp := range []ftsOperator{ftsOpExist, ftsOpIgnore} {
		for _, item := range g.children {
			if !item.inPlace && item.op == deferredOp {
				m, r := q.evalItem(item, doc)
				apply(item.op, m, r)
			}
		}
	}
	if !matched {
		rank = 0
	}
	return matched, rank
}

func (q *ftsQuery) evalItem(n *ftsNode, doc *ftsDocument) (bool, float64) {
	switch n.kind {
	case ftsNodeTerm:
		if !n.wildcard {
			cnt := doc.indexed[n.key]
			return cnt > 0, float64(cnt) * ftsTermWeight
		}
		cnt := 0
		for key, c := range doc.indexed {
			if strings.HasPrefix(key, n.key) {
				cnt += c
			}
		}
		return cnt > 0, float64(cnt) * ftsTermWeight
	case ftsNodePhrase:
		cnt := ftsCountPhrase(doc.columns, n.phraseKeys)
		return cnt > 0, float64(cnt) * ftsTermWeight
	default:
		return q.evalGroup(n, doc)
	}
}

// ftsCountPhrase counts the occurrences of the phrase as consecutive words
// within a single column.
func ftsCountPhrase(columns [][]string, phrase []string) int {
	if len(phrase) == 0 {
		return 0
	}
	cnt := 0
	for _, words := range columns {
	next:
		for i := 0; i+len(phrase) <= len(words); i++ {
			for j, key := range phrase {
				if words[i+j] != key {
					continue next
				}
			}
			cnt++
		}
	}
	return cnt
}

// String is used in tests and debugging output.
func (n *ftsNode) String() string {
	var sb strings.Builder
	n.format(&sb)
	return sb.String()
}

func (n *ftsNode) format(sb *strings.Builder) {
	sb.WriteString([]string{"", "+", "-", "~", ">", "<"}[n.op])
	switch n.kind {
	case ftsNodeTerm:
		sb.WriteString(n.word)
		if n.wildcard {
			sb.WriteByte('*')
		}
		if n.inPlace {
			sb.WriteByte('!')
		}
	case ftsNodePhrase:
		fmt.Fprintf(sb, "%q", strings.Join(n.phraseWords, " "))
	case ftsNodeGroup:
		sb.WriteByte('(')
		for i, c := range n.children {
			if i > 0 {
				sb.WriteByte(' ')
			}
			c.format(sb)
		}
		sb.WriteByte(')')
	}
}
