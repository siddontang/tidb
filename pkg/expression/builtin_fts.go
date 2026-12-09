// Copyright 2025 PingCAP, Inc.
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
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/expression/expropt"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tipb/go-tipb"
)

var (
	_ functionClass = &ftsMatchWordFunctionClass{}
	_ functionClass = &ftsMysqlMatchAgainstFunctionClass{}
)

var (
	_ builtinFunc = &builtinFtsMatchWordSig{}
	_ builtinFunc = &builtinFtsMysqlMatchAgainstSig{}
)

type ftsMatchWordFunctionClass struct {
	baseFunctionClass
	expropt.SessionVarsPropReader
}

type builtinFtsMatchWordSig struct {
	baseBuiltinFunc
}

type ftsMysqlMatchAgainstFunctionClass struct {
	baseFunctionClass
}

type builtinFtsMysqlMatchAgainstSig struct {
	baseBuiltinFunc
	modifier ast.FulltextSearchModifier
	// compiledQuery memorizes the parsed AGAINST string for the row-by-row
	// evaluation used outside Starter deployment mode.
	compiledQuery builtinFuncCache[ftsCompiledQuery]
}

type ftsCompiledQuery struct {
	query *ftsQuery
	err   error
}

func (b *builtinFtsMatchWordSig) Clone() builtinFunc {
	newSig := &builtinFtsMatchWordSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinFtsMysqlMatchAgainstSig) Clone() builtinFunc {
	newSig := &builtinFtsMysqlMatchAgainstSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	newSig.modifier = b.modifier
	return newSig
}

func (b *builtinFtsMysqlMatchAgainstSig) SetModifier(modifier ast.FulltextSearchModifier) {
	b.modifier = modifier
}

// SetFTSMysqlMatchAgainstModifier sets the modifier for the internal `MATCH ... AGAINST` builtin signature.
// It is expected to be called by planner right after building the scalar function.
func SetFTSMysqlMatchAgainstModifier(sf *ScalarFunction, modifier ast.FulltextSearchModifier) error {
	sig, ok := sf.Function.(*builtinFtsMysqlMatchAgainstSig)
	if !ok {
		return errors.Errorf("unexpected builtin signature for %s: %T", ast.FTSMysqlMatchAgainst, sf.Function)
	}
	sig.SetModifier(modifier)
	return nil
}

func (c *ftsMatchWordFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	if !deploymode.IsStarter() {
		return nil, ErrNotSupportedYet.GenWithStackByArgs("FTS_MATCH_WORD() is only supported in starter deployment mode")
	}

	argAgainst := args[0]
	argAgainstConstant, ok := argAgainst.(*Constant)
	if !ok {
		return nil, ErrNotSupportedYet.GenWithStackByArgs("match against a non-constant string")
	}
	if argAgainstConstant.Value.Kind() != types.KindString {
		return nil, ErrNotSupportedYet.GenWithStackByArgs("match against a non-constant string")
	}
	argsMatch := args[1:]
	for _, arg := range argsMatch {
		_, ok := arg.(*Column)
		if !ok {
			return nil, ErrNotSupportedYet.GenWithStackByArgs("not matching a column")
		}
	}

	argTps := make([]types.EvalType, 0, len(args))
	argTps = append(argTps, types.ETString, types.ETString)

	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, argTps...)
	if err != nil {
		return nil, err
	}

	sessionVars, err := c.GetSessionVars(ctx.GetEvalCtx())
	if err != nil {
		return nil, err
	}
	sessionVars.StmtCtx.FTSFunctionIsUsed = true

	sig := &builtinFtsMatchWordSig{bf}
	sig.setPbCode(tipb.ScalarFuncSig_FTSMatchWord)
	return sig, nil
}

func (b *builtinFtsMatchWordSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	// Reject executing match against in TiDB side.
	return 0, false, errors.Errorf("cannot use 'FTS_MATCH_WORD()' outside of fulltext index")
}

func (c *ftsMysqlMatchAgainstFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}

	argAgainst := args[0]
	argAgainstConstant, ok := argAgainst.(*Constant)
	if !ok {
		return nil, ErrNotSupportedYet.GenWithStackByArgs("match against a non-constant string")
	}
	if argAgainstConstant.Value.Kind() != types.KindString && !argAgainstConstant.Value.IsNull() {
		return nil, ErrNotSupportedYet.GenWithStackByArgs("match against a non-string constant")
	}

	argsMatch := args[1:]
	for _, arg := range argsMatch {
		_, ok := arg.(*Column)
		if !ok {
			return nil, ErrNotSupportedYet.GenWithStackByArgs("not matching a column")
		}
	}

	argTps := make([]types.EvalType, 0, len(args))
	argTps = append(argTps, types.ETString)
	for _, arg := range argsMatch {
		if arg.GetType(ctx.GetEvalCtx()).EvalType() != types.ETString {
			return nil, ErrNotSupportedYet.GenWithStackByArgs("Doesn't support match search on a non-string column without fulltext index")
		}
		argTps = append(argTps, types.ETString)
	}

	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, argTps...)
	if err != nil {
		return nil, err
	}

	sig := &builtinFtsMysqlMatchAgainstSig{baseBuiltinFunc: bf}
	sig.setPbCode(tipb.ScalarFuncSig_FTSMatchExpression)
	return sig, nil
}

func (b *builtinFtsMysqlMatchAgainstSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	if !deploymode.IsStarter() {
		// Outside Starter deployment mode there is no native full-text
		// engine and FULLTEXT indexes are metadata only, so the planner keeps
		// MATCH ... AGAINST in TiDB and it is evaluated here row by row.
		return b.evalWithoutFullTextIndex(ctx, row)
	}
	// args[0] is validated to be a *Constant by getFunction; guard defensively
	// since the sig may be reconstructed via the distsql path without that check.
	if constArg, ok := b.args[0].(*Constant); ok && constArg.Value.IsNull() {
		return 0, true, nil
	}
	return 0, false, errors.Errorf("cannot use 'MATCH ... AGAINST' outside of fulltext index")
}

// evalWithoutFullTextIndex evaluates MATCH ... AGAINST with the semantics of
// the InnoDB built-in full-text parser (see fts_eval.go).
func (b *builtinFtsMysqlMatchAgainstSig) evalWithoutFullTextIndex(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	search, isNull, err := b.args[0].EvalString(ctx, row)
	if err != nil {
		return 0, true, err
	}
	if isNull {
		// MySQL matches nothing for a NULL search string: the result is 0, not NULL.
		return 0, false, nil
	}
	compile := func() (ftsCompiledQuery, error) {
		// The words of all matched columns compare by the collation of the
		// first one, like an InnoDB index whose columns share one collation.
		q, err := compileFTSQuery(search, b.modifier, b.args[1].GetType(ctx).GetCollate())
		return ftsCompiledQuery{query: q, err: err}, nil
	}
	var compiled ftsCompiledQuery
	if b.args[0].ConstLevel() >= ConstOnlyInContext {
		compiled, err = b.compiledQuery.getOrInitCache(ctx, compile)
	} else {
		compiled, err = compile()
	}
	if err == nil {
		err = compiled.err
	}
	if err != nil {
		return 0, true, err
	}

	values := make([]string, 0, len(b.args)-1)
	for _, arg := range b.args[1:] {
		val, isNull, err := arg.EvalString(ctx, row)
		if err != nil {
			return 0, true, err
		}
		if !isNull {
			values = append(values, val)
		}
	}
	return compiled.query.match(values), false, nil
}
