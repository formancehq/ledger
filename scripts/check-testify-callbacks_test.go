package main

import (
	"go/parser"
	"go/token"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCheckTestifyCallbacks(t *testing.T) {
	t.Parallel()

	const source = `package sample
import (
	a "github.com/stretchr/testify/assert"
	r "github.com/stretchr/testify/require"
)
func TestExample(t *testing.T) {
	r.NoError(t, nil)
	r.Eventually(t, func() bool {
		r.NoError(t, nil)
		return true
	}, wait, tick)
	a.EventuallyWithTf(t, func(collect *a.CollectT) {
		r.NoError(collect, nil)
		attempt := collect
		r.NoError(attempt, nil)
		{
			r.NoError(t, nil)
		}
	}, wait, tick, "attempt %d", 1)
}
`
	const path = "sample_test.go"
	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, path, source, 0)
	require.NoError(t, err)

	findings := checkTestifyCallbacks(fileSet, path, file)
	require.Len(t, findings, 2)
	require.Equal(t, 9, findings[0].line, "Eventually must reject a fatal assertion on the enclosing test")
	require.Equal(t, 17, findings[1].line, "EventuallyWithTf must allow collector aliases but reject a captured test")
}
