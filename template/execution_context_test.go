// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package template

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"text/template"

	"github.com/stretchr/testify/require"
)

// render is a small helper that builds a template from contents and executes
// it once against an empty brain.
func render(t *testing.T, contents string, opts ...func(*Template)) (*ExecuteResult, error) {
	t.Helper()

	tmpl, err := NewTemplate(&NewTemplateInput{Contents: contents})
	require.NoError(t, err)
	for _, opt := range opts {
		opt(tmpl)
	}

	return tmpl.Execute(&ExecuteInput{Brain: NewBrain()})
}

// withSource stamps a synthetic source path onto a contents-built template,
// mirroring how the runner builds templates from on-disk sources.
func withSource(source string) func(*Template) {
	return func(t *Template) {
		t.source = source
	}
}

// withExtFuncMap attaches external template functions.
func withExtFuncMap(funcs template.FuncMap) func(*Template) {
	return func(t *Template) {
		t.extFuncMap = make(template.FuncMap, len(funcs))
		for name, fn := range funcs {
			t.extFuncMap[name] = fn
		}
	}
}

// TestExecute_ScratchIsolatedBetweenRenderings verifies that a key written to
// the scratch pad of one rendering is never visible to another rendering,
// including a second rendering of the same template.
func TestExecute_ScratchIsolatedBetweenRenderings(t *testing.T) {
	writer := `{{ scratch.Set "shared-key" "from-writer" }}`
	reader := `{{ if scratch.Key "shared-key" }}LEAKED{{ else }}isolated{{ end }}`

	// Two different templates in sequence, mirroring a runner processing a
	// batch of templates.
	if _, err := render(t, writer); err != nil {
		t.Fatal(err)
	}

	result, err := render(t, reader)
	require.NoError(t, err)
	require.Equal(t, "isolated", string(result.Output))

	// Re-rendering the same template must also start from an empty scratch.
	if _, err := render(t, writer); err != nil {
		t.Fatal(err)
	}
	result, err = render(t, reader)
	require.NoError(t, err)
	require.Equal(t, "isolated", string(result.Output))
}

// TestExecute_FailedRenderingDiscardsScratch verifies that data written to the
// scratch pad before a rendering fails does not survive into a subsequent
// successful rendering.
func TestExecute_FailedRenderingDiscardsScratch(t *testing.T) {
	// "bad_func" is undefined, so Parse fails after scratch.Set has been
	// registered in the template but never executed; also cover a runtime
	// failure where scratch.Set genuinely runs first.
	failingAtRuntime := `{{ scratch.Set "poison" "left-over" }}{{ failNow }}`
	healthy := `{{ if scratch.Key "poison" }}LEAKED{{ else }}clean{{ end }}`

	_, err := render(t, failingAtRuntime, withExtFuncMap(template.FuncMap{
		"failNow": func() (string, error) {
			return "", errors.New("boom")
		},
	}))
	require.Error(t, err)

	result, err := render(t, healthy)
	require.NoError(t, err)
	require.Equal(t, "clean", string(result.Output))
}

// TestExecute_PanicDoesNotCrashAndIsolatesState verifies that a panic raised
// inside a template function is converted into an error carrying the template
// source, instead of crashing the process, and that the context is discarded.
func TestExecute_PanicDoesNotCrashAndIsolatesState(t *testing.T) {
	const source = "/tmp/panicking.tpl"
	panicking := `{{ scratch.Set "panic-key" "v" }}{{ panicNow }}`

	_, err := render(t, panicking,
		withSource(source),
		withExtFuncMap(template.FuncMap{
			"panicNow": func() string {
				panic("intentional test panic")
			},
		}),
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), source, "error must carry the template path: %v", err)
	require.Contains(t, err.Error(), "intentional test panic")

	// The scratch write made by the panicking rendering must not survive.
	result, err := render(t,
		`{{ if scratch.Key "panic-key" }}LEAKED{{ else }}clean{{ end }}`)
	require.NoError(t, err)
	require.Equal(t, "clean", string(result.Output))
}

// TestExecute_ErrorCarriesTemplateSource verifies that ordinary function
// errors are attributed to the template that produced them.
func TestExecute_ErrorCarriesTemplateSource(t *testing.T) {
	const source = "/tmp/broken.tpl"
	_, err := render(t, `{{ failNow }}`,
		withSource(source),
		withExtFuncMap(template.FuncMap{
			"failNow": func() (string, error) {
				return "", errors.New("function exploded")
			},
		}),
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), source)
	require.Contains(t, err.Error(), "function exploded")
}

// TestExecute_TimedOutRenderingDiscardsScratch verifies that a function
// failure representing a timeout (the only timeout mechanism inside a
// rendering, e.g. the 30s plugin timeout) also discards the context instead
// of leaving partial scratch data behind.
func TestExecute_TimedOutRenderingDiscardsScratch(t *testing.T) {
	const source = "/tmp/timed-out.tpl"
	_, err := render(t, `{{ scratch.Set "k" "v" }}{{ timeoutNow }}`,
		withSource(source),
		withExtFuncMap(template.FuncMap{
			"timeoutNow": func() (string, error) {
				return "", errors.New("did not finish in 30s")
			},
		}),
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), source)
	require.Contains(t, err.Error(), "did not finish in 30s")

	result, err := render(t,
		`{{ if scratch.Key "k" }}LEAKED{{ else }}clean{{ end }}`)
	require.NoError(t, err)
	require.Equal(t, "clean", string(result.Output))
}

// TestExecute_ScratchDelete verifies that Delete removes a key for the
// remainder of the rendering and, like every scratch operation, has no effect
// on other renderings.
func TestExecute_ScratchDelete(t *testing.T) {
	result, err := render(t,
		`{{ scratch.Set "k" "v" -}}`+
			`{{ scratch.Delete "k" -}}`+
			`{{ if scratch.Key "k" }}still-present{{ else }}deleted{{ end }}`)
	require.NoError(t, err)
	require.Equal(t, "deleted", string(result.Output))

	// Deleting a missing key is a no-op rather than an error.
	result, err = render(t, `{{ scratch.Delete "never-set" }}ok`)
	require.NoError(t, err)
	require.Equal(t, "ok", string(result.Output))
}

// TestExecute_ConcurrentRenderingDoNotShareState verifies that renderings
// running concurrently each get an independent function map and scratch pad:
// every rendering observes only its own writes even under contention.
func TestExecute_ConcurrentRenderingDoNotShareState(t *testing.T) {
	const goroutines = 50

	// Each goroutine renders its own template with a distinct scratch value.
	// Sharing one *Template is safe because every Execute call builds a fresh
	// execution context, but distinct values require distinct contents, so use
	// one template per goroutine.
	templates := make([]*Template, goroutines)
	for g := 0; g < goroutines; g++ {
		var err error
		templates[g], err = NewTemplate(&NewTemplateInput{
			Contents: fmt.Sprintf(
				`{{ scratch.Set "k" "value-%02d" }}{{ scratch.Get "k" }}`, g),
		})
		require.NoError(t, err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, goroutines)
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		g := g
		go func() {
			defer wg.Done()
			result, err := templates[g].Execute(&ExecuteInput{Brain: NewBrain()})
			if err != nil {
				errs <- err
				return
			}
			want := fmt.Sprintf("value-%02d", g)
			if string(result.Output) != want {
				errs <- fmt.Errorf("goroutine %d: expected %q, got %q",
					g, want, string(result.Output))
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Error(err)
	}

	// A final rendering must see an empty scratch despite the concurrent
	// writes above.
	result, err := render(t,
		`{{ if scratch.Key "k" }}LEAKED{{ else }}clean{{ end }}`)
	require.NoError(t, err)
	require.Equal(t, "clean", string(result.Output))
}

// TestExecute_ConcurrentRenderingWithPanics hammers Execute concurrently with
// a mix of panicking and healthy templates to ensure recovered panics do not
// corrupt other renderings' contexts.
func TestExecute_ConcurrentRenderingWithPanics(t *testing.T) {
	const goroutines = 40

	var wg sync.WaitGroup
	errs := make(chan string, goroutines)
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		g := g
		go func() {
			defer wg.Done()
			var (
				contents string
				input    = NewTemplateInput{}
			)
			if g%2 == 0 {
				contents = `{{ panicNow }}`
				// A fresh map per goroutine so no rendering shares a mutable
				// function map with another.
				input.ExtFuncMap = template.FuncMap{
					"panicNow": func() string { panic("concurrent panic") },
				}
			} else {
				contents = `{{ scratch.Set "k" "ok" }}{{ scratch.Get "k" }}`
			}
			input.Contents = contents

			tmpl, err := NewTemplate(&input)
			if err != nil {
				errs <- err.Error()
				return
			}
			// Stamp a synthetic source path so source-attribution can be
			// verified for the panicking renderings.
			tmpl.source = fmt.Sprintf("/tmp/t-%d.tpl", g)
			source := tmpl.source

			result, err := tmpl.Execute(&ExecuteInput{Brain: NewBrain()})
			if g%2 == 0 {
				if err == nil || !strings.Contains(err.Error(), source) {
					errs <- fmt.Sprintf("goroutine %d: expected source-attributed error, got %v", g, err)
				}
				return
			}
			if err != nil {
				errs <- err.Error()
				return
			}
			if string(result.Output) != "ok" {
				errs <- fmt.Sprintf("goroutine %d: unexpected output %q", g, string(result.Output))
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Error(err)
	}
}
