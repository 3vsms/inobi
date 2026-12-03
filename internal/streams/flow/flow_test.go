package flow_test

import (
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	ext "github.com/3vsms/inobi/internal/streams/extension"
	"github.com/3vsms/inobi/internal/streams/flow"
	"github.com/3vsms/inobi/internal/streams/internal/assert"
)

func ptrSlice[T any](slice []T) []*T {
	result := make([]*T, len(slice))
	for i, e := range slice {
		result[i] = new(e)
	}
	return result
}

var addAsterisk = func(in string) []string {
	resultSlice := make([]string, 2)
	resultSlice[0] = in + "*"
	resultSlice[1] = in + "**"
	return resultSlice
}

var filterNotContainsA = func(in string) bool {
	return !strings.ContainsAny(in, "aA")
}

var mtx sync.Mutex

func ingestSlice[T any](source []T, in chan any) {
	mtx.Lock()
	defer mtx.Unlock()
	for _, e := range source {
		in <- e
	}
}

func closeDeferred[T any](in chan T, wait time.Duration) {
	time.Sleep(wait)
	mtx.Lock()
	defer mtx.Unlock()
	close(in)
}

func readSlice[T any](ch <-chan any) []T {
	var result []T
	for e := range ch {
		result = append(result, e.(T))
	}
	return result
}

func readSlicePtr[T any](ch <-chan any) []*T {
	var result []*T
	for e := range ch {
		result = append(result, e.(*T))
	}
	return result
}

func TestSplitFlow(t *testing.T) {
	in := make(chan any, 3)
	out := make(chan any, 3)

	source := ext.NewChanSource(in)
	toUpperMapFlow := flow.NewMap(strings.ToUpper, 1)
	sink := ext.NewChanSink(out)

	inputValues := []string{"a", "b", "c"}
	ingestSlice(inputValues, in)
	close(in)

	split := flow.Split(
		source.
			Via(toUpperMapFlow), filterNotContainsA)

	flow.Merge(split[0], split[1]).
		To(sink)

	outputValues := readSlice[string](sink.Out)
	sort.Strings(outputValues)
	expectedValues := []string{"A", "B", "C"}

	assert.Equal(t, expectedValues, outputValues)
}

func TestSplitFlow_Ptr(t *testing.T) {
	in := make(chan any, 3)
	out := make(chan any, 3)

	source := ext.NewChanSource(in)
	toUpperMapFlow := flow.NewMap(func(s *string) *string {
		upper := strings.ToUpper(*s)
		return &upper
	}, 1)
	sink := ext.NewChanSink(out)

	inputValues := ptrSlice([]string{"a", "b", "c"})
	ingestSlice(inputValues, in)
	close(in)

	split := flow.Split(
		source.Via(toUpperMapFlow),
		func(in *string) bool {
			return !strings.ContainsAny(*in, "aA")
		})

	flow.Merge(split[0], split[1]).
		To(sink)

	var outputValues []string
	for e := range sink.Out {
		v := e.(*string)
		outputValues = append(outputValues, *v)
	}
	sort.Strings(outputValues)
	expectedValues := []string{"A", "B", "C"}

	assert.Equal(t, expectedValues, outputValues)
}

func TestFanOutFlow(t *testing.T) {
	in := make(chan any)
	out := make(chan any)

	source := ext.NewChanSource(in)
	filterFlow := flow.NewFilter(filterNotContainsA, 1)
	toUpperMapFlow := flow.NewMap(strings.ToUpper, 1)
	sink := ext.NewChanSink(out)

	inputValues := []string{"a", "b", "c"}
	go ingestSlice(inputValues, in)
	go closeDeferred(in, 100*time.Millisecond)

	go func() {
		fanOut := flow.FanOut(
			source.
				Via(filterFlow).
				Via(toUpperMapFlow), 2)
		flow.
			Merge(fanOut...).
			To(sink)
	}()

	outputValues := readSlice[string](sink.Out)
	sort.Strings(outputValues)
	expectedValues := []string{"B", "B", "C", "C"}

	assert.Equal(t, expectedValues, outputValues)
}
