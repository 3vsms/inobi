// Package udf exposes user-defined functions to rule expressions under the "udf." prefix.
// Add methods to UDF and recompile to make them available in rules.
package udf

import (
	"context"
	"sync"
)

type UDF struct{}

//nolint:revive
func (udf *UDF) Init(ctx context.Context, wg *sync.WaitGroup) error {
	return nil
}
