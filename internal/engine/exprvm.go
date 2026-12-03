package engine

import (
	"errors"
	"sync"

	"github.com/expr-lang/expr/vm"
)

// expr.Run allocates a new VM, and with it a new stack, for every evaluation.
// A VM is built to be reused, so runExpr takes one from a pool instead.
var vmPool = sync.Pool{New: func() any { return new(vm.VM) }}

var errNilProgram = errors.New("program is nil")

// runExpr is expr.Run with a pooled VM.
func runExpr(program *vm.Program, env any) (any, error) {
	if program == nil {
		return nil, errNilProgram
	}
	v := vmPool.Get().(*vm.VM) //nolint:forcetypeassert // the pool only holds VMs
	out, err := runOn(v, program, env)
	vmPool.Put(v)
	return out, err
}

// runOn runs program on v, then drops v's references to the evaluation's
// values so a pooled VM does not keep events alive.
func runOn(v *vm.VM, program *vm.Program, env any) (any, error) {
	out, err := v.Run(program, env)
	clear(v.Stack)
	v.Stack = v.Stack[:0]
	clear(v.Scopes)
	v.Scopes = v.Scopes[:0]
	clear(v.Variables)
	return out, err
}
