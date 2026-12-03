package litefunc

import (
	"fmt"
	"slices"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/ast"
)

// Patcher inlines lite function calls at the AST level during expr compilation.
type Patcher struct {
	funcs   map[string]*parsedFunc
	inlined []string
	err     error
}

func (r *Registry) NewPatcher(env Environment) *Patcher {
	if r == nil {
		return nil
	}
	filtered := make(map[string]*parsedFunc)
	for name, pf := range r.funcs {
		if slices.Contains(pf.def.Environments, env) {
			filtered[name] = pf
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return &Patcher{funcs: filtered}
}

func (r *Registry) CompileOpts(env Environment) ([]expr.Option, *Patcher) {
	p := r.NewPatcher(env)
	if p == nil {
		return nil, nil
	}
	return []expr.Option{expr.Patch(p)}, p
}

func WrapCompileError(p *Patcher, err error) error {
	if p == nil || err == nil || len(p.inlined) == 0 {
		return err
	}
	return fmt.Errorf("in lite function %q: %w", p.inlined[len(p.inlined)-1], err)
}

func (p *Patcher) Visit(node *ast.Node) {
	if p.err != nil {
		return
	}
	call, ok := (*node).(*ast.CallNode)
	if !ok {
		return
	}
	callee, ok := call.Callee.(*ast.IdentifierNode)
	if !ok {
		return
	}
	pf, ok := p.funcs[callee.Value]
	if !ok {
		return
	}
	if len(call.Arguments) != len(pf.def.Args) {
		p.err = fmt.Errorf("litefunc: %q expects %d arg(s), got %d",
			callee.Value, len(pf.def.Args), len(call.Arguments))
		return
	}
	argMap := make(map[string]ast.Node, len(pf.def.Args))
	for i, argName := range pf.def.Args {
		argMap[argName] = call.Arguments[i]
	}
	body := cloneAndSubstitute(pf.body, argMap)
	ast.Patch(node, body)
	p.inlined = append(p.inlined, callee.Value)
}

func (p *Patcher) Err() error {
	if p == nil {
		return nil
	}
	return p.err
}

func cloneAndSubstitute(node ast.Node, argMap map[string]ast.Node) ast.Node {
	if node == nil {
		return nil
	}
	switch n := node.(type) {
	case *ast.IdentifierNode:
		if replacement, ok := argMap[n.Value]; ok {
			return cloneNode(replacement)
		}
		return &ast.IdentifierNode{Value: n.Value}

	case *ast.BinaryNode:
		return &ast.BinaryNode{
			Operator: n.Operator,
			Left:     cloneAndSubstitute(n.Left, argMap),
			Right:    cloneAndSubstitute(n.Right, argMap),
		}

	case *ast.UnaryNode:
		return &ast.UnaryNode{
			Operator: n.Operator,
			Node:     cloneAndSubstitute(n.Node, argMap),
		}

	case *ast.StringNode:
		return &ast.StringNode{Value: n.Value}

	case *ast.IntegerNode:
		return &ast.IntegerNode{Value: n.Value}

	case *ast.FloatNode:
		return &ast.FloatNode{Value: n.Value}

	case *ast.BoolNode:
		return &ast.BoolNode{Value: n.Value}

	case *ast.NilNode:
		return &ast.NilNode{}

	case *ast.CallNode:
		args := make([]ast.Node, len(n.Arguments))
		for i, a := range n.Arguments {
			args[i] = cloneAndSubstitute(a, argMap)
		}
		return &ast.CallNode{
			Callee:    cloneAndSubstitute(n.Callee, argMap),
			Arguments: args,
		}

	case *ast.MemberNode:
		return &ast.MemberNode{
			Node:     cloneAndSubstitute(n.Node, argMap),
			Property: cloneAndSubstitute(n.Property, argMap),
			Optional: n.Optional,
			Method:   n.Method,
		}

	case *ast.ConditionalNode:
		return &ast.ConditionalNode{
			Cond: cloneAndSubstitute(n.Cond, argMap),
			Exp1: cloneAndSubstitute(n.Exp1, argMap),
			Exp2: cloneAndSubstitute(n.Exp2, argMap),
		}

	case *ast.ArrayNode:
		nodes := make([]ast.Node, len(n.Nodes))
		for i, child := range n.Nodes {
			nodes[i] = cloneAndSubstitute(child, argMap)
		}
		return &ast.ArrayNode{Nodes: nodes}

	case *ast.MapNode:
		pairs := make([]ast.Node, len(n.Pairs))
		for i, pair := range n.Pairs {
			pairs[i] = cloneAndSubstitute(pair, argMap)
		}
		return &ast.MapNode{Pairs: pairs}

	case *ast.PairNode:
		return &ast.PairNode{
			Key:   cloneAndSubstitute(n.Key, argMap),
			Value: cloneAndSubstitute(n.Value, argMap),
		}

	case *ast.SliceNode:
		return &ast.SliceNode{
			Node: cloneAndSubstitute(n.Node, argMap),
			From: cloneAndSubstitute(n.From, argMap),
			To:   cloneAndSubstitute(n.To, argMap),
		}

	case *ast.BuiltinNode:
		args := make([]ast.Node, len(n.Arguments))
		for i, a := range n.Arguments {
			args[i] = cloneAndSubstitute(a, argMap)
		}
		return &ast.BuiltinNode{
			Name:      n.Name,
			Arguments: args,
			Throws:    n.Throws,
			Map:       cloneAndSubstitute(n.Map, argMap),
		}

	case *ast.ChainNode:
		return &ast.ChainNode{
			Node: cloneAndSubstitute(n.Node, argMap),
		}

	case *ast.PredicateNode:
		return &ast.PredicateNode{
			Node: cloneAndSubstitute(n.Node, argMap),
		}

	case *ast.PointerNode:
		return &ast.PointerNode{Name: n.Name}

	case *ast.SequenceNode:
		nodes := make([]ast.Node, len(n.Nodes))
		for i, child := range n.Nodes {
			nodes[i] = cloneAndSubstitute(child, argMap)
		}
		return &ast.SequenceNode{Nodes: nodes}

	case *ast.VariableDeclaratorNode:
		return &ast.VariableDeclaratorNode{
			Name:  n.Name,
			Value: cloneAndSubstitute(n.Value, argMap),
			Expr:  cloneAndSubstitute(n.Expr, argMap),
		}

	case *ast.ConstantNode:
		return &ast.ConstantNode{Value: n.Value}

	default:
		return node
	}
}

// cloneNode deep-clones a node without any argument substitution.
func cloneNode(node ast.Node) ast.Node {
	return cloneAndSubstitute(node, nil)
}
