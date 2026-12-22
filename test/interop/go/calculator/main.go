// Command calculator is a Go port of the C++ calculator sample
// (c++/samples/calculator-*.c++ in capnproto), server and client, for live
// interop with test/interop/calculator.zig.
//
//	calculator server 127.0.0.1:0   prints "Listening on port N..."
//	calculator client 127.0.0.1:N   prints PASS for each step
package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"

	"capnproto.org/go/capnp/v3"

	"zcapnp/interop/gen/calculator"
	"zcapnp/interop/internal/peer"
)

type (
	Calculator = calculator.Calculator
	Expression = calculator.Calculator_Expression
	Function   = calculator.Calculator_Function
	Value      = calculator.Calculator_Value
)

func main() {
	mode, address := peer.Args()
	var err error
	switch mode {
	case "server":
		err = peer.Serve(address, capnp.Client(calculator.Calculator_ServerToClient(calculatorImpl{})))
	case "client":
		err = runClient(address)
	default:
		err = errors.New("usage: calculator (server|client) HOST:PORT")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// ---------------------------------------------------------------------------
// Server

// readValue calls read() on a Value.
func readValue(ctx context.Context, v Value) (float64, error) {
	f, release := v.Read(ctx, nil)
	defer release()
	r, err := f.Struct()
	if err != nil {
		return 0, err
	}
	return r.Value(), nil
}

// evaluate is evaluateImpl in calculator-server.c++.
func evaluate(ctx context.Context, e Expression, params capnp.Float64List) (float64, error) {
	switch e.Which() {
	case calculator.Calculator_Expression_Which_literal:
		return e.Literal(), nil
	case calculator.Calculator_Expression_Which_previousResult:
		return readValue(ctx, e.PreviousResult())
	case calculator.Calculator_Expression_Which_parameter:
		i := e.Parameter()
		if int(i) >= params.Len() {
			return 0, errors.New("parameter index out-of-range")
		}
		return params.At(int(i)), nil
	case calculator.Calculator_Expression_Which_call:
		call := e.Call()
		args, err := call.Params()
		if err != nil {
			return 0, err
		}
		values := make([]float64, args.Len())
		for i := range values {
			if values[i], err = evaluate(ctx, args.At(i), params); err != nil {
				return 0, err
			}
		}
		f, release := call.Function().Call(ctx, func(p calculator.Calculator_Function_call_Params) error {
			l, err := p.NewParams(int32(len(values)))
			if err != nil {
				return err
			}
			for i, v := range values {
				l.Set(i, v)
			}
			return nil
		})
		defer release()
		r, err := f.Struct()
		if err != nil {
			return 0, err
		}
		return r.Value(), nil
	default:
		return 0, errors.New("unknown expression type")
	}
}

type valueImpl struct{ value float64 }

func (v valueImpl) Read(ctx context.Context, call calculator.Calculator_Value_read) error {
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	r.SetValue(v.value)
	return nil
}

// functionImpl keeps its body in a message of its own, as the C++ one does.
type functionImpl struct {
	paramCount int
	body       *capnp.Message
}

func (f functionImpl) Call(ctx context.Context, call calculator.Calculator_Function_call) error {
	call.Go()
	params, err := call.Args().Params()
	if err != nil {
		return err
	}
	if params.Len() != f.paramCount {
		return errors.New("wrong number of parameters")
	}
	body, err := calculator.ReadRootCalculator_Expression(f.body)
	if err != nil {
		return err
	}
	v, err := evaluate(ctx, body, params)
	if err != nil {
		return err
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	r.SetValue(v)
	return nil
}

type operatorImpl struct {
	op calculator.Calculator_Operator
}

func (o operatorImpl) Call(ctx context.Context, call calculator.Calculator_Function_call) error {
	params, err := call.Args().Params()
	if err != nil {
		return err
	}
	if params.Len() != 2 {
		return errors.New("wrong number of parameters")
	}
	a, b := params.At(0), params.At(1)
	var v float64
	switch o.op {
	case calculator.Calculator_Operator_add:
		v = a + b
	case calculator.Calculator_Operator_subtract:
		v = a - b
	case calculator.Calculator_Operator_multiply:
		v = a * b
	case calculator.Calculator_Operator_divide:
		v = a / b
	default:
		return errors.New("unknown operator")
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	r.SetValue(v)
	return nil
}

type calculatorImpl struct{}

func (calculatorImpl) Evaluate(ctx context.Context, call calculator.Calculator_evaluate) error {
	// Evaluating waits on other calls, which must not hold up this server.
	call.Go()
	e, err := call.Args().Expression()
	if err != nil {
		return err
	}
	v, err := evaluate(ctx, e, capnp.Float64List{})
	if err != nil {
		return err
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	return r.SetValue(calculator.Calculator_Value_ServerToClient(valueImpl{v}))
}

func (calculatorImpl) DefFunction(ctx context.Context, call calculator.Calculator_defFunction) error {
	params := call.Args()
	body, err := params.Body()
	if err != nil {
		return err
	}
	msg, _, err := capnp.NewMessage(capnp.SingleSegment(nil))
	if err != nil {
		return err
	}
	if err := msg.SetRoot(body.ToPtr()); err != nil {
		return err
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	f := functionImpl{paramCount: int(params.ParamCount()), body: msg}
	return r.SetFunc(calculator.Calculator_Function_ServerToClient(f))
}

func (calculatorImpl) GetOperator(ctx context.Context, call calculator.Calculator_getOperator) error {
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	return r.SetFunc(calculator.Calculator_Function_ServerToClient(operatorImpl{call.Args().Op()}))
}

// ---------------------------------------------------------------------------
// Client

// powerFunction is the client's callback, PowerFunction in
// calculator-client.c++.
type powerFunction struct{}

func (powerFunction) Call(ctx context.Context, call calculator.Calculator_Function_call) error {
	params, err := call.Args().Params()
	if err != nil {
		return err
	}
	if params.Len() != 2 {
		return errors.New("wrong number of parameters")
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	r.SetValue(math.Pow(params.At(0), params.At(1)))
	return nil
}

// getOperator returns the server's function for op, pipelined: the caller
// owns the reference.
func getOperator(ctx context.Context, c Calculator, op calculator.Calculator_Operator) Function {
	f, release := c.GetOperator(ctx, func(p calculator.Calculator_getOperator_Params) error {
		p.SetOp(op)
		return nil
	})
	defer release()
	return f.Func().AddRef()
}

// setCall makes e a call of fn, which it takes, with n params.
func setCall(e Expression, fn Function, n int32) (calculator.Calculator_Expression_List, error) {
	e.SetCall()
	call := e.Call()
	if err := call.SetFunction(fn); err != nil {
		return calculator.Calculator_Expression_List{}, err
	}
	return call.NewParams(n)
}

// evaluateRead sends evaluate(build) and pipelines read() on its value.
func evaluateRead(ctx context.Context, c Calculator, build func(Expression) error) (calculator.Calculator_Value_read_Results_Future, capnp.ReleaseFunc) {
	f, release := c.Evaluate(ctx, func(p calculator.Calculator_evaluate_Params) error {
		e, err := p.NewExpression()
		if err != nil {
			return err
		}
		return build(e)
	})
	read, releaseRead := f.Value().Read(ctx, nil)
	return read, func() {
		releaseRead()
		release()
	}
}

// valueOf waits for a read().
func valueOf(f calculator.Calculator_Value_read_Results_Future) (float64, error) {
	r, err := f.Struct()
	if err != nil {
		return 0, err
	}
	return r.Value(), nil
}

// evaluateAndRead is evaluateRead, waited on.
func evaluateAndRead(ctx context.Context, c Calculator, build func(Expression) error) (float64, error) {
	f, release := evaluateRead(ctx, c, build)
	defer release()
	return valueOf(f)
}

func expect(got, want float64) error {
	if got != want {
		return fmt.Errorf("got %v, want %v", got, want)
	}
	return nil
}

func runClient(address string) error {
	ctx := context.Background()
	conn, boot, err := peer.Dial(ctx, address)
	if err != nil {
		return err
	}
	defer conn.Close()
	c := Calculator(boot)
	defer c.Release()

	steps := []struct {
		name string
		run  func(context.Context, Calculator) error
	}{
		{"Evaluating a literal", literal},
		{"Using add and subtract", addAndSubtract},
		{"Pipelining eval() calls", pipelining},
		{"Defining functions", defining},
		{"Using a callback", callback},
	}
	for _, s := range steps {
		if err := s.run(ctx, c); err != nil {
			peer.Fail(s.name, err)
		}
		peer.Pass(s.name)
	}
	return nil
}

func literal(ctx context.Context, c Calculator) error {
	v, err := evaluateAndRead(ctx, c, func(e Expression) error {
		e.SetLiteral(123)
		return nil
	})
	if err != nil {
		return err
	}
	return expect(v, 123)
}

func addAndSubtract(ctx context.Context, c Calculator) error {
	add := getOperator(ctx, c, calculator.Calculator_Operator_add)
	subtract := getOperator(ctx, c, calculator.Calculator_Operator_subtract)
	v, err := evaluateAndRead(ctx, c, func(e Expression) error {
		subParams, err := setCall(e, subtract, 2)
		if err != nil {
			return err
		}
		subParams.At(1).SetLiteral(67)
		addParams, err := setCall(subParams.At(0), add, 2)
		if err != nil {
			return err
		}
		addParams.At(0).SetLiteral(123)
		addParams.At(1).SetLiteral(45)
		return nil
	})
	if err != nil {
		return err
	}
	return expect(v, 101)
}

func pipelining(ctx context.Context, c Calculator) error {
	add := getOperator(ctx, c, calculator.Calculator_Operator_add)
	defer add.Release()
	multiply := getOperator(ctx, c, calculator.Calculator_Operator_multiply)
	mf, release := c.Evaluate(ctx, func(p calculator.Calculator_evaluate_Params) error {
		e, err := p.NewExpression()
		if err != nil {
			return err
		}
		params, err := setCall(e, multiply, 2)
		if err != nil {
			return err
		}
		params.At(0).SetLiteral(4)
		params.At(1).SetLiteral(6)
		return nil
	})
	defer release()
	// Not waited on: the next two calls pipeline on it.
	multiplyResult := mf.Value()

	addTo := func(n float64) (calculator.Calculator_Value_read_Results_Future, capnp.ReleaseFunc) {
		return evaluateRead(ctx, c, func(e Expression) error {
			params, err := setCall(e, add.AddRef(), 2)
			if err != nil {
				return err
			}
			if err := params.At(0).SetPreviousResult(multiplyResult.AddRef()); err != nil {
				return err
			}
			params.At(1).SetLiteral(n)
			return nil
		})
	}
	add3, release3 := addTo(3)
	defer release3()
	add5, release5 := addTo(5)
	defer release5()
	v3, err := valueOf(add3)
	if err != nil {
		return err
	}
	if err := expect(v3, 27); err != nil {
		return err
	}
	v5, err := valueOf(add5)
	if err != nil {
		return err
	}
	return expect(v5, 29)
}

func defining(ctx context.Context, c Calculator) error {
	add := getOperator(ctx, c, calculator.Calculator_Operator_add)
	defer add.Release()
	multiply := getOperator(ctx, c, calculator.Calculator_Operator_multiply)
	defer multiply.Release()

	// f(x, y) = x * 100 + y
	ff, releaseF := c.DefFunction(ctx, func(p calculator.Calculator_defFunction_Params) error {
		p.SetParamCount(2)
		body, err := p.NewBody()
		if err != nil {
			return err
		}
		addParams, err := setCall(body, add.AddRef(), 2)
		if err != nil {
			return err
		}
		addParams.At(1).SetParameter(1)
		mulParams, err := setCall(addParams.At(0), multiply.AddRef(), 2)
		if err != nil {
			return err
		}
		mulParams.At(0).SetParameter(0)
		mulParams.At(1).SetLiteral(100)
		return nil
	})
	defer releaseF()
	f := ff.Func()

	// g(x) = f(x, x + 1) * 2
	gf, releaseG := c.DefFunction(ctx, func(p calculator.Calculator_defFunction_Params) error {
		p.SetParamCount(1)
		body, err := p.NewBody()
		if err != nil {
			return err
		}
		mulParams, err := setCall(body, multiply.AddRef(), 2)
		if err != nil {
			return err
		}
		mulParams.At(1).SetLiteral(2)
		fParams, err := setCall(mulParams.At(0), f.AddRef(), 2)
		if err != nil {
			return err
		}
		fParams.At(0).SetParameter(0)
		addParams, err := setCall(fParams.At(1), add.AddRef(), 2)
		if err != nil {
			return err
		}
		addParams.At(0).SetParameter(0)
		addParams.At(1).SetLiteral(1)
		return nil
	})
	defer releaseG()
	g := gf.Func()

	fEval, releaseFEval := evaluateRead(ctx, c, func(e Expression) error {
		params, err := setCall(e, f.AddRef(), 2)
		if err != nil {
			return err
		}
		params.At(0).SetLiteral(12)
		params.At(1).SetLiteral(34)
		return nil
	})
	defer releaseFEval()
	gEval, releaseGEval := evaluateRead(ctx, c, func(e Expression) error {
		params, err := setCall(e, g.AddRef(), 1)
		if err != nil {
			return err
		}
		params.At(0).SetLiteral(21)
		return nil
	})
	defer releaseGEval()
	fv, err := valueOf(fEval)
	if err != nil {
		return err
	}
	if err := expect(fv, 1234); err != nil {
		return err
	}
	gv, err := valueOf(gEval)
	if err != nil {
		return err
	}
	return expect(gv, 4244)
}

func callback(ctx context.Context, c Calculator) error {
	add := getOperator(ctx, c, calculator.Calculator_Operator_add)
	v, err := evaluateAndRead(ctx, c, func(e Expression) error {
		pow := calculator.Calculator_Function_ServerToClient(powerFunction{})
		powParams, err := setCall(e, pow, 2)
		if err != nil {
			return err
		}
		powParams.At(0).SetLiteral(2)
		addParams, err := setCall(powParams.At(1), add, 2)
		if err != nil {
			return err
		}
		addParams.At(0).SetLiteral(4)
		addParams.At(1).SetLiteral(5)
		return nil
	})
	if err != nil {
		return err
	}
	return expect(v, 512)
}
