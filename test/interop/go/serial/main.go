// Command serial writes or reads test.capnp's TestAllTypes, filled as the
// C++ reference's initTestMessage (c++/src/capnp/test-util.c++) fills it,
// for test/interop/go.sh to check against test/interop/serial.zig.
//
//	serial write FILE          the message, framed
//	serial write-packed FILE   the same, packed
//	serial read FILE           reads a framed message and checks every field,
//	                           as checkTestMessage does
//	serial read-packed FILE    the same, packed
//	serial canonical IN OUT    writes the canonical form of framed IN
//
// The Go bindings type voidList as AnyPointer: capnpc-go cannot generate a
// List(Void) field (see gen.sh), and the field's pointer slot is the same.
// capnp.NewVoidList allocates nothing, so its pointers' offsets differ from
// the reference's, which is why go.sh compares canonical forms, not the
// framed bytes.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"

	"capnproto.org/go/capnp/v3"

	test "zcapnp/interop/gen/test"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "serial:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) < 2 {
		return errors.New("usage: serial (write|write-packed|read|read-packed) FILE | canonical IN OUT")
	}
	switch mode, path := args[0], args[1]; mode {
	case "write", "write-packed":
		msg, seg, err := capnp.NewMessage(capnp.SingleSegment(nil))
		if err != nil {
			return err
		}
		root, err := test.NewRootTestAllTypes(seg)
		if err != nil {
			return err
		}
		if err := initTestMessage(root); err != nil {
			return err
		}
		var buf bytes.Buffer
		if mode == "write" {
			err = capnp.NewEncoder(&buf).Encode(msg)
		} else {
			err = capnp.NewPackedEncoder(&buf).Encode(msg)
		}
		if err != nil {
			return err
		}
		return os.WriteFile(path, buf.Bytes(), 0o644)
	case "read", "read-packed":
		msg, err := read(path, mode == "read-packed")
		if err != nil {
			return err
		}
		root, err := test.ReadRootTestAllTypes(msg)
		if err != nil {
			return err
		}
		return checkTestMessage(root)
	case "canonical":
		if len(args) != 3 {
			return errors.New("usage: serial canonical IN OUT")
		}
		msg, err := read(path, false)
		if err != nil {
			return err
		}
		root, err := test.ReadRootTestAllTypes(msg)
		if err != nil {
			return err
		}
		out, err := capnp.Canonicalize(capnp.Struct(root))
		if err != nil {
			return err
		}
		return os.WriteFile(args[2], out, 0o644)
	default:
		return fmt.Errorf("unknown mode %q", mode)
	}
}

func read(path string, packed bool) (*capnp.Message, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if packed {
		return capnp.NewPackedDecoder(f).Decode()
	}
	return capnp.NewDecoder(f).Decode()
}

// builder keeps the first error, so filling the message reads as a list.
type builder struct{ err error }

func (b *builder) check(err error) {
	if b.err == nil {
		b.err = err
	}
}

// setter is a generated primitive list.
type setter[T any] interface{ Set(int, T) }

// set fills l, made by a New...List method, with values.
func set[T any, L setter[T]](b *builder, l L, err error, values ...T) {
	b.check(err)
	if err == nil {
		for i, v := range values {
			l.Set(i, v)
		}
	}
}

func (b *builder) text(l capnp.TextList, err error, values ...string) {
	b.check(err)
	for i, v := range values {
		if err == nil {
			b.check(l.Set(i, v))
		}
	}
}

func (b *builder) data(l capnp.DataList, err error, values ...string) {
	b.check(err)
	for i, v := range values {
		if err == nil {
			b.check(l.Set(i, []byte(v)))
		}
	}
}

func (b *builder) structs(l test.TestAllTypes_List, err error, texts ...string) {
	b.check(err)
	for i, text := range texts {
		if err == nil {
			b.check(l.At(i).SetTextField(text))
		}
	}
}

func (b *builder) voids(s test.TestAllTypes, n int32) {
	b.check(s.SetVoidList(capnp.NewVoidList(s.Segment(), n).ToPtr()))
}

// quietNaN is C++'s std::numeric_limits<double>::quiet_NaN(), which the
// reference writes. Go's math.NaN() has another payload.
var quietNaN = math.Float64frombits(0x7ff8000000000000)

// initTestMessage is genericInitTestMessage in test-util.c++, in the same
// order, so the bytes match the reference's.
func initTestMessage(root test.TestAllTypes) error {
	var b builder
	root.SetBoolField(true)
	root.SetInt8Field(-123)
	root.SetInt16Field(-12345)
	root.SetInt32Field(-12345678)
	root.SetInt64Field(-123456789012345)
	root.SetUInt8Field(234)
	root.SetUInt16Field(45678)
	root.SetUInt32Field(3456789012)
	root.SetUInt64Field(12345678901234567890)
	root.SetFloat32Field(1234.5)
	root.SetFloat64Field(-123e45)
	b.check(root.SetTextField("foo"))
	b.check(root.SetDataField([]byte("bar")))
	{
		s, err := root.NewStructField()
		if err != nil {
			return err
		}
		s.SetBoolField(true)
		s.SetInt8Field(-12)
		s.SetInt16Field(3456)
		s.SetInt32Field(-78901234)
		s.SetInt64Field(56789012345678)
		s.SetUInt8Field(90)
		s.SetUInt16Field(1234)
		s.SetUInt32Field(56789012)
		s.SetUInt64Field(345678901234567890)
		s.SetFloat32Field(-1.25e-10)
		s.SetFloat64Field(345)
		b.check(s.SetTextField("baz"))
		b.check(s.SetDataField([]byte("qux")))
		{
			ss, err := s.NewStructField()
			if err != nil {
				return err
			}
			b.check(ss.SetTextField("nested"))
			sss, err := ss.NewStructField()
			if err != nil {
				return err
			}
			b.check(sss.SetTextField("really nested"))
		}
		s.SetEnumField(test.TestEnum_baz)
		b.voids(s, 3)
		l1, err := s.NewBoolList(5)
		set(&b, l1, err, false, true, false, true, true)
		l2, err := s.NewInt8List(4)
		set[int8](&b, l2, err, 12, -34, -0x80, 0x7f)
		l3, err := s.NewInt16List(4)
		set[int16](&b, l3, err, 1234, -5678, -0x8000, 0x7fff)
		l4, err := s.NewInt32List(4)
		set[int32](&b, l4, err, 12345678, -90123456, -0x80000000, 0x7fffffff)
		l5, err := s.NewInt64List(4)
		set[int64](&b, l5, err, 123456789012345, -678901234567890, math.MinInt64, math.MaxInt64)
		l6, err := s.NewUInt8List(4)
		set[uint8](&b, l6, err, 12, 34, 0, 0xff)
		l7, err := s.NewUInt16List(4)
		set[uint16](&b, l7, err, 1234, 5678, 0, 0xffff)
		l8, err := s.NewUInt32List(4)
		set[uint32](&b, l8, err, 12345678, 90123456, 0, 0xffffffff)
		l9, err := s.NewUInt64List(4)
		set[uint64](&b, l9, err, 123456789012345, 678901234567890, 0, 0xffffffffffffffff)
		l10, err := s.NewFloat32List(6)
		set[float32](&b, l10, err, 0, 1234567, 1e37, -1e37, 1e-37, -1e-37)
		l11, err := s.NewFloat64List(6)
		set[float64](&b, l11, err, 0, 123456789012345, 1e306, -1e306, 1e-306, -1e-306)
		l12, err := s.NewTextList(3)
		b.text(l12, err, "quux", "corge", "grault")
		l13, err := s.NewDataList(3)
		b.data(l13, err, "garply", "waldo", "fred")
		l14, err := s.NewStructList(3)
		b.structs(l14, err, "x structlist 1", "x structlist 2", "x structlist 3")
		l15, err := s.NewEnumList(3)
		set(&b, l15, err, test.TestEnum_qux, test.TestEnum_bar, test.TestEnum_grault)
	}
	root.SetEnumField(test.TestEnum_corge)
	b.voids(root, 6)
	l1, err := root.NewBoolList(4)
	set(&b, l1, err, true, false, false, true)
	l2, err := root.NewInt8List(2)
	set[int8](&b, l2, err, 111, -111)
	l3, err := root.NewInt16List(2)
	set[int16](&b, l3, err, 11111, -11111)
	l4, err := root.NewInt32List(2)
	set[int32](&b, l4, err, 111111111, -111111111)
	l5, err := root.NewInt64List(2)
	set[int64](&b, l5, err, 1111111111111111111, -1111111111111111111)
	l6, err := root.NewUInt8List(2)
	set[uint8](&b, l6, err, 111, 222)
	l7, err := root.NewUInt16List(2)
	set[uint16](&b, l7, err, 33333, 44444)
	l8, err := root.NewUInt32List(1)
	set[uint32](&b, l8, err, 3333333333)
	l9, err := root.NewUInt64List(1)
	set[uint64](&b, l9, err, 11111111111111111111)
	l10, err := root.NewFloat32List(4)
	set(&b, l10, err, 5555.5, float32(math.Inf(1)), float32(math.Inf(-1)), float32(math.NaN()))
	l11, err := root.NewFloat64List(4)
	set(&b, l11, err, 7777.75, math.Inf(1), math.Inf(-1), quietNaN)
	l12, err := root.NewTextList(3)
	b.text(l12, err, "plugh", "xyzzy", "thud")
	l13, err := root.NewDataList(3)
	b.data(l13, err, "oops", "exhausted", "rfc3092")
	l14, err := root.NewStructList(3)
	b.structs(l14, err, "structlist 1", "structlist 2", "structlist 3")
	l15, err := root.NewEnumList(2)
	set(&b, l15, err, test.TestEnum_foo, test.TestEnum_garply)
	return b.err
}

// checker collects every field that differs from the reference.
type checker struct{ errs []error }

func (c *checker) fail(name string, got, want any) {
	c.errs = append(c.errs, fmt.Errorf("%s: got %v, want %v", name, got, want))
}

func (c *checker) check(name string, err error) {
	if err != nil {
		c.errs = append(c.errs, fmt.Errorf("%s: %w", name, err))
	}
}

// eq compares values, with NaN equal to NaN.
func eq[T comparable](c *checker, name string, got, want T) {
	if got != want && (got == got || want == want) {
		c.fail(name, got, want)
	}
}

func (c *checker) text(name string, got string, err error, want string) {
	c.check(name, err)
	eq(c, name, got, want)
}

func (c *checker) data(name string, got []byte, err error, want string) {
	c.check(name, err)
	eq(c, name, string(got), want)
}

// getter is a generated primitive list.
type getter[T any] interface {
	Len() int
	At(int) T
}

func list[T comparable, L getter[T]](c *checker, name string, l L, err error, want ...T) {
	c.check(name, err)
	if l.Len() != len(want) {
		c.fail(name+" length", l.Len(), len(want))
		return
	}
	for i, w := range want {
		eq(c, fmt.Sprintf("%s[%d]", name, i), l.At(i), w)
	}
}

func (c *checker) texts(name string, l capnp.TextList, err error, want ...string) {
	c.check(name, err)
	if l.Len() != len(want) {
		c.fail(name+" length", l.Len(), len(want))
		return
	}
	for i, w := range want {
		got, err := l.At(i)
		c.text(fmt.Sprintf("%s[%d]", name, i), got, err, w)
	}
}

func (c *checker) datas(name string, l capnp.DataList, err error, want ...string) {
	c.check(name, err)
	if l.Len() != len(want) {
		c.fail(name+" length", l.Len(), len(want))
		return
	}
	for i, w := range want {
		got, err := l.At(i)
		c.data(fmt.Sprintf("%s[%d]", name, i), got, err, w)
	}
}

func (c *checker) structs(name string, l test.TestAllTypes_List, err error, want ...string) {
	c.check(name, err)
	if l.Len() != len(want) {
		c.fail(name+" length", l.Len(), len(want))
		return
	}
	for i, w := range want {
		got, err := l.At(i).TextField()
		c.text(fmt.Sprintf("%s[%d].textField", name, i), got, err, w)
	}
}

func (c *checker) voids(name string, s test.TestAllTypes, want int) {
	p, err := s.VoidList()
	c.check(name, err)
	l := p.List()
	if !l.IsValid() || l.Len() != want {
		c.fail(name+" length", l.Len(), want)
	}
}

// checkTestMessage is genericCheckTestMessage in test-util.c++.
func checkTestMessage(r test.TestAllTypes) error {
	c := &checker{}
	eq(c, "boolField", r.BoolField(), true)
	eq(c, "int8Field", r.Int8Field(), -123)
	eq(c, "int16Field", r.Int16Field(), -12345)
	eq(c, "int32Field", r.Int32Field(), -12345678)
	eq(c, "int64Field", r.Int64Field(), -123456789012345)
	eq(c, "uInt8Field", r.UInt8Field(), 234)
	eq(c, "uInt16Field", r.UInt16Field(), 45678)
	eq(c, "uInt32Field", r.UInt32Field(), 3456789012)
	eq(c, "uInt64Field", r.UInt64Field(), 12345678901234567890)
	eq(c, "float32Field", r.Float32Field(), 1234.5)
	eq(c, "float64Field", r.Float64Field(), -123e45)
	t, err := r.TextField()
	c.text("textField", t, err, "foo")
	d, err := r.DataField()
	c.data("dataField", d, err, "bar")
	{
		s, err := r.StructField()
		c.check("structField", err)
		eq(c, "structField.boolField", s.BoolField(), true)
		eq(c, "structField.int8Field", s.Int8Field(), -12)
		eq(c, "structField.int16Field", s.Int16Field(), 3456)
		eq(c, "structField.int32Field", s.Int32Field(), -78901234)
		eq(c, "structField.int64Field", s.Int64Field(), 56789012345678)
		eq(c, "structField.uInt8Field", s.UInt8Field(), 90)
		eq(c, "structField.uInt16Field", s.UInt16Field(), 1234)
		eq(c, "structField.uInt32Field", s.UInt32Field(), 56789012)
		eq(c, "structField.uInt64Field", s.UInt64Field(), 345678901234567890)
		eq(c, "structField.float32Field", s.Float32Field(), -1.25e-10)
		eq(c, "structField.float64Field", s.Float64Field(), 345)
		t, err := s.TextField()
		c.text("structField.textField", t, err, "baz")
		d, err := s.DataField()
		c.data("structField.dataField", d, err, "qux")
		ss, err := s.StructField()
		c.check("structField.structField", err)
		t, err = ss.TextField()
		c.text("structField.structField.textField", t, err, "nested")
		sss, err := ss.StructField()
		c.check("structField.structField.structField", err)
		t, err = sss.TextField()
		c.text("structField.structField.structField.textField", t, err, "really nested")
		eq(c, "structField.enumField", s.EnumField(), test.TestEnum_baz)
		c.voids("structField.voidList", s, 3)
		l1, err := s.BoolList()
		list(c, "structField.boolList", l1, err, false, true, false, true, true)
		l2, err := s.Int8List()
		list[int8](c, "structField.int8List", l2, err, 12, -34, -0x80, 0x7f)
		l3, err := s.Int16List()
		list[int16](c, "structField.int16List", l3, err, 1234, -5678, -0x8000, 0x7fff)
		l4, err := s.Int32List()
		list[int32](c, "structField.int32List", l4, err, 12345678, -90123456, -0x80000000, 0x7fffffff)
		l5, err := s.Int64List()
		list[int64](c, "structField.int64List", l5, err, 123456789012345, -678901234567890, math.MinInt64, math.MaxInt64)
		l6, err := s.UInt8List()
		list[uint8](c, "structField.uInt8List", l6, err, 12, 34, 0, 0xff)
		l7, err := s.UInt16List()
		list[uint16](c, "structField.uInt16List", l7, err, 1234, 5678, 0, 0xffff)
		l8, err := s.UInt32List()
		list[uint32](c, "structField.uInt32List", l8, err, 12345678, 90123456, 0, 0xffffffff)
		l9, err := s.UInt64List()
		list[uint64](c, "structField.uInt64List", l9, err, 123456789012345, 678901234567890, 0, 0xffffffffffffffff)
		l10, err := s.Float32List()
		list[float32](c, "structField.float32List", l10, err, 0, 1234567, 1e37, -1e37, 1e-37, -1e-37)
		l11, err := s.Float64List()
		list[float64](c, "structField.float64List", l11, err, 0, 123456789012345, 1e306, -1e306, 1e-306, -1e-306)
		l12, err := s.TextList()
		c.texts("structField.textList", l12, err, "quux", "corge", "grault")
		l13, err := s.DataList()
		c.datas("structField.dataList", l13, err, "garply", "waldo", "fred")
		l14, err := s.StructList()
		c.structs("structField.structList", l14, err, "x structlist 1", "x structlist 2", "x structlist 3")
		l15, err := s.EnumList()
		list(c, "structField.enumList", l15, err, test.TestEnum_qux, test.TestEnum_bar, test.TestEnum_grault)
	}
	eq(c, "enumField", r.EnumField(), test.TestEnum_corge)
	c.voids("voidList", r, 6)
	l1, err := r.BoolList()
	list(c, "boolList", l1, err, true, false, false, true)
	l2, err := r.Int8List()
	list[int8](c, "int8List", l2, err, 111, -111)
	l3, err := r.Int16List()
	list[int16](c, "int16List", l3, err, 11111, -11111)
	l4, err := r.Int32List()
	list[int32](c, "int32List", l4, err, 111111111, -111111111)
	l5, err := r.Int64List()
	list[int64](c, "int64List", l5, err, 1111111111111111111, -1111111111111111111)
	l6, err := r.UInt8List()
	list[uint8](c, "uInt8List", l6, err, 111, 222)
	l7, err := r.UInt16List()
	list[uint16](c, "uInt16List", l7, err, 33333, 44444)
	l8, err := r.UInt32List()
	list[uint32](c, "uInt32List", l8, err, 3333333333)
	l9, err := r.UInt64List()
	list[uint64](c, "uInt64List", l9, err, 11111111111111111111)
	l10, err := r.Float32List()
	list(c, "float32List", l10, err, 5555.5, float32(math.Inf(1)), float32(math.Inf(-1)), float32(math.NaN()))
	l11, err := r.Float64List()
	list(c, "float64List", l11, err, 7777.75, math.Inf(1), math.Inf(-1), math.NaN())
	l12, err := r.TextList()
	c.texts("textList", l12, err, "plugh", "xyzzy", "thud")
	l13, err := r.DataList()
	c.datas("dataList", l13, err, "oops", "exhausted", "rfc3092")
	l14, err := r.StructList()
	c.structs("structList", l14, err, "structlist 1", "structlist 2", "structlist 3")
	l15, err := r.EnumList()
	list(c, "enumList", l15, err, test.TestEnum_foo, test.TestEnum_garply)
	return errors.Join(c.errs...)
}
