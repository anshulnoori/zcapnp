#!/usr/bin/env bash
# Generates the Go bindings of the interop schemas into gen/, with the
# capnpc-go of the go-capnp version go.mod requires.
#
#   test/interop/go/gen.sh
#
# Needs go and capnp on PATH. The shared schemas carry no Go annotations, so
# this compiles copies with $Go.package and $Go.import appended, against
# go-capnp's std/ (its go.capnp, and c++.capnp and stream.capnp with Go
# annotations). test.capnp also needs changes capnpc-go v3.1.0-alpha.2
# cannot do without:
#   - a List(Void) field fails ("no new function for VoidList": capnpc-go's
#     staticListTypeRefs has no newfunc for Void), so those fields become
#     AnyPointer, which keeps their pointer slot, and the defaults that set
#     them go;
#   - the constant testImpliedFirstField and the struct TestImpliedFirstField
#     both become Go's TestImpliedFirstField, so the struct is renamed;
#   - TestStructUnion's field `struct` clashes with the Struct() method of
#     the generated future, so it is renamed.
set -euo pipefail
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# Building it downloads the module, whose directory go list then knows.
go build -o "$tmp/capnpc-go" capnproto.org/go/capnp/v3/capnpc-go
std=$(go list -m -f '{{.Dir}}' capnproto.org/go/capnp/v3)/std

# compile PKG SCHEMA_COPY: generates gen/PKG from an annotated copy.
compile() {
  local pkg=$1 schema=$2 out=$PWD/gen/$1
  # $Go is the schema language's, not a shell variable.
  # shellcheck disable=SC2016
  printf '\nusing Go = import "/go.capnp";\n$Go.package("%s");\n$Go.import("zcapnp/interop/gen/%s");\n' \
    "$pkg" "$pkg" >>"$schema"
  rm -rf "$out"
  mkdir -p "$out"
  (cd "$(dirname "$schema")" &&
    capnp compile --no-standard-import -I"$std" -o"$tmp/capnpc-go:$out" "$(basename "$schema")")
}

mkdir "$tmp/calculator"
cp ../calculator.capnp "$tmp/calculator/"
compile calculator "$tmp/calculator/calculator.capnp"

# test.capnp embeds files from testdata/.
mkdir "$tmp/test"
cp -r ../../conformance/test.capnp ../../conformance/testdata "$tmp/test/"
# $Go is the schema language's, not a shell variable.
# shellcheck disable=SC2016
sed -i -E \
  -e 's/(@[0-9]+ *): *List\(Void\)( *= *\[[^]]*\])?;/\1: AnyPointer;/' \
  -e '/^ *voidList *= *\[[void, ]*\],?$/d' \
  -e 's/^struct TestImpliedFirstField \{/struct TestImpliedFirstField $Go.name("TestImpliedFirstFieldStruct") {/' \
  -e 's/^( *struct @1 :SomeStruct);/\1 $Go.name("someStruct");/' \
  "$tmp/test/test.capnp"
compile test "$tmp/test/test.capnp"
