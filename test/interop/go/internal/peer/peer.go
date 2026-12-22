// Package peer holds what the Go interop peers share: the command line, a
// server that prints its port as test/interop/go.sh expects, and a client
// connection.
package peer

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"

	"capnproto.org/go/capnp/v3"
	"capnproto.org/go/capnp/v3/rpc"
)

// Args returns the mode and address of a peer run as `NAME MODE HOST:PORT`,
// or exits with a usage message.
func Args() (mode, address string) {
	if len(os.Args) != 3 {
		fmt.Fprintf(os.Stderr, "usage: %s MODE HOST:PORT\n", os.Args[0])
		os.Exit(1)
	}
	return os.Args[1], os.Args[2]
}

// options logs what goes wrong on a connection to stderr, which go.sh
// shows when a pairing fails.
func options(boot capnp.Client) *rpc.Options {
	return &rpc.Options{
		BootstrapClient: boot,
		Logger:          slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})),
	}
}

// Serve listens on address, prints "Listening on port N...", and serves
// boot to every connection until the process is killed.
func Serve(address string, boot capnp.Client) error {
	lis, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	fmt.Printf("Listening on port %d...\n", lis.Addr().(*net.TCPAddr).Port)
	for {
		c, err := lis.Accept()
		if err != nil {
			return err
		}
		rpc.NewConn(rpc.NewStreamTransport(c), options(boot.AddRef()))
	}
}

// Dial connects to address and returns the connection and its bootstrap
// capability.
func Dial(ctx context.Context, address string) (*rpc.Conn, capnp.Client, error) {
	c, err := net.Dial("tcp", address)
	if err != nil {
		return nil, capnp.Client{}, err
	}
	conn := rpc.NewConn(rpc.NewStreamTransport(c), options(capnp.Client{}))
	return conn, conn.Bootstrap(ctx), nil
}

// Pass prints the line go.sh counts for each scenario that passed.
func Pass(name string) {
	fmt.Printf("PASS %s\n", name)
}

// Fail reports a scenario that failed and exits.
func Fail(name string, err error) {
	fmt.Fprintf(os.Stderr, "FAIL %s: %v\n", name, err)
	os.Exit(1)
}
