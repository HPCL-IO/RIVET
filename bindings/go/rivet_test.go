package rivet

import (
	"bytes"
	"errors"
	"net"
	"os"
	"testing"
	"time"
)

func TestLiveChangeFeed(t *testing.T) {
	port := os.Getenv("RIVET_NATIVE_TEST_PORT")
	if port == "" {
		t.Skip("requires a disposable server with a two-entry ring")
	}
	conn, err := net.DialTimeout("tcp", "127.0.0.1:"+port, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err = conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	c, err := Open(conn)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	call := func(op byte, args ...[]byte) any {
		t.Helper()
		result, err := c.Call(op, args...)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	if _, err := c.CallNamed("AUTH", []byte(os.Getenv("RIVET_NATIVE_TEST_PASSWORD"))); err != nil {
		t.Fatal(err)
	}
	initial, values, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	key := []byte{0, 255}
	var found bool
	for _, pair := range values {
		if bytes.Equal(pair.Key.([]byte), key) {
			found = bytes.Equal(pair.Value.([]byte), key)
		}
	}
	if !found || !bytes.Equal(call(2, key).([]byte), key) {
		t.Fatal("missing binary key")
	}
	name := []byte("interop.go")
	if call(3, name, key) != "OK" {
		t.Fatal("write failed")
	}
	next, changes, err := c.Changes(initial, 10)
	if err != nil || len(changes) != 1 || !bytes.Equal(changes[0].Key, name) || !bytes.Equal(changes[0].Value.([]byte), key) {
		t.Fatalf("changes %v, %v", changes, err)
	}
	current, err := c.Cursor()
	if err != nil || current.Revision != next.Revision {
		t.Fatal(current, err)
	}
	call(3, []byte("overwrite"), key)
	call(4, []byte("overwrite"))
	_, changes, err = c.Changes(next, 2)
	if err != nil || len(changes) != 2 || changes[1].Value != nil {
		t.Fatal(changes, err)
	}
	_, _, err = c.Changes(initial, 2)
	var server ServerError
	if !errors.As(err, &server) || !server.Lagged() {
		t.Fatal("expected ring gap", err)
	}
}
