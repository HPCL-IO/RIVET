package rivet

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
)

type Client struct {
	conn   net.Conn
	reader *bufio.Reader
	mu     sync.Mutex
}
type Cursor struct {
	Epoch    []byte
	Revision int64
}
type Pair struct{ Key, Value any }
type Map []Pair
type Set []any
type Push []any
type Change struct {
	Revision int64
	Key      []byte
	Value    any
}
type ServerError string

func (e ServerError) Error() string { return string(e) }
func (e ServerError) Lagged() bool  { return strings.HasPrefix(string(e), "LAGGED ") }

func Open(conn net.Conn) (*Client, error) {
	if _, err := io.Copy(conn, strings.NewReader("RVT\x01")); err != nil {
		conn.Close()
		return nil, err
	}
	return &Client{conn: conn, reader: bufio.NewReader(conn)}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) CallNamed(command string, args ...[]byte) (any, error) {
	return c.Call(0, append([][]byte{[]byte(command)}, args...)...)
}

func (c *Client) Call(op byte, args ...[]byte) (any, error) {
	if (op == 0 && (len(args) == 0 || len(args) > 4097)) || (op != 0 && len(args) > 4096) {
		return nil, errors.New("invalid opcode or argument count")
	}
	frame := binary.BigEndian.AppendUint16([]byte{op}, uint16(len(args)))
	for _, arg := range args {
		if len(arg) > (16<<20)-len(frame)-4 {
			return nil, errors.New("frame too large")
		}
		frame = binary.BigEndian.AppendUint32(frame, uint32(len(arg)))
		frame = append(frame, arg...)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, err := io.Copy(c.conn, bytes.NewReader(frame)); err != nil {
		c.Close()
		return nil, err
	}
	remaining := 64 << 20
	reply, err := decode(c.reader, 0, &remaining)
	if err != nil {
		c.Close()
		return nil, err
	}
	if server, ok := reply.(ServerError); ok {
		return nil, server
	}
	return reply, nil
}

func decode(r *bufio.Reader, depth int, left *int) (any, error) {
	if depth > 32 || *left < 1 {
		return nil, errors.New("reply limit exceeded")
	}
	*left--
	tag, err := r.ReadByte()
	if err != nil || tag == 0 {
		return nil, err
	}
	if tag > 8 {
		return nil, errors.New("invalid reply tag")
	}
	if tag == 3 {
		var n int64
		*left -= 8
		if *left < 0 {
			return nil, errors.New("reply too large")
		}
		err = binary.Read(r, binary.BigEndian, &n)
		return n, err
	}
	var n uint32
	if err = binary.Read(r, binary.BigEndian, &n); err != nil {
		return nil, err
	}
	*left -= 4
	if *left < 0 || uint64(n) > uint64(*left) {
		return nil, errors.New("reply too large")
	}
	if tag <= 4 {
		*left -= int(n)
		data := make([]byte, n)
		if _, err = io.ReadFull(r, data); err != nil {
			return nil, err
		}
		switch tag {
		case 1:
			return string(data), nil
		case 2:
			return ServerError(data), nil
		default:
			return data, nil
		}
	}
	if n > 1<<20 {
		return nil, errors.New("too many reply items")
	}
	if tag == 6 {
		pairs := make(Map, 0)
		for range n {
			k, err := decode(r, depth+1, left)
			if err != nil {
				return nil, err
			}
			v, err := decode(r, depth+1, left)
			if err != nil {
				return nil, err
			}
			pairs = append(pairs, Pair{k, v})
		}
		return pairs, nil
	}
	items := make([]any, 0)
	for range n {
		v, err := decode(r, depth+1, left)
		if err != nil {
			return nil, err
		}
		items = append(items, v)
	}
	switch tag {
	case 7:
		return Set(items), nil
	case 8:
		return Push(items), nil
	default:
		return items, nil
	}
}

func cursorOf(result any, n int) (Cursor, []any, error) {
	v, ok := result.([]any)
	if !ok || len(v) != n {
		return Cursor{}, nil, errors.New("invalid revision reply")
	}
	epoch, eb := v[0].([]byte)
	rev, rb := v[1].(int64)
	if !eb || !rb {
		return Cursor{}, nil, errors.New("invalid revision cursor")
	}
	return Cursor{epoch, rev}, v, nil
}

func (c *Client) Cursor() (Cursor, error) {
	reply, err := c.Call(65)
	if err != nil {
		return Cursor{}, err
	}
	cursor, _, err := cursorOf(reply, 2)
	return cursor, err
}

func (c *Client) Snapshot() (Cursor, Map, error) {
	reply, err := c.Call(82)
	if err != nil {
		return Cursor{}, nil, err
	}
	cursor, v, err := cursorOf(reply, 3)
	if err != nil {
		return Cursor{}, nil, err
	}
	values, ok := v[2].(Map)
	if !ok {
		return Cursor{}, nil, errors.New("invalid snapshot map")
	}
	return cursor, values, nil
}

func (c *Client) Changes(cursor Cursor, limit int) (Cursor, []Change, error) {
	var reply any
	var err error
	revisionText := strconv.FormatInt(cursor.Revision, 10)
	for attempt := 0; attempt < 33; attempt++ {
		reply, err = c.Call(66, cursor.Epoch, []byte(revisionText), []byte(strconv.Itoa(limit)))
		if err == nil {
			break
		}
		var remote ServerError
		fields := strings.Fields(err.Error())
		if !errors.As(err, &remote) || len(fields) != 3 || fields[0] != "HISTORY" || fields[2] != revisionText {
			return cursor, nil, err
		}
		cursor.Epoch = []byte(fields[1])
	}
	if err != nil {
		return cursor, nil, err
	}
	values, ok := reply.([]any)
	if !ok {
		return cursor, nil, errors.New("invalid change batch")
	}
	next := cursor
	rows := make([]Change, 0, len(values))
	for i, value := range values {
		row, ok := value.([]any)
		if !ok || len(row) != 3 {
			return cursor, nil, fmt.Errorf("invalid change %d", i)
		}
		revision, rb := row[0].(int64)
		key, kb := row[1].([]byte)
		if !rb || !kb || revision != next.Revision+1 {
			return cursor, nil, fmt.Errorf("invalid change cursor at %d", i)
		}
		rows = append(rows, Change{revision, key, row[2]})
		next.Revision = revision
	}
	return next, rows, nil
}
