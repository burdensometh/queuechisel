package wire

import (
	"context"
	"errors"
	"net"
	"sync"
)

type boundedListener struct {
	net.Listener
	slots    chan struct{}
	done     chan struct{}
	once     sync.Once
	closeErr error
}

func BoundOperations(listener net.Listener, capacity int) net.Listener {
	return &boundedListener{
		Listener: listener, slots: make(chan struct{}, max(1, capacity)), done: make(chan struct{}),
	}
}

func (l *boundedListener) Accept() (net.Conn, error) {
	select {
	case <-l.done:
		return nil, net.ErrClosed
	case l.slots <- struct{}{}:
	}
	peer, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	return &boundedConn{Conn: peer, release: func() { <-l.slots }}, nil
}

func (l *boundedListener) Close() error {
	l.once.Do(func() {
		close(l.done)
		l.closeErr = l.Listener.Close()
	})
	return l.closeErr
}

type boundedConn struct {
	net.Conn
	once     sync.Once
	release  func()
	closeErr error
}

func (p *boundedConn) Close() error {
	p.once.Do(func() {
		p.closeErr = p.Conn.Close()
		p.release()
	})
	return p.closeErr
}

func (op *Operator) readBody(ctx context.Context, path string, expected int64, consume func(*progressReader) error) error {
	res, err := op.get(ctx, path)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if expected <= 0 || res.ContentLength != expected {
		return errors.New("response size differs from the receipt")
	}
	src := &progressReader{ctx: ctx, reader: res.Body, left: res.ContentLength}
	if err := consume(src); err != nil {
		return err
	}
	if src.left != 0 {
		return errors.New("response closed before the declared size")
	}
	return nil
}

type progressReader struct {
	ctx    context.Context
	reader interface{ Read([]byte) (int, error) }
	left   int64
}

func (r *progressReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.reader.Read(p)
	r.left -= int64(n)
	if r.left < 0 {
		return n, errors.New("response exceeded its declared size")
	}
	return n, err
}
