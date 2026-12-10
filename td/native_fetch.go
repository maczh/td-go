package td

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/rawblock"
	"github.com/maczh/td-go/v2/transport"
)

type nativeQueryConn interface {
	Do(context.Context, *transport.Request) (*transport.Response, error)
}

// nativeFetchSource owns a qnode task's result stream. Query planning supplies
// the task identity; this source performs scheduler fetches and drops the task
// when Rows is closed.
type nativeQueryActivity struct {
	ctx        context.Context
	cancel     context.CancelCauseFunc
	desc       proto.HbQueryDesc
	unregister func()
}

func (a *nativeQueryActivity) operationContext(ctx context.Context) (context.Context, func()) {
	call, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(a.ctx, func() { cancel(context.Cause(a.ctx)) })
	if err := context.Cause(a.ctx); err != nil {
		cancel(err)
	}
	return call, func() { stop(); cancel(nil) }
}

type nativeFetchSource struct {
	conn  nativeQueryConn
	fetch proto.ResFetchReq
	drop  proto.TaskDropReq

	activity *nativeQueryActivity
	dropOnce sync.Once
	dropErr  error

	blocks   [][]byte
	done     bool
	closed   bool
	blockIdx uint64
}

func newNativeFetchSource(conn nativeQueryConn, fetch proto.ResFetchReq, drop proto.TaskDropReq) (*nativeFetchSource, error) {
	if conn == nil {
		return nil, errors.New("td: native fetch needs a query-node connection")
	}
	if _, err := fetch.Encode(); err != nil {
		return nil, err
	}
	if _, err := drop.Encode(); err != nil {
		return nil, err
	}
	fetch.Reset = true
	return &nativeFetchSource{conn: conn, fetch: fetch, drop: drop}, nil
}

func (s *nativeFetchSource) NextBlock(ctx context.Context) ([]byte, bool, error) {
	if s.closed {
		return nil, false, ErrClosed
	}
	if s.activity != nil {
		var stop func()
		ctx, stop = s.activity.operationContext(ctx)
		defer stop()
	}
	for {
		if len(s.blocks) > 0 {
			block := s.blocks[0]
			s.blocks[0] = nil
			s.blocks = s.blocks[1:]
			return block, false, nil
		}
		if s.done {
			if err := s.Close(); err != nil {
				return nil, false, err
			}
			return nil, true, nil
		}
		if !s.fetch.Legacy {
			s.fetch.BlockIdx = s.blockIdx
		}
		body, err := s.fetch.Encode()
		if err != nil {
			return nil, false, err
		}
		rsp, err := s.conn.Do(ctx, &transport.Request{Type: uint32(msgtype.SchFetch), Body: body})
		if err != nil {
			if cause := context.Cause(ctx); cause != nil {
				return nil, false, cause
			}
			return nil, false, fmt.Errorf("td: native fetch: %w", err)
		}
		if rsp == nil {
			return nil, false, errors.New("td: native fetch returned no response")
		}
		decoded, decodeErr := proto.DecodeRetrieveTableRsp(rsp.Body)
		if rsp.Code != 0 {
			if decodeErr == nil && decoded.ExtendedError != "" {
				return nil, false, fmt.Errorf("td: native fetch: %w: %s", errs.FromWire(rsp.Code), decoded.ExtendedError)
			}
			return nil, false, fmt.Errorf("td: native fetch: %w", errs.FromWire(rsp.Code))
		}
		if decodeErr != nil {
			return nil, false, decodeErr
		}
		if decoded.ExtendedError != "" {
			return nil, false, errors.New("td: native fetch: " + decoded.ExtendedError)
		}
		for _, block := range decoded.Blocks {
			block = rawblock.NormalizeNativeLengths(block)
			s.blocks = append(s.blocks, block)
		}
		s.blockIdx += uint64(len(decoded.Blocks))
		s.done = decoded.Completed
		if len(s.blocks) == 0 && !s.done {
			// A qnode may answer an early fetch with no buffered blocks. Keep
			// polling under the caller's context until data or completion arrives.
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			continue
		}
	}
}

func (s *nativeFetchSource) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	s.blocks = nil
	return s.releaseTask()
}

func (s *nativeFetchSource) releaseTask() error {
	s.dropOnce.Do(func() {
		if s.activity != nil {
			s.activity.unregister()
		}
		s.dropErr = s.dropTask()
	})
	return s.dropErr
}

func (s *nativeFetchSource) dropTask() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	body, err := s.drop.Encode()
	if err != nil {
		return err
	}
	rsp, err := s.conn.Do(ctx, &transport.Request{Type: uint32(msgtype.SchDropTask), Body: body})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil
		}
		return fmt.Errorf("td: drop native query task: %w", err)
	}
	if rsp != nil && rsp.Code != 0 {
		return fmt.Errorf("td: drop native query task: %w", errs.FromWire(rsp.Code))
	}
	return nil
}
