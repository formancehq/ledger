package grpc

import (
	"context"
	"errors"
	"io"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/metadata"

	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

// fakeServerStream stays as a thin wrapper rather than a pure mockgen mock:
// it embeds the generated MockServerStreamingServer[Res] (so it remains a
// grpc.ServerStreamingServer[Res] callers can pass to handlers) while holding
// the in-test state sendPageToStream tests assert on (captured items,
// merged trailer, optional Send-error injection). The wrapping pattern keeps
// stateful Send/SetTrailer semantics expressible as DoAndReturn closures
// without needing a separate state struct per test.
type fakeServerStream[Res any] struct {
	*MockServerStreamingServer[Res]

	sent     []*Res
	trailer  metadata.MD
	sendErr  error
	sendStop int // when >0, return sendErr on the Nth Send (1-indexed)
	// sendDelay burns wall-clock inside each Send, standing in for a consumer
	// that is slow to drain the stream. Used by the profile phase-attribution
	// tests to prove back-pressure lands in the delivery phase.
	sendDelay time.Duration
}

func newFakeServerStream[Res any](t *testing.T) *fakeServerStream[Res] {
	t.Helper()

	f := &fakeServerStream[Res]{
		MockServerStreamingServer: NewMockServerStreamingServer[Res](gomock.NewController(t)),
		trailer:                   metadata.MD{},
	}

	f.MockServerStreamingServer.EXPECT().Context().Return(context.Background()).AnyTimes()

	f.MockServerStreamingServer.EXPECT().Send(gomock.Any()).DoAndReturn(func(item *Res) error {
		for deadline := time.Now().Add(f.sendDelay); time.Now().Before(deadline); {
			runtime.Gosched()
		}

		f.sent = append(f.sent, item)

		if f.sendStop > 0 && len(f.sent) == f.sendStop {
			return f.sendErr
		}

		return nil
	}).AnyTimes()

	f.MockServerStreamingServer.EXPECT().SetTrailer(gomock.Any()).Do(func(md metadata.MD) {
		f.trailer = metadata.Join(f.trailer, md)
	}).AnyTimes()

	f.MockServerStreamingServer.EXPECT().SetHeader(gomock.Any()).Return(nil).AnyTimes()
	f.MockServerStreamingServer.EXPECT().SendHeader(gomock.Any()).Return(nil).AnyTimes()
	f.MockServerStreamingServer.EXPECT().SendMsg(gomock.Any()).Return(nil).AnyTimes()
	f.MockServerStreamingServer.EXPECT().RecvMsg(gomock.Any()).Return(nil).AnyTimes()

	return f
}

// next and previous return the page tokens the helper wrote, decoded.
func (f *fakeServerStream[Res]) next(t *testing.T) (pagecursor.Cursor, bool) {
	t.Helper()

	return trailerToken(t, f.trailer, NextCursorTrailerKey)
}

func (f *fakeServerStream[Res]) previous(t *testing.T) (pagecursor.Cursor, bool) {
	t.Helper()

	return trailerToken(t, f.trailer, PreviousCursorTrailerKey)
}

// trailerCursor returns the key of the next-page token the helper wrote, or
// "" when it wrote none.
func (f *fakeServerStream[Res]) trailerCursor() string {
	v := f.trailer.Get(NextCursorTrailerKey)
	if len(v) == 0 {
		return ""
	}

	c, err := pagecursor.Decode(v[0])
	if err != nil {
		return "undecodable:" + v[0]
	}

	return c.Key
}

func trailerToken(t *testing.T, md metadata.MD, key string) (pagecursor.Cursor, bool) {
	t.Helper()

	v := md.Get(key)
	if len(v) == 0 {
		return pagecursor.Cursor{}, false
	}

	require.Len(t, v, 1)

	c, err := pagecursor.Decode(v[0])
	require.NoError(t, err)

	return c, true
}

func (f *fakeServerStream[Res]) sentNames() []string {
	names := make([]string, 0, len(f.sent))
	for _, it := range f.sent {
		names = append(names, any(it).(*stringItem).name)
	}

	return names
}

// stubPage serves fixed rows, then fixed links, and records misuse: links
// read before the rows are exhausted, or a missing Close.
type stubPage struct {
	t              *testing.T
	items          []*stringItem
	err            error
	next, previous string
	index          int
	exhausted      bool
	closed         bool
}

func (p *stubPage) Next() (*stringItem, error) {
	if p.index >= len(p.items) {
		if p.err != nil {
			return nil, p.err
		}

		p.exhausted = true

		return nil, errIOEOF
	}

	out := p.items[p.index]
	p.index++

	return out, nil
}

func (p *stubPage) Links() (next, previous string) {
	require.True(p.t, p.exhausted, "links are only valid once the page is exhausted")

	return p.next, p.previous
}

func (p *stubPage) Close() error {
	p.closed = true

	return nil
}

var errIOEOF = errIO("EOF")

type errIO string

func (e errIO) Error() string { return string(e) }
func (e errIO) Is(target error) bool {
	// satisfy errors.Is(err, io.EOF) without importing io into the test's
	// public surface
	return target.Error() == "EOF"
}

type stringItem struct{ name string }

func names(ns ...string) []*stringItem {
	items := make([]*stringItem, 0, len(ns))
	for _, n := range ns {
		items = append(items, &stringItem{name: n})
	}

	return items
}

func TestSendPageToStream(t *testing.T) {
	t.Parallel()

	t.Run("streams rows then publishes both tokens verbatim", func(t *testing.T) {
		t.Parallel()

		next := pagecursor.Cursor{Key: "c"}.Encode()
		previous := pagecursor.Cursor{Key: "a", Back: true}.Encode()
		page := &stubPage{t: t, items: names("a", "b", "c"), next: next, previous: previous}
		stream := newFakeServerStream[stringItem](t)

		require.NoError(t, sendPageToStream(context.Background(), page, stream, "item"))
		require.Equal(t, []string{"a", "b", "c"}, stream.sentNames())
		require.Equal(t, []string{next}, stream.trailer.Get(NextCursorTrailerKey))
		require.Equal(t, []string{previous}, stream.trailer.Get(PreviousCursorTrailerKey))
		require.True(t, page.closed)
	})

	t.Run("no links → no trailer", func(t *testing.T) {
		t.Parallel()

		page := &stubPage{t: t, items: names("a")}
		stream := newFakeServerStream[stringItem](t)

		require.NoError(t, sendPageToStream(context.Background(), page, stream, "item"))
		require.Len(t, stream.sent, 1)
		require.Empty(t, stream.trailer)
	})

	t.Run("read error surfaces wrapped, without trailer", func(t *testing.T) {
		t.Parallel()

		page := &stubPage{t: t, items: names("a"), err: errors.New("leader gone"), next: "unused"}
		stream := newFakeServerStream[stringItem](t)

		err := sendPageToStream(context.Background(), page, stream, "widget")
		require.ErrorContains(t, err, "reading widget")
		require.ErrorContains(t, err, "leader gone")
		require.Empty(t, stream.trailer)
		require.True(t, page.closed)
	})

	t.Run("send error surfaces wrapped", func(t *testing.T) {
		t.Parallel()

		page := &stubPage{t: t, items: names("a", "b")}
		stream := newFakeServerStream[stringItem](t)
		stream.sendStop = 1
		stream.sendErr = errors.New("network blew up")

		err := sendPageToStream(context.Background(), page, stream, "widget")
		require.ErrorContains(t, err, "sending widget")
		require.True(t, page.closed)
	})
}

// TestForwardedPage pins the relay of a page the leader served: rows as
// received, then the leader's own tokens.
func TestForwardedPage(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockServerStreamingClient[stringItem](ctrl)

	items := []*stringItem{{name: "a"}, {name: "b"}}
	idx := 0
	client.EXPECT().Recv().DoAndReturn(func() (*stringItem, error) {
		if idx >= len(items) {
			return nil, errIOEOF
		}

		out := items[idx]
		idx++

		return out, nil
	}).AnyTimes()
	client.EXPECT().Trailer().Return(metadata.Pairs(
		NextCursorTrailerKey, "leader-next",
		PreviousCursorTrailerKey, "leader-previous",
	)).AnyTimes()

	closed := false
	client.EXPECT().CloseSend().DoAndReturn(func() error {
		closed = true

		return nil
	})

	page := newForwardedPage[stringItem](context.Background(), client)

	for _, want := range []string{"a", "b"} {
		got, err := page.Next()
		require.NoError(t, err)
		require.Equal(t, want, got.name)
	}

	_, err := page.Next()
	require.ErrorIs(t, err, io.EOF)

	next, previous := page.Links()
	require.Equal(t, "leader-next", next)
	require.Equal(t, "leader-previous", previous)
	require.NoError(t, page.Close(), "Close delegates to the underlying client's CloseSend")
	require.True(t, closed)
}
