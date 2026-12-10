package natsjobs

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	jprop "go.opentelemetry.io/contrib/propagators/jaeger"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

type fakeJetStream struct {
	jetstream.JetStream

	mu        sync.Mutex
	published []*nats.Msg
}

func (f *fakeJetStream) PublishMsg(_ context.Context, msg *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	f.mu.Lock()
	f.published = append(f.published, msg)
	f.mu.Unlock()

	return &jetstream.PubAck{}, nil
}

type fakeJSMsg struct {
	jetstream.Msg

	data    []byte
	headers nats.Header
	subject string
	seq     uint64
}

func (m *fakeJSMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{
		Sequence: jetstream.SequencePair{Stream: m.seq},
	}, nil
}

func (*fakeJSMsg) InProgress() error                { return nil }
func (m *fakeJSMsg) Data() []byte                   { return m.data }
func (m *fakeJSMsg) Headers() nats.Header           { return m.headers }
func (m *fakeJSMsg) Subject() string                { return m.subject }
func (*fakeJSMsg) Ack() error                       { return nil }
func (*fakeJSMsg) Nak() error                       { return nil }
func (*fakeJSMsg) Term() error                      { return nil }
func (*fakeJSMsg) NakWithDelay(time.Duration) error { return nil }

type fakeQueue struct {
	items chan jobs.Job
}

func (q *fakeQueue) Insert(item jobs.Job) { q.items <- item }
func (*fakeQueue) Remove(string) []jobs.Job {
	return nil
}
func (q *fakeQueue) ExtractMin() jobs.Job { return <-q.items }
func (q *fakeQueue) Len() uint64          { return uint64(len(q.items)) }

type fakeMessage struct {
	id       string
	name     string
	pipeline string
	payload  []byte
	headers  map[string][]string
	priority int64
}

func (m *fakeMessage) ID() string                   { return m.id }
func (m *fakeMessage) GroupID() string              { return m.pipeline }
func (m *fakeMessage) Priority() int64              { return m.priority }
func (m *fakeMessage) Name() string                 { return m.name }
func (m *fakeMessage) Payload() []byte              { return m.payload }
func (*fakeMessage) Delay() int64                   { return 0 }
func (*fakeMessage) AutoAck() bool                  { return false }
func (m *fakeMessage) UpdatePriority(p int64)       { m.priority = p }
func (m *fakeMessage) Headers() map[string][]string { return m.headers }
func (*fakeMessage) Offset() int64                  { return 0 }
func (*fakeMessage) Partition() int32               { return 0 }
func (*fakeMessage) Topic() string                  { return "" }
func (*fakeMessage) Metadata() string               { return "" }

func newTraceTestDriver(tp trace.TracerProvider) (*Driver, *fakeJetStream, *fakeQueue) {
	js := &fakeJetStream{}
	q := &fakeQueue{items: make(chan jobs.Job, 4)}
	drv := &Driver{
		log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		queue:     q,
		tracer:    tp,
		prop:      propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{}),
		stopCh:    make(chan struct{}),
		jetstream: js,
		msgCh:     make(chan jetstream.Msg, 4),
		priority:  10,
		subject:   "stand.mail.login",
		streamID:  "stand-mail",
	}

	var pipe jobs.Pipeline = &testPipeline{name: "mail", priority: 10}
	drv.pipeline.Store(&pipe)

	return drv, js, q
}

func consumeSingleMessage(t *testing.T, drv *Driver, q *fakeQueue, msg jetstream.Msg) jobs.Job {
	t.Helper()

	drv.listenerStart()

	var item jobs.Job
	drv.msgCh <- msg

	select {
	case item = <-q.items:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for listener item")
	}

	// Unbuffered stopCh blocks until the listener finishes span.End() and exits.
	drv.stopCh <- struct{}{}

	return item
}

func TestTracePropagationPushAndConsumeActiveOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	tests := []struct {
		name             string
		inputHeaders     map[string][]string
		extraWantHeaders map[string][]string
		hasParentTrace   bool
	}{
		{
			name: "lowercase traceparent, tracestate, and baggage",
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
				"x-custom":    {"keep"},
			},
			extraWantHeaders: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
				"x-custom":   {"keep"},
			},
			hasParentTrace: true,
		},
		{
			name: "canonical Traceparent",
			inputHeaders: map[string][]string{
				"Traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
			},
			hasParentTrace: true,
		},
		{
			name:         "nil headers on Push",
			inputHeaders: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, js, q := newTraceTestDriver(tp)

			parentCtx := t.Context()
			if tc.hasParentTrace {
				parentCtx = drv.prop.Extract(parentCtx, headerCarrier(tc.inputHeaders))
			}

			pushCtx, sp := tp.Tracer("jobs").Start(parentCtx, "push")
			sp.End()

			msgJob := &fakeMessage{
				id:       "job-1",
				name:     "mail.login",
				pipeline: "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(pushCtx, msgJob))
			require.Len(t, js.published, 1)

			wireMsg := js.published[0]

			spansAfterPush := exp.GetSpans()
			var pushSpan, natsPushSpan tracetest.SpanStub
			for _, s := range spansAfterPush {
				switch s.Name {
				case "push":
					pushSpan = s
				case "nats_push":
					natsPushSpan = s
				}
			}
			require.Equal(t, "nats_push", natsPushSpan.Name)
			require.Equal(t, pushSpan.SpanContext.TraceID(), natsPushSpan.SpanContext.TraceID())
			require.Equal(t, pushSpan.SpanContext.SpanID(), natsPushSpan.Parent.SpanID())
			if tc.hasParentTrace {
				require.Equal(t, incomingTraceID, natsPushSpan.SpanContext.TraceID().String())
			}

			expectedWire := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", natsPushSpan.SpanContext.TraceID().String(), natsPushSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", natsPushSpan.SpanContext.TraceID().String(), natsPushSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedWire, tc.extraWantHeaders)
			require.Equal(t, expectedWire, map[string][]string(wireMsg.Header))

			item := consumeSingleMessage(t, drv, q, &fakeJSMsg{
				data:    wireMsg.Data,
				headers: maps.Clone(wireMsg.Header),
				subject: "stand.mail.login",
				seq:     1,
			})

			var natsListenerSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				if s.Name == "nats_listener" {
					natsListenerSpan = s
				}
			}
			require.Equal(t, "nats_listener", natsListenerSpan.Name)
			require.Equal(t, natsPushSpan.SpanContext.TraceID(), natsListenerSpan.SpanContext.TraceID())
			require.Equal(t, natsPushSpan.SpanContext.SpanID(), natsListenerSpan.Parent.SpanID())

			expectedConsumed := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", natsListenerSpan.SpanContext.TraceID().String(), natsListenerSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", natsListenerSpan.SpanContext.TraceID().String(), natsListenerSpan.SpanContext.SpanID().String()),
				},
				subjectHeaderKey: {"stand.mail.login"},
			}
			maps.Copy(expectedConsumed, tc.extraWantHeaders)
			require.Equal(t, expectedConsumed, item.Headers())

			ctxJSON, err := item.Context()
			require.NoError(t, err)

			var parsed struct {
				Headers map[string][]string `json:"headers"`
			}
			require.NoError(t, json.Unmarshal(ctxJSON, &parsed))
			require.Equal(t, expectedConsumed, parsed.Headers)
		})
	}
}

func TestTracePropagationDirectMessageActiveOTEL(t *testing.T) {
	const (
		traceID             = "120f8a404939b97f421a85987290fcd2"
		staleProducerSpanID = "54c68ba15d8bc32d"
		externalSpanID      = "ad7acdb5412c20d6"
	)

	tests := []struct {
		name             string
		headers          nats.Header
		wantParentSpanID string
		extraWant        map[string][]string
	}{
		{
			name: "external lowercase traceparent with tracestate and baggage",
			headers: nats.Header{
				"traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
			},
			wantParentSpanID: externalSpanID,
			extraWant: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
			},
		},
		{
			name: "rolling upgrade message with stale lowercase and newer canonical Traceparent",
			headers: nats.Header{
				"traceparent": {"00-" + traceID + "-" + staleProducerSpanID + "-01"},
				"Traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
			},
			wantParentSpanID: externalSpanID,
		},
		{
			name:    "nil message headers start root span without panicking",
			headers: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, _, q := newTraceTestDriver(tp)

			payload, err := json.Marshal(&Item{
				Job:     "mail.login",
				Ident:   "job-1",
				Payload: []byte(`{"ok":true}`),
				Options: &Options{Priority: 1, Pipeline: "mail"},
			})
			require.NoError(t, err)

			item := consumeSingleMessage(t, drv, q, &fakeJSMsg{
				data:    payload,
				headers: maps.Clone(tc.headers),
				subject: "stand.mail.login",
				seq:     1,
			})

			spans := exp.GetSpans()
			require.Len(t, spans, 1)
			sp := spans[0]
			require.Equal(t, "nats_listener", sp.Name)

			if tc.wantParentSpanID != "" {
				require.Equal(t, traceID, sp.SpanContext.TraceID().String())
				require.Equal(t, tc.wantParentSpanID, sp.Parent.SpanID().String())
			} else {
				require.False(t, sp.Parent.IsValid())
			}

			expected := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
				subjectHeaderKey: {"stand.mail.login"},
			}
			maps.Copy(expected, tc.extraWant)
			require.Equal(t, expected, item.Headers())
		})
	}
}

func TestTracePropagationNonRecordingOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	neverTP := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
	t.Cleanup(func() { _ = neverTP.Shutdown(context.Background()) })

	tests := []struct {
		name              string
		tracer            trace.TracerProvider
		inputHeaders      map[string][]string
		hasParentTrace    bool
		wantWireHeaders   nats.Header
		wantConsumedExtra map[string][]string
	}{
		{
			name:   "noop tracer preserves lowercase traceparent without adding canonical or jaeger headers",
			tracer: noop.NewTracerProvider(),
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantWireHeaders: nats.Header{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			wantConsumedExtra: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:            "noop tracer adds no trace headers to empty headers",
			tracer:          noop.NewTracerProvider(),
			inputHeaders:    nil,
			wantWireHeaders: nil,
		},
		{
			name:   "never-sampled SDK tracer preserves lowercase traceparent without injecting unrecorded span",
			tracer: neverTP,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantWireHeaders: nats.Header{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			wantConsumedExtra: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			drv, js, q := newTraceTestDriver(tc.tracer)

			parentCtx := t.Context()
			if tc.hasParentTrace {
				parentCtx = drv.prop.Extract(parentCtx, headerCarrier(tc.inputHeaders))
			}

			msgJob := &fakeMessage{
				id:       "job-1",
				name:     "mail.login",
				pipeline: "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(parentCtx, msgJob))
			require.Len(t, js.published, 1)

			wireMsg := js.published[0]
			require.Equal(t, tc.wantWireHeaders, wireMsg.Header)

			item := consumeSingleMessage(t, drv, q, &fakeJSMsg{
				data:    wireMsg.Data,
				headers: maps.Clone(wireMsg.Header),
				subject: "stand.mail.login",
				seq:     1,
			})

			expectedConsumed := map[string][]string{
				subjectHeaderKey: {"stand.mail.login"},
			}
			maps.Copy(expectedConsumed, tc.wantConsumedExtra)
			require.Equal(t, expectedConsumed, item.Headers())
		})
	}
}
