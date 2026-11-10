package telemetry_test

import (
	"context"
	"slices"
	"testing"

	"go.opentelemetry.io/otel"

	"github.com/tarang802/llm-gateway/internal/telemetry"
)

func TestSetupDisabled(t *testing.T) {
	before := otel.GetTracerProvider()
	shutdown, err := telemetry.Setup(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if otel.GetTracerProvider() != before {
		t.Fatal("Setup with no endpoint replaced the global tracer provider")
	}
}

func TestSetupEnabled(t *testing.T) {
	prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})
	// Nothing listens here; exporting is lazy and shutdown with nothing
	// buffered does not dial.
	shutdown, err := telemetry.Setup(context.Background(), "http://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	if otel.GetTracerProvider() == prevTP {
		t.Fatal("global tracer provider not set")
	}
	fields := otel.GetTextMapPropagator().Fields()
	if !slices.Contains(fields, "traceparent") {
		t.Fatalf("propagator fields %v, want traceparent", fields)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func TestSetupBadEndpoint(t *testing.T) {
	if _, err := telemetry.Setup(context.Background(), "://nope"); err == nil {
		t.Fatal("want an error for an unparsable endpoint")
	}
}
