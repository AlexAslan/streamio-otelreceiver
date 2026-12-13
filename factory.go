// Package streamiofilereceiver is an OpenTelemetry Collector receiver that reads files in bulk
// (NDJSON, CSV, TSV, Parquet or Arrow, optionally compressed) and turns each row into a log record.
package streamiofilereceiver

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"

	"github.com/AlexAslan/streamio-otelreceiver/internal/metadata"
)

var errWrongConfig = errors.New("streamiofile: unexpected config type")

// NewFactory returns the receiver's factory, to be listed in a collector build.
//
//nolint:ireturn // The collector API returns its factory as an interface.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		func() component.Config { return createDefaultConfig() },
		receiver.WithLogs(createLogs, metadata.LogsStability),
	)
}

//nolint:ireturn // The collector API wants the receiver as an interface.
func createLogs(
	_ context.Context, settings receiver.Settings, cfg component.Config, next consumer.Logs,
) (receiver.Logs, error) {
	c, ok := cfg.(*Config)
	if !ok {
		return nil, fmt.Errorf("%w: %T", errWrongConfig, cfg)
	}
	return newReceiver(c, settings, next), nil
}
