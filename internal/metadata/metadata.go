// Package metadata holds what identifies the receiver to a collector.
package metadata

import "go.opentelemetry.io/collector/component"

// Type is the receiver's name in a collector configuration.
var Type = component.MustNewType("streamiofile") //nolint:gochecknoglobals // Built once, as mdatagen does.

// LogsStability is the stability of the receiver's logs support.
const LogsStability = component.StabilityLevelDevelopment
