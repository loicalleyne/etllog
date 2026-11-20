// Package etllog standardizes how ETL jobs log to a central location.
package etllog

import (
	"fmt"
	"regexp"
)

// jobNameRe: lowercase segments of [a-z0-9_-] separated by single dots, starting with a letter or digit.
var jobNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*(\.[a-z0-9][a-z0-9_-]*)*$`)

const maxJobNameLen = 128

// ValidateJobName reports whether name is a stable, query-friendly job name
// such as "sales.pg_to_bq.orders".
func ValidateJobName(name string) error {
	if len(name) > maxJobNameLen {
		return fmt.Errorf("etllog: job_name longer than %d bytes", maxJobNameLen)
	}
	if !jobNameRe.MatchString(name) {
		return fmt.Errorf("etllog: invalid job_name %q: want lowercase [a-z0-9_-] segments separated by dots, e.g. sales.pg_to_bq.orders", name)
	}
	return nil
}
