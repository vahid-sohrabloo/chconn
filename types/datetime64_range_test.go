package types

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDateTime64Range(t *testing.T) {
	t.Parallel()
	days := []string{
		"1900-01-02", "1969-12-31", "1970-01-01", "1970-01-02", "2024-02-29", "2262-04-10", "2262-04-12", "2299-12-31",
	}
	for precision := range 10 {
		for _, day := range days {
			in, err := time.Parse(time.DateOnly, day)
			assert.NoError(t, err)
			in = in.Add(23*time.Hour + 123456789).Truncate(time.Duration(precisionFactor[precision]))
			got := TimeToDateTime64(in, precision)
			if precision == 9 && in.Year() >= 2262 && day != "2262-04-10" {
				assert.Equal(t, DateTime64(1<<63-1), got)
				continue
			}
			assert.True(t, in.Equal(got.ToTime(time.UTC, precision)), "%v at %d is %v", in, precision, got.ToTime(time.UTC, precision))
		}
		before := TimeToDateTime64(time.Date(1600, 1, 1, 0, 0, 0, 0, time.UTC), precision)
		assert.Equal(t, "1900-01-01 00:00:00", before.ToTime(time.UTC, precision).Format(time.DateTime))
	}
	last := time.Unix(0, 1<<63-1).UTC()
	for _, in := range []time.Time{last.Truncate(time.Second), last.Add(-1), last} {
		assert.Equal(t, DateTime64(in.UnixNano()), TimeToDateTime64(in, 9))
	}
	assert.Equal(t, DateTime64(1<<63-1), TimeToDateTime64(last.Add(1), 9))
	for precision := range 10 {
		epoch := DateTime64(0).ToTime(time.UTC, precision)
		assert.Equal(t, time.Unix(0, 0).UTC(), epoch)
		assert.Equal(t, DateTime64(0), TimeToDateTime64(epoch, precision))
	}
	first := time.Date(1900, 1, 1, 0, 0, 0, 500e6, time.UTC)
	assert.True(t, first.Equal(TimeToDateTime64(first, 3).ToTime(time.UTC, 3)))
	assert.Equal(t, DateTime64(-1), TimeToDateTime64(time.Unix(-2, 999_999_999), 0))
	assert.Equal(t, DateTime64(-1001), TimeToDateTime64(time.Unix(-2, 998_100_000), 3))
}

func TestDateRange(t *testing.T) {
	t.Parallel()
	noon := func(day string) time.Time {
		d, err := time.Parse(time.DateOnly, day)
		assert.NoError(t, err)
		return d.Add(12 * time.Hour)
	}
	for in, want := range map[string]string{
		"1800-01-01": "1900-01-01", "1900-01-01": "1900-01-01", "1950-06-01": "1950-06-01", "1969-12-31": "1969-12-31",
		"1970-01-01": "1970-01-01", "2299-12-31": "2299-12-31", "2400-01-01": "2299-12-31",
	} {
		assert.Equal(t, want, TimeToDate32(noon(in)).ToTime(time.UTC, 0).Format(time.DateOnly), in)
	}
	for in, want := range map[string]string{"1950-06-01": "1970-01-01", "2149-06-06": "2149-06-06", "2290-01-01": "2149-06-06"} {
		assert.Equal(t, want, TimeToDate(noon(in)).ToTime(time.UTC, 0).Format(time.DateOnly), in)
	}
	assert.Equal(t, "2106-02-07 06:28:15", TimeToDateTime(noon("2290-01-01")).ToTime(time.UTC, 0).Format(time.DateTime))
}
