//go:build !race

package router

// raceDetectorOn reports whether the test binary is built with the race
// detector. Race instrumentation multiplies the cost of every mutex operation,
// so timing-based tests must widen their thresholds under -race.
const raceDetectorOn = false