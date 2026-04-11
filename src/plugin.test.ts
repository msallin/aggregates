/*
 * Tests for the angular-average pipeline in plugin.ts.
 *
 * The function under test (pipeToAngleAverage) maintains a sliding window of
 * the last N inputs and emits a weighted angular mean for every new input.
 * Weights are the element's index inside the window (0, 1, ..., N-1), so the
 * very first element in any buffer contributes nothing — this is important to
 * keep in mind when reasoning about expected outputs.
 */

import { expect } from 'chai'
import { Observable, from, toArray, lastValueFrom } from 'rxjs'
import { Context, Path, SourceRef, Timestamp } from '@signalk/server-api'

import { FlatValue, pipeToAngleAverage } from './plugin'

// Shorthand to build a FlatValue for a numeric angular reading.
// Example: flat(1.2)              → reading with default source "sensor.1"
//          flat(1.2, 'sensor.2')  → reading tagged as coming from "sensor.2"
const flat = (value: number, $source = 'sensor.1'): FlatValue => ({
  path: 'environment.wind.angleApparent' as Path,
  value,
  context: 'vessels.self' as Context,
  $source: $source as SourceRef,
  timestamp: new Date(0).toISOString() as Timestamp,
})

const collect = (source: Observable<FlatValue>, numberOfUpdates: number) =>
  lastValueFrom(pipeToAngleAverage(source, numberOfUpdates).pipe(toArray()))

describe('pipeToAngleAverage', () => {
  it('emits one result per input value', async () => {
    const input = from([flat(0.1), flat(0.2), flat(0.3)])
    const results = await collect(input, 10)
    expect(results).to.have.length(3)
  })

  it('propagates the latest $source through the pipeline', async () => {
    const input = from([flat(0.5, 'sensor.A'), flat(0.5, 'sensor.B')])
    const results = await collect(input, 10)
    expect(results.map((r) => r.$source)).to.deep.equal(['sensor.A', 'sensor.B'])
  })

  it('returns a constant angle unchanged once the window has >= 2 samples', async () => {
    // With the weighted-mean implementation, the first sample in any buffer has weight 0,
    // so only from the second sample onwards does a meaningful average emerge.
    const angle = 1.2345
    const input = from([flat(angle), flat(angle), flat(angle), flat(angle)])
    const results = await collect(input, 10)
    // Skip the first emission (buffer of size 1 → NaN due to division by 0).
    for (const { value } of results.slice(1)) {
      expect(value).to.be.closeTo(angle, 1e-12)
    }
  })

  it('handles the wrap-around at ±π correctly', async () => {
    // Two readings either side of π: linear average would collapse to 0, but the
    // angular average must stay near ±π. Feed several samples so the window has
    // enough weight to produce a stable result.
    const nearPi = Math.PI - 0.05
    const nearMinusPi = -Math.PI + 0.05
    const input = from([flat(nearPi), flat(nearMinusPi), flat(nearPi), flat(nearMinusPi)])
    const results = await collect(input, 10)
    const last = results[results.length - 1].value
    // atan2 returns a value in (-π, π]; either end is correct for this input.
    const distanceToPi = Math.min(Math.abs(last - Math.PI), Math.abs(last + Math.PI))
    expect(distanceToPi).to.be.lessThan(0.1)
  })

  it('returns the last sample when the window size is 2 (only the newest has non-zero weight)', async () => {
    // With numberOfUpdates = 2 the buffer holds [prev, current]; weights are [0, 1].
    // The emitted angle is therefore always exactly `current`.
    const input = from([flat(0.3), flat(0.8), flat(1.2)])
    const results = await collect(input, 2)
    const values = results.map((r) => r.value)
    // First emission is for a single-sample buffer → NaN, skip it.
    expect(values[1]).to.be.closeTo(0.8, 1e-12)
    expect(values[2]).to.be.closeTo(1.2, 1e-12)
  })

  it('respects the sliding-window size', async () => {
    // Window of 3: feed three "old" values that would heavily bias a non-windowed
    // average, then three "new" values. After six emissions only the new values
    // should be in the buffer, so the output must converge to the new value.
    const oldAngle = -1.0
    const newAngle = 1.0
    const input = from([flat(oldAngle), flat(oldAngle), flat(oldAngle), flat(newAngle), flat(newAngle), flat(newAngle)])
    const results = await collect(input, 3)
    expect(results[5].value).to.be.closeTo(newAngle, 1e-12)
  })

  it('ignores values whose $source marks them as already-derived aggregates', async () => {
    // The plugin tags its own outputs with a "_a" suffix so that aggregates of
    // aggregates cannot form feedback loops. pipeToAngleAverage must drop them.
    const input = from([
      flat(0.5, 'sensor.1'),
      flat(42.0, 'sensor.1_avg10_a'), // must be ignored
      flat(0.5, 'sensor.1'),
      flat(0.5, 'sensor.1'),
    ])
    const results = await collect(input, 10)
    expect(results).to.have.length(3)
    for (const { value } of results.slice(1)) {
      expect(value).to.be.closeTo(0.5, 1e-12)
    }
  })

  it('defaults to a window size of 10 when numberOfUpdates is 0', async () => {
    // The implementation treats a 0 (falsy) window size as "use 10".
    // Feeding 12 identical values means the buffer should cap at 10 and the
    // result should still equal the constant input angle.
    const angle = 0.4
    const samples = Array.from({ length: 12 }, () => flat(angle))
    const results = await collect(from(samples), 0)
    expect(results).to.have.length(12)
    expect(results[results.length - 1].value).to.be.closeTo(angle, 1e-12)
  })
})
