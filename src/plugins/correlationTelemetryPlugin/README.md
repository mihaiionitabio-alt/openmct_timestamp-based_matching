# Correlation Telemetry

The plugin joins X and Y readings whose parsed timestamps are exactly equal in the selected time domain. It keeps repeated readings, even when the values are identical. A timestamp with **m** X readings and **n** Y readings produces **m × n** matches.

| Timestamp | X readings | Y readings | Pairs (X, Y) |
| --- | --- | --- | --- |
| 0 | 1, 2 | 3, 4 | (1, 3), (2, 3), (1, 4), (2, 4) |
| 1 | 5 | 6 | (5, 6) |
| 2 | 7 | — | none |

- Historical requests follow Y source order. Within each Y reading, matches follow X source order.
- Live subscriptions emit a pair when its second reading arrives. The plugin processes individual readings and batches. It retains the latest 1,024 valid readings per source in arrival order to bound memory. A reading arriving after its counterpart has been evicted requires a historical request to recover that match.
- Zero is a valid timestamp. Missing, empty and non-finite timestamps do not match.

Equal timestamps alone cannot establish that two readings came from the same physical event. For one-to-one pairing, use an additional identifier upstream. Large groups with identical timestamps can produce many results. This behavior applies to the correlation provider. Individual views may apply their own plotting or aggregation rules.

The regression cases in [pluginSpec.js](./pluginSpec.js) run with the project's Jasmine and Karma test suite via `npm test`.
