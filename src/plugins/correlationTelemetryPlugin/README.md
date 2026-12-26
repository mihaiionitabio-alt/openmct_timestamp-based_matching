# Correlation Telemetry

The plugin joins X and Y readings whose parsed timestamps are exactly equal in the selected time domain. It keeps repeated readings, even when the values are identical. A timestamp with **m** X readings and **n** Y readings produces **m Ã— n** matches.

| Timestamp | X readings | Y readings | Pairs (X, Y) |
| --- | --- | --- | --- |
| 0 | 1, 2 | 3, 4 | (1, 3), (2, 3), (1, 4), (2, 4) |
| 1 | 5 | 6 | (5, 6) |
| 2 | 7 | â€” | none |

- Historical requests follow Y source order. Within each Y reading, matches follow X source order.
- Live subscriptions emit a pair when its second reading arrives. The plugin processes individual readings and batches. It retains the latest 1,024 valid readings per source in arrival order to bound memory. A reading arriving after its counterpart has been evicted requires a historical request to recover that match.
- Subscriptions follow the selected time context unless a domain is explicitly supplied. Changing clocks clears retained readings. The output timestamp is stored under the domain key even when the input fields have different names.
- Zero is a valid timestamp and measurement. Absent or blank measurements, missing or non-numeric time fields and non-finite parsed times are skipped. The configured time formatter may interpret a nonempty string, including a formatted date.
- Integer timestamps outside JavaScript's safe integer range cause an error. Use a time domain that preserves the required precision. Fractional times still depend on the formatter and numeric precision.
- A historical request fails before materializing output if duplicate X values would add more than 1,000,000 rows beyond one row per matched Y reading. Request a narrower interval or supply a finer time domain. This guard measures the additional output, regardless of the input sample count.

Equal timestamps alone cannot establish that two readings came from the same physical event. For one-to-one pairing, use an additional identifier upstream. The provider emits repeated pairs even if the values are identical. Downstream collections can deduplicate identical rows, and plots can aggregate points.

The regression cases in [pluginSpec.js](./pluginSpec.js) run with the project's Jasmine and Karma test suite via `npm test`.
