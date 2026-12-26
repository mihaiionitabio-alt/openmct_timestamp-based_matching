const CORRELATOR_TYPE = 'telemetry.correlator';
const LIVE_HISTORY_SIZE = 1024;
const MAX_EXTRA_PAIRS = 1_000_000;

function isMissing(value) {
  return (
    value === null || value === undefined || (typeof value === 'string' && value.trim() === '')
  );
}

function correlate(x, y, domain) {
  const xByTime = new Map();
  for (const datum of x.data) {
    const reading = x.parse(datum);
    if (reading) {
      indexReading(xByTime, reading.timestamp, reading.value);
    }
  }

  // Check expansion before allocating the output. A single coarse timestamp
  // can otherwise turn two small responses into millions of objects.
  const groups = [];
  let extraPairs = 0;
  for (const datum of y.data) {
    const reading = y.parse(datum);
    const matches = reading && xByTime.get(reading.timestamp);
    if (matches) {
      extraPairs += matches.length - 1;
      if (extraPairs > MAX_EXTRA_PAIRS) {
        throw new RangeError('Too many equal-time pairs. Request a shorter time span.');
      }
      groups.push({ ...reading, matches });
    }
  }

  // Preserve Y order, then source order within each matching X bucket.
  const results = [];
  for (const { timestamp, value, matches } of groups) {
    for (const xValue of matches) {
      results.push({ x: xValue, y: value, [domain]: timestamp });
    }
  }

  return results;
}

function indexReading(index, timestamp, value) {
  if (!index.has(timestamp)) {
    index.set(timestamp, []);
  }
  index.get(timestamp).push(value);
}

// Retain recent samples from each stream, including matched ones. More readings
// with the same timestamp may arrive later, even after a different timestamp.
function createLiveIndex() {
  const values = new Map();
  const timestamps = [];

  function add(timestamp, value) {
    indexReading(values, timestamp, value);
    timestamps.push(timestamp);
    if (timestamps.length > LIVE_HISTORY_SIZE) {
      const oldest = timestamps.shift();
      const bucket = values.get(oldest);
      bucket.shift();
      if (bucket.length === 0) {
        values.delete(oldest);
      }
    }
  }

  return { values, add };
}

export default function CorrelationTelemetryPlugin() {
  // eslint-disable-next-line no-shadow
  return function install(openmct) {
    function resolveSource(source) {
      const key = openmct.objects.makeKeyString(source[0].identifier);

      return openmct.objects.get(key);
    }

    function createParser(object, domain) {
      const metadata = openmct.telemetry.getMetadata(object);
      const timeMetadata = metadata?.value(domain);
      const rangeMetadata = metadata?.valuesForHints(['range'])[0];
      if (!timeMetadata || !rangeMetadata) {
        throw new Error(`Correlation requires a ${domain} timestamp and range on both sources.`);
      }
      const time = openmct.telemetry.getValueFormatter(timeMetadata);
      const range = openmct.telemetry.getValueFormatter(rangeMetadata);

      return function parse(datum) {
        // A numeric formatter would coerce nulls, whitespace and false to zero.
        const rawTime = datum?.[timeMetadata.source];
        if (
          (typeof rawTime !== 'number' && typeof rawTime !== 'string') ||
          isMissing(rawTime) ||
          isMissing(datum[rangeMetadata.source])
        ) {
          return;
        }
        const timestamp = time.parse(datum);
        if (!Number.isFinite(timestamp)) {
          return;
        }
        if (Number.isInteger(timestamp) && !Number.isSafeInteger(timestamp)) {
          throw new RangeError('Correlation requires timestamps within safe integer precision.');
        }

        return { timestamp, value: range.parse(datum) };
      };
    }

    async function requestSource(source, options) {
      const object = await resolveSource(source);
      const parse = createParser(object, options.domain);
      // The collection callback must never receive uncorrelated source rows.
      const sourceOptions = { ...options };
      delete sourceOptions.onPartialResponse;
      const data = await openmct.telemetry.request(object, sourceOptions);

      return { parse, data };
    }

    openmct.types.addType(CORRELATOR_TYPE, {
      name: 'Correlation Telemetry',
      description: `Pairs every X reading with every Y reading at the same timestamp. Repeated timestamps can produce multiple pairs.`,
      cssClass: 'icon-object',
      creatable: true,
      initialize: function (obj) {
        obj.telemetry = {};
      },
      form: [
        {
          key: 'xSource',
          name: 'X Axis Source',
          control: 'locator',
          required: true,
          cssClass: 'grows'
        },
        {
          key: 'ySource',
          name: 'Y Axis Source',
          control: 'locator',
          required: true,
          cssClass: 'grows'
        }
      ]
    });

    openmct.telemetry.addProvider({
      supportsMetadata: function (domainObject) {
        return domainObject.type === CORRELATOR_TYPE;
      },
      getMetadata: function (domainObject) {
        let metadata = {};
        metadata.values = openmct.time.getAllTimeSystems().map(function (timeSystem, i) {
          return {
            name: timeSystem.name,
            key: timeSystem.key,
            source: timeSystem.key,
            format: timeSystem.timeFormat,
            hints: { domain: i }
          };
        });
        metadata.values.push({
          name: 'X',
          key: 'x',
          source: 'x',
          hints: { xSource: 1, range: 1 }
        });
        metadata.values.push({
          name: 'Y',
          key: 'y',
          source: 'y',
          hints: { ySource: 1, range: 2 }
        });
        return metadata;
      },
      supportsRequest: function (domainObject) {
        return domainObject.type === CORRELATOR_TYPE;
      },
      async request(domainObject, options) {
        const [x, y] = await Promise.all([
          requestSource(domainObject.xSource, options),
          requestSource(domainObject.ySource, options)
        ]);

        return correlate(x, y, options.domain);
      },
      supportsSubscribe: function (domainObject) {
        return domainObject.type === CORRELATOR_TYPE;
      },
      subscribe(domainObject, callback, options = {}) {
        const context = options.timeContext ?? openmct.time;
        const subscriptionOptions = { strategy: openmct.telemetry.SUBSCRIBE_STRATEGY.BATCH };
        const stops = [];
        let sources;
        let domain;
        let axes;
        let done = false;

        function unsubscribe() {
          if (done) {
            return;
          }
          done = true;
          for (const stop of stops) {
            try {
              stop();
            } catch (error) {
              openmct.notifications.error(`Error closing correlation source: ${error.message}`);
            }
          }
        }

        function fail(error) {
          if (!done) {
            unsubscribe();
            openmct.notifications.error(`Correlation stopped: ${error.message}`);
          }
        }

        function setDomain(key) {
          if (domain === key) {
            return;
          }
          domain = key;
          // Never pair readings retained from different clocks.
          axes = {
            x: { ...createLiveIndex(), parse: createParser(sources.x, domain) },
            y: { ...createLiveIndex(), parse: createParser(sources.y, domain) }
          };
        }

        function changeClock(system) {
          try {
            setDomain(system.key);
          } catch (error) {
            fail(error);
          }
        }

        function onBatch(axis, otherAxis, batch) {
          const current = axes;
          for (const datum of batch) {
            if (done || current !== axes) {
              return;
            }
            let reading;
            try {
              reading = current[axis].parse(datum);
            } catch (error) {
              fail(error);

              return;
            }
            if (!reading) {
              continue;
            }

            const { timestamp, value } = reading;
            current[axis].add(timestamp, value);
            // Emit once when the second member of each pair arrives.
            for (const match of current[otherAxis].values.get(timestamp) || []) {
              if (done || current !== axes) {
                return;
              }
              callback({ [axis]: value, [otherAxis]: match, [domain]: timestamp });
            }
          }
        }

        function connect(axis, otherAxis) {
          const stop = openmct.telemetry.subscribe(
            sources[axis],
            (batch) => onBatch(axis, otherAxis, batch),
            subscriptionOptions
          );
          // A synchronous replay can cancel the subscription before subscribe returns.
          if (done) {
            stop();
          } else {
            stops.push(stop);
          }
        }

        async function start() {
          const [x, y] = await Promise.all([
            resolveSource(domainObject.xSource),
            resolveSource(domainObject.ySource)
          ]);
          if (done) {
            return;
          }
          sources = { x, y };
          setDomain(options.domain ?? context.getTimeSystem().key);
          for (const source of [x, y]) {
            if (!openmct.telemetry.findSubscriptionProvider(source, subscriptionOptions)) {
              throw new Error('Both sources must support live telemetry.');
            }
          }
          if (options.domain === undefined || options.domain === null) {
            context.on('timeSystemChanged', changeClock);
            stops.push(() => context.off('timeSystemChanged', changeClock));
          }
          connect('x', 'y');
          if (!done) {
            connect('y', 'x');
          }
        }

        start().catch(fail);

        return unsubscribe;
      }
    });
  };
}
