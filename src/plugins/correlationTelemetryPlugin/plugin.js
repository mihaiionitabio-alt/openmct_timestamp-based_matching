const CORRELATOR_TYPE = 'telemetry.correlator';
const LIVE_HISTORY_SIZE = 1024;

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
    async function resolveSource(source, domain) {
      const key = openmct.objects.makeKeyString(source[0].identifier);
      const object = await openmct.objects.get(key);
      const metadata = openmct.telemetry.getMetadata(object);
      const timeMetadata = metadata.value(domain);
      const time = openmct.telemetry.getValueFormatter(timeMetadata);
      const range = openmct.telemetry.getValueFormatter(metadata.valuesForHints(['range'])[0]);

      function parseTime(datum) {
        // Numeric formatters can otherwise turn a missing timestamp into epoch zero.
        const rawTime = datum[timeMetadata.source];
        if (rawTime === null || rawTime === undefined || rawTime === '') {
          return NaN;
        }

        return time.parse(datum);
      }

      return { object, parseTime, range };
    }

    async function requestSource(source, options) {
      const resolved = await resolveSource(source, options.domain);
      const data = await openmct.telemetry.request(resolved.object, { ...options });

      return { ...resolved, data };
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
            source: timeSystem.source,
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
        const xByTime = new Map();
        for (const datum of x.data) {
          const timestamp = x.parseTime(datum);
          if (Number.isFinite(timestamp)) {
            indexReading(xByTime, timestamp, x.range.parse(datum));
          }
        }

        // Preserve Y order, then source order within each matching X bucket.
        const results = [];
        for (const datum of y.data) {
          const timestamp = y.parseTime(datum);
          const matches = xByTime.get(timestamp);
          if (matches) {
            const yValue = y.range.parse(datum);
            for (const xValue of matches) {
              results.push({ x: xValue, y: yValue, [options.domain]: timestamp });
            }
          }
        }

        return results;
      },
      supportsSubscribe: function (domainObject) {
        return domainObject.type === CORRELATOR_TYPE;
      },
      subscribe(domainObject, callback) {
        const domain = openmct.time.getTimeSystem().key;
        const indexes = { x: createLiveIndex(), y: createLiveIndex() };
        const unsubscribes = [];
        let done = false;

        async function subscribeSource(source, axis, otherAxis) {
          const { object, parseTime, range } = await resolveSource(source, domain);
          if (done) {
            return;
          }

          function onBatch(batch) {
            for (const datum of batch) {
              const timestamp = parseTime(datum);
              if (!Number.isFinite(timestamp)) {
                continue;
              }

              const value = range.parse(datum);
              indexes[axis].add(timestamp, value);
              // Emit once when the second member of each pair arrives.
              const matches = indexes[otherAxis].values.get(timestamp) || [];
              for (const match of matches) {
                if (done) {
                  return;
                }
                callback({ [axis]: value, [otherAxis]: match, [domain]: timestamp });
              }
            }
          }

          const unsubscribe = openmct.telemetry.subscribe(object, onBatch, {
            strategy: openmct.telemetry.SUBSCRIBE_STRATEGY.BATCH
          });
          unsubscribes.push(unsubscribe);
        }

        subscribeSource(domainObject.xSource, 'x', 'y');
        subscribeSource(domainObject.ySource, 'y', 'x');

        return function unsubscribe() {
          done = true;
          unsubscribes.forEach((stop) => stop());
        };
      }
    });
  };
}
