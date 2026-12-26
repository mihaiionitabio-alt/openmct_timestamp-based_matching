import { createOpenMct, resetApplicationState } from 'utils/testing';

import CorrelationTelemetryPlugin from './plugin.js';

describe('Correlation telemetry', () => {
  let openmct;
  let correlation;
  let samples;
  let publish;
  let unsubscribe;
  let ready;
  let received;

  beforeEach(() => {
    openmct = createOpenMct();
    openmct.install(CorrelationTelemetryPlugin());
    const left = { identifier: { key: 'left', namespace: 'test' }, type: 'sensor' };
    const right = { identifier: { key: 'right', namespace: 'test' }, type: 'sensor' };
    correlation = {
      identifier: { key: 'pair', namespace: 'test' },
      type: 'telemetry.correlator',
      xSource: [left],
      ySource: [right]
    };
    samples = { left: [], right: [] };
    received = [];
    publish = {};
    spyOn(openmct.objects, 'get').and.callFake((key) =>
      Promise.resolve(key === 'test:left' ? left : right)
    );

    function isSensor(object) {
      return object.type === 'sensor';
    }

    ready = new Promise((resolve) => {
      openmct.telemetry.addProvider({
        supportsMetadata: isSensor,
        getMetadata(object) {
          const key = object.identifier.key;
          return {
            values: [
              { key: 'utc', source: 'utc', hints: { domain: 1 } },
              { key, source: key, hints: { range: 1 } }
            ]
          };
        },
        supportsRequest: isSensor,
        request: (object) => Promise.resolve(samples[object.identifier.key]),
        supportsSubscribe: isSensor,
        supportsBatching: isSensor,
        subscribe(object, callback) {
          const key = object.identifier.key;
          publish[key] = callback;
          if (publish.left && publish.right) {
            resolve();
          }

          return () => {
            delete publish[key];
          };
        }
      });
    });
  });

  afterEach(() => {
    unsubscribe?.();
    unsubscribe = undefined;

    return resetApplicationState(openmct);
  });

  function request() {
    return openmct.telemetry.request(correlation, { domain: 'utc', start: 0, end: 10000 });
  }

  function subscribe() {
    unsubscribe = openmct.telemetry.subscribe(correlation, (datum) => received.push(datum));

    return ready;
  }

  it('uses the correct range metadata for each source and keeps all equal-time pairs', async () => {
    samples.left = [
      { utc: 0, left: 0 },
      { utc: 1, left: 5 },
      { utc: 0, left: 2 }
    ];
    samples.right = [
      { utc: 0, right: 3 },
      { utc: 1, right: 6 },
      { utc: 0, right: 4 }
    ];

    expect(await request()).toEqual([
      { utc: 0, x: 0, y: 3 },
      { utc: 0, x: 2, y: 3 },
      { utc: 1, x: 5, y: 6 },
      { utc: 0, x: 0, y: 4 },
      { utc: 0, x: 2, y: 4 }
    ]);
  });

  it('preserves identical readings as distinct observations', async () => {
    samples.left = [
      { utc: 5, left: 1 },
      { utc: 5, left: 1 }
    ];
    samples.right = [{ utc: 5, right: 3 }];
    const pair = { utc: 5, x: 1, y: 3 };

    expect(await request()).toEqual([pair, pair]);
  });

  it('ignores unmatched and non-finite times', async () => {
    samples.left = [
      { utc: 1, left: 0 },
      { utc: NaN, left: 2 }
    ];
    samples.right = [
      { utc: 2, right: 3 },
      { utc: NaN, right: 4 }
    ];

    expect(await request()).toEqual([]);
  });

  it('does not match missing timestamps to epoch zero', async () => {
    samples.left = [
      { utc: null, left: 1 },
      { utc: 0, left: 2 }
    ];
    samples.right = [
      { utc: 0, right: 3 },
      { utc: '', right: 4 }
    ];

    expect(await request()).toEqual([{ utc: 0, x: 2, y: 3 }]);
    await subscribe();
    publish.left(samples.left);
    publish.right(samples.right);
    expect(received).toEqual([{ utc: 0, x: 2, y: 3 }]);
  });

  it('matches batched live readings in either arrival order without replaying old pairs', async () => {
    await subscribe();
    publish.right([
      { utc: 0, right: 3 },
      { utc: 1, right: 6 }
    ]);
    publish.left([
      { utc: 0, left: 1 },
      { utc: 0, left: 2 }
    ]);
    publish.left({ utc: 1, left: 5 });
    publish.right({ utc: 0, right: 4 });

    expect(received).toEqual([
      { utc: 0, x: 1, y: 3 },
      { utc: 0, x: 2, y: 3 },
      { utc: 1, x: 5, y: 6 },
      { utc: 0, x: 1, y: 4 },
      { utc: 0, x: 2, y: 4 }
    ]);
  });

  it('evicts only the oldest live observation when the window fills', async () => {
    await subscribe();
    publish.left({ utc: 0, left: 1 });
    publish.left(Array.from({ length: 1024 }, (_, utc) => ({ utc, left: 2 })));
    publish.right({ utc: 0, right: 4 });

    expect(received).toEqual([{ utc: 0, x: 2, y: 4 }]);
  });

  it('stops both streams on unsubscribe', async () => {
    await subscribe();
    unsubscribe();
    unsubscribe = undefined;
    expect(publish).toEqual({});
  });
});
