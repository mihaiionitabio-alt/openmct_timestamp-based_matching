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
  let provider;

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
      provider = {
        supportsMetadata: isSensor,
        getMetadata(object) {
          const key = object.identifier.key;
          return {
            values: [
              { key: 'utc', source: 'utc', hints: { domain: 1 } },
              { key: 'mission', source: 'met', hints: { domain: 2 } },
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
      };
      openmct.telemetry.addProvider(provider);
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

  function subscribe(options) {
    unsubscribe = openmct.telemetry.subscribe(
      correlation,
      (datum) => received.push(datum),
      options
    );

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
      { utc: '   ', left: 10 },
      { utc: false, left: 11 },
      { utc: 0, left: null },
      { utc: 0, left: '   ' },
      { utc: [], left: 12 },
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

  it('uses the requested clock and exposes readable timestamps when field names differ', async () => {
    openmct.time.addTimeSystem({ key: 'mission', source: 'met', name: 'Mission' });
    samples.left = [{ utc: 20, met: 2, left: 1 }];
    samples.right = [
      { utc: 21, met: 2, right: 5 },
      { utc: 20, met: 3, right: 8 }
    ];
    const options = { domain: 'mission', start: 0, end: 100 };
    const rows = await openmct.telemetry.request(correlation, options);
    expect(rows).toEqual([{ mission: 2, x: 1, y: 5 }]);
    const field = openmct.telemetry.getMetadata(correlation).value('mission');
    expect(openmct.telemetry.getValueFormatter(field).parse(rows[0])).toBe(2);

    await subscribe({ domain: 'mission' });
    publish.left(samples.left);
    publish.right(samples.right);
    expect(received).toEqual(rows);
  });

  it('clears retained readings when a local clock changes', async () => {
    const local = createOpenMct();
    try {
      local.time.addTimeSystem({ key: 'mission', name: 'Mission' });
      await subscribe({ timeContext: local.time });
      publish.left({ utc: 2, met: 8, left: 1 });
      local.time.setTimeSystem('mission', { start: 0, end: 100 });
      publish.right({ utc: 2, met: 2, right: 5 });
      expect(received).toEqual([]);
      publish.left({ utc: 20, met: 2, left: 9 });
      expect(received).toEqual([{ mission: 2, x: 9, y: 5 }]);
    } finally {
      unsubscribe();
      unsubscribe = undefined;
      await resetApplicationState(local);
    }
  });

  it('keeps partial source rows out of the correlation collection', async () => {
    const partial = jasmine.createSpy('partial');
    spyOn(provider, 'request').and.callFake((object, options) => {
      options.onPartialResponse?.([{ utc: 1, left: 8 }]);

      return Promise.resolve([]);
    });
    const data = await openmct.telemetry.request(correlation, {
      domain: 'utc',
      onPartialResponse: partial
    });
    expect(data).toEqual([]);
    expect(partial).not.toHaveBeenCalled();
  });

  it('reports an unreadable time domain without starting either stream', async () => {
    const failed = new Promise((resolve) =>
      spyOn(openmct.notifications, 'error').and.callFake(resolve)
    );
    subscribe({ domain: 'missing' });
    expect(await failed).toContain('missing');
    expect(publish).toEqual({});
  });

  it('reports a rejected source lookup without leaving a subscription', async () => {
    const failed = new Promise((resolve) =>
      spyOn(openmct.notifications, 'error').and.callFake(resolve)
    );
    openmct.objects.get.and.rejectWith(new Error('source unavailable'));
    subscribe();
    expect(await failed).toContain('source unavailable');
    expect(publish).toEqual({});
  });

  it('cleans up the first stream when opening the second one fails', async () => {
    const failed = new Promise((resolve) =>
      spyOn(openmct.notifications, 'error').and.callFake(resolve)
    );
    const connect = provider.subscribe;
    spyOn(provider, 'subscribe').and.callFake((object, send) => {
      if (object.identifier.key === 'right') {
        throw new Error('right offline');
      }

      return connect(object, send);
    });
    subscribe();
    expect(await failed).toContain('right offline');
    expect(publish).toEqual({});
  });

  it('ignores a lookup failure after cancellation', async () => {
    const error = spyOn(openmct.notifications, 'error');
    openmct.objects.get.and.rejectWith(new Error('late failure'));
    subscribe();
    unsubscribe();
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(error).not.toHaveBeenCalled();
    expect(publish).toEqual({});
  });

  it('rejects unsafe integer times instead of rounding distinct timestamps together', async () => {
    samples.left = [{ utc: '9007199254740992', left: 1 }];
    samples.right = [{ utc: '9007199254740993', right: 2 }];
    const correlator = openmct.telemetry.findRequestProvider(correlation);
    await expectAsync(correlator.request(correlation, { domain: 'utc' })).toBeRejectedWithError(
      RangeError
    );
  });

  it('reports excessive historical expansion before materializing output', async () => {
    samples.left = Array(1002).fill({ utc: 5, left: 1 });
    samples.right = Array(1000).fill({ utc: 5, right: 2 });
    const correlator = openmct.telemetry.findRequestProvider(correlation);
    await expectAsync(correlator.request(correlation, { domain: 'utc' })).toBeRejectedWithError(
      RangeError
    );
  });

  it('keeps distinct historical and live pairs in the table collection alongside both sources', async () => {
    samples.left = [
      { utc: 0, left: 1 },
      { utc: 0, left: 2 }
    ];
    samples.right = [
      { utc: 0, right: 3 },
      { utc: 0, right: 4 }
    ];
    const objects = [correlation.xSource[0], correlation.ySource[0], correlation];
    const collections = objects.map((object) => openmct.telemetry.requestCollection(object));
    const [left, right, joined] = collections;
    try {
      const loaded = collections.map(
        (collection) =>
          new Promise((resolve) => {
            collection.once('add', resolve);
            collection.load();
          })
      );
      await Promise.all(loaded);
      expect(joined.getAll().length).toBe(4);
      publish.left([
        { utc: 1, left: 5 },
        { utc: 1, left: 6 }
      ]);
      publish.right({ utc: 1, right: 7 });

      const expected = right.getAll().flatMap((y) =>
        left
          .getAll()
          .filter((x) => x.utc === y.utc)
          .map((x) => ({ utc: y.utc, x: x.left, y: y.right }))
      );
      expect(expected.length).toBe(6);
      expect(joined.getAll()).toEqual(expected);
    } finally {
      collections.forEach((collection) => collection.destroy());
    }
    expect(publish).toEqual({});
  });

  it('handles synchronous source replay and cancellation from inside the first pair', async () => {
    const connect = provider.subscribe;
    spyOn(provider, 'subscribe').and.callFake((object, send) => {
      const stop = connect(object, send);
      send(samples[object.identifier.key]);

      return stop;
    });
    samples.left = [
      { utc: 0, left: 1 },
      { utc: 0, left: 2 }
    ];
    samples.right = [{ utc: 0, right: 3 }];
    unsubscribe = openmct.telemetry.subscribe(correlation, (datum) => {
      received.push(datum);
      unsubscribe();
    });
    await ready;
    expect(received).toEqual([{ utc: 0, x: 1, y: 3 }]);
    expect(publish).toEqual({});
  });

  it('stops both streams on unsubscribe', async () => {
    await subscribe();
    unsubscribe();
    unsubscribe = undefined;
    expect(publish).toEqual({});
  });
});
