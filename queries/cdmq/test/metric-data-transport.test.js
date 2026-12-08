'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const cdm = require('../cdm');

const instance = {
  host: 'opensearch.example',
  ver: 'v10dev',
  indices: { v10dev: ['cdm-v10dev-metric_data@*'] },
  header: { Authorization: 'Basic dXNlcjpwYXNz' }
};

function response(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status: status,
    text: async () => JSON.stringify(body)
  };
}

async function withFetch(fakeFetch, fn) {
  const originalFetch = global.fetch;
  global.fetch = fakeFetch;
  try {
    return await fn();
  } finally {
    global.fetch = originalFetch;
  }
}

function parseNdjson(body) {
  const lines = body.trim().split('\n');
  const records = [];
  for (let index = 0; index < lines.length; index += 2) {
    records.push({ metadata: JSON.parse(lines[index]), query: JSON.parse(lines[index + 1]) });
  }
  return records;
}

test('msearch transport validates one response per child search and preserves authentication', async () => {
  const requests = [];
  await withFetch(
    async (url, options) => {
      requests.push({ url: url, options: options });
      return response(200, { responses: [{ hits: { total: { value: 0, relation: 'eq' }, hits: [] } }] });
    },
    async () => {
      const responses = await cdm.esJsonArrRequest(
        instance,
        'metric_data',
        '/_msearch',
        ['{}', '{"query":{"match_all":{}}}'],
        '@*'
      );
      assert.equal(responses.length, 1);
    }
  );

  assert.equal(requests.length, 1);
  assert.equal(requests[0].options.headers.Authorization, 'Basic dXNlcjpwYXNz');
  assert.equal(requests[0].options.headers['Content-Type'], 'application/json');
  assert.equal(new URL(requests[0].url).searchParams.get('max_concurrent_searches'), '5');
  assert.equal(new URL(requests[0].url).searchParams.get('max_concurrent_shard_requests'), '5');
});

test('msearch transport propagates a nested per-item circuit-breaker error', async () => {
  const breakerItem = {
    status: 429,
    error: {
      root_cause: [],
      type: 'search_phase_execution_exception',
      reason: '',
      phase: 'fetch',
      caused_by: {
        type: 'circuit_breaking_exception',
        reason: '[parent] Data too large',
        durability: 'TRANSIENT',
        bytes_wanted: 4083154979,
        bytes_limit: 4080218931
      }
    }
  };
  await assert.rejects(
    withFetch(
      async () => response(200, { responses: [breakerItem] }),
      () => cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}}}'], '@*')
    ),
    (error) => {
      assert.equal(error.code, 'OPENSEARCH_CIRCUIT_BREAKER');
      assert.equal(error.httpStatus, 429);
      assert.equal(error.retryable, true);
      assert.equal(error.details.topLevelType, 'search_phase_execution_exception');
      assert.equal(error.details.rootCauseType, 'circuit_breaking_exception');
      assert.equal(error.details.durability, 'TRANSIENT');
      assert.equal(error.details.bytesWanted, 4083154979);
      assert.equal(error.details.bytesLimit, 4080218931);
      return true;
    }
  );
});

test('msearch transport rejects an empty child-response array', async () => {
  await assert.rejects(
    withFetch(
      async () => response(200, { responses: [] }),
      () => cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}}}'], '@*')
    ),
    (error) => error.code === 'OPENSEARCH_UPSTREAM_MALFORMED'
  );
});

test('msearch transport rejects a short child-response array', async () => {
  await assert.rejects(
    withFetch(
      async () => response(200, { responses: [] }),
      () =>
        cdm.esJsonArrRequest(
          instance,
          'metric_data',
          '/_msearch',
          ['{}', '{"query":{"match_all":{}}}', '{}', '{"query":{"match_all":{}}}'],
          '@*'
        )
    ),
    (error) => error.code === 'OPENSEARCH_UPSTREAM_MALFORMED'
  );
});

test('msearch transport rejects partial shard results', async () => {
  await assert.rejects(
    withFetch(
      async () =>
        response(200, {
          responses: [
            {
              _shards: { total: 1, successful: 0, failed: 1, failures: [{ reason: 'shard unavailable' }] },
              hits: { total: { value: 0, relation: 'eq' }, hits: [] }
            }
          ]
        }),
      () => cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}}}'], '@*')
    ),
    (error) => {
      assert.equal(error.code, 'OPENSEARCH_QUERY_FAILED');
      assert.equal(error.details.rootCauseType, 'shard_search_failure');
      return true;
    }
  );
});

test('msearch transport rejects a lower-bound total', async () => {
  await assert.rejects(
    withFetch(
      async () =>
        response(200, {
          responses: [{ hits: { total: { value: 10000, relation: 'gte' }, hits: [] } }]
        }),
      () =>
        cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}}}'], '@*', {
          requireExactTotals: true
        })
    ),
    (error) => error.code === 'OPENSEARCH_QUERY_FAILED'
  );
});

test('metric-data plan uses exact bounded boundary searches and inclusive durations', async () => {
  const requests = [];
  const result = await withFetch(
    async (url, options) => {
      requests.push({ url: url, options: options, body: options.body });
      const records = parseNdjson(options.body);
      assert.equal(records.length, 2);
      assert.equal(records[0].metadata.allow_partial_search_results, false);
      assert.equal(records[1].metadata.allow_partial_search_results, false);
      return response(200, {
        responses: [
          {
            aggregations: {
              metric_avg: { value: 8 },
              total_weight: { value: 50 }
            }
          },
          {
            hits: {
              total: { value: 1, relation: 'eq' },
              hits: [
                {
                  _id: 'boundary-1',
                  _source: { metric_data: { begin: 40, end: 159, value: 10 } }
                }
              ]
            }
          }
        ]
      });
    },
    () =>
      cdm.getMetricDataFromIdsSets(
        instance,
        [{ begin: 100, end: 199, resolution: 1, defaultAggregation: 'sum' }],
        [{ label: ['metric-id-1'] }],
        '@*'
      )
  );

  assert.equal(requests.length, 1);
  const records = parseNdjson(requests[0].options.body);
  assert.equal(records.length, 2);

  assert.equal(records[0].query.size, 0);
  assert.ok(records[0].query.aggs.metric_avg);
  assert.ok(records[0].query.aggs.total_weight);

  assert.equal(records[1].query.size, 3);
  assert.equal(records[1].query.track_total_hits, 3);
  assert.notEqual(records[1].query.size, 262144);
  const filters = records[1].query.query.bool.filter;
  assert.deepEqual(filters[0], { range: { 'metric_data.end': { gte: 100 } } });
  assert.deepEqual(filters[1], { range: { 'metric_data.begin': { lte: 199 } } });
  const boundaryClause = filters.find((filter) => filter.bool && Array.isArray(filter.bool.should));
  assert.ok(boundaryClause);
  assert.equal(boundaryClause.bool.minimum_should_match, 1);
  assert.deepEqual(boundaryClause.bool.should, [
    { range: { 'metric_data.begin': { lt: 100 } } },
    { range: { 'metric_data.end': { gt: 199 } } }
  ]);

  assert.deepEqual(result[0].label, [{ begin: 100, end: 199, value: 10 }]);
});

test('metric-data boundary search accepts two clipped documents for one metric ID', async () => {
  const result = await withFetch(
    async (url, options) => {
      const records = parseNdjson(options.body);
      assert.equal(records[1].query.size, 3);
      assert.equal(records[1].query.track_total_hits, 3);
      return response(200, {
        responses: [
          { aggregations: { metric_avg: { value: 0 }, total_weight: { value: 0 } } },
          {
            hits: {
              total: { value: 2, relation: 'eq' },
              hits: [
                {
                  _id: 'boundary-before',
                  _source: { metric_data: { begin: 0, end: 150, value: 10 } }
                },
                {
                  _id: 'boundary-after',
                  _source: { metric_data: { begin: 151, end: 300, value: 20 } }
                }
              ]
            }
          }
        ]
      });
    },
    () =>
      cdm.getMetricDataFromIdsSets(
        instance,
        [{ begin: 100, end: 199, resolution: 1, defaultAggregation: 'sum' }],
        [{ label: ['metric-id-1'] }],
        '@*'
      )
  );

  assert.ok(Math.abs(result[0].label[0].value - 14.9) < 1e-9, JSON.stringify(result));
});

test('mSearch omits null and undefined aggregations from hit lookups', async () => {
  const queries = [];
  await withFetch(
    async (url, options) => {
      queries.push(parseNdjson(options.body)[0].query);
      return response(200, {
        responses: [
          {
            hits: {
              total: { value: 1, relation: 'eq' },
              hits: [
                {
                  _source: { iteration: { 'primary-period': 'measurement' } }
                }
              ]
            }
          }
        ]
      });
    },
    async () => {
      for (const aggs of [undefined, null]) {
        const result = await cdm.mSearch(
          instance,
          'iteration',
          '@*',
          ['iteration.iteration-uuid'],
          [['iteration-1']],
          'iteration.primary-period',
          aggs
        );
        assert.deepEqual(result, [['measurement']]);
      }
    }
  );

  assert.equal(queries.length, 2);
  for (const query of queries) {
    assert.equal(Object.prototype.hasOwnProperty.call(query, 'aggs'), false);
    assert.ok(query.track_total_hits > query.size);
  }
});

test('mSearch accepts successful terminated-early aggregation responses', async () => {
  const queries = [];
  const result = await withFetch(
    async (url, options) => {
      queries.push(parseNdjson(options.body)[0].query);
      return response(200, {
        responses: [
          {
            took: 3,
            timed_out: false,
            terminated_early: true,
            _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
            hits: { total: { value: 10000, relation: 'gte' }, hits: [] },
            aggregations: {
              source: { sum_other_doc_count: 0, buckets: [{ key: 'source-1', doc_count: 1 }] }
            },
            status: 200
          }
        ]
      });
    },
    () =>
      cdm.mSearch(
        instance,
        'metric_desc',
        '@*',
        ['run.run-uuid'],
        [['run-1']],
        null,
        { source: { terms: { field: 'metric_desc.source', size: 10000 } } },
        0
      )
  );

  assert.deepEqual(result, [['source-1']]);
  assert.equal(queries.length, 1);
  assert.equal(queries[0].track_total_hits, undefined);
});

test('msearch packer keeps an even child batch in one envelope', async () => {
  const requests = [];
  await withFetch(
    async (url, options) => {
      requests.push({ url: url, options: options });
      const records = parseNdjson(options.body);
      return response(200, {
        responses: records.map(() => ({ hits: { total: { value: 0, relation: 'eq' }, hits: [] } }))
      });
    },
    async () => {
      const jsonArr = [];
      for (let index = 0; index < 40; index++) {
        jsonArr.push('{}', '{"query":{"match_all":{}},"size":0}');
      }
      const responses = await cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', jsonArr, '@*');
      assert.equal(responses.length, 40);
    }
  );

  assert.equal(requests.length, 1);
  assert.equal(parseNdjson(requests[0].options.body).length, 40);
});

test('msearch packer respects the request limit after body splits', async () => {
  const oldMax = process.env.CDM_MSEARCH_MAX_REQUESTS_PER_BATCH;
  const oldBytes = process.env.CDM_MSEARCH_MAX_BODY_BYTES;
  process.env.CDM_MSEARCH_MAX_REQUESTS_PER_BATCH = '2';
  process.env.CDM_MSEARCH_MAX_BODY_BYTES = '100';
  let active = 0;
  let maxActive = 0;
  try {
    await withFetch(
      async (url, options) => {
        active++;
        maxActive = Math.max(maxActive, active);
        const records = parseNdjson(options.body);
        await new Promise((resolve) => setImmediate(resolve));
        active--;
        return response(200, {
          responses: records.map(() => ({ hits: { total: { value: 0, relation: 'eq' }, hits: [] } }))
        });
      },
      async () => {
        const jsonArr = [];
        for (let index = 0; index < 8; index++) {
          jsonArr.push('{}', '{"query":{"match_all":{}},"size":0,"pad":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}');
        }
        const responses = await cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', jsonArr, '@*');
        assert.equal(responses.length, 8);
      }
    );
  } finally {
    if (oldMax === undefined) delete process.env.CDM_MSEARCH_MAX_REQUESTS_PER_BATCH;
    else process.env.CDM_MSEARCH_MAX_REQUESTS_PER_BATCH = oldMax;
    if (oldBytes === undefined) delete process.env.CDM_MSEARCH_MAX_BODY_BYTES;
    else process.env.CDM_MSEARCH_MAX_BODY_BYTES = oldBytes;
  }
  assert.ok(maxActive <= 2, 'max concurrent requests was ' + maxActive);
});

test('metric-ID lookup uses bounded pages and search_after pagination', async () => {
  const originalPageSize = process.env.CDM_METRIC_ID_PAGE_SIZE;
  process.env.CDM_METRIC_ID_PAGE_SIZE = '2';
  const queries = [];
  try {
    const result = await cdm.mgetMetricIdsFromTerms(
      instance,
      [
        {
          run: 'run-1',
          termsByLabel: { label: '{"term":{"metric_desc.source":"test"}}' }
        }
      ],
      '@*',
      async (ignoredInstance, docType, action, jsonArr) => {
        assert.equal(docType, 'metric_desc');
        assert.equal(action, '/_msearch');
        const records = parseNdjson(jsonArrToBody(jsonArr));
        records.forEach((record) => queries.push(record.query));
        if (queries.length === 1) {
          return [
            {
              hits: {
                total: { value: 3, relation: 'eq' },
                hits: [hit('id-1'), hit('id-2')]
              }
            }
          ];
        }
        return [
          {
            hits: {
              total: { value: 3, relation: 'eq' },
              hits: [hit('id-3')]
            }
          }
        ];
      }
    );

    assert.equal(result['ret-code'], 0, JSON.stringify(result));
    assert.deepEqual(result['metric-id-sets'][0].label, ['id-1', 'id-2', 'id-3']);
    assert.equal(queries.length, 2);
    assert.equal(queries[0].size, 2);
    assert.notEqual(queries[0].size, 262144);
    assert.ok(Array.isArray(queries[0].sort));
    assert.equal(queries[0].search_after, undefined);
    assert.deepEqual(queries[1].search_after, ['id-2']);
  } finally {
    if (originalPageSize === undefined) delete process.env.CDM_METRIC_ID_PAGE_SIZE;
    else process.env.CDM_METRIC_ID_PAGE_SIZE = originalPageSize;
  }
});

function jsonArrToBody(jsonArr) {
  let body = '';
  for (let index = 0; index < jsonArr.length; index += 2) body += jsonArr[index] + '\n' + jsonArr[index + 1] + '\n';
  return body;
}

function hit(id) {
  return {
    _id: id,
    sort: [id],
    _source: { metric_desc: { 'metric_desc-uuid': id } }
  };
}

test('msearch transport preserves a per-item HTTP status without an error body', async () => {
  await assert.rejects(
    withFetch(
      async () => response(200, { responses: [{ status: 429 }] }),
      () => cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}}}'], '@*')
    ),
    (error) => {
      assert.equal(error.code, 'OPENSEARCH_QUERY_FAILED');
      assert.equal(error.httpStatus, 429);
      assert.equal(error.details.openSearchStatus, 429);
      return true;
    }
  );
});

test('msearch transport preserves an upstream status for non-JSON errors', async () => {
  await assert.rejects(
    withFetch(
      async () => ({
        ok: false,
        status: 503,
        text: async () => 'upstream unavailable'
      }),
      () => cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}}}'], '@*')
    ),
    (error) => {
      assert.equal(error.code, 'OPENSEARCH_TRANSPORT');
      assert.equal(error.httpStatus, 503);
      assert.equal(error.retryable, true);
      assert.equal(error.message, 'OpenSearch request failed with HTTP status 503');
      assert.equal(error.details.outerStatus, 503);
      assert.equal(error.details.body, 'upstream unavailable');
      return true;
    }
  );
});

test('msearch transport uses a generic message for rejected transport requests', async () => {
  await assert.rejects(
    withFetch(
      async () => {
        throw new Error('connection refused by internal OpenSearch proxy');
      },
      () => cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}}}'], '@*')
    ),
    (error) => {
      assert.equal(error.code, 'OPENSEARCH_TRANSPORT');
      assert.equal(error.httpStatus, 502);
      assert.equal(error.retryable, true);
      assert.equal(error.message, 'OpenSearch request failed');
      return true;
    }
  );
});

test('msearch transport classifies an outer circuit-breaker response', async () => {
  await assert.rejects(
    withFetch(
      async () =>
        response(429, {
          error: {
            type: 'search_phase_execution_exception',
            reason: '',
            caused_by: { type: 'circuit_breaking_exception', reason: '[parent] Data too large' }
          }
        }),
      () => cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}}}'], '@*')
    ),
    (error) => {
      assert.equal(error.code, 'OPENSEARCH_CIRCUIT_BREAKER');
      assert.equal(error.httpStatus, 429);
      assert.equal(error.details.outerStatus, 429);
      assert.equal(error.details.rootCauseType, 'circuit_breaking_exception');
      return true;
    }
  );
});

test('metric-data reducer merges ID chunks exactly', async () => {
  const originalChunkSize = process.env.CDM_METRIC_ID_CHUNK_SIZE;
  process.env.CDM_METRIC_ID_CHUNK_SIZE = '1';
  try {
    const result = await withFetch(
      async (url, options) => {
        const records = parseNdjson(options.body);
        assert.equal(records.length, 4);
        assert.deepEqual(records[0].query.query.bool.filter[2].terms['metric_desc.metric_desc-uuid'], ['metric-id-1']);
        assert.deepEqual(records[2].query.query.bool.filter[2].terms['metric_desc.metric_desc-uuid'], ['metric-id-2']);
        return response(200, {
          responses: [
            aggregation(8, 50),
            boundary('boundary-1', 40, 159, 10),
            aggregation(6, 40),
            boundary('boundary-2', 50, 169, 12)
          ]
        });
      },
      () =>
        cdm.getMetricDataFromIdsSets(
          instance,
          [{ begin: 100, end: 199, resolution: 1, defaultAggregation: 'sum' }],
          [{ label: ['metric-id-1', 'metric-id-2'] }],
          '@*'
        )
    );

    assert.deepEqual(result[0].label, [{ begin: 100, end: 199, value: 20.8 }]);
  } finally {
    if (originalChunkSize === undefined) delete process.env.CDM_METRIC_ID_CHUNK_SIZE;
    else process.env.CDM_METRIC_ID_CHUNK_SIZE = originalChunkSize;
  }
});

function aggregation(value, weight) {
  return { aggregations: { metric_avg: { value: value }, total_weight: { value: weight } } };
}

function boundary(id, begin, end, value) {
  return {
    hits: {
      total: { value: 1, relation: 'eq' },
      hits: [{ _id: id, _source: { metric_data: { begin: begin, end: end, value: value } } }]
    }
  };
}

test('msearch transport can surface raw child errors for descriptor partitioning', async () => {
  const tooManyBuckets = {
    status: 400,
    error: {
      type: 'too_many_buckets_exception',
      reason: 'Trying to create too many buckets. Must be less than or equal to: [65535] but was [65536].'
    }
  };

  const raw = await withFetch(
    async () => response(200, { responses: [tooManyBuckets] }),
    () =>
      cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}},"size":0}'], '@*', {
        allowItemErrors: true
      })
  );
  assert.equal(raw[0].error.type, 'too_many_buckets_exception');

  await assert.rejects(
    withFetch(
      async () => response(200, { responses: [tooManyBuckets] }),
      () =>
        cdm.esJsonArrRequest(instance, 'metric_data', '/_msearch', ['{}', '{"query":{"match_all":{}},"size":0}'], '@*')
    ),
    (error) => {
      assert.equal(error.code, 'OPENSEARCH_QUERY_FAILED');
      assert.equal(error.httpStatus, 400);
      return true;
    }
  );
});

test('mSearch can return a deliberately capped page instead of failing on truncation', async () => {
  const truncated = {
    hits: {
      total: { value: 1001, relation: 'eq' },
      hits: [{ _source: { iteration: { 'primary-period': 'measurement' } } }]
    }
  };
  await withFetch(
    async () => response(200, { responses: [truncated] }),
    async () => {
      await assert.rejects(
        () =>
          cdm.mSearch(
            instance,
            'iteration',
            '@*',
            ['iteration.iteration-uuid'],
            [['iteration-1']],
            'iteration.primary-period',
            null,
            1000
          ),
        (error) => error.code === 'OPENSEARCH_QUERY_TRUNCATED'
      );

      const result = await cdm.mSearch(
        instance,
        'iteration',
        '@*',
        ['iteration.iteration-uuid'],
        [['iteration-1']],
        'iteration.primary-period',
        null,
        1000,
        null,
        null,
        { allowTruncatedResults: true }
      );
      assert.deepEqual(result, [['measurement']]);
    }
  );
});

test('mSearch omits an explicit null sort and falls back for a null size', async () => {
  const queries = [];
  await withFetch(
    async (url, options) => {
      queries.push(parseNdjson(options.body)[0].query);
      return response(200, {
        responses: [
          {
            hits: {
              total: { value: 1, relation: 'eq' },
              hits: [{ _source: { iteration: { 'primary-period': 'measurement' } } }]
            }
          }
        ]
      });
    },
    () =>
      cdm.mSearch(
        instance,
        'iteration',
        '@*',
        ['iteration.iteration-uuid'],
        [['iteration-1']],
        'iteration.primary-period',
        null,
        null,
        null
      )
  );

  assert.equal(queries.length, 1);
  assert.equal(Object.prototype.hasOwnProperty.call(queries[0], 'sort'), false);
  assert.equal(typeof queries[0].size, 'number');
  assert.ok(queries[0].size > 0);
});
