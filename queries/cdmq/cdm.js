//# vim: autoindent tabstop=2 shiftwidth=2 expandtab softtabstop=2 filetype=javascript
var request = require('sync-request');
var thenRequest = require('then-request');
const {
  calculateDistributionStats,
  reconstructTimeline,
  resampleTimeline,
  validateRequestedStats
} = require('./native-stats');
const { periodScopedMetricDescriptorFilter } = require('./metric-desc-selection');
var bigQuerySize = 262144;

function nativeStatsLimit(name, fallback) {
  const value = process.env[name];
  if (typeof value === 'undefined') return fallback;
  const limit = Number(value);
  if (!Number.isSafeInteger(limit) || limit <= 0) {
    const error = new Error(name + ' must be a positive integer');
    error.code = 'NATIVE_STATS_CONFIG';
    throw error;
  }
  return limit;
}
const docTypes = {
  v7dev: ['run', 'tag', 'iteration', 'param', 'sample', 'period', 'metric_desc', 'metric_data'],
  v8dev: ['run', 'tag', 'iteration', 'param', 'sample', 'period', 'metric_desc', 'metric_data'],
  v9dev: ['run', 'tag', 'iteration', 'param', 'sample', 'period', 'metric_desc', 'metric_data', 'metric_def'],
  v10dev: ['run', 'tag', 'iteration', 'param', 'sample', 'period', 'metric_desc', 'metric_data', 'metric_def']
};
exports.docTypes = docTypes;
const supportedCdmVersions = Object.keys(docTypes);
exports.supportedCdmVersions = supportedCdmVersions;
function isValidCdmVersion(ver) {
  return supportedCdmVersions.includes(ver);
}
exports.isValidCdmVersion = isValidCdmVersion;
exports.cdmVersionOptionDesc = function () {
  return '--ver <' + supportedCdmVersions.join('|') + '>';
};
const debugOut = 0;
const indexSettings = {
  number_of_shards: 1,
  number_of_replicas: 1, // even on clusters?
  max_result_window: 262144,
  max_terms_count: 262144,
  codec: 'best_compression',
  refresh_interval: '5s'
};

// --------------------------------------------------------------------------------------------------------------
// UTILITY FUNCTIONS
// --------------------------------------------------------------------------------------------------------------

function deepClone(obj) {
  return JSON.parse(JSON.stringify(obj));
}

function isDefined(value) {
  return typeof value !== 'undefined';
}

// OpenSearch rejects JSON null for request fields such as size/sort, so
// request construction must treat null the same as an omitted value.
function isPresent(value) {
  return value !== undefined && value !== null;
}

function isUndefined(value) {
  return typeof value === 'undefined';
}

function createResponse(retCode = 0, retMsg = '', additionalProps = {}) {
  return {
    'ret-code': retCode,
    'ret-msg': retMsg,
    ...additionalProps
  };
}

function flattenWith2DRestructure(arr2D) {
  const flattened = [];
  const dimensions = [];

  for (let i = 0; i < arr2D.length; i++) {
    dimensions.push(arr2D[i].length);
    for (let j = 0; j < arr2D[i].length; j++) {
      flattened.push(arr2D[i][j]);
    }
  }

  const restructure = (flatData) => {
    const result = [];
    let idx = 0;
    for (let i = 0; i < dimensions.length; i++) {
      result[i] = [];
      for (let j = 0; j < dimensions[i]; j++) {
        result[i][j] = flatData[idx];
        idx++;
      }
    }
    return result;
  };

  return { flattened, restructure };
}

function createGetFromMget(mgetFunc, wrapParamIndex, unwrap = (r) => r[0]) {
  return async function (...args) {
    args[wrapParamIndex] = [args[wrapParamIndex]];
    const result = await mgetFunc(...args);
    return unwrap(result);
  };
}

// --------------------------------------------------------------------------------------------------------------
// INDEX DEFINITIONS
// --------------------------------------------------------------------------------------------------------------

var indexDefs = { v7dev: {}, v8dev: {}, v9dev: {}, v10dev: {} };

// Most index mappings inherit mappings from other indices.  Copies of these indices
// are done with JSON.parse(JSON.stringify(src_index)) to facilitate deep copies.

// run_micro is a smaller version of the run mapping, used only for metric_data doc
// There is no actual run_micro index
indexDefs['v8dev']['run_micro'] = {
  settings: indexSettings,
  mappings: {
    dynamic: 'strict',
    properties: {
      cdm: {
        properties: {
          ver: { type: 'keyword' },
          doctype: { type: 'keyword' }
        }
      },
      run: {
        properties: {
          'run-uuid': { type: 'keyword' }
        }
      }
    }
  }
};
indexDefs['v9dev']['run_micro'] = deepClone(indexDefs['v8dev']['run_micro']);

// run is used for all mappings except metric_data
indexDefs['v8dev']['run'] = {
  settings: {
    number_of_shards: 1,
    number_of_replicas: 1,
    max_result_window: 262144,
    max_terms_count: 262144,
    codec: 'best_compression',
    refresh_interval: '5s'
  },
  mappings: {
    dynamic: 'strict',
    properties: {
      cdm: {
        properties: {
          ver: { type: 'keyword' },
          doctype: { type: 'keyword' }
        }
      },
      run: {
        properties: {
          'run-uuid': { type: 'keyword' },
          begin: { type: 'date' },
          end: { type: 'date' },
          harness: { type: 'keyword' },
          benchmark: { type: 'keyword' },
          host: { type: 'keyword' },
          email: { type: 'keyword' },
          name: { type: 'keyword' },
          desc: { type: 'text', analyzer: 'standard' },
          tags: { type: 'text', analyzer: 'whitespace', fields: { raw: { type: 'keyword' } } },
          source: { type: 'keyword' }
        }
      }
    }
  }
};
indexDefs['v9dev']['run'] = deepClone(indexDefs['v8dev']['run']);
indexDefs['v9dev']['run']['mappings']['properties']['run']['properties']['partial'] = {
  type: 'boolean'
};
indexDefs['v9dev']['run']['mappings']['properties']['run']['properties']['dropped-engines'] = {
  type: 'keyword'
};

// both tag and iteration start with the run mapping
indexDefs['v8dev']['tag'] = deepClone(indexDefs['v8dev']['run']);
indexDefs['v8dev']['tag']['mappings']['properties']['tag'] = {
  properties: {
    'tag-uuid': { type: 'keyword' },
    name: { type: 'keyword' },
    val: { type: 'keyword' }
  }
};
indexDefs['v9dev']['tag'] = deepClone(indexDefs['v8dev']['tag']);

indexDefs['v8dev']['iteration'] = deepClone(indexDefs['v8dev']['run']);
indexDefs['v8dev']['iteration']['mappings']['properties']['iteration'] = {
  properties: {
    'iteration-uuid': { type: 'keyword' },
    num: { type: 'unsigned_long' },
    status: { type: 'keyword' },
    path: { type: 'keyword' },
    'primary-metric': { type: 'keyword' },
    'primary-period': { type: 'keyword' }
  }
};
indexDefs['v9dev']['iteration'] = deepClone(indexDefs['v8dev']['iteration']);

// param and sample mappings start with the iteration mapping (which includes the run mapping)
indexDefs['v8dev']['param'] = deepClone(indexDefs['v8dev']['iteration']);
indexDefs['v8dev']['param']['mappings']['properties']['param'] = {
  properties: {
    'param-uuid': { type: 'keyword' },
    id: { type: 'keyword' },
    arg: { type: 'keyword' },
    role: { type: 'keyword' },
    val: { type: 'keyword' }
  }
};
indexDefs['v9dev']['param'] = deepClone(indexDefs['v8dev']['param']);

indexDefs['v8dev']['sample'] = deepClone(indexDefs['v8dev']['iteration']);
indexDefs['v8dev']['sample']['mappings']['properties']['sample'] = {
  properties: {
    'sample-uuid': { type: 'keyword' },
    num: { type: 'unsigned_long' },
    status: { type: 'keyword' },
    path: { type: 'keyword' }
  }
};
indexDefs['v9dev']['sample'] = deepClone(indexDefs['v8dev']['sample']);

// period mapping starts with the sample mapping (which has iteration, which has run)
indexDefs['v8dev']['period'] = deepClone(indexDefs['v8dev']['sample']);
indexDefs['v8dev']['period']['mappings']['properties']['period'] = {
  properties: {
    'period-uuid': { type: 'keyword' },
    begin: { type: 'date' },
    end: { type: 'date' },
    name: { type: 'keyword' },
    prev_id: { type: 'keyword' }
  }
};
indexDefs['v9dev']['period'] = deepClone(indexDefs['v8dev']['period']);

// metric_desc mapping starts with period mapping (which has sample, which has iteration, which has run)
indexDefs['v8dev']['metric_desc'] = deepClone(indexDefs['v8dev']['period']);
indexDefs['v8dev']['metric_desc']['mappings']['properties']['metric_desc'] = {
  properties: {
    'metric_desc-uuid': { type: 'keyword' },
    //"aggregation-method": { "type": "keyword" }, to be used for cdmv9
    class: { type: 'keyword' },
    type: { type: 'keyword' },
    source: { type: 'keyword' },
    'names-list': { type: 'keyword' },
    names: {
      properties: {
        'tool-name': { type: 'keyword' },
        'benchmark-name': { type: 'keyword' },
        'benchmark-group': { type: 'keyword' },
        'benchmark-id': { type: 'keyword' },
        'benchmark-role': { type: 'keyword' },
        hostname: { type: 'keyword' },
        'engine-type': { type: 'keyword' },
        'engine-role': { type: 'keyword' },
        'engine-id': { type: 'keyword' },
        userenv: { type: 'keyword' },
        osruntime: { type: 'keyword' },
        endpoint: { type: 'keyword' },
        'endpoint-label': { type: 'keyword' },
        'hypervisor-host': { type: 'keyword' },
        'hosted-by': { type: 'keyword' },
        'interface-type': { type: 'keyword' },
        bridge: { type: 'keyword' },
        interface: { type: 'keyword' },
        id: { type: 'keyword' },
        num: { type: 'double' },
        class: { type: 'keyword' },
        type: { type: 'keyword' },
        host: { type: 'keyword' },
        role: { type: 'keyword' },
        dev: { type: 'keyword' },
        cmd: { type: 'keyword' },
        tid: { type: 'keyword' },
        pid: { type: 'keyword' },
        job: { type: 'keyword' },
        group: { type: 'keyword' },
        tier: { type: 'keyword' },
        level: { type: 'keyword' },
        package: { type: 'keyword' },
        die: { type: 'keyword' },
        core: { type: 'keyword' },
        thread: { type: 'keyword' },
        kthread: { type: 'keyword' },
        node: { type: 'keyword' },
        mode: { type: 'keyword' },
        socket: { type: 'keyword' },
        domain: { type: 'keyword' },
        'shared-l1-domain': { type: 'keyword' },
        'shared-l2-domain': { type: 'keyword' },
        'shared-l3-domain': { type: 'keyword' },
        'shared-l4-domain': { type: 'keyword' },
        cluster: { type: 'keyword' },
        container: { type: 'keyword' },
        cgroup: { type: 'keyword' },
        parent: { type: 'keyword' },
        sensor: { type: 'keyword' },
        source: { type: 'keyword' },
        controller: { type: 'keyword' },
        pod: { type: 'keyword' },
        port: { type: 'keyword' },
        tx_port: { type: 'keyword' },
        rx_port: { type: 'keyword' },
        fwd_interface: { type: 'keyword' },
        rev_interface: { type: 'keyword' },
        port_pair: { type: 'keyword' },
        status: { type: 'keyword' },
        error: { type: 'keyword' },
        stream: { type: 'keyword' },
        direction: { type: 'keyword' },
        clientserver: { type: 'keyword' },
        protocol: { type: 'keyword' },
        action: { type: 'keyword' },
        cpu: { type: 'keyword' },
        irq: { type: 'keyword' },
        desc: { type: 'keyword' },
        counter: { type: 'keyword' },
        cstype: { type: 'keyword' },
        csid: { type: 'keyword' },
        cookie: { type: 'keyword' },
        table: { type: 'keyword' },
        priority: { type: 'keyword' },
        reg14: { type: 'keyword' },
        metadata: { type: 'keyword' },
        metric: { type: 'keyword' },
        dp: { type: 'keyword' },
        flags: { type: 'keyword' },
        recirc_id: { type: 'keyword' },
        dp_hash: { type: 'keyword' },
        skb_priority: { type: 'keyword' },
        skb_mark: { type: 'keyword' },
        ct_state: { type: 'keyword' },
        ct_zone: { type: 'keyword' },
        ct_mark: { type: 'keyword' },
        ct_label: { type: 'keyword' },
        icmp_type: { type: 'keyword' },
        icmp_code: { type: 'keyword' },
        in_port: { type: 'keyword' },
        ipv4_src: { type: 'keyword' },
        ipv4_dst: { type: 'keyword' },
        ipv4_proto: { type: 'keyword' },
        ipv4_frag: { type: 'keyword' },
        udp_src: { type: 'keyword' },
        udp_dst: { type: 'keyword' },
        tcp_src: { type: 'keyword' },
        tcp_dst: { type: 'keyword' },
        eth_src: { type: 'keyword' },
        eth_dst: { type: 'keyword' },
        eth_type: { type: 'keyword' },
        vlan: { type: 'keyword' },
        dl_dst: { type: 'keyword' },
        dl_src: { type: 'keyword' },
        dl_vlan: { type: 'keyword' },
        ipv6_src: { type: 'keyword' },
        ipv6_dst: { type: 'keyword' },
        actions: { type: 'keyword' },
        ufid: { type: 'keyword' },
        src: { type: 'keyword' },
        dst: { type: 'keyword' },
        sport: { type: 'keyword' },
        dport: { type: 'keyword' },
        mark: { type: 'keyword' },
        output: { type: 'keyword' },
        use: { type: 'keyword' },
        device: { type: 'keyword' },
        sensor_index: { type: 'keyword' },
        sensor_name: { type: 'keyword' },
        step: { type: 'keyword' },
        epoch: { type: 'keyword' },
        batch: { type: 'keyword' },
        slot: { type: 'keyword' },
        blade: { type: 'keyword' },
        rank: { type: 'keyword' },
        queue: { type: 'keyword' },
        nic: { type: 'keyword' },
        mempool_name: { type: 'keyword' },
        function: { type: 'keyword' }
      }
    },
    'value-format': { type: 'keyword' },
    values: {
      properties: {
        pass: { type: 'keyword' },
        fail: { type: 'keyword' }
      }
    }
  }
};
indexDefs['v9dev']['metric_desc'] = deepClone(indexDefs['v8dev']['metric_desc']);
indexDefs['v9dev']['metric_desc']['mappings']['properties']['metric_desc']['properties']['default-aggregation'] = {
  type: 'keyword'
};
indexDefs['v9dev']['metric_desc']['mappings']['properties']['metric_desc']['properties']['disallowed-aggregations'] = {
  type: 'keyword'
};

// TODO: add new names for cdmv9

// ONLY for cdmv9 and newer: A metric_def mapping provides a definition of specific breakout.
// Documents for this index are optional but encouraged.  Tools and benchmarks define these documents
// when post-processing their collected data.
//
// For example, for mpstat:
// <doc1>
// metric_desc-uuid:  same uuid in metric_desc doc that has source: mpstat, type: Busy-CPU
// name: cpu
// definition: A logical CPU ID, as found in lscpu, /proc/cpu, and /sys/devices/system/cpu/cpu*
//
// <doc2>
// metric_desc-uuid:  same uuid in metric_desc doc that has source: mpstat, type: Busy-CPU
// name: package
// definition: The ID of a physical grouping of CPU cores on a single chip.  Often the same as a NUMA node ID.
indexDefs['v9dev']['metric_def'] = deepClone(indexDefs['v9dev']['period']);
indexDefs['v9dev']['metric_def']['mappings']['properties']['metric_def'] = {
  properties: {
    'metric_desc-uuid': { type: 'keyword' },
    name: { type: 'keyword' },
    definition: { type: 'text' }
  }
};

indexDefs['v8dev']['metric_data'] = deepClone(indexDefs['v8dev']['run_micro']);
indexDefs['v8dev']['metric_data']['mappings']['properties']['metric_desc'] = {
  properties: {
    'metric_desc-uuid': { type: 'keyword' }
  }
};
indexDefs['v8dev']['metric_data']['mappings']['properties']['metric_data'] = {
  properties: {
    value: { type: 'double' },
    begin: { type: 'date' },
    end: { type: 'date' },
    duration: { type: 'long' }
  }
};
indexDefs['v9dev']['metric_data'] = deepClone(indexDefs['v8dev']['metric_data']);

// v10dev inherits default-aggregation from v9dev via deep clone
indexDefs['v10dev']['run_micro'] = deepClone(indexDefs['v9dev']['run_micro']);
indexDefs['v10dev']['run'] = deepClone(indexDefs['v9dev']['run']);
indexDefs['v10dev']['tag'] = deepClone(indexDefs['v9dev']['tag']);
indexDefs['v10dev']['iteration'] = deepClone(indexDefs['v9dev']['iteration']);
indexDefs['v10dev']['param'] = deepClone(indexDefs['v9dev']['param']);
indexDefs['v10dev']['sample'] = deepClone(indexDefs['v9dev']['sample']);
indexDefs['v10dev']['period'] = deepClone(indexDefs['v9dev']['period']);
indexDefs['v10dev']['metric_desc'] = deepClone(indexDefs['v9dev']['metric_desc']);
indexDefs['v10dev']['metric_def'] = deepClone(indexDefs['v9dev']['metric_def']);
indexDefs['v10dev']['metric_data'] = deepClone(indexDefs['v9dev']['metric_data']);

exports.indexDefs = indexDefs;

// --------------------------------------------------------------------------------------------------------------
function memUsage() {
  if (debugOut == 0) return;
  const memUsage = process.memoryUsage();
  debuglog({
    rss: `${Math.round(memUsage.rss / 1024 / 1024)} MB`, // Resident Set Size
    heapTotal: `${Math.round(memUsage.heapTotal / 1024 / 1024)} MB`, // Total heap size
    heapUsed: `${Math.round(memUsage.heapUsed / 1024 / 1024)} MB`, // Used heap size
    external: `${Math.round(memUsage.external / 1024 / 1024)} MB` // External memory
  });
}
exports.memUsage = memUsage;

// --------------------------------------------------------------------------------------------------------------
function numMBytes(a, str) {
  if (debugOut == 0) return 0; // skip expensive computation when debug is off
  var totalBytes = 0;
  a.forEach((element) => {
    totalBytes += JSON.stringify(element).length;
  });
  var mb = totalBytes / 1024 / 1024;
  return mb;
}

// --------------------------------------------------------------------------------------------------------------
function getCdmVer(instance) {
  return instance['ver'];
}

// --------------------------------------------------------------------------------------------------------------
debuglog = function (str) {
  if (debugOut != 0) {
    console.log(str);
  }
};
exports.debuglog = debuglog;

// --------------------------------------------------------------------------------------------------------------
getCdmVerFromIndex = function (index) {
  var regExp = /^cdm-*v(\d+)dev-(.+)/;
  var matches = regExp.exec(index);
  var retMsg = '';
  var retCode = 0;
  var cdmVer;
  if (matches) {
    cdmVer = 'v' + matches[1] + 'dev';
  } else {
    retMsg = 'ERROR: index [' + index + '] is not recognized';
    retCode = 1;
  }
  return createResponse(retCode, retMsg, { 'cdm-ver': cdmVer });
};

// --------------------------------------------------------------------------------------------------------------
// cdmv9 adds indices dynamically based on year and month, so
// we need a way to check for existence of the index and create
// if not found.  Since this moves toward a auto-create index
// policy, might as well do the same for earlier CDM versions.
// This will eliminate the need for other projects (like Crucible)
// to maintain the indices.
checkCreateIndex = function (instance, index) {
  // Expand comma-separated multi-index patterns and check/create each one
  var indices = index.includes(',') ? index.split(',') : [index];

  var retMsg = '';
  var retCode = 0;

  for (var idx = 0; idx < indices.length; idx++) {
    var thisIndex = indices[idx];

    var resp = getCdmVerFromIndex(thisIndex);
    if (resp['ret-code'] != 0) {
      retMsg = 'ERROR: calling getCdmVerFromIndex returned ' + resp['ret-msg'];
      retCode = 1;
      return createResponse(retCode, retMsg);
    }
    var cdmVer = resp['cdm-ver'];

    if (Object.keys(instance['indices']).includes(cdmVer)) {
      if (instance['indices'][cdmVer].includes(thisIndex)) {
        continue;
      }
    }

    var regExp = /\*$/;
    var matches = regExp.exec(thisIndex);
    if (matches) {
      continue;
    }

    resp = getDocType(thisIndex);
    if (resp['ret-code'] != 0) {
      retMsg = 'ERROR: calling getDocType returned ' + resp['ret-msg'];
      retCode = 1;
      return createResponse(retCode, retMsg);
    }
    var docType = resp['doc-type'];

    debuglog('checkCreateIndex(): got docType: [' + docType + ']');
    var url = 'http://' + instance['host'] + '/' + thisIndex;
    resp = request('PUT', url, { headers: instance['header'], body: JSON.stringify(indexDefs[cdmVer][docType]) });
    var data = JSON.parse(resp.getBody());
    //TODO: catch error and return with error
    debuglog('response:::\n' + JSON.stringify(data, null, 2));
    if (!Object.keys(instance['indices']).includes(cdmVer)) {
      instance['indices'][cdmVer] = [];
    }
    instance['indices'][cdmVer].push(thisIndex);
  }

  retMsg = 'INFO: checkCreateIndex completed for ' + indices.length + ' index(es)';
  return createResponse(retCode, retMsg);
};
exports.checkCreateIndex = checkCreateIndex;

// --------------------------------------------------------------------------------------------------------------
getMappingFieldPaths = function (properties, prefix) {
  const paths = new Set();
  for (const key of Object.keys(properties)) {
    const path = prefix ? prefix + '.' + key : key;
    if (properties[key].properties) {
      for (const subPath of getMappingFieldPaths(properties[key].properties, path)) {
        paths.add(subPath);
      }
    } else {
      paths.add(path);
    }
  }
  return paths;
};
exports.getMappingFieldPaths = getMappingFieldPaths;

// --------------------------------------------------------------------------------------------------------------
updateIndexMappings = function (instance, index) {
  var indices = index.includes(',') ? index.split(',') : [index];

  for (var idx = 0; idx < indices.length; idx++) {
    var thisIndex = indices[idx];

    var resp = getCdmVerFromIndex(thisIndex);
    if (resp['ret-code'] != 0) {
      console.error('ERROR: updateIndexMappings: getCdmVerFromIndex returned ' + resp['ret-msg']);
      return createResponse(1, resp['ret-msg']);
    }
    var cdmVer = resp['cdm-ver'];

    resp = getDocType(thisIndex);
    if (resp['ret-code'] != 0) {
      console.error('ERROR: updateIndexMappings: getDocType returned ' + resp['ret-msg']);
      return createResponse(1, resp['ret-msg']);
    }
    var docType = resp['doc-type'];

    var url = 'http://' + instance['host'] + '/' + thisIndex + '/_mapping';
    debuglog('updateIndexMappings: PUT ' + url);
    resp = request('PUT', url, {
      headers: instance['header'],
      body: JSON.stringify(indexDefs[cdmVer][docType]['mappings'])
    });
    var data = JSON.parse(resp.getBody());
    if (data['error']) {
      console.error('ERROR: updateIndexMappings: ' + JSON.stringify(data['error']));
      return createResponse(1, JSON.stringify(data['error']));
    }
    debuglog('updateIndexMappings response: ' + JSON.stringify(data, null, 2));
  }

  return createResponse(0, 'INFO: updateIndexMappings completed for ' + indices.length + ' index(es)');
};
exports.updateIndexMappings = updateIndexMappings;

// --------------------------------------------------------------------------------------------------------------
function getDocType(index) {
  var retMsg = '';
  var retCode = 0;
  const resp = getCdmVerFromIndex(index);
  if (resp['ret-code'] != 0) {
    retMsg = 'ERROR: calling getCdmVerFromIndex returned ' + resp['ret-msg'];
    retCode = 1;
    return createResponse(retCode, retMsg);
  }
  const cdmVer = resp['cdm-ver'];

  if (cdmVer == 'v7dev' || cdmVer == 'v8dev') {
    var regExp = /^cdmv[7|8]dev-(.+)/;
    var matches = regExp.exec(index);
    if (matches) {
      docType = matches[1];
      if (docTypes[cdmVer].includes(docType)) {
        return createResponse(retCode, retMsg, { 'doc-type': docType });
      } else {
        retMsg = 'ERROR: index [' + index + '] does not match a docType: ' + docTypes[cdmVer];
        retCode = 1;
        return createResponse(retCode, retMsg);
      }
    } else {
      retMsg = 'ERROR: index name [' + index + '] does not match cdmv7/8 format';
      retCode = 2;
      return createResponse(retCode, retMsg);
    }
  }

  // v9dev+ uses cdm-{ver}-{doctype}@{year}.{month} format
  if (isValidCdmVersion(cdmVer)) {
    var regExp = /^cdm-v\d+dev-([^@]+)(@\d\d\d\d\.\d\d|\*)/;
    var matches = regExp.exec(index);
    if (matches) {
      docType = matches[1];
      if (docTypes[cdmVer].includes(docType)) {
        return createResponse(retCode, retMsg, { 'doc-type': docType });
      } else {
        retMsg = 'ERROR: index [' + index + '] does not match a docType: ' + docTypes[cdmVer];
        retCode = 3;
        return createResponse(retCode, retMsg);
      }
    } else {
      retMsg = 'ERROR: index name [' + index + '] does not match cdm ' + cdmVer + ' format';
      retCode = 4;
      return createResponse(retCode, retMsg);
    }
  }

  retMsg = 'ERROR: the cdmVer provided [' + cdmVer + '] is not supported';
  retCode = 4;
  return createResponse(retCode, retMsg);
}

// --------------------------------------------------------------------------------------------------------------
function getIndexBaseName(instance) {
  // CDM version support is effectively determined here
  cdmVer = getCdmVer(instance);
  //debuglog('cdmver: [' + cdmVer + ']');
  if (cdmVer == 'v7dev' || cdmVer == 'v8dev') {
    return 'cdm' + cdmVer + '-';
  } else if (isValidCdmVersion(cdmVer)) {
    // v9dev+ adds a '-' after 'cdm' because of a [lab admin] naming convention
    // used for shared opensearch.  Therefore, you will find that v7dev
    // and v8dev cannot be used for some [lab managed] opensearch instances with
    // same naming requirement.
    return 'cdm-' + cdmVer + '-';
  } else {
    console.log('CDM version [' + instance['ver'] + '] is not supported, exiting');
  }
}

// --------------------------------------------------------------------------------------------------------------
function getIndexName(docType, instance, yearDotMonth) {
  const baseName = getIndexBaseName(instance);
  cdmVer = getCdmVer(instance);
  if (cdmVer == 'v7dev' || cdmVer == 'v8dev') {
    var fullName = baseName + docType;
    checkCreateIndex(instance, fullName);
    return fullName;
  }
  // yearDotMonth may be comma-separated suffixes (e.g., "@2025.01,@2025.02").
  // Expand each suffix into a full index name with baseName+docType.
  var suffixes = yearDotMonth.split(',');
  var names = suffixes.map(function (s) {
    return baseName + docType + s;
  });
  var fullName = names.join(',');
  checkCreateIndex(instance, fullName);
  return fullName;
}

// --------------------------------------------------------------------------------------------------------------
// Return subtraction of two 1-dimensional arrays
subtractTwoArrays = function (a1, a2) {
  const a3 = [];
  a1.forEach((element) => {
    if (!a2.includes(element)) {
      a3.push(element);
    }
  });
  return a3;
};
exports.subtractTwoArrays = subtractTwoArrays;

// --------------------------------------------------------------------------------------------------------------
// Return consolidation (non-repeated values) from value for key 'k' found in array of objects
function getObjVals(a, k) {
  const c = [];
  a.forEach((b) => {
    if (isDefined(b[k]) && !c.includes(b[k])) c.push(b[k]);
  });
  return c;
}

// --------------------------------------------------------------------------------------------------------------
// Return consolidation (non-repeated values) of a 2-dimensional array
consolidateAllArrays = function (a) {
  const c = [];
  a.forEach((b) => {
    b.forEach((e) => {
      if (!c.includes(e)) c.push(e);
    });
  });
  return c;
};
exports.consolidateAllArrays = consolidateAllArrays;

// --------------------------------------------------------------------------------------------------------------
// Return intersection of two 1-dimensional arrays
intersectTwoArrays = function (a1, a2) {
  const a3 = [];
  a1.forEach((element) => {
    if (!a2.includes(element)) {
      return;
    }
    a3.push(element);
  });
  return a3;
};
exports.intersectTwoArrays = intersectTwoArrays;

// --------------------------------------------------------------------------------------------------------------
// Return intersection of many 1-dimensional arrays found in 2-dimensional array
intersectAllArrays = function (a2D) {
  var intersectArray = a2D[0];
  a2D.forEach((a1D) => {
    intersectArray = intersectTwoArrays(intersectArray, a1D);
  });
  return intersectArray;
};
exports.intersectAllArrays = intersectAllArrays;

// --------------------------------------------------------------------------------------------------------------
const OPENSEARCH_UPSTREAM_MALFORMED = 'OPENSEARCH_UPSTREAM_MALFORMED';
const OPENSEARCH_TRANSPORT = 'OPENSEARCH_TRANSPORT';
const OPENSEARCH_CIRCUIT_BREAKER = 'OPENSEARCH_CIRCUIT_BREAKER';
const OPENSEARCH_REJECTED_EXECUTION = 'OPENSEARCH_REJECTED_EXECUTION';
const OPENSEARCH_SEARCH_TIMEOUT = 'OPENSEARCH_SEARCH_TIMEOUT';

function createOpenSearchError(code, message, details, options = {}) {
  const error = new Error(message);
  error.code = code;
  error.httpStatus = options.httpStatus || 502;
  error.details = details || {};
  error.recoveryHint =
    options.recoveryHint || 'Check OpenSearch health and the reported error, then retry the metric query.';
  if (options.retryable !== undefined) error.retryable = options.retryable;
  if (options.retryAfterMs !== undefined) error.retryAfterMs = options.retryAfterMs;
  return error;
}

function firstFailedShardReason(shards) {
  if (!Array.isArray(shards)) return undefined;
  const failed = shards.find((shard) => shard && shard.reason);
  return failed && failed.reason;
}

function unwrapOpenSearchError(error) {
  if (!error || typeof error !== 'object') {
    return { topLevelType: 'opensearch_error', rootCauseType: 'opensearch_error', reason: String(error) };
  }
  const causes = [];
  const seen = new Set();
  function visit(source) {
    if (!source || typeof source !== 'object' || seen.has(source)) return;
    seen.add(source);
    causes.push(source);
    if (source.caused_by) {
      if (Array.isArray(source.caused_by)) source.caused_by.forEach(visit);
      else visit(source.caused_by);
    }
    if (Array.isArray(source.root_cause)) source.root_cause.forEach(visit);
    if (Array.isArray(source.failed_shards)) {
      source.failed_shards.forEach((shard) => {
        if (shard && shard.reason && typeof shard.reason === 'object') visit(shard.reason);
      });
    }
  }
  visit(error);
  const topLevel = causes[0] || error;
  const rootCause = causes[causes.length - 1] || topLevel;
  const reason = rootCause.reason || firstFailedShardReason(error.failed_shards) || topLevel.reason;
  return {
    topLevelType: topLevel.type || 'opensearch_error',
    rootCauseType: rootCause.type || topLevel.type || 'opensearch_error',
    reason: reason || 'OpenSearch did not provide an error reason',
    phase: topLevel.phase,
    durability: rootCause.durability,
    bytesWanted: rootCause.bytes_wanted || rootCause.bytesWanted,
    bytesLimit: rootCause.bytes_limit || rootCause.bytesLimit,
    failedShards: Array.isArray(error.failed_shards) ? error.failed_shards.slice(0, 3) : undefined
  };
}

function openSearchErrorClassification(cause) {
  const type = cause.rootCauseType || cause.topLevelType || '';
  if (type.includes('circuit_breaking_exception')) {
    return {
      code: OPENSEARCH_CIRCUIT_BREAKER,
      httpStatus: 429,
      retryable: true,
      retryAfterMs: 1000,
      recoveryHint:
        'OpenSearch heap pressure prevented the query. Retry after heap usage decreases, reduce breakout cardinality, or lower CDM metric-data query concurrency.'
    };
  }
  if (type.includes('es_rejected_execution_exception')) {
    return {
      code: OPENSEARCH_REJECTED_EXECUTION,
      httpStatus: 429,
      retryable: true,
      retryAfterMs: 500,
      recoveryHint:
        'OpenSearch rejected the search because its search thread pool was saturated. Retry after load decreases.'
    };
  }
  if (type.includes('timeout_exception') || type.includes('search_timeout')) {
    return { code: OPENSEARCH_SEARCH_TIMEOUT, httpStatus: 504, retryable: false };
  }
  return { code: 'OPENSEARCH_QUERY_FAILED', httpStatus: 502, retryable: false };
}

function openSearchErrorDetails(cause, outerStatus, itemStatus, slot) {
  const details = {
    outerStatus: outerStatus,
    openSearchStatus: itemStatus,
    topLevelType: cause.topLevelType,
    rootCauseType: cause.rootCauseType,
    reason: cause.reason
  };
  if (cause.phase !== undefined) details.phase = cause.phase;
  if (cause.durability !== undefined) details.durability = cause.durability;
  if (cause.bytesWanted !== undefined) details.bytesWanted = cause.bytesWanted;
  if (cause.bytesLimit !== undefined) details.bytesLimit = cause.bytesLimit;
  if (cause.failedShards !== undefined) details.failedShards = cause.failedShards;
  if (slot !== undefined) details.slot = slot;
  return details;
}

function openSearchItemProblem(item, options = {}) {
  if (item === null || isUndefined(item) || typeof item !== 'object') {
    return { type: 'missing_response', reason: 'OpenSearch returned no response for a child search', status: 502 };
  }
  if (isDefined(item.error) && item.error !== null) {
    const cause = unwrapOpenSearchError(item.error);
    return { ...cause, status: item.status || 502 };
  }
  const status = Number(item.status);
  if (Number.isFinite(status) && (status < 200 || status >= 300)) {
    return {
      topLevelType: 'opensearch_http_error',
      rootCauseType: 'opensearch_http_error',
      reason: 'OpenSearch returned HTTP status ' + status + ' for a child search',
      status: status
    };
  }
  if (item.timed_out === true) {
    return {
      topLevelType: 'search_timeout',
      rootCauseType: 'search_timeout',
      reason: 'OpenSearch child search timed out',
      status: 504
    };
  }
  if (item._shards && Number(item._shards.failed) > 0) {
    return {
      topLevelType: 'shard_search_failure',
      rootCauseType: 'shard_search_failure',
      reason: firstFailedShardReason(item._shards.failures) || 'OpenSearch child search had failed shards',
      status: 502,
      failedShards: Array.isArray(item._shards.failures) ? item._shards.failures.slice(0, 3) : undefined
    };
  }
  if (options.requireExactTotals && item.hits && item.hits.total && item.hits.total.relation === 'gte') {
    return {
      topLevelType: 'truncated_total',
      rootCauseType: 'truncated_total',
      reason: 'OpenSearch returned a lower-bound total instead of an exact hit count',
      status: 502
    };
  }
  return null;
}

function validateOpenSearchMsearchItem(item, slot, outerStatus, requireExactTotals) {
  const problem = openSearchItemProblem(item, { requireExactTotals: requireExactTotals });
  if (!problem) return item;
  const classification = openSearchErrorClassification(problem);
  if (problem.status !== undefined) classification.httpStatus = problem.status;
  throw createOpenSearchError(
    classification.code,
    'OpenSearch metric query failed: ' + problem.reason,
    openSearchErrorDetails(problem, outerStatus, problem.status, slot),
    classification
  );
}

function boundedJson(value) {
  const text = JSON.stringify(value);
  return text.length > 4000 ? text.slice(0, 4000) : text;
}

function openSearchFetchHeaders(instance) {
  return Object.assign({}, instance && instance.header, { 'Content-Type': 'application/json' });
}

function openSearchTimeoutMs() {
  const configured = process.env.CDM_OPENSEARCH_TIMEOUT_MS;
  if (configured === undefined || configured === '') return 120000;
  const value = Number(configured);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw createOpenSearchError(
      'OPENSEARCH_CONFIG',
      'CDM_OPENSEARCH_TIMEOUT_MS must be a positive integer',
      { type: 'invalid_timeout_config', reason: 'CDM_OPENSEARCH_TIMEOUT_MS must be a positive integer' },
      { httpStatus: 500 }
    );
  }
  return value;
}

async function fetchOpenSearchEnvelope(instance, req) {
  if (process.env.CDM_LOG_OS_CURL) {
    const curlBody = req.body.replace(/'/g, "'\\''");
    console.log(
      '[' +
        new Date().toISOString() +
        '] [OS-CURL] curl -s -X POST "' +
        req.url +
        '" -H "Content-Type: application/json" -d $\'' +
        curlBody +
        "'"
    );
  }

  let response;
  try {
    response = await fetch(req.url, {
      method: 'POST',
      body: req.body,
      headers: openSearchFetchHeaders(instance),
      signal: AbortSignal.timeout(req.timeoutMs)
    });
  } catch (error) {
    if (error && (error.name === 'TimeoutError' || error.name === 'AbortError')) {
      throw createOpenSearchError(
        OPENSEARCH_SEARCH_TIMEOUT,
        'OpenSearch request timed out after ' + req.timeoutMs + 'ms',
        { type: 'request_timeout', reason: error.message, url: req.url },
        { httpStatus: 504, retryable: false }
      );
    }
    throw createOpenSearchError(
      OPENSEARCH_TRANSPORT,
      'OpenSearch request failed: ' + error.message,
      { type: 'transport_error', reason: error.message, url: req.url },
      { httpStatus: 502, retryable: true }
    );
  }

  let text;
  try {
    text = await response.text();
  } catch (error) {
    if (error && (error.name === 'TimeoutError' || error.name === 'AbortError')) {
      throw createOpenSearchError(
        OPENSEARCH_SEARCH_TIMEOUT,
        'OpenSearch response timed out after ' + req.timeoutMs + 'ms',
        { type: 'request_timeout', reason: error.message, outerStatus: response.status },
        { httpStatus: 504, retryable: false }
      );
    }
    throw createOpenSearchError(
      OPENSEARCH_TRANSPORT,
      'OpenSearch response body could not be read: ' + error.message,
      { type: 'transport_error', reason: error.message, outerStatus: response.status },
      { httpStatus: 502, retryable: true }
    );
  }
  let body;
  try {
    body = JSON.parse(text);
  } catch (error) {
    if (!response.ok) {
      const preview = text.trim().slice(0, 400);
      throw createOpenSearchError(
        OPENSEARCH_TRANSPORT,
        'OpenSearch request failed with HTTP status ' + response.status + (preview ? ': ' + preview : ''),
        { outerStatus: response.status, body: text.slice(0, 4000) },
        {
          httpStatus: response.status,
          retryable: response.status === 408 || response.status === 429 || response.status >= 500
        }
      );
    }
    throw createOpenSearchError(
      OPENSEARCH_UPSTREAM_MALFORMED,
      'OpenSearch returned a malformed JSON response',
      { outerStatus: response.status, body: text.slice(0, 4000) },
      { httpStatus: 502, retryable: false }
    );
  }

  if (!response.ok) {
    const cause = body && body.error ? unwrapOpenSearchError(body.error) : undefined;
    // A deterministic 4xx (other than 408/429) will not succeed on retry.
    const retryable = response.status === 408 || response.status === 429 || response.status >= 500;
    let classification = { code: OPENSEARCH_TRANSPORT, retryable: retryable };
    if (
      cause &&
      (cause.rootCauseType.includes('circuit_breaking_exception') ||
        cause.rootCauseType.includes('es_rejected_execution_exception'))
    ) {
      classification = openSearchErrorClassification(cause);
    }
    throw createOpenSearchError(
      classification.code,
      'OpenSearch request failed with HTTP status ' +
        response.status +
        (cause && cause.reason ? ': ' + cause.reason : ''),
      cause
        ? openSearchErrorDetails(cause, response.status)
        : { outerStatus: response.status, body: boundedJson(body) },
      Object.assign({ httpStatus: response.status }, classification)
    );
  }

  if (req.kind === 'msearch') {
    if (!body || !Array.isArray(body.responses) || body.responses.length !== req.expectedSlots) {
      throw createOpenSearchError(
        OPENSEARCH_UPSTREAM_MALFORMED,
        'OpenSearch _msearch response did not contain one response per child search',
        {
          outerStatus: response.status,
          expectedSlots: req.expectedSlots,
          actualSlots: body && Array.isArray(body.responses) ? body.responses.length : undefined
        },
        { httpStatus: 502, retryable: false }
      );
    }
    if (req.allowItemErrors) {
      // Descriptor partitioning inspects per-child errors (for example
      // too_many_buckets_exception) and retries with finer partitions.
      // Callers that opt in validate the raw items themselves.
      return body.responses;
    }
    return body.responses.map((item, slot) =>
      validateOpenSearchMsearchItem(item, slot, response.status, req.requireExactTotals)
    );
  }

  if (!body || !Array.isArray(body.items) || body.items.length !== req.expectedSlots) {
    throw createOpenSearchError(
      OPENSEARCH_UPSTREAM_MALFORMED,
      'OpenSearch bulk response did not contain one item per operation',
      {
        outerStatus: response.status,
        expectedSlots: req.expectedSlots,
        actualSlots: body && Array.isArray(body.items) ? body.items.length : undefined
      },
      { httpStatus: 502, retryable: false }
    );
  }
  return body.items;
}

async function fetchBatchedData(instance, reqs, batchSize = 16) {
  const responses = [];
  for (let batchStart = 0; batchStart < reqs.length; batchStart += batchSize) {
    const batch = reqs.slice(batchStart, batchStart + batchSize);
    const batchResults = await Promise.all(batch.map((req) => fetchOpenSearchEnvelope(instance, req)));
    for (const batchResult of batchResults) responses.push(...batchResult);
  }
  return responses;
}

function positiveIntegerOption(name, fallback) {
  const configured = process.env[name];
  if (configured === undefined || configured === '') return fallback;
  const value = Number(configured);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw createOpenSearchError(
      'OPENSEARCH_CONFIG',
      name + ' must be a positive integer',
      { type: 'invalid_config', reason: name + ' must be a positive integer' },
      { httpStatus: 500 }
    );
  }
  return value;
}

function msearchMetadata(header, indices) {
  let metadata = {};
  try {
    metadata = header === undefined || header === null ? {} : JSON.parse(header);
    if (!metadata || typeof metadata !== 'object' || Array.isArray(metadata)) metadata = {};
  } catch (error) {
    throw createOpenSearchError(
      OPENSEARCH_UPSTREAM_MALFORMED,
      'CDM attempted to send an invalid _msearch metadata line',
      { type: 'invalid_msearch_metadata', reason: error.message },
      { httpStatus: 500 }
    );
  }
  if (indices !== undefined) metadata.index = indices;
  metadata.allow_partial_search_results = false;
  return JSON.stringify(metadata);
}

function withMsearchLimits(url) {
  const parsed = new URL(url);
  parsed.searchParams.set(
    'max_concurrent_searches',
    String(positiveIntegerOption('CDM_MSEARCH_MAX_CONCURRENT_SEARCHES', 5))
  );
  parsed.searchParams.set(
    'max_concurrent_shard_requests',
    String(positiveIntegerOption('CDM_MSEARCH_MAX_CONCURRENT_SHARD_REQUESTS', 5))
  );
  return parsed.toString();
}

// --------------------------------------------------------------------------------------------------------------
esJsonArrRequest = async function (instance, docType, action, jsonArr, yearDotMonth, options = {}) {
  debuglog('esJsonArrRequest jsonArr.length: ' + jsonArr.length);

  if (!Array.isArray(jsonArr) || jsonArr.length % 2 !== 0) {
    throw createOpenSearchError(
      OPENSEARCH_UPSTREAM_MALFORMED,
      'CDM request array must contain alternating metadata and query lines',
      { type: 'invalid_request_array', reason: 'jsonArr length must be even' },
      { httpStatus: 500 }
    );
  }

  let url;
  const expectedSlots = jsonArr.length / 2;
  const kind = action === '/_msearch' ? 'msearch' : 'bulk';

  if (docType === '') {
    url = 'http://' + instance['host'] + action;
  } else {
    const indexName = getIndexName(docType, instance, yearDotMonth);
    if (indexName.includes(',')) {
      url = 'http://' + instance['host'] + action;
      const indices = indexName.split(',');
      for (let j = 0; j < jsonArr.length; j += 2) jsonArr[j] = msearchMetadata(jsonArr[j], indices);
    } else {
      url = 'http://' + instance['host'] + '/' + indexName + action;
    }
  }

  if (kind === 'msearch') {
    for (let j = 0; j < jsonArr.length; j += 2) jsonArr[j] = msearchMetadata(jsonArr[j]);
    url = withMsearchLimits(url);
  }

  const maxBytes = positiveIntegerOption('CDM_MSEARCH_MAX_BODY_BYTES', 262144);
  const maxRequests = positiveIntegerOption('CDM_MSEARCH_MAX_REQUESTS_PER_BATCH', 64);
  const timeoutMs = openSearchTimeoutMs();
  const requireExactTotals = options.requireExactTotals === true;
  const allowItemErrors = options.allowItemErrors === true;
  const allResponses = [];
  let idx = 0;
  let reqs = [];

  while (idx < jsonArr.length) {
    let ndjson = '';
    let ndjsonBytes = 0;
    let currentSlots = 0;

    while (reqs.length < maxRequests && idx < jsonArr.length) {
      const entry = jsonArr[idx] + '\n' + jsonArr[idx + 1] + '\n';
      const entryBytes = Buffer.byteLength(entry, 'utf8');
      if (ndjson !== '' && ndjsonBytes + entryBytes > maxBytes) {
        reqs.push({
          url: url,
          body: ndjson,
          kind: kind,
          expectedSlots: currentSlots,
          timeoutMs: timeoutMs,
          requireExactTotals: requireExactTotals,
          allowItemErrors: allowItemErrors
        });
        ndjson = '';
        ndjsonBytes = 0;
        currentSlots = 0;
        if (reqs.length >= maxRequests) break;
      }
      ndjson += entry;
      ndjsonBytes += entryBytes;
      currentSlots++;
      idx += 2;
    }
    if (ndjson !== '') {
      reqs.push({
        url: url,
        body: ndjson,
        kind: kind,
        expectedSlots: currentSlots,
        timeoutMs: timeoutMs,
        requireExactTotals: requireExactTotals,
        allowItemErrors: allowItemErrors
      });
    }

    const batchSize = positiveIntegerOption('CDM_MSEARCH_HTTP_CONCURRENCY', 4);
    const responses = await fetchBatchedData(instance, reqs, batchSize);
    allResponses.push(...responses);
    reqs = [];
  }

  if (allResponses.length !== expectedSlots) {
    throw createOpenSearchError(
      OPENSEARCH_UPSTREAM_MALFORMED,
      'OpenSearch transport returned an unexpected number of child responses',
      { expectedSlots: expectedSlots, actualSlots: allResponses.length },
      { httpStatus: 502 }
    );
  }

  debuglog('esJsonArrRequest end');
  return allResponses;
};
exports.esJsonArrRequest = esJsonArrRequest;

// --------------------------------------------------------------------------------------------------------------
function esRequest(instance, docType, action, q, yearDotMonth) {
  // This is the only http request remainig that still uses a sync-request
  var url = 'http://' + instance['host'] + '/' + getIndexName(docType, instance, yearDotMonth) + action;
  debuglog('esRequest() url: ' + url);
  // The var q can be an object or a string.  If you are submitting NDJSON
  // for a _msearch, it must be a [multi-line] string.
  if (typeof q === 'object') {
    q = JSON.stringify(q);
  }
  var resp = request('POST', url, {
    body: q,
    headers: instance['header']
  });
  return resp;
}

// --------------------------------------------------------------------------------------------------------------
// mSearch: take a several serach requests and create a ES _msearch
// mSearch should be used whenever possible, instead of requesting
// many single search requests separately.  Significant performance
// improvements are generally possible when reducing the actual number
// of http requests.
// Note: termKeys is a 1D array, while values is a 2D array.
// termKeys[x] uses list of values from values[x]
mSearch = async function (
  instance,
  index,
  yearDotMonth,
  termKeys,
  values,
  source,
  aggs,
  size,
  sort,
  extraFiltersByQuery,
  searchOptions
) {
  if (typeof termKeys !== typeof []) return;
  if (typeof values !== typeof []) return;
  var jsonArr = [];
  const hasAggregations = isDefined(aggs) && aggs !== null;
  // When no filters are provided, issue a single match-all query
  var numQueries = termKeys.length === 0 ? 1 : values[0].length;
  for (var i = 0; i < numQueries; i++) {
    var req = { query: { bool: { filter: [] } } };
    if (source !== '' && source !== null) {
      req._source = source;
    }
    for (var x = 0; x < termKeys.length; x++) {
      var termObj = { term: {} };
      termObj.term[termKeys[x]] = values[x][i];
      req['query']['bool']['filter'].push(termObj);

      if (isPresent(size)) {
        req.size = size;
      } else {
        req.size = bigQuerySize;
      }

      if (isPresent(sort)) req.sort = sort;
    }
    if (Array.isArray(extraFiltersByQuery) && extraFiltersByQuery[i]) {
      req.query.bool.filter.push(extraFiltersByQuery[i]);
    }
    // When no term filters were added, set size/sort outside the loop
    if (termKeys.length === 0) {
      req.size = isPresent(size) ? size : bigQuerySize;
      if (isPresent(sort)) req.sort = sort;
    }
    // aggs is not an array, and is used the same for all queries
    if (hasAggregations) {
      req['aggs'] = aggs;
    } else {
      // OpenSearch caps totals at 10,000 unless requested explicitly.  Count
      // one past the requested size so a truncated result remains detectable.
      req.track_total_hits = Number(req.size) + 1;
    }
    jsonArr.push('{}');
    jsonArr.push(JSON.stringify(req));
  }
  debuglog('mSearch(): calling esJsonArrRequest()');
  var responses = await esJsonArrRequest(instance, index, '/_msearch', jsonArr, yearDotMonth, {
    // Exact totals are enforced for unbounded lookups.  Callers that request a
    // deliberate page (for example the run listing capped at 1000) opt out so
    // a larger result set keeps returning the documented page instead of
    // failing.
    requireExactTotals: !hasAggregations && !(searchOptions && searchOptions.allowTruncatedResults)
  });
  //debuglog('mSearch(): returned from calling esJsonArrRequest(), responses:\n' + JSON.stringify(responses, null, 2));
  memUsage();

  // Unpack response and organize in array of arrays. The transport has already
  // rejected failed, partial, short, and malformed envelopes; these checks
  // enforce the result shape expected by this particular mSearch caller.
  var retData = [];
  for (var i = 0; i < responses.length; i++) {
    const response = responses[i];
    if (hasAggregations) {
      const termsAgg = response.aggregations && response.aggregations.source;
      if (!termsAgg || !Array.isArray(termsAgg.buckets)) {
        throw createOpenSearchError(
          OPENSEARCH_UPSTREAM_MALFORMED,
          'OpenSearch msearch response did not contain the expected terms aggregation',
          { type: 'missing_terms_aggregation', reason: 'expected aggregations.source.buckets', slot: i },
          { httpStatus: 502 }
        );
      }
      if (Number(termsAgg.sum_other_doc_count || 0) > 0) {
        throw createOpenSearchError(
          'OPENSEARCH_QUERY_TRUNCATED',
          'OpenSearch terms aggregation omitted one or more buckets',
          {
            type: 'truncated_terms_aggregation',
            reason: 'sum_other_doc_count is greater than zero',
            slot: i,
            sumOtherDocCount: termsAgg.sum_other_doc_count
          },
          { httpStatus: 413 }
        );
      }
      retData[i] = termsAgg.buckets.map((element) => element.key);
    } else {
      if (!response.hits || !Array.isArray(response.hits.hits) || !response.hits.total) {
        throw createOpenSearchError(
          OPENSEARCH_UPSTREAM_MALFORMED,
          'OpenSearch msearch response did not contain complete hit data',
          { type: 'missing_hits', reason: 'expected hits, hits.hits, and hits.total', slot: i },
          { httpStatus: 502 }
        );
      }
      if (
        !(searchOptions && searchOptions.allowTruncatedResults) &&
        (response.hits.total.relation !== 'eq' || Number(response.hits.total.value) !== response.hits.hits.length)
      ) {
        throw createOpenSearchError(
          'OPENSEARCH_QUERY_TRUNCATED',
          'OpenSearch hit response did not return every matching document',
          {
            type: 'truncated_hits',
            reason: 'hits.total did not equal the number of returned hits',
            slot: i,
            total: response.hits.total,
            returned: response.hits.hits.length
          },
          { httpStatus: 413 }
        );
      }
      var ids = [];
      response.hits.hits.forEach((element) => {
        // A source of "x.y" <string> must be converted to reference the object.
        // For example, a source of "metric_desc.metric_desc-uuid" must reference
        // the nested metric_desc object before reading the UUID.
        var obj = element._source;
        if (source !== '' && source !== null) {
          source.split('.').forEach((thisObj) => {
            if (isUndefined(obj[thisObj])) {
              throw createOpenSearchError(
                OPENSEARCH_UPSTREAM_MALFORMED,
                'OpenSearch hit did not contain the requested source field',
                { type: 'missing_source_field', reason: 'requested field ' + thisObj, slot: i },
                { httpStatus: 502 }
              );
            }
            obj = obj[thisObj];
          });
        }
        ids.push(obj);
      });
      retData[i] = ids;
    }
  }

  debuglog('mSearch(): about to return');
  return retData;
};
exports.mSearch = mSearch;

// --------------------------------------------------------------------------------------------------------------
// QUERY FUNCTIONS
// --------------------------------------------------------------------------------------------------------------
// Functions starting with mget use msearch, and require 1D array of values and return a 1D array or results.
// Functions starting with get are for convenience, where caller provides a single value.
// These get functions wrap the value in an array for the corresponding mget function.

// --------------------------------------------------------------------------------------------------------------
mgetPrimaryMetric = async function (instance, iterations, yearDotMonth) {
  var metrics = await mSearch(
    instance,
    'iteration',
    yearDotMonth,
    ['iteration.iteration-uuid'],
    [iterations],
    'iteration.primary-metric'
  );
  // mSearch returns a list of values for each query, so 2D array.  We only have exactly 1 primary-metric
  // for each iteration, so collapse the 2D array into a 1D array, 1 element per iteration.
  var primaryMetrics = [];
  for (var i = 0; i < metrics.length; i++) {
    primaryMetrics[i] = metrics[i][0];
  }
  return primaryMetrics;
};
exports.mgetPrimaryMetric = mgetPrimaryMetric;

// --------------------------------------------------------------------------------------------------------------
getPrimaryMetric = createGetFromMget(mgetPrimaryMetric, 1, (r) => r[0][0]);
exports.getPrimaryMetric = getPrimaryMetric;

// --------------------------------------------------------------------------------------------------------------
mgetPrimaryPeriodName = async function (instance, iterations, yearDotMonth) {
  var data = await mSearch(
    instance,
    'iteration',
    yearDotMonth,
    ['iteration.iteration-uuid'],
    [iterations],
    'iteration.primary-period'
  );
  // There can be only 1 period-name er iteration, therefore no need for a period name per period [of the same iteration]
  // Therefore, we do not need to return a 2D array
  var periodNames = [];
  for (var i = 0; i < data.length; i++) {
    periodNames[i] = data[i][0];
  }
  return periodNames;
};
exports.mgetPrimaryPeriodName = mgetPrimaryPeriodName;

// --------------------------------------------------------------------------------------------------------------
getPrimaryPeriodName = createGetFromMget(mgetPrimaryPeriodName, 1, (r) => r[0][0]);
exports.getPrimaryPeriodName = getPrimaryPeriodName;

// --------------------------------------------------------------------------------------------------------------
mgetSamples = async function (instance, iters, yearDotMonth) {
  return await mSearch(
    instance,
    'sample',
    yearDotMonth,
    ['iteration.iteration-uuid'],
    [iters],
    'sample.sample-uuid',
    null,
    1000,
    [{ 'sample.num': { order: 'asc', numeric_type: 'long' } }]
  );
};
exports.mgetSamples = mgetSamples;

// --------------------------------------------------------------------------------------------------------------
getSamples = createGetFromMget(mgetSamples, 1);
exports.getSamples = getSamples;

// --------------------------------------------------------------------------------------------------------------
// For a specific metric-source and metric-type,
// find all the metadata names shared among all
// found metric docs.  These names are what can be
// used for "breakouts".
mgetMetricNames = async function (instance, runIds, sources, types, yearDotMonth, periodIds) {
  var periodFilters = Array.isArray(periodIds) ? periodIds.map(periodScopedMetricDescriptorFilter) : undefined;
  return await mSearch(
    instance,
    'metric_desc',
    yearDotMonth,
    ['run.run-uuid', 'metric_desc.source', 'metric_desc.type'],
    [runIds, sources, types],
    '',
    { source: { terms: { field: 'metric_desc.names-list', size: bigQuerySize } } },
    undefined,
    undefined,
    periodFilters
  );
};
exports.mgetMetricNames = mgetMetricNames;

// --------------------------------------------------------------------------------------------------------------
// For a list of breakout dimension names, get the distinct values for each dimension.
// Returns an object: { "hostname": ["host1", "host2"], "num": ["0", "1", "2"], ... }
mgetBreakoutValues = async function (instance, runIds, source, type, breakoutNames, yearDotMonth) {
  if (!breakoutNames || breakoutNames.length === 0) return {};
  // Build one msearch query per breakout name, each with a terms aggregation
  var jsonArr = [];
  for (var i = 0; i < breakoutNames.length; i++) {
    var req = { query: { bool: { filter: [] } }, size: 0 };
    // Filter by all runIds using a terms query (OR)
    req.query.bool.filter.push({ terms: { 'run.run-uuid': runIds } });
    req.query.bool.filter.push({ term: { 'metric_desc.source': source } });
    req.query.bool.filter.push({ term: { 'metric_desc.type': type } });
    req.aggs = { source: { terms: { field: 'metric_desc.names.' + breakoutNames[i], size: bigQuerySize } } };
    jsonArr.push('{}');
    jsonArr.push(JSON.stringify(req));
  }
  var responses = await esJsonArrRequest(instance, 'metric_desc', '/_msearch', jsonArr, yearDotMonth);
  var result = {};
  for (var i = 0; i < breakoutNames.length; i++) {
    var values = [];
    if (
      responses[i] &&
      responses[i].aggregations &&
      responses[i].aggregations.source &&
      Array.isArray(responses[i].aggregations.source.buckets)
    ) {
      responses[i].aggregations.source.buckets.forEach(function (bucket) {
        values.push(String(bucket.key));
      });
    }
    result[breakoutNames[i]] = values;
  }
  return result;
};
exports.mgetBreakoutValues = mgetBreakoutValues;

// --------------------------------------------------------------------------------------------------------------
getMetricNames = async function (instance, runId, source, type, yearDotMonth) {
  return (await mgetMetricNames(instance, [runId], [source], [type], yearDotMonth))[0];
};
exports.getMetricNames = getMetricNames;

// --------------------------------------------------------------------------------------------------------------
mgetSampleNums = async function (instance, Ids, yearDotMonth) {
  const { flattened: sampleIds, restructure } = flattenWith2DRestructure(Ids);
  const data = await mSearch(
    instance,
    'sample',
    yearDotMonth,
    ['sample.sample-uuid'],
    [sampleIds],
    'sample.num',
    null,
    1
  );
  const flatData = data.map((d) => d[0]);
  return restructure(flatData);
};
exports.mgetSampleNums = mgetSampleNums;

// --------------------------------------------------------------------------------------------------------------
getSampleNum = createGetFromMget(mgetSampleNums, 1, (r) => r[0][0]);
exports.getSampleNum = getSampleNum;

// --------------------------------------------------------------------------------------------------------------
mgetSampleStatuses = async function (instance, Ids, yearDotMonth) {
  const { flattened: sampleIds, restructure } = flattenWith2DRestructure(Ids);
  const data = await mSearch(
    instance,
    'sample',
    yearDotMonth,
    ['sample.sample-uuid'],
    [sampleIds],
    'sample.status',
    null,
    1
  );
  const flatData = data.map((d) => d[0]);
  return restructure(flatData);
};
exports.mgetSampleStatuses = mgetSampleStatuses;

// --------------------------------------------------------------------------------------------------------------
getSampleStatus = createGetFromMget(mgetSampleStatuses, 1, (r) => r[0][0]);
exports.getSampleStatus = getSampleStatus;

// --------------------------------------------------------------------------------------------------------------
mgetPrimaryPeriodId = async function (instance, sampIds, periNames, yearDotMonth) {
  // needs 2D array iterSampleIds: [iter][samp] and 1D array iterPrimaryPeriodNames [iter]
  // returns 2D array [iter][samp]
  if (periNames.length == 1) {
    // Only 1 primary-period-name provided, so assume all sample IDs have same primary-period-name
    for (i = 1; i < sampIds.length; i++) periNames[i] = periNames[0];
  }
  const { flattened: sampleIds, restructure } = flattenWith2DRestructure(sampIds);
  const perSamplePeriNames = sampleIds.map((_, idx) => {
    let cumulative = 0;
    for (let i = 0; i < sampIds.length; i++) {
      if (idx < cumulative + sampIds[i].length) return periNames[i];
      cumulative += sampIds[i].length;
    }
  });
  const data = await mSearch(
    instance,
    'period',
    yearDotMonth,
    ['sample.sample-uuid', 'period.name'],
    [sampleIds, perSamplePeriNames],
    'period.period-uuid',
    null,
    1
  );
  const flatData = data.map((d) => d[0]);
  return restructure(flatData);
};
exports.mgetPrimaryPeriodId = mgetPrimaryPeriodId;

// --------------------------------------------------------------------------------------------------------------
getPrimaryPeriodId = async function (instance, sampId, periName, yearDotMonth) {
  return (await mgetPrimaryPeriodId(instance, [sampId], [periName], yearDotMonth))[0][0];
};
exports.getPrimaryPeriodId = getPrimaryPeriodId;

// --------------------------------------------------------------------------------------------------------------
mgetPeriodRange = async function (instance, periodIds, yearDotMonth) {
  // needs 2D array periodIds: [iter][peri]
  // returns 2D array [iter][samp] of { "begin": x, "end": y }

  // Need to collapse [iter][sample] to 1D array of periodIds, in order to call mSearch()
  var Ids = [];
  var idx = 0;
  for (var i = 0; i < periodIds.length; i++) {
    for (j = 0; j < periodIds[i].length; j++) {
      Ids[idx] = periodIds[i][j];
      idx++;
    }
  }
  var data = await mSearch(instance, 'period', yearDotMonth, ['period.period-uuid'], [Ids], 'period', null, 1);
  // mSearch returns a 2D array, in other words, a list of values (inner array) for each query (outer array)
  // In this case, the queries are 1 per sampleId/periodName (for all iterations ordered), and the list of values
  // happens to be exactly 1 value, the primaryPeriodId.
  var ranges = []; // Will be 2D array of [iter][periIds];
  idx = 0;
  for (var i = 0; i < periodIds.length; i++) {
    if (isUndefined(ranges[i])) {
      ranges[i] = [];
    }
    for (j = 0; j < periodIds[i].length; j++) {
      if (isUndefined(ranges[i][j])) {
        ranges[i][j] = {};
      }
      if (data[idx] && data[idx][0]) {
        ranges[i][j]['begin'] = data[idx][0]['begin'];
        ranges[i][j]['end'] = data[idx][0]['end'];
      }
      idx++;
    }
  }
  return ranges;
};
exports.mgetPeriodRange = mgetPeriodRange;

// --------------------------------------------------------------------------------------------------------------
getPeriodRange = async function (instance, periId, yearDotMonth) {
  return (await mgetPeriodRange(instance, [[periId]], yearDotMonth))[0][0];
};
exports.getPeriodRange = getPeriodRange;

// --------------------------------------------------------------------------------------------------------------
mgetMetricDescs = async function (instance, runIds, yearDotMonth) {
  return await mSearch(
    instance,
    'metric_desc',
    yearDotMonth,
    ['run.run-uuid'],
    [runIds],
    'metric_desc.metric_desc-uuid',
    null,
    bigQuerySize
  );
};

// --------------------------------------------------------------------------------------------------------------
getMetricDescs = createGetFromMget(mgetMetricDescs, 1);
exports.getMetricDescs = getMetricDescs;

// --------------------------------------------------------------------------------------------------------------
mgetMetricDataDocs = async function (instance, metricIds, yearDotMonth) {
  return await mSearch(
    instance,
    'metric_data',
    yearDotMonth,
    ['metric_desc.metric_desc-uuid'],
    [metricIds],
    '',
    null,
    bigQuerySize
  );
};

// --------------------------------------------------------------------------------------------------------------
getMetricDataDocs = createGetFromMget(mgetMetricDataDocs, 1);
exports.getMetricDataDocs = getMetricDataDocs;

// --------------------------------------------------------------------------------------------------------------
mgetMetricSources = async function (instance, runIds, yearDotMonth) {
  return await mSearch(
    instance,
    'metric_desc',
    yearDotMonth,
    ['run.run-uuid'],
    [runIds],
    null,
    { source: { terms: { field: 'metric_desc.source', size: 10000 } } },
    0
  );
};
exports.mgetMetricSources = mgetMetricSources;

// --------------------------------------------------------------------------------------------------------------
mgetMetricTypes = async function (instance, runIds, metricSources, yearDotMonth) {
  return await mSearch(
    instance,
    'metric_desc',
    yearDotMonth,
    ['run.run-uuid', 'metric_desc.source'],
    [runIds, metricSources],
    null,
    { source: { terms: { field: 'metric_desc.type', size: 10000 } } },
    0
  );
};
exports.mgetMetricTypes = mgetMetricTypes;

// --------------------------------------------------------------------------------------------------------------
mgetIterations = async function (instance, runIds, yearDotMonth) {
  return await mSearch(
    instance,
    'iteration',
    yearDotMonth,
    ['run.run-uuid'],
    [runIds],
    'iteration.iteration-uuid',
    null,
    1000,
    [{ 'iteration.num': { order: 'asc', numeric_type: 'long' } }]
  );
};

// --------------------------------------------------------------------------------------------------------------
getIterations = createGetFromMget(mgetIterations, 1);
exports.mgetIterations = mgetIterations;
exports.getIterations = getIterations;

// --------------------------------------------------------------------------------------------------------------
mgetTags = async function (instance, runIds, yearDotMonth) {
  return await mSearch(instance, 'tag', yearDotMonth, ['run.run-uuid'], [runIds], 'tag', null, 1000, null, null, {
    allowTruncatedResults: true
  });
};

// --------------------------------------------------------------------------------------------------------------
getTags = createGetFromMget(mgetTags, 1);
exports.mgetTags = mgetTags;
exports.getTags = getTags;

// --------------------------------------------------------------------------------------------------------------
mgetRunFromIter = async function (instance, iterIds, yearDotMonth) {
  return await mSearch(
    instance,
    'iteration',
    yearDotMonth,
    ['iteration.iteration-uuid'],
    [iterIds],
    'run.run-uuid',
    null,
    1000
  );
};

// --------------------------------------------------------------------------------------------------------------
getRunFromIter = createGetFromMget(mgetRunFromIter, 1, (r) => r[0][0]);
exports.getRunFromIter = getRunFromIter;

// --------------------------------------------------------------------------------------------------------------
mgetRunFromPeriod = async function (instance, periIds, yearDotMonth) {
  return await mSearch(instance, 'period', yearDotMonth, ['period.period-uuid'], [periIds], 'run.run-uuid', null, 1);
};

// --------------------------------------------------------------------------------------------------------------
getRunFromPeriod = createGetFromMget(mgetRunFromPeriod, 1, (r) => r[0][0]);
exports.getRunFromPeriod = getRunFromPeriod;

// --------------------------------------------------------------------------------------------------------------
// For each opensearch instance, get the cdm versions they contain and their indices
getInstancesInfo = async function (instances) {
  for (let inst_idx = 0; inst_idx < instances.length; inst_idx++) {
    var url = 'http://' + instances[inst_idx]['host'] + '/_cat/indices?format=json';
    instances[inst_idx]['online'] = true;
    try {
      const response = await fetch(url, { headers: instances[inst_idx]['header'] });
      if (response.status < 200 || response.status >= 300) {
        console.log('getInstancesInfo(): Host ' + instances[inst_idx]['host'] + ' returned HTTP ' + response.status);
        instances[inst_idx]['online'] = false;
        continue;
      }
      var indices = await response.json();
    } catch (error) {
      console.log(
        'getInstancesInfo(): Failed to reach the host ' + instances[inst_idx]['host'] + ', so not including it'
      );
      instances[inst_idx]['online'] = false;
      continue;
    }
    instances[inst_idx]['indices'] = {};
    for (const index of indices) {
      var name = index['index'];
      if (/^cdm/.exec(name)) {
        debuglog('index:\n' + JSON.stringify(index, null, 2));
        const match = name.match(/^cdm-?(v\d+dev)/);
        const cdmver = match[1];
        if (!Object.keys(instances[inst_idx]['indices']).includes(cdmver)) {
          instances[inst_idx]['indices'][cdmver] = [];
        }
        instances[inst_idx]['indices'][cdmver].push(name);
      }
    }
    if (Object.keys(instances[inst_idx]).includes('ver')) {
      // User has already requested a specific cdm version
      continue;
    }
    if (Object.keys(instances[inst_idx]['indices']).length != 0) {
      // If mulitple versions of indices exist, default to the latest version
      // (this can be overridden with --ver after --host)
      // Note: if you index a new data into a newer CDM version, that will
      // create those indices, and a subsequent query (without --ver) will now
      // default to the newer cdm version.
      var cdmvers = Object.keys(instances[inst_idx]['indices']).sort();
      instances[inst_idx]['ver'] = cdmvers[cdmvers.length - 1];
      continue;
    }
    // There are no cdm indices at all, so we have to pick a default cdm version.
    instances[inst_idx]['ver'] = 'v9dev';
  }
};
exports.getInstancesInfo = getInstancesInfo;

// --------------------------------------------------------------------------------------------------------------
invalidInstance = function (instance) {
  if (!instance['online']) {
    debuglog('invalidInstance(): Not using instance ' + instance['host'] + ' becasue it cannot be reached');
    return true;
  }
  if (!Object.keys(instance).includes('indices') || Object.keys(instance['indices']).length == 0) {
    debuglog(
      'invalidInstance(): Not using instance ' +
        instance['host'] +
        ' becasue it does not have indices for any cdm version'
    );
    return true;
  }
  if (!Object.keys(instance['indices']).includes(instance['ver'])) {
    debuglog(
      'invalidInstance(): Not using instance ' +
        instance['host'] +
        ' becasue the cdm version requested [' +
        instance['ver'] +
        '] is not one of the cdm versions it contains [' +
        Object.keys(instance['indices']) +
        ']'
    );
    return true;
  }
  return false;
};

// --------------------------------------------------------------------------------------------------------------
findYearDotMonthFromRun = async function (instance, runId) {
  // Versions older than v9dev don't have a year and month
  if (instance['ver'] == 'v7dev' || instance['ver'] == 'v8dev') {
    return '';
  }

  var q = { query: { bool: { filter: [{ term: { 'run.run-uuid': runId } }] } } };
  var resp = esRequest(instance, 'run', '/_search', q, '@*');
  var data = JSON.parse(resp.getBody());
  if (data['hits']['hits'].length == 0) {
    return null;
  }
  var index = data['hits']['hits'][0]['_index'];
  var regExp = /(@\d\d\d\d\.\d\d)$/;
  var matches = regExp.exec(index);
  if (matches) {
    return matches[1];
  }
};
exports.findYearDotMonthFromRun = findYearDotMonthFromRun;

// --------------------------------------------------------------------------------------------------------------
// DATE RANGE FUNCTIONS (for limiting index scope in searches)
// --------------------------------------------------------------------------------------------------------------

// Extract unique @YYYY.MM suffixes from the instance's known indices
getAvailableMonths = function (instance) {
  var months = new Set();
  var ver = getCdmVer(instance);
  if (ver == 'v7dev' || ver == 'v8dev') return [];
  var indices = instance['indices'] && instance['indices'][ver] ? instance['indices'][ver] : [];
  for (var i = 0; i < indices.length; i++) {
    var match = indices[i].match(/@(\d{4}\.\d{2})$/);
    if (match) months.add(match[1]);
  }
  return Array.from(months).sort();
};
exports.getAvailableMonths = getAvailableMonths;

// Build a yearDotMonth pattern for a date range.
// start/end are strings like "2025.01". Returns comma-separated suffixes
// like "@2025.01,@2025.02,@2025.03" or "@*" if no range is specified.
// The docType parameter is accepted for backward compatibility but ignored —
// getIndexName expands each suffix with the correct baseName+docType.
buildYearDotMonthRange = function (instance, docType, start, end) {
  if (!start && !end) return '@*';
  var ver = getCdmVer(instance);
  if (ver == 'v7dev' || ver == 'v8dev') return '';

  var available = getAvailableMonths(instance);
  if (available.length === 0) return '@*';

  var filtered = available.filter(function (m) {
    if (start && m < start) return false;
    if (end && m > end) return false;
    return true;
  });

  // If no existing indices match the range, use the start month so the query
  // targets a specific (non-existent) index and returns empty results, rather
  // than falling back to @* which would query all months.
  if (filtered.length === 0) return '@' + (start || end);

  // For a single month, just return @YYYY.MM
  if (filtered.length === 1) return '@' + filtered[0];

  // For multiple months, return comma-separated suffixes.
  // getIndexName will expand each one with baseName+docType.
  return filtered
    .map(function (m) {
      return '@' + m;
    })
    .join(',');
};
exports.buildYearDotMonthRange = buildYearDotMonthRange;

// --------------------------------------------------------------------------------------------------------------
// DISTINCT FIELD VALUE FUNCTIONS (for search dropdowns)
// These use aggregations to return unique values from OpenSearch indices.
// --------------------------------------------------------------------------------------------------------------

getDistinctNames = async function (instance, yearDotMonth) {
  return await mSearch(
    instance,
    'run',
    yearDotMonth,
    [],
    [],
    null,
    { source: { terms: { field: 'run.name', size: 10000 } } },
    0
  );
};
exports.getDistinctNames = getDistinctNames;

// --------------------------------------------------------------------------------------------------------------
getDistinctEmails = async function (instance, yearDotMonth) {
  return await mSearch(
    instance,
    'run',
    yearDotMonth,
    [],
    [],
    null,
    { source: { terms: { field: 'run.email', size: 10000 } } },
    0
  );
};
exports.getDistinctEmails = getDistinctEmails;

// --------------------------------------------------------------------------------------------------------------
getDistinctRunIds = async function (instance, yearDotMonth) {
  return await mSearch(
    instance,
    'run',
    yearDotMonth,
    [],
    [],
    null,
    { source: { terms: { field: 'run.run-uuid', size: 10000 } } },
    0
  );
};
exports.getDistinctRunIds = getDistinctRunIds;

// --------------------------------------------------------------------------------------------------------------
getDistinctBenchmarks = async function (instance, yearDotMonth) {
  return await mSearch(
    instance,
    'run',
    yearDotMonth,
    [],
    [],
    null,
    { source: { terms: { field: 'run.benchmark', size: 10000 } } },
    0
  );
};
exports.getDistinctBenchmarks = getDistinctBenchmarks;

// --------------------------------------------------------------------------------------------------------------
getDistinctTagNames = async function (instance, yearDotMonth) {
  return await mSearch(
    instance,
    'tag',
    yearDotMonth,
    [],
    [],
    null,
    { source: { terms: { field: 'tag.name', size: 10000 } } },
    0
  );
};
exports.getDistinctTagNames = getDistinctTagNames;

// --------------------------------------------------------------------------------------------------------------
getDistinctTagValues = async function (instance, yearDotMonth, tagName) {
  var termKeys = tagName ? ['tag.name'] : [];
  var values = tagName ? [[tagName]] : [];
  return await mSearch(
    instance,
    'tag',
    yearDotMonth,
    termKeys,
    values,
    null,
    { source: { terms: { field: 'tag.val', size: 10000 } } },
    0
  );
};
exports.getDistinctTagValues = getDistinctTagValues;

// --------------------------------------------------------------------------------------------------------------
getDistinctParamArgs = async function (instance, yearDotMonth) {
  return await mSearch(
    instance,
    'param',
    yearDotMonth,
    [],
    [],
    null,
    { source: { terms: { field: 'param.arg', size: 10000 } } },
    0
  );
};
exports.getDistinctParamArgs = getDistinctParamArgs;

// --------------------------------------------------------------------------------------------------------------
getDistinctParamValues = async function (instance, yearDotMonth, paramArg) {
  var termKeys = paramArg ? ['param.arg'] : [];
  var values = paramArg ? [[paramArg]] : [];
  return await mSearch(
    instance,
    'param',
    yearDotMonth,
    termKeys,
    values,
    null,
    { source: { terms: { field: 'param.val', size: 10000 } } },
    0
  );
};
exports.getDistinctParamValues = getDistinctParamValues;

// --------------------------------------------------------------------------------------------------------------
getDistinctPrimaryMetrics = async function (instance, yearDotMonth) {
  return await mSearch(
    instance,
    'iteration',
    yearDotMonth,
    [],
    [],
    null,
    { source: { terms: { field: 'iteration.primary-metric', size: 10000 } } },
    0
  );
};
exports.getDistinctPrimaryMetrics = getDistinctPrimaryMetrics;

// --------------------------------------------------------------------------------------------------------------
// RUN ID LOOKUP FUNCTIONS (for filtering runs by related entities)
// These aggregate run.run-uuid from non-run indices to find which runs match a filter.
// --------------------------------------------------------------------------------------------------------------

getRunIdsByParam = async function (instance, yearDotMonth, paramArg, paramVal) {
  return await mSearch(
    instance,
    'param',
    yearDotMonth,
    ['param.arg', 'param.val'],
    [[paramArg], [paramVal]],
    null,
    { source: { terms: { field: 'run.run-uuid', size: 10000 } } },
    0
  );
};
exports.getRunIdsByParam = getRunIdsByParam;

// --------------------------------------------------------------------------------------------------------------
getRunIdsByTag = async function (instance, yearDotMonth, tagName, tagVal) {
  var termKeys = [];
  var values = [];
  if (tagName) {
    termKeys.push('tag.name');
    values.push([tagName]);
  }
  if (tagVal) {
    termKeys.push('tag.val');
    values.push([tagVal]);
  }
  return await mSearch(
    instance,
    'tag',
    yearDotMonth,
    termKeys,
    values,
    null,
    { source: { terms: { field: 'run.run-uuid', size: 10000 } } },
    0
  );
};
exports.getRunIdsByTag = getRunIdsByTag;

// --------------------------------------------------------------------------------------------------------------
getRunIdsByPrimaryMetric = async function (instance, yearDotMonth, primaryMetric) {
  return await mSearch(
    instance,
    'iteration',
    yearDotMonth,
    ['iteration.primary-metric'],
    [[primaryMetric]],
    null,
    { source: { terms: { field: 'run.run-uuid', size: 10000 } } },
    0
  );
};
exports.getRunIdsByPrimaryMetric = getRunIdsByPrimaryMetric;

// --------------------------------------------------------------------------------------------------------------
// INSTANCE DISCOVERY FUNCTIONS
// --------------------------------------------------------------------------------------------------------------

async function findInstanceForEntity(instances, entityId, testFunc) {
  for (const instance of instances) {
    if (invalidInstance(instance)) {
      debuglog('not a valid instance: ' + JSON.stringify(instance, null, 2));
      continue;
    }
    const result = await testFunc(instance, entityId);
    if (isDefined(result) && (Array.isArray(result) ? result.length > 0 : true)) {
      debuglog('found valid instance: ' + JSON.stringify(instance, null, 2));
      return instance;
    }
  }
  return undefined;
}

// --------------------------------------------------------------------------------------------------------------
findInstanceFromRun = async function (instances, runId) {
  return await findInstanceForEntity(
    instances,
    runId,
    async (instance, runId) => await getIterations(instance, runId, '@*')
  );
};
exports.findInstanceFromRun = findInstanceFromRun;

// --------------------------------------------------------------------------------------------------------------
findInstanceFromPeriod = async function (instances, periId) {
  return await findInstanceForEntity(
    instances,
    periId,
    async (instance, periId) => await getRunFromPeriod(instance, periId, '@*')
  );
};
exports.findInstanceFromPeriod = findInstanceFromPeriod;

// --------------------------------------------------------------------------------------------------------------
mgetParams = async function (instance, iterIds, yearDotMonth) {
  return await mSearch(
    instance,
    'param',
    yearDotMonth,
    ['iteration.iteration-uuid'],
    [iterIds],
    'param',
    null,
    1000,
    null,
    null,
    { allowTruncatedResults: true }
  );
};
exports.mgetParams = mgetParams;

// --------------------------------------------------------------------------------------------------------------
getParams = createGetFromMget(mgetParams, 1);
exports.getParams = getParams;

// --------------------------------------------------------------------------------------------------------------
mgetIterationDoc = async function (instance, iterIds, yearDotMonth) {
  return await mSearch(
    instance,
    'iteration',
    yearDotMonth,
    ['iteration.iteration-uuid'],
    [iterIds],
    '',
    null,
    1000,
    null,
    null,
    { allowTruncatedResults: true }
  );
};

// --------------------------------------------------------------------------------------------------------------
getIterationDoc = createGetFromMget(mgetIterationDoc, 1, (r) => r[0][0]);
exports.getIterationDoc = getIterationDoc;

// --------------------------------------------------------------------------------------------------------------
mgetBenchmarkNameFromIter = async function (instance, Ids, yearDotMonth) {
  return await mSearch(
    instance,
    'iteration',
    yearDotMonth,
    ['iteration.iteration-uuid'],
    [Ids],
    'run.benchmark',
    null,
    1
  );
};

// --------------------------------------------------------------------------------------------------------------
getBenchmarkNameFromIter = createGetFromMget(mgetBenchmarkNameFromIter, 1, (r) => r[0][0]);
exports.getBenchmarkNameFromIter = getBenchmarkNameFromIter;

// --------------------------------------------------------------------------------------------------------------
mgetBenchmarkName = async function (instance, runIds, yearDotMonth) {
  return await mSearch(instance, 'run', yearDotMonth, ['run.run-uuid'], [runIds], 'run.benchmark', null, 1);
};

// --------------------------------------------------------------------------------------------------------------
getBenchmarkName = createGetFromMget(mgetBenchmarkName, 1, (r) => r[0][0]);
exports.mgetBenchmarkName = mgetBenchmarkName;
exports.getBenchmarkName = getBenchmarkName;

// --------------------------------------------------------------------------------------------------------------
mgetRunData = async function (instance, runIds, yearDotMonth) {
  return await mSearch(instance, 'run', yearDotMonth, ['run.run-uuid'], [runIds], '', null, 1000, null, null, {
    allowTruncatedResults: true
  });
};

// --------------------------------------------------------------------------------------------------------------
getRunData = createGetFromMget(mgetRunData, 1);
exports.mgetRunData = mgetRunData;
exports.getRunData = getRunData;

// --------------------------------------------------------------------------------------------------------------
// DATA PROCESSING FUNCTIONS
// --------------------------------------------------------------------------------------------------------------

calcIterMetrics = function (vals) {
  var count = vals.length;
  if (count == 0) return -1;
  var total = vals.reduce((a, b) => a + b, 0);
  var mean = total / count;
  var diff = 0;
  vals.forEach((val) => {
    diff += (mean - val) * (mean - val);
  });
  diff /= count - 1;
  var mstddev = Math.sqrt(diff);
  var mstddevpct = (100 * mstddev) / mean;
  return {
    mean: mean,
    min: Math.min(...vals),
    max: Math.max(...vals),
    stddev: mstddev,
    stddevpct: mstddevpct
  };
};

// --------------------------------------------------------------------------------------------------------------
mgetIterMetrics = async function (instance, iterationIds) {
  var retMsg = '';
  var retCode = 0;
  var results = {};
  var benchmarkNames = consolidateAllArrays(await mgetBenchmarkNameFromIter(instance, iterationIds));
  if (benchmarkNames.length !== 1) {
    retMsg = 'ERROR: The benchmark-name for all iterations was not the same, includes: ' + benchmarkNames;
    retCode = 1;
    return createResponse(retCode, retMsg, { results: results });
  }
  var primaryMetrics = consolidateAllArrays(await mgetPrimaryMetric(instance, iterationIds));
  if (primaryMetrics.length !== 1) {
    retMsg = 'ERROR: The primary-metric for all iterations was not the same, includes: ' + primaryMetrics;
    retCode = 2;
    return createResponse(retCode, retMsg, { results: results });
  }
  var primaryPeriodNames = consolidateAllArrays(await mgetPrimaryPeriodName(instance, iterationIds));
  if (primaryPeriodNames.length !== 1) {
    retMsg = 'ERROR: The primary-period-name for all iterations was not the same, includes: ' + primaryPeriodNames;
    retCode = 3;
    return createResponse(retCode, retMsg, { results: results });
  }
  // Find all of the passing samples, then all of the primary-periods, then get the metric for all of them in one request
  var samples = await mgetSamples(instance, iterationIds); // Samples organized in 2D array, first dimension matching iterationIds
  var samplesByIterId = {};
  var iterIdFromSample = {};
  for (i = 0; i < iterationIds.length; i++) {
    var iterId = iterationIds[i];
    var thisIterSamples = samples[i]; // Array
    samplesByIterId[iterId] = thisIterSamples;
    thisIterSamples.forEach((s) => {
      iterIdFromSample[s] = iterId;
    });
  }
  var consSamples = consolidateAllArrays(samples); // All sample IDs flattened into 1 array
  var consSamplesStatus = await mgetSampleStatuses(instance, consSamples);
  var consPassingSamples = []; // Only passing samples in flattened array
  for (i = 0; i < consSamplesStatus.length; i++) {
    if (consSamplesStatus[i] == 'pass') consPassingSamples.push(consSamples[i]);
  }
  var primaryPeriodIds = await mgetPrimaryPeriodId(instance, consPassingSamples, primaryPeriodNames);
  var periodsBySample = {};
  var sampleIdFromPeriod = {};
  for (i = 0; i < consPassingSamples.length; i++) {
    var sampId = consPassingSamples[i];
    var thisSamplePeriods = primaryPeriodIds[i]; // Array
    periodsBySample[sampId] = thisSamplePeriods;
    thisSamplePeriods.forEach((p) => {
      sampleIdFromPeriod[p] = sampId;
    });
  }
  var consPrimaryPeriodIds = consolidateAllArrays(primaryPeriodIds);
  var periodRanges = await mgetPeriodRange(instance, consPrimaryPeriodIds);
  // Create the sets for getMetricDataSets
  var sets = [];
  var periodsByIteration = {};
  for (i = 0; i < consPrimaryPeriodIds.length; i++) {
    periodId = consPrimaryPeriodIds[i];
    var p = {
      period: periodId,
      source: benchmarkNames[0],
      type: primaryMetrics[0],
      begin: periodRanges[i][0].begin,
      end: periodRanges[i][0].end,
      resolution: 1,
      breakout: []
    };
    sets.push(p);
    periodsByIteration[iterIdFromSample[sampleIdFromPeriod[periodId]]] = p;
  }
  // Returned data should be in same order as consPrimaryPeriodIds
  var resp = await getMetricDataSets(instance, sets);
  if (resp['ret-code'] != 0) {
    return; //TODO: pass ret-code and ret-msg
  }
  var metricDataSets = resp['metric-data-sets'];
  // Build per-iteration results
  var period = consPrimaryPeriodIds[0];
  var sample = sampleIdFromPeriod[period];
  var iter = iterIdFromSample[sample];
  var vals = [];
  // Below relies on the expectation that periods for the same sample are stored contiguously in consPrimaryPeriodIds array
  for (i = 0; i < consPrimaryPeriodIds.length; i++) {
    period = consPrimaryPeriodIds[i];
    sample = sampleIdFromPeriod[period];
    nextIter = iterIdFromSample[sample];
    //if (iter !== iterIdFromSample[sample]) {
    if (iter !== nextIter) {
      // detected next iteration, calc current iteration's metrics
      var thisResult = calcIterMetrics(vals);
      results[iter] = thisResult;
      // now switch to new iteration
      iter = nextIter;
      vals = [];
    }
    // metricDataSets can return metrics with multiple labels, and for each of those, multiple data-samples.
    // In this case, we are expecting a blank label since there is no metric-breakout, and exactly 1 data-sample.
    vals.push(metricDataSets[i][''][0].value);
  }
  var thisResult = calcIterMetrics(vals);
  results[iter] = thisResult;
  return createResponse(retCode, retMsg, { results: results });
};
exports.mgetIterMetrics = mgetIterMetrics;

// --------------------------------------------------------------------------------------------------------------
deleteDocs = function (instance, docTypes, q, yearDotMonth) {
  docTypes.forEach((docType) => {
    debuglog('deleteDocs() q: ' + JSON.stringify(q, null, 2));
    var resp = esRequest(instance, docType, '/_delete_by_query?wait_for_completion=false', q, yearDotMonth);
    var responses = JSON.parse(resp.getBody());
    debuglog(JSON.stringify(responses, null, 2));
  });
};
exports.deleteDocs = deleteDocs;

// --------------------------------------------------------------------------------------------------------------
// For comparing N iterations across 1 or more runs.
buildIterTree = function (
  instance,
  results,
  params,
  tags,
  paramValueByIterAndArg,
  tagValueByIterAndName,
  iterIds,
  dontBreakoutTags,
  dontBreakoutParams,
  omitParams,
  breakoutOrderTags,
  breakoutOrderParams,
  indent
) {
  // params: 2-d hash, {arg}{val}, value = [list of iteration IDs that has this val]
  // tags: 2-d hash, {name}{val}, value = [list of iteration IDs that has this val]

  if (isUndefined(indent)) {
    indent = '';
  }

  var iterNode = {};
  var newParamsJsonStr = JSON.stringify(params);
  var newParams = JSON.parse(newParamsJsonStr);
  var newTagsJsonStr = JSON.stringify(tags);
  var newTags = JSON.parse(newTagsJsonStr);

  // Move any params which have only 1 value to current iterNode
  Object.keys(newParams).forEach((arg) => {
    if (Object.keys(newParams[arg]).length == 1) {
      if (isUndefined(iterNode['params'])) {
        iterNode['params'] = [];
      }
      var val = Object.keys(newParams[arg])[0]; // the one and only value
      var thisParam = { arg: arg, val: val };
      iterNode.params.push(thisParam);
      delete newParams[arg]; // delete all possible values for this arg
    }
  });

  // Move any tags which have only 1 value to current iterNode
  Object.keys(newTags).forEach((name) => {
    if (Object.keys(newTags[name]).length == 1) {
      if (isUndefined(iterNode['tags'])) {
        iterNode['tags'] = [];
      }
      var val = Object.keys(newTags[name])[0]; // the one and only value
      var thisTag = { name: name, val: val };
      iterNode.tags.push(thisTag);
      delete newTags[name]; // delete all possible values for this arg
    }
  });

  if (iterIds.length == 0) {
    console.log(indent + 'FYI, iterIds.length is 0');
  }

  // The child nodes can only be from breaking out one param or one tag
  // The current implementation checks for a param first, and only if there
  // are none, does it try a tag.  The opposite order could also work.

  var args = Object.keys(newParams).filter((x) => !dontBreakoutParams.includes(x));
  if (args.length > 0) {
    // There are multi-val params, so breakout one of them
    var nextArg;
    for (i = 0; i < breakoutOrderParams.length; i++) {
      if (args.includes(breakoutOrderParams[i])) {
        nextArg = breakoutOrderParams[i];
        break;
      }
    }
    if (isUndefined(nextArg)) {
      nextArg = args[0];
    }
    var intersectedIterCount = 0;
    Object.keys(newParams[nextArg]).forEach((val) => {
      const intersectedIterIds = intersectTwoArrays(iterIds, newParams[nextArg][val]);
      const intersectedIterLength = intersectedIterIds.length;
      if (intersectedIterLength == 0) {
      } else {
        intersectedIterCount += intersectedIterLength;
        var newIter;
        var newNewParamsJsonStr = JSON.stringify(newParams);
        var newNewParams = JSON.parse(newNewParamsJsonStr);
        delete newNewParams[nextArg]; // delete all possible values for this arg
        newNewParams[nextArg] = {};
        newNewParams[nextArg][val] = newParams[nextArg][val];
        newIter = buildIterTree(
          instance,
          results,
          newNewParams,
          newTags,
          paramValueByIterAndArg,
          tagValueByIterAndName,
          intersectedIterIds,
          dontBreakoutTags,
          dontBreakoutParams,
          omitParams,
          breakoutOrderTags,
          breakoutOrderParams,
          indent + '  '
        );
        if (isDefined(newIter) && Object.keys(newIter).length > 0) {
          if (isUndefined(iterNode['breakout'])) {
            iterNode['breakout'] = [];
          }
          iterNode['breakout'].push(newIter);
        } else {
          console.log(indent + 'warning: newIter undefined or empty:\n' + JSON.stringify(newIter, null, 2));
        }
      }
    });
    if (iterIds.length !== intersectedIterCount) {
      console.log(
        'ERROR: iterIds.length (' +
          iterIds.length +
          ') and intersectedIterCount (' +
          intersectedIterCount +
          ') do not match for arg: ' +
          nextArg
      );
    }
    return iterNode;
  }

  var names = Object.keys(newTags).filter((x) => !dontBreakoutTags.includes(x));
  if (names.length > 0) {
    // No multi-val params, but have multi-val tags, to breakout one of them
    var nextName;
    for (i = 0; i < breakoutOrderTags.length; i++) {
      if (names.includes(breakoutOrderTags[i])) {
        nextName = breakoutOrderTags[i];
        break;
      }
    }
    if (isUndefined(nextName)) {
      nextName = names[0];
    }
    var intersectedIterCount = 0;
    Object.keys(newTags[nextName]).forEach((val) => {
      const intersectedIterIds = intersectTwoArrays(iterIds, newTags[nextName][val]);
      const intersectedIterLength = intersectedIterIds.length;
      if (intersectedIterLength == 0) {
      } else {
        intersectedIterCount += intersectedIterLength;
        var newIter;
        var newNewTagsJsonStr = JSON.stringify(newTags);
        var newNewTags = JSON.parse(newNewTagsJsonStr);
        delete newNewTags[nextName]; // delete all possible values for this arg
        newNewTags[nextName] = {};
        newNewTags[nextName][val] = newTags[nextName][val];
        newIter = buildIterTree(
          instance,
          results,
          newParams,
          newNewTags,
          paramValueByIterAndArg,
          tagValueByIterAndName,
          intersectedIterIds,
          dontBreakoutTags,
          dontBreakoutParams,
          omitParams,
          breakoutOrderTags,
          breakoutOrderParams,
          indent + '  '
        );
        if (isDefined(newIter) && Object.keys(newIter).length > 0) {
          if (isUndefined(iterNode['breakout'])) {
            iterNode['breakout'] = [];
          }
          iterNode['breakout'].push(newIter);
        } else {
          console.log(indent + 'warning: newIter undefined or empty:\n' + JSON.stringify(newIter, null, 2));
        }
      }
    });
    if (iterIds.length !== intersectedIterCount) {
      console.log(
        indent +
          'ERROR: iterIds.length (' +
          iterIds.length +
          ') and intersectedIterCount (' +
          intersectedIterCount +
          ') do not match for name: ' +
          nextName
      );
    }
    return iterNode;
  }

  // There are no breakouts to create, so we should be at the leaf.  Create the iteration with labels, metrics, etc.
  var iterations = [];
  iterIds.forEach((id) => {
    //var result = getIterMetrics(instance, id);
    //return { "mean": mean, "min": Math.min(...vals), "max": Math.max(...vals), "stddev": mstddev, "stddevpct": mstddevpct };
    var thisIter = {
      id: id,
      labels: '',
      mean: results[id]['mean'],
      stddevpct: results[id]['stddevpct'],
      min: results[id]['min'],
      max: results[id]['max']
    };
    Object.keys(newTags).forEach((name) => {
      if (isDefined(tagValueByIterAndName[id][name])) {
        thisIter['labels'] += ' ' + name + ':' + tagValueByIterAndName[id][name];
      }
    });
    Object.keys(newParams).forEach((arg) => {
      if (isDefined(paramValueByIterAndArg[id][arg])) {
        thisIter['labels'] += ' ' + arg + ':' + paramValueByIterAndArg[id][arg];
      }
    });
    iterations.push(thisIter);
  });
  iterNode['iterations'] = iterations;
  return iterNode;
};

// --------------------------------------------------------------------------------------------------------------
// Generate a txt report for iteration comparisons (uses data from buildIterTree)
reportIters = function (iterTree, indent, count) {
  //if (typeof(indent) == "undefined" || indent == "") {
  //}
  if (isUndefined(count)) {
    count = 0;
  }

  var midPoint = 70;
  var len = 0;

  // Print the params and tags for this subsection
  var tagStr = '';
  if (isDefined(iterTree.tags)) {
    if (iterTree.tags.length == 1) {
      tagStr += iterTree.tags[0].name + ':' + iterTree.tags[0].val;
    } else {
      var separator;
      if (isUndefined(indent) || indent == '') {
        indent = '';
        tagStr = 'All common tags:';
        separator = ' '; // params common to all results at top full width
      } else {
        separator = '\n';
      }
      iterTree.tags.forEach((tag) => {
        tagStr += separator + tag.name + ':' + tag.val;
      });
    }
    tagStr = sprintf('%-' + midPoint + 's', indent + tagStr);
    if (len < tagStr.length) {
      len = tagStr.length;
    }
    process.stdout.write(tagStr + '\n');
    if (isUndefined(indent) || indent == '') {
      console.log('');
    }
  }
  var paramStr = '';
  if (isDefined(iterTree.params)) {
    if (iterTree.params.length == 1) {
      paramStr += iterTree.params[0].arg + ':' + iterTree.params[0].val;
    } else {
      var separator;
      if (isUndefined(indent) || indent == '') {
        indent = '';
        paramStr = 'All common params:';
        separator = ' '; // params common to all results at top full width
      } else {
        separator = '\n';
      }
      iterTree.params.forEach((param) => {
        paramStr += separator + param.arg + ':' + param.val;
      });
    }
    paramStr = sprintf('%-' + midPoint + 's', indent + paramStr);
    if (len < paramStr.length) {
      len = paramStr.length;
    }
    process.stdout.write(paramStr + '\n');
    if (isUndefined(indent) || indent == '') {
      console.log('');
    }
  }

  // Print the headers if this is the first call to reportIters
  if (isUndefined(indent) || indent == '') {
    // print the row names after all common tags/params are printed
    var header = sprintf('\n%' + midPoint + 's' + ' %10s %10s %36s', 'label', 'mean', 'stddevpct', 'iter-id');
    console.log(header);
    indent = '';
  }

  if (isUndefined(iterTree.iterations)) {
    // We are not at the leaf, need to go deeper
    if (isDefined(iterTree.breakout) && iterTree.breakout.length > 0) {
      iterTree.breakout.forEach((iter) => {
        var retCount = reportIters(iter, '  ' + indent, 0);
        count = count + retCount;
      });
      return count;
    } else {
      return count;
    }
  } else {
    // We should be at a leaf of the tree.  Anything in breakout[] should be params or tags which were requested to not break-out
    const sorted = iterTree.iterations.sort((a, b) =>
      a.labels.localeCompare(b.labels, undefined, {
        numeric: true,
        sensitivity: 'base'
      })
    );
    sorted.forEach((i) => {
      count++;
      var metrics = sprintf(
        '%' + midPoint + 's' + ' %10.4f %10.4f %36s',
        i['labels'],
        i['mean'],
        i['stddevpct'],
        i['id']
      );
      console.log(metrics);
    });
    return count;
  }

  return;
};

// --------------------------------------------------------------------------------------------------------------
// getIters(): filter and group iterations, typically for generating comparisons (clustered bar graphs)
getIters = async function (
  instance,
  filterByAge,
  filterByTags,
  filterByParams,
  dontBreakoutTags,
  omitTags,
  dontBreakoutParams,
  omitParams,
  breakoutOrderTags,
  breakoutOrderParams,
  addRuns,
  addIterations
) {
  // Process:
  // 1) Get run.run-uuids from age + benchmark + tag filters
  // 2) From run.run-uuids, get iteration.iteration-uuids
  // 3) Get iteration.iteratoin-uuids from age + benchmark + param filters
  // 4) Intersect iters from #2 and #3
  // 5) Build iteration lookup tables by param and by tag

  var retMsg = '';
  var retCode = 0;
  const now = Date.now();
  var intersectedRunIds = [];
  var jsonArr = [];
  var jsonArr2 = '';
  var indexjson = '';
  var qjson = '';
  var newestDay = now - 1000 * 3600 * 24 * filterByAge.split('-')[0];
  var oldestDay = now - 1000 * 3600 * 24 * filterByAge.split('-')[1];

  var base_q = {
    query: {
      bool: {
        filter: [{ range: { 'run.end': { lte: newestDay } } }, { range: { 'run.begin': { gte: oldestDay } } }]
      }
    },
    _source: 'run.run-uuid',
    size: bigQuerySize
  };
  var base_q_json = JSON.stringify(base_q);

  // Each filter of tagName:tagVal must be a separate query.
  // However, all of these queries can be submitted together via msearch.
  // The responses (a list of run.run-uuids for each query) must be intersected
  // to have only the run.run-uuids that match *all* tag filters.
  console.log('Get all iterations from ' + filterByTags.length + ' tag filters');
  filterByTags.forEach((nameval) => {
    var tag_query = JSON.parse(base_q_json);
    var name = nameval.split(':')[0];
    var val = nameval.split(':')[1];
    var tagNameTerm = { term: { 'tag.name': name } };
    tag_query.query.bool.filter.push(tagNameTerm);
    if (val != 'tag-not-used') {
      var tagValTerm = { term: { 'tag.val': val } };
      tag_query.query.bool.filter.push(tagValTerm);
      jsonArr.push('{"index": "' + getIndexBaseName(instance) + 'tag' + '" }');
      jsonArr.push(JSON.stringify(tag_query));
    } else {
      // Find the run IDs which have this tag name present (value does not matter)
      jsonArr2 += '{"index": "' + getIndexBaseName(instance) + 'tag' + '" }\n';
      jsonArr2 += JSON.stringify(tag_query) + '\n';
    }
  });

  if (jsonArr.length > 0) {
    var responses = await esJsonArrRequest(instance, 'tag', '/_msearch', jsonArr);
    var runIds = [];
    responses.forEach((response) => {
      var theseRunIds = [];
      response.hits.hits.forEach((run) => {
        theseRunIds.push(run._source.run['run-uuid']);
      });
      runIds.push(theseRunIds);
    });
    var intersectedRunIds = intersectAllArrays(runIds);

    if (jsonArr2.length > 0) {
      var responses2 = await esJsonArrRequest(instance, 'tag', '/_msearch', jsonArr2);
      responses2.forEach((response) => {
        response.hits.hits.forEach((run) => {
          if (intersectedRunIds.includes(run._source.run['run-uuid'])) {
            var index = intersectedRunIds.indexOf(run._source.run['run-uuid']);
            if (index != -1) {
              intersectedRunIds.splice(index, 1);
            }
          }
        });
      });
    }
    if (intersectedRunIds.length == 0) {
      console.log(
        'ERROR: The combination of filters used for --filter-by-age and --filter-by-tags yielded 0 iterations.  Try using less restrictive filters'
      );
      process.exit(1);
    }
  }
  // Now we can get all of the iterations for these run.run-uuids
  var iterIdsFromRun = await getIterations(instance, intersectedRunIds);

  // Next, we must find the iterations that match the params filters.
  // We are trying to find iterations that have *all* params filters matching, not just one.
  // Each filter of paramArg:paramVal must be a separate query.
  // However, all of these queries can be submitted together via msearch.
  // The responses (a list of iteration.iteration-uuids for each query) must be intersected
  // to have only the iteration.iteration-uuids that match all param filters.
  console.log('Get all iterations from ' + filterByParams.length + ' param filters');
  jsonArr = [];
  filterByParams.forEach((argval) => {
    var param_query = JSON.parse(base_q_json);
    var arg = argval.split(':')[0];
    var val = argval.split(':')[1];
    param_query._source = 'iteration.iteration-uuid';
    var paramArg = { term: { 'param.arg': arg } };
    param_query.query.bool.filter.push(paramArg);
    if (val != 'param-not-used') {
      var paramVal = { term: { 'param.val': val } };
      param_query.query.bool.filter.push(paramVal);
      jsonArr.push('{"index": "' + getIndexBaseName(instance) + 'param' + '" }');
      jsonArr.push(JSON.stringify(param_query));
    } else {
      // Find the run IDs which have this param name present (value does not matter).
      // Later, we will subtract these iteration IDs from the ones found with ndjson query.
      jsonArr2 += '{"index": "' + getIndexBaseName(instance) + 'param' + '" }\n';
      jsonArr2 += JSON.stringify(param_query) + '\n';
    }
  });

  var iterIdsFromParam = [];
  if (jsonArr.length > 0) {
    var responses = await esJsonArrRequest(instance, 'param', '/_msearch', jsonArr);
    var iterationIds = [];
    responses.forEach((response) => {
      var theseIterationIds = [];
      response.hits.hits.forEach((iteration) => {
        theseIterationIds.push(iteration._source.iteration['iteration-uuid']);
      });
      iterationIds.push(theseIterationIds);
    });
    iterIdsFromParam = intersectAllArrays(iterationIds);

    if (jsonArr2 != '') {
      var responses2 = await esJsonArrRequest(instance, 'tag', '/_msearch', jsonArr2);
      responses2.forEach((response) => {
        response.hits.hits.forEach((hit) => {
          if (iterIdsFromParam.includes(hit._source.iteration['iteration-uuid'])) {
            var index = iterIdsFromParam.indexOf(hit._source.iteration['iteration-uuid']);
            if (index !== -1) {
              iterIdsFromParam.splice(index, 1);
            }
          }
        });
      });
    }
    if (iterIdsFromParam.length == 0) {
      console.log(
        'ERROR: The combination of filters used for --filter-by-age and --filter-by-params yielded 0 iterations.  Try using less restrictive filters'
      );
      process.exit(1);
    }
  }

  // Get the iteration IDs that are common from both tag and param filters
  var allFilterIterIds = [];
  if (iterIdsFromRun.length > 0 && iterIdsFromParam.length > 0) {
    var iterIds = [];
    iterIds.push(iterIdsFromRun);
    iterIds.push(iterIdsFromParam);
    allFilterIterIds = intersectAllArrays(iterIds);
  } else if (iterIdsFromRun.length > 0) {
    allFilterIterIds = iterIdsFromRun;
  } else {
    allFilterIterIds = iterIdsFromParam;
  }

  var allIterIds = allFilterIterIds;

  // Now we can add any iterations from --add-runs and --add-iterations.
  // These options are not subject to the tags and params filters.
  if (isDefined(addRuns) && addRuns != []) {
    var ids = await getIterations(instance, addRuns);
    ids.forEach((id) => {
      if (!allIterIds.includes(id)) {
        allIterIds.push(id);
      }
    });
  }
  if (isDefined(addIterations) && addIterations != []) {
    addIterations.forEach((id) => {
      if (!allIterIds.includes(id)) {
        allIterIds.push(id);
      }
    });
  }

  if (allIterIds.length == 0) {
    console.log(
      'ERROR: The combination of filters used for --filter-by-age --filter-by-params and --filter-by-tags yielded 0 iterations.  Try using less restrictive filters'
    );
    process.exit(1);
  }

  console.log('Total iterations: ' + allIterIds.length);

  console.log('Finding all tag names');
  var iterRunIds = await mgetRunFromIter(instance, allIterIds);
  var iterTags = await mgetTags(instance, iterRunIds);
  var allTagNames = getObjVals(consolidateAllArrays(iterTags), 'name');
  console.log('allTagNames:\n' + JSON.stringify(allTagNames, null, 2));
  console.log('Finding all param args');
  var iterParams = await mgetParams(instance, allIterIds);
  var allParamArgs = getObjVals(consolidateAllArrays(iterParams), 'arg');
  console.log('allParamArgs:\n' + JSON.stringify(allParamArgs, null, 2));

  // Build look-up tables [iterId][param-arg] = param-value and [iterId][tag-name] = tag-value
  console.log('Building param and tag look-up tables');
  var paramValueByIterAndArg = {};
  var tagValueByIterAndName = {};
  var iterations = [];

  //allIterIds.forEach(iter => {
  for (j = 0; j < allIterIds.length; j++) {
    var iter = allIterIds[j];
    //var params = await getParams(instance, iter);
    var params = iterParams[j];
    // Need to consolidate multiple params with same arg but different values
    var paramIdx = {};
    var l = params.length;
    for (var i = 0; i < l; i++) {
      var arg = params[i].arg;
      if (isDefined(paramIdx[arg])) {
        // This param arg was already found, combine this value with exiting param
        var existing_arg_idx = paramIdx[arg];
        params[existing_arg_idx]['val'] += '_' + params[i]['val'];
        params.splice(i, 1);
        l--;
        i--;
      } else {
        paramIdx[arg] = i;
      }
    }
    var tags = iterTags[j];
    var thisIter = { iterId: iter, tags: tags, params: params };
    var loggedParams = [];
    params.forEach((thisParam) => {
      if (isUndefined(paramValueByIterAndArg[iter])) {
        paramValueByIterAndArg[iter] = {};
      }
      if (loggedParams.includes(thisParam['arg'])) {
        console.log(
          'WARNING: param arg ' +
            thisParam['arg'] +
            ' (new value: ' +
            thisParam['val'] +
            ') already processed for iteration ' +
            iter +
            '(old value: ' +
            paramValueByIterAndArg[iter][thisParam['arg']] +
            ')'
        );
        paramValueByIterAndArg[iter][thisParam['arg']] += '_' + thisParam['val'];
        console.log(JSON.stringify(thisParam));
        console.log('WARNING: param value is now ' + paramValueByIterAndArg[iter][thisParam['arg']]);
      } else {
        paramValueByIterAndArg[iter][thisParam['arg']] = thisParam['val'];
        loggedParams.push(thisParam['arg']);
      }
    });
    tags.forEach((thisTag) => {
      if (isUndefined(tagValueByIterAndName[iter])) {
        tagValueByIterAndName[iter] = {};
      }
      tagValueByIterAndName[iter][thisTag['name']] = thisTag['val'];
    });
    iterations.push(thisIter);
  }

  // Find the tag names which are present in every single iteration
  // We can only do "breakouts" if the tag is used everywhere
  console.log('Finding only the tag names which are present in all iterations');
  var notCommonTagNames = [];
  var notCommonParamArgs = [];
  for (j = 0; j < allIterIds.length; j++) {
    var iter = allIterIds[j];
    for (i = 0; i < allTagNames.length; i++) {
      var name = allTagNames[i];
      if (isUndefined(tagValueByIterAndName[iter][name])) {
        if (!notCommonTagNames.includes(name)) {
          notCommonTagNames.push(name);
        }
        var index = allTagNames.indexOf(name);
        if (index !== -1) {
          allTagNames.splice(index, 1);
          i--;
        }
      }
    }
    for (i = 0; i < allParamArgs.length; i++) {
      var arg = allParamArgs[i];
      if (isUndefined(paramValueByIterAndArg[iter][arg])) {
        if (!notCommonParamArgs.includes(arg)) {
          notCommonParamArgs.push(arg);
        }
        var index = allParamArgs.indexOf(arg);
        if (index !== -1) {
          allParamArgs.splice(index, 1);
          i--;
        }
      }
    }
  }

  var commonTagNames = [...allTagNames];
  var commonParamArgs = [...allParamArgs];

  // For the notCommonTagNames, add this tag with a value of "tag-not-used"
  // to any iteration which has this tag missing
  notCommonTagNames.forEach((name) => {
    for (var i = 0; i < iterations.length; i++) {
      var iterId = iterations[i]['iterId'];
      var foundTag = false;
      for (var j = 0; j < iterations[i]['tags'].length; j++) {
        if (iterations[i]['tags'][j]['name'] == name) {
          foundTag = true;
        }
      }
      if (foundTag == false) {
        var newTag = { name: name, val: 'tag-not-used' };
        iterations[i]['tags'].push(newTag);
      }
    }
  });

  // For the notCommonParamArgs, add this param with a value of "param-not-used"
  // to any iteration which has this param missing
  notCommonParamArgs.forEach((arg) => {
    for (var i = 0; i < iterations.length; i++) {
      var iterId = iterations[i]['iterId'];
      var foundParam = false;
      for (var j = 0; j < iterations[i]['params'].length; j++) {
        if (iterations[i]['params'][j]['arg'] == arg) {
          foundParam = true;
        }
      }
      if (foundParam == false) {
        var newParam = { arg: arg, val: 'param-not-used' };
        iterations[i]['params'].push(newParam);
      }
    }
  });

  // Scan iterations to find all different values for each tag and param
  console.log('Finding all different values for each tag and param');
  var tags = {};
  var params = {};
  iterations.forEach((thisIter) => {
    thisIter['tags'].forEach((tag) => {
      if (!omitTags.includes(tag.name)) {
        if (isUndefined(tags[tag.name])) {
          tags[tag.name] = {};
        }
        if (isUndefined(tags[tag.name][tag.val])) {
          tags[tag.name][tag.val] = [];
        }
        tags[tag.name][tag.val].push(thisIter.iterId);
      }
    });

    thisIter.params.forEach((param) => {
      if (!omitParams.includes(param.arg)) {
        if (isUndefined(params[param.arg])) {
          params[param.arg] = {};
        }
        if (isUndefined(params[param.arg][param.val])) {
          params[param.arg][param.val] = [];
        }
        params[param.arg][param.val].push(thisIter.iterId);
      }
    });
  });

  var sortedTagNames = Object.keys(tags).sort((a, b) =>
    a.localeCompare(b, undefined, { numeric: true, sensitivity: 'base' })
  );

  sortedTagNames.forEach((name) => {
    var sortedTagValues = Object.keys(tags[name]).sort((a, b) =>
      a.localeCompare(b, undefined, { numeric: true, sensitivity: 'base' })
    );
  });

  var iterTree = {};
  console.log('allIterIds.length: ' + allIterIds.length);

  // Build a lookup table of iterId->metrics
  var resp = await mgetIterMetrics(instance, allIterIds);
  if (resp['ret-code'] != 0) {
    process.exit(1); /* temporary exit, should do this instead:
    retCode = 1;
    retMsg = 'ERROR: from mgetIterMetrics ' + resp['ret-msg'];
    return { 'ret-code': retCode, 'ret-msg': retMsg }; */
  }
  var results = resp['results'];

  iterTree = buildIterTree(
    instance,
    results,
    params,
    tags,
    paramValueByIterAndArg,
    tagValueByIterAndName,
    allIterIds,
    dontBreakoutTags,
    dontBreakoutParams,
    omitParams,
    breakoutOrderTags,
    breakoutOrderParams
  );
  return iterTree;
};
exports.getIters = getIters;

// --------------------------------------------------------------------------------------------------------------
getDocCount = function (instance, runId, docType, yearDotMonth) {
  var q = { query: { bool: { filter: [{ term: { 'run.run-uuid': runId } }] } } };
  var resp = esRequest(instance, docType, '/_count', q, yearDotMonth);
  var data = JSON.parse(resp.getBody());
  return data.count;
};
exports.getDocCount = getDocCount;

// --------------------------------------------------------------------------------------------------------------
// Traverse a response from a nested aggregation to generate a set of filter terms
// for each metric group.
getMetricGroupTermsFromAgg = function (agg, terms) {
  var value;
  if (agg === null || typeof agg !== 'object') {
    throw new Error('metric descriptor aggregation is missing or malformed');
  }
  if (isUndefined(terms)) {
    terms = '';
  }
  if (isDefined(agg.key)) {
    value = agg.key;
    terms += '"' + value + '"}}';
  }
  var count = 0;
  var metricGroupTerms = new Array();
  Object.keys(agg).forEach((field) => {
    if (/^metric_desc/.exec(field)) {
      if (agg[field] === null || typeof agg[field] !== 'object') {
        throw new Error('metric descriptor aggregation for ' + field + ' is malformed');
      }
      count++;
      if (isDefined(agg[field].buckets)) {
        if (!Array.isArray(agg[field].buckets)) {
          throw new Error('metric descriptor bucket list for ' + field + ' is malformed');
        }
        agg[field].buckets.forEach((bucket) => {
          metricGroupTerms = metricGroupTerms.concat(
            getMetricGroupTermsFromAgg(bucket, terms + ',' + '{"term": {"' + field + '": ')
          );
        });
      }
    }
  });
  if (count > 0) {
    return metricGroupTerms;
  } else {
    metricGroupTerms.push(terms.replace(/^,/, ''));
    return metricGroupTerms;
  }
};
exports.getMetricGroupTermsFromAgg = getMetricGroupTermsFromAgg;

// --------------------------------------------------------------------------------------------------------------
// Parse a breakout entry from either structured object or legacy string format.
// Returns { name, values (array|null), regex (string|null), aggregate (bool) }
function parseBreakoutEntry(entry) {
  if (typeof entry === 'object' && entry !== null && entry.name) {
    return {
      name: entry.name,
      values: entry.values || null,
      regex: entry.regex || null,
      aggregate: !!entry.aggregate
    };
  }
  var parsed = { name: String(entry), values: null, regex: null, aggregate: false };
  var eqMatch = /^([^=]+)=(.+)$/.exec(entry);
  if (eqMatch) {
    parsed.name = eqMatch[1];
    var val = eqMatch[2];
    var regexMatch = /^([rR])(.)(.+)\2$/.exec(val);
    if (regexMatch) {
      parsed.regex = regexMatch[3];
      parsed.aggregate = regexMatch[1] === 'R';
    } else {
      parsed.values = val.split('+');
    }
  }
  return parsed;
}
exports.parseBreakoutEntry = parseBreakoutEntry;

function buildAggregateLabel(bp, maxLen) {
  maxLen = maxLen || 30;
  if (bp.values && bp.values.length > 0) {
    var vals = bp.values.slice().sort(function (a, b) {
      var na = Number(a),
        nb = Number(b);
      if (!isNaN(na) && !isNaN(nb)) return na - nb;
      return a < b ? -1 : a > b ? 1 : 0;
    });
    var allNumeric = vals.every(function (v) {
      return !isNaN(Number(v));
    });
    if (allNumeric) {
      var nums = vals.map(Number);
      var ranges = [];
      var start = nums[0],
        end = nums[0];
      for (var i = 1; i < nums.length; i++) {
        if (nums[i] === end + 1) {
          end = nums[i];
        } else {
          ranges.push(start === end ? String(start) : start + '-' + end);
          start = end = nums[i];
        }
      }
      ranges.push(start === end ? String(start) : start + '-' + end);
      var rangeStr = ranges.join(',');
      if (rangeStr.length <= maxLen) return rangeStr;
    }
    var joined = vals.join(',');
    if (joined.length <= maxLen) return joined;
  }
  if (bp.regex) {
    if (bp.regex.length <= maxLen) return '/' + bp.regex + '/';
  }
  var count = bp.values ? bp.values.length : '?';
  return count + ' values';
}

// --------------------------------------------------------------------------------------------------------------
getBreakoutAggregation = function (source, type, breakout) {
  var agg_str = '{';
  agg_str += '"metric_desc.source": { "terms": { "field": "metric_desc.source"}';
  agg_str += ',"aggs": { "metric_desc.type": { "terms": { "field": "metric_desc.type"}';
  // More nested aggregations are added, one per field found in the breakout
  var field_count = 0;

  if (Array.isArray(breakout)) {
    breakout.forEach((entry) => {
      var bp = parseBreakoutEntry(entry);

      if (!bp.aggregate) {
        agg_str +=
          ',"aggs": { "metric_desc.names.' +
          bp.name +
          '": { "terms": ' +
          '{ "show_term_doc_count_error": true, "size": ' +
          bigQuerySize +
          ',' +
          '"field": "metric_desc.names.' +
          bp.name +
          '" }';
        field_count++;
      }
    });
    while (field_count > 0) {
      agg_str += '}}';
      field_count--;
    }
    //agg_str += '}}}}';
    //return agg_str;
  }
  // add:
  agg_str += '}}}}';
  return agg_str;
};
exports.getBreakoutAggregation = getBreakoutAggregation;

const METRIC_DESCRIPTOR_LIMIT = 'METRIC_DESCRIPTOR_LIMIT';
const METRIC_DESCRIPTOR_INVALID_RESPONSE = 'METRIC_DESCRIPTOR_INVALID_RESPONSE';
const OPENSEARCH_QUERY_FAILED = 'OPENSEARCH_QUERY_FAILED';
const metricDescriptorLimitHint =
  'Reduce the number of breakout dimensions, or constrain a high-cardinality dimension with a value or regex filter. The descriptor partition budget can be raised with CDM_METRIC_DESCRIPTOR_MAX_QUERIES, but larger fan-out can overload OpenSearch.';

function createMetricDescriptorError(code, type, reason, recoveryHint, details) {
  const error = new Error(type + ': ' + reason);
  error.code = code;
  error.details = details || { type: type, reason: reason };
  error.recoveryHint = recoveryHint;
  return error;
}

function metricDescriptorOption(options, key, envName, fallback) {
  const configured = options && isDefined(options[key]) ? options[key] : process.env[envName];
  if (isUndefined(configured)) return fallback;
  const value = Number(configured);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw createMetricDescriptorError(
      'METRIC_DESCRIPTOR_CONFIG',
      'invalid_descriptor_config',
      envName + ' must be a positive integer',
      'Correct the descriptor query limit and retry.'
    );
  }
  return value;
}

function openSearchResponseProblem(response, requireAggregations) {
  if (response === null || isUndefined(response) || typeof response !== 'object') {
    return {
      type: 'missing_response',
      reason: 'OpenSearch returned no response for a descriptor query',
      status: 502
    };
  }
  if (isDefined(response.error) && response.error !== null) {
    const cause = unwrapOpenSearchError(response.error);
    return {
      ...cause,
      type: cause.rootCauseType || cause.topLevelType,
      status: response.status
    };
  }
  if (Number.isFinite(Number(response.status)) && Number(response.status) >= 400) {
    return {
      type: 'opensearch_http_error',
      reason: 'OpenSearch returned HTTP status ' + response.status,
      status: response.status
    };
  }
  // Aggregation-only searches legitimately return terminated_early; the
  // transport rejects only real timeouts (timed_out === true).  Keep this
  // validator in parity so a successful descriptor response is not turned
  // into a 504.
  if (response.timed_out === true) {
    return { type: 'search_timeout', reason: 'OpenSearch descriptor query timed out', status: 504 };
  }
  if (response._shards && Number(response._shards.failed) > 0) {
    return {
      type: 'shard_search_failure',
      reason: firstFailedShardReason(response._shards.failures) || 'OpenSearch descriptor query had failed shards',
      status: 502
    };
  }
  // Descriptor queries are aggregation-only and do not request exact hit
  // totals, so a lower-bound total is expected and must not fail the query.
  // Exact hit totals are enforced by the transport for hit lookups, and
  // hit-count limits have their own explicit handling.
  if (
    requireAggregations &&
    (response.aggregations === null || isUndefined(response.aggregations) || typeof response.aggregations !== 'object')
  ) {
    return {
      type: 'missing_aggregations',
      reason: 'OpenSearch descriptor response did not contain aggregations',
      status: 502
    };
  }
  return null;
}
function descriptorTarget(set) {
  return set && set.source && set.type ? set.source + '::' + set.type : 'metric descriptor';
}

function metricDescriptorProblemError(problem, set) {
  const details = {
    type: problem.type,
    reason: problem.reason,
    status: problem.status
  };
  if (problem.topLevelType !== undefined) details.topLevelType = problem.topLevelType;
  if (problem.rootCauseType !== undefined) details.rootCauseType = problem.rootCauseType;
  if (problem.phase !== undefined) details.phase = problem.phase;
  if (problem.durability !== undefined) details.durability = problem.durability;
  if (problem.bytesWanted !== undefined) details.bytesWanted = problem.bytesWanted;
  if (problem.bytesLimit !== undefined) details.bytesLimit = problem.bytesLimit;

  if (problem.type.includes('too_many_buckets') || String(problem.rootCauseType).includes('too_many_buckets')) {
    return createMetricDescriptorError(
      METRIC_DESCRIPTOR_LIMIT,
      problem.type,
      descriptorTarget(set) + ': ' + problem.reason,
      metricDescriptorLimitHint,
      details
    );
  }
  if (String(problem.rootCauseType).includes('circuit_breaking_exception')) {
    return createMetricDescriptorError(
      OPENSEARCH_CIRCUIT_BREAKER,
      problem.type,
      descriptorTarget(set) + ': ' + problem.reason,
      'OpenSearch heap pressure prevented the descriptor query. Retry after heap usage decreases or reduce breakout cardinality.',
      details
    );
  }
  if (String(problem.rootCauseType).includes('es_rejected_execution_exception')) {
    return createMetricDescriptorError(
      OPENSEARCH_REJECTED_EXECUTION,
      problem.type,
      descriptorTarget(set) + ': ' + problem.reason,
      'OpenSearch rejected the descriptor query because its search thread pool was saturated. Retry after load decreases.',
      details
    );
  }
  const code =
    problem.type === 'missing_aggregations' || problem.type === 'missing_response'
      ? METRIC_DESCRIPTOR_INVALID_RESPONSE
      : OPENSEARCH_QUERY_FAILED;
  return createMetricDescriptorError(
    code,
    problem.type,
    descriptorTarget(set) + ': ' + problem.reason,
    'Check OpenSearch health and the reported error, then retry. If it recurs, reduce the requested breakout scope.',
    details
  );
}

function metricDescriptorFailureResponse(error, set) {
  const normalized =
    error && error.code
      ? error
      : createMetricDescriptorError(
          OPENSEARCH_QUERY_FAILED,
          'metric_descriptor_query_error',
          descriptorTarget(set) + ': ' + (error && error.message ? error.message : String(error)),
          'Check OpenSearch health and the reported error, then retry.',
          { type: 'metric_descriptor_query_error', reason: String(error) }
        );
  return {
    'ret-code': 4,
    'ret-msg': 'ERROR: ' + normalized.message,
    code: normalized.code,
    details: normalized.details,
    recoveryHint: normalized.recoveryHint
  };
}

function descriptorLimitError(type, reason, message, context) {
  const cause = context && context.cause;
  const causeText = cause ? ' OpenSearch reported ' + cause.type + ': ' + cause.reason + '.' : '';
  return createMetricDescriptorError(METRIC_DESCRIPTOR_LIMIT, type, message + causeText, metricDescriptorLimitHint, {
    type: type,
    reason: reason,
    causeType: cause && cause.type,
    causeReason: cause && cause.reason,
    status: cause && cause.status
  });
}

function buildMetricDescriptorFilter(set, extraFilters) {
  const filters = [{ term: { 'metric_desc.source': set.source } }, { term: { 'metric_desc.type': set.type } }];
  const periodFilter = periodScopedMetricDescriptorFilter(set.period);
  if (periodFilter) filters.push(periodFilter);
  if (set.run != null) filters.push({ term: { 'run.run-uuid': set.run } });
  (set.breakout || []).forEach((entry) => {
    const bp = parseBreakoutEntry(entry);
    const field = 'metric_desc.names.' + bp.name;
    if (bp.regex) {
      filters.push({ regexp: { [field]: bp.regex } });
    } else if (bp.values) {
      if (bp.values.length > 1) {
        filters.push({ terms: { [field]: bp.values } });
      } else if (bp.values.length === 1) {
        filters.push({ term: { [field]: bp.values[0] } });
      }
    }
  });
  if (Array.isArray(extraFilters)) filters.push(...extraFilters);
  return filters;
}

function buildMetricDescriptorQuery(set, extraFilters) {
  return {
    query: { bool: { filter: buildMetricDescriptorFilter(set, extraFilters) } },
    size: 0,
    aggs: JSON.parse(getBreakoutAggregation(set.source, set.type, set.breakout))
  };
}

function buildDescriptorTermsQuery(set, field, extraFilters, size) {
  return {
    query: { bool: { filter: buildMetricDescriptorFilter(set, extraFilters) } },
    size: 0,
    aggs: { source: { terms: { field: field, size: size } } }
  };
}

function takeDescriptorRequestBudget(budget, count, set) {
  if (count > budget.remaining) {
    throw descriptorLimitError(
      'descriptor_query_budget_exhausted',
      'partition query budget exhausted',
      descriptorTarget(set) + ': descriptor partitioning would require more than ' + budget.maxQueries + ' queries',
      { cause: budget.cause }
    );
  }
  budget.remaining -= count;
}

async function requestMetricDescriptorQueries(
  instance,
  queries,
  yearDotMonth,
  budget,
  options,
  set,
  chargeBudget = true
) {
  if (chargeBudget) takeDescriptorRequestBudget(budget, queries.length, set);
  const jsonArr = [];
  queries.forEach((query) => {
    jsonArr.push('{}');
    jsonArr.push(JSON.stringify(query));
  });
  let responses;
  try {
    responses = await options.request(instance, 'metric_desc', '/_msearch', jsonArr, yearDotMonth, {
      allowItemErrors: true
    });
  } catch (error) {
    if (
      error &&
      (error.code === OPENSEARCH_CIRCUIT_BREAKER ||
        error.code === OPENSEARCH_REJECTED_EXECUTION ||
        error.code === OPENSEARCH_UPSTREAM_MALFORMED ||
        error.code === OPENSEARCH_TRANSPORT ||
        error.code === OPENSEARCH_SEARCH_TIMEOUT)
    ) {
      throw error;
    }
    if (error && error.code) throw error;
    throw createMetricDescriptorError(
      OPENSEARCH_QUERY_FAILED,
      'descriptor_transport_error',
      descriptorTarget(set) + ': ' + (error && error.message ? error.message : String(error)),
      'Check connectivity to OpenSearch and retry the descriptor query.',
      { type: 'descriptor_transport_error', reason: error && error.message ? error.message : String(error) }
    );
  }
  if (!Array.isArray(responses) || responses.length !== queries.length) {
    const count = Array.isArray(responses) ? responses.length : 0;
    throw createMetricDescriptorError(
      METRIC_DESCRIPTOR_INVALID_RESPONSE,
      'response_count_mismatch',
      descriptorTarget(set) + ': expected ' + queries.length + ' descriptor responses but received ' + count,
      'Retry the query. If it recurs, inspect the OpenSearch _msearch response and server logs.',
      { type: 'response_count_mismatch', reason: 'response count did not match request count' }
    );
  }
  return responses;
}

function getPartitionCandidates(set, partitionedFields) {
  const seen = new Set(partitionedFields || []);
  const candidates = [];
  (set.breakout || []).forEach((entry, order) => {
    const bp = parseBreakoutEntry(entry);
    if (bp.aggregate || seen.has(bp.name)) return;
    seen.add(bp.name);
    candidates.push({ name: bp.name, field: 'metric_desc.names.' + bp.name, order: order });
  });
  return candidates;
}

async function enumeratePartitionCandidates(instance, set, yearDotMonth, candidates, extraFilters, budget, options) {
  const queries = candidates.map((candidate) =>
    buildDescriptorTermsQuery(set, candidate.field, extraFilters, budget.maxQueries + 1)
  );
  const responses = await requestMetricDescriptorQueries(instance, queries, yearDotMonth, budget, options, set);
  return candidates.map((candidate, index) => {
    const response = responses[index];
    const problem = openSearchResponseProblem(response, true);
    if (problem) throw metricDescriptorProblemError(problem, set);
    const termsAgg = response.aggregations.source;
    if (!termsAgg || !Array.isArray(termsAgg.buckets)) {
      throw createMetricDescriptorError(
        METRIC_DESCRIPTOR_INVALID_RESPONSE,
        'missing_terms_aggregation',
        descriptorTarget(set) + ': partition-value response for ' + candidate.name + ' did not contain buckets',
        'Retry the query. If it recurs, inspect the OpenSearch descriptor response.',
        { type: 'missing_terms_aggregation', reason: 'partition-value aggregation had no bucket list' }
      );
    }
    return {
      name: candidate.name,
      field: candidate.field,
      order: candidate.order,
      values: termsAgg.buckets.map((bucket) => bucket.key),
      complete: Number(termsAgg.sum_other_doc_count || 0) === 0
    };
  });
}

function mergeMetricGroupTerms(mergedTerms, terms) {
  terms.forEach((term) => {
    const label = metricGroupTermLabel(term);
    if (!mergedTerms.has(label)) mergedTerms.set(label, term);
  });
}

async function partitionMetricDescriptorSet(instance, set, yearDotMonth, context) {
  if (context.depth > context.budget.maxDepth) {
    throw descriptorLimitError(
      'descriptor_partition_depth_exhausted',
      'partition recursion limit exhausted',
      descriptorTarget(set) + ': descriptor partitioning exceeded ' + context.budget.maxDepth + ' levels',
      context
    );
  }
  const candidates = getPartitionCandidates(set, context.partitionedFields);
  if (candidates.length === 0) {
    throw descriptorLimitError(
      'no_partition_candidates',
      'no unpartitioned breakout dimensions remain',
      descriptorTarget(set) +
        ': OpenSearch bucket limit was reached and no breakout dimension remains available to partition',
      context
    );
  }
  const enumerated = await enumeratePartitionCandidates(
    instance,
    set,
    yearDotMonth,
    candidates,
    context.extraFilters,
    context.budget,
    context.options
  );
  const affordable = enumerated
    .filter(
      (candidate) =>
        candidate.complete && candidate.values.length > 1 && candidate.values.length <= context.budget.remaining
    )
    .sort((left, right) => left.values.length - right.values.length || left.order - right.order);
  if (affordable.length === 0) {
    const summary = enumerated
      .map(
        (candidate) =>
          candidate.name + ':' + (candidate.complete ? candidate.values.length : '>' + candidate.values.length)
      )
      .join(', ');
    throw descriptorLimitError(
      'no_affordable_partition',
      'candidate value cardinality exceeded the remaining query budget',
      descriptorTarget(set) +
        ': no breakout dimension fits the remaining descriptor query budget (' +
        context.budget.remaining +
        '); candidates: ' +
        summary,
      context
    );
  }

  const selected = affordable[0];
  const partitionQueries = selected.values.map((value) =>
    buildMetricDescriptorQuery(set, context.extraFilters.concat([{ term: { [selected.field]: value } }]))
  );
  const responses = await requestMetricDescriptorQueries(
    instance,
    partitionQueries,
    yearDotMonth,
    context.budget,
    context.options,
    set
  );
  const partitionedFields = new Set(context.partitionedFields || []);
  partitionedFields.add(selected.name);
  const mergedTerms = new Map();
  for (let index = 0; index < responses.length; index++) {
    const problem = openSearchResponseProblem(responses[index], true);
    if (problem) {
      if (!problem.type.includes('too_many_buckets')) throw metricDescriptorProblemError(problem, set);
      const nestedTerms = await partitionMetricDescriptorSet(instance, set, yearDotMonth, {
        ...context,
        depth: context.depth + 1,
        partitionedFields: partitionedFields,
        extraFilters: context.extraFilters.concat([{ term: { [selected.field]: selected.values[index] } }])
      });
      mergeMetricGroupTerms(mergedTerms, nestedTerms);
      continue;
    }
    mergeMetricGroupTerms(mergedTerms, getMetricGroupTermsFromAgg(responses[index].aggregations));
  }
  return Array.from(mergedTerms.values());
}

async function collectMetricGroupTermsForSets(instance, sets, yearDotMonth, options) {
  const budget = {
    maxQueries: metricDescriptorOption(options, 'maxQueries', 'CDM_METRIC_DESCRIPTOR_MAX_QUERIES', 128),
    maxDepth: metricDescriptorOption(options, 'maxDepth', 'CDM_METRIC_DESCRIPTOR_MAX_DEPTH', 8),
    remaining: 0
  };
  budget.remaining = budget.maxQueries;
  const request = options && options.request ? options.request : esJsonArrRequest;
  if (typeof request !== 'function') {
    throw createMetricDescriptorError(
      'METRIC_DESCRIPTOR_CONFIG',
      'invalid_descriptor_request',
      'descriptor request implementation must be a function',
      'Correct the descriptor query configuration and retry.'
    );
  }
  const descriptorOptions = { request: request };
  const representativeSet = sets[0];
  const initialQueries = sets.map((set) => buildMetricDescriptorQuery(set, []));
  const initialResponses = await requestMetricDescriptorQueries(
    instance,
    initialQueries,
    yearDotMonth,
    budget,
    descriptorOptions,
    representativeSet,
    false
  );
  const metricGroupTermsSets = [];
  for (let index = 0; index < sets.length; index++) {
    const set = sets[index];
    const problem = openSearchResponseProblem(initialResponses[index], true);
    if (!problem) {
      metricGroupTermsSets.push(getMetricGroupTermsFromAgg(initialResponses[index].aggregations));
      continue;
    }
    if (!problem.type.includes('too_many_buckets')) throw metricDescriptorProblemError(problem, set);
    budget.cause = problem;
    const terms = await partitionMetricDescriptorSet(instance, set, yearDotMonth, {
      depth: 1,
      partitionedFields: new Set(),
      extraFilters: [],
      budget: budget,
      options: descriptorOptions,
      cause: problem
    });
    metricGroupTermsSets.push(terms);
  }
  return metricGroupTermsSets;
}

// --------------------------------------------------------------------------------------------------------------
function metricGroupTermLabel(term) {
  const terms = JSON.parse('[' + term + ']');
  let label = '';
  terms.forEach((thisTerm) => {
    Object.keys(thisTerm.term).forEach((field) => {
      // Source and type are query filters, not part of the displayed label.
      if (field === 'metric_desc.source' || field === 'metric_desc.type') return;
      label += '-' + '<' + thisTerm.term[field] + '>';
    });
  });
  return label.replace(/^-/, '');
}

getMetricGroupTermsByLabel = function (metricGroupTerms) {
  var metricGroupTermsByLabel = {};
  metricGroupTerms.forEach((term) => {
    metricGroupTermsByLabel[metricGroupTermLabel(term)] = term;
  });
  return metricGroupTermsByLabel;
};

function buildMetricGroupTermsSet(set, metricGroupTerms) {
  let metricGroupTermsByLabel = getMetricGroupTermsByLabel(metricGroupTerms);
  const regexpFilters = [];
  const aggregatedPositions = [];
  (set.breakout || []).forEach((entry, bpIdx) => {
    const bp = parseBreakoutEntry(entry);
    if (!bp.aggregate) return;
    if (bp.regex) regexpFilters.push({ field: bp.name, pattern: bp.regex });
    aggregatedPositions.push({ position: bpIdx, segment: '<' + buildAggregateLabel(bp) + '>' });
  });
  if (aggregatedPositions.length > 0) {
    const oldLabels = Object.keys(metricGroupTermsByLabel);
    if (oldLabels.length === 0) {
      const syntheticLabel = aggregatedPositions.map((aggregate) => aggregate.segment).join('-');
      metricGroupTermsByLabel[syntheticLabel] = '';
    } else {
      const updated = {};
      oldLabels.forEach((oldLabel) => {
        const segments = oldLabel.match(/<[^>]*>/g) || [];
        aggregatedPositions.forEach((aggregate) => {
          segments.splice(aggregate.position, 0, aggregate.segment);
        });
        updated[segments.join('-')] = metricGroupTermsByLabel[oldLabel];
      });
      metricGroupTermsByLabel = updated;
    }
  }
  return {
    run: set.run,
    period: set.period,
    termsByLabel: metricGroupTermsByLabel,
    regexpFilters: regexpFilters
  };
}

// --------------------------------------------------------------------------------------------------------------
mgetMetricIdsFromTerms = async function (instance, termsSets, yearDotMonth, requestImpl) {
  requestImpl = requestImpl || esJsonArrRequest;
  const pageSize = positiveIntegerOption('CDM_METRIC_ID_PAGE_SIZE', 1000);
  const maxMetricIds = positiveIntegerOption('CDM_METRIC_ID_MAX', bigQuerySize);

  function buildQuery(termsSet, label, searchAfter) {
    const query = {
      query: { bool: { filter: JSON.parse('[' + termsSet.termsByLabel[label] + ']') } },
      _source: 'metric_desc.metric_desc-uuid',
      size: pageSize,
      track_total_hits: maxMetricIds + 1,
      sort: [{ 'metric_desc.metric_desc-uuid': 'asc' }]
    };
    const periodFilter = periodScopedMetricDescriptorFilter(termsSet.period);
    if (periodFilter) query.query.bool.filter.push(periodFilter);
    if (termsSet.run != null) query.query.bool.filter.push({ term: { 'run.run-uuid': termsSet.run } });
    (termsSet.regexpFilters || []).forEach((regexpFilter) => {
      query.query.bool.filter.push({
        regexp: { ['metric_desc.names.' + regexpFilter.field]: regexpFilter.pattern }
      });
    });
    if (searchAfter !== undefined) query.search_after = searchAfter;
    return query;
  }

  function failure(error) {
    const normalized = metricDescriptorFailureResponse(error, {});
    return {
      'metric-id-sets': [],
      'ret-code': normalized['ret-code'],
      'ret-msg': normalized['ret-msg'],
      code: normalized.code,
      details: normalized.details,
      recoveryHint: normalized.recoveryHint
    };
  }

  const logicalEntries = [];
  const collectedHits = new Map();
  let nextEntryId = 0;
  for (let setIndex = 0; setIndex < termsSets.length; setIndex++) {
    const termsSet = termsSets[setIndex];
    if (termsSet.period == null && termsSet.run == null) {
      return {
        'metric-id-sets': [],
        'ret-code': 1,
        'ret-msg': 'ERROR: mgetMetricIdsFromTerms(), terms[' + setIndex + '] must have either a period-id or run-id'
      };
    }
    for (const label of Object.keys(termsSet.termsByLabel).sort()) {
      const entry = {
        id: nextEntryId++,
        setIndex: setIndex,
        label: label,
        termsSet: termsSet
      };
      logicalEntries.push(entry);
      collectedHits.set(entry.id, []);
    }
  }

  let entries = logicalEntries.map((entry) => ({
    ...entry,
    searchAfter: undefined,
    query: buildQuery(entry.termsSet, entry.label)
  }));

  while (entries.length > 0) {
    const jsonArr = [];
    entries.forEach((entry) => {
      jsonArr.push('{}');
      jsonArr.push(JSON.stringify(entry.query));
    });

    let responses;
    try {
      responses = await requestImpl(instance, 'metric_desc', '/_msearch', jsonArr, yearDotMonth);
    } catch (error) {
      return failure(error);
    }
    if (responses == null) {
      return {
        'metric-id-sets': [],
        'ret-code': 3,
        'ret-msg': 'ERROR: mgetMetricIdsFromTerms() received no response from OpenSearch',
        code: OPENSEARCH_QUERY_FAILED,
        recoveryHint: 'Check connectivity to OpenSearch and retry.'
      };
    }
    if (entries.length !== responses.length) {
      return {
        'metric-id-sets': [],
        'ret-code': 2,
        'ret-msg':
          'ERROR: mgetMetricIdsFromTerms(): number of _msearch responses (' +
          responses.length +
          ') did not match number of requests (' +
          entries.length +
          ')',
        code: METRIC_DESCRIPTOR_INVALID_RESPONSE
      };
    }

    const nextEntries = [];
    for (let responseIndex = 0; responseIndex < responses.length; responseIndex++) {
      const entry = entries[responseIndex];
      const response = responses[responseIndex];
      const problem = openSearchResponseProblem(response, false);
      if (problem) {
        const descriptorFailure = metricDescriptorProblemError(problem, {});
        return failure(descriptorFailure);
      }
      if (response.hits == null || !Array.isArray(response.hits.hits) || !response.hits.total) {
        return {
          'metric-id-sets': [],
          'ret-code': 4,
          'ret-msg': 'ERROR: mgetMetricIdsFromTerms(): OpenSearch response did not contain complete hits',
          code: METRIC_DESCRIPTOR_INVALID_RESPONSE,
          details: { type: 'missing_hits', reason: 'metric ID response did not contain hits' }
        };
      }

      const hits = collectedHits.get(entry.id);
      response.hits.hits.forEach((hit) => hits.push(hit));
      const total = Number(response.hits.total.value);
      if ((response.hits.total.relation || 'eq') !== 'eq') {
        return {
          'metric-id-sets': [],
          'ret-code': 4,
          'ret-msg': 'ERROR: mgetMetricIdsFromTerms(): metric ID count exceeded the configured maximum',
          code: 'METRIC_ID_LIMIT',
          details: {
            type: 'metric_id_limit',
            reason: 'OpenSearch returned a lower-bound total at the configured limit',
            limit: maxMetricIds
          },
          recoveryHint: 'Add a value or regex filter to reduce matching metric descriptors.'
        };
      }
      if (total > maxMetricIds || hits.length > maxMetricIds) {
        return {
          'metric-id-sets': [],
          'ret-code': 4,
          'ret-msg': 'ERROR: mgetMetricIdsFromTerms(): hits exceeded max size of ' + maxMetricIds,
          code: 'METRIC_ID_LIMIT',
          details: { type: 'metric_id_limit', reason: 'metric descriptor hit limit exceeded', limit: maxMetricIds },
          recoveryHint: 'Add a value or regex filter to reduce matching metric descriptors.'
        };
      }

      if (hits.length < total) {
        if (response.hits.hits.length === 0) {
          return {
            'metric-id-sets': [],
            'ret-code': 4,
            'ret-msg': 'ERROR: mgetMetricIdsFromTerms(): pagination made no progress',
            code: METRIC_DESCRIPTOR_INVALID_RESPONSE,
            details: { type: 'pagination_no_progress', reason: 'More hits were expected but the page was empty' }
          };
        }
        const lastHit = response.hits.hits[response.hits.hits.length - 1];
        if (!Array.isArray(lastHit.sort)) {
          return {
            'metric-id-sets': [],
            'ret-code': 4,
            'ret-msg': 'ERROR: mgetMetricIdsFromTerms(): OpenSearch pagination response omitted sort values',
            code: METRIC_DESCRIPTOR_INVALID_RESPONSE,
            details: { type: 'missing_sort_values', reason: 'A full page must include sort values for search_after' }
          };
        }
        nextEntries.push({
          ...entry,
          searchAfter: lastHit.sort,
          query: buildQuery(entry.termsSet, entry.label, lastHit.sort)
        });
      }
    }
    entries = nextEntries;
  }

  const metricIdsSets = termsSets.map((termsSet) => {
    const thisMetricIds = {};
    Object.keys(termsSet.termsByLabel).forEach((label) => {
      thisMetricIds[label] = [];
    });
    return thisMetricIds;
  });
  logicalEntries.forEach((entry) => {
    collectedHits.get(entry.id).forEach((hit) => {
      metricIdsSets[entry.setIndex][entry.label].push(hit._source.metric_desc['metric_desc-uuid']);
    });
  });
  return { 'metric-id-sets': metricIdsSets, 'ret-code': 0, 'ret-msg': '' };
};
exports.mgetMetricIdsFromTerms = mgetMetricIdsFromTerms;

// --------------------------------------------------------------------------------------------------------------
// Before querying for metric data, we must first find out which metric IDs we need
// to query.  There may be one or more groups of these IDs, depending if the user
// wants to "break-out" the metric (by some metadatam like cpu-id, devtype, etc).
// Find the number of groups needed based on the --breakout options, then find out
// what metric IDs belong in each group.
getMetricGroupsFromBreakouts = async function (instance, sets, yearDotMonth, options = {}) {
  var mdStart = Date.now();
  let metricGroupTermsSets;
  try {
    metricGroupTermsSets = await collectMetricGroupTermsForSets(instance, sets, yearDotMonth, options);
  } catch (error) {
    return metricDescriptorFailureResponse(error, sets[0]);
  }
  console.log(
    '[' +
      new Date().toISOString() +
      '] [OS-METRIC-DESC] ' +
      sets.length +
      ' set(s) completed in ' +
      (Date.now() - mdStart) +
      'ms'
  );

  const termsSets = sets.map((set, index) => buildMetricGroupTermsSet(set, metricGroupTermsSets[index]));
  var resp = await mgetMetricIdsFromTerms(instance, termsSets, yearDotMonth, options && options.request);
  if (resp['ret-code'] == 0) {
    return { 'ret-code': 0, 'ret-msg': '', 'metric-id-sets': resp['metric-id-sets'] };
  }
  return {
    'ret-code': resp['ret-code'],
    'ret-msg': resp['ret-msg'],
    'metric-id-sets': resp['metric-id-sets'] || [],
    code: resp.code,
    details: resp.details,
    recoveryHint: resp.recoveryHint
  };
};
exports.getMetricGroupsFromBreakouts = getMetricGroupsFromBreakouts;

// --------------------------------------------------------------------------------------------------------------
getDefaultAggregation = function (instance, run, source, type, yearDotMonth, periodId) {
  var q = {
    size: 1,
    _source: ['metric_desc.default-aggregation'],
    query: {
      bool: {
        filter: [
          { term: { 'run.run-uuid': run } },
          { term: { 'metric_desc.source': source } },
          { term: { 'metric_desc.type': type } }
        ]
      }
    }
  };
  var periodFilter = periodScopedMetricDescriptorFilter(periodId);
  if (periodFilter) q.query.bool.filter.push(periodFilter);
  var validAggregations = ['sum', 'avg', 'max', 'min'];
  var resp = esRequest(instance, 'metric_desc', '/_search', q, yearDotMonth);
  var data = JSON.parse(resp.getBody());
  if (data.hits && data.hits.hits && data.hits.hits.length > 0) {
    var md = data.hits.hits[0]._source.metric_desc;
    if (md && md['default-aggregation']) {
      var agg = md['default-aggregation'];
      if (!validAggregations.includes(agg)) {
        console.log(
          'WARNING: metric_desc for ' +
            source +
            '::' +
            type +
            ' has unrecognized default-aggregation "' +
            agg +
            '", falling back to sum'
        );
        return 'sum';
      }
      return agg;
    }
  }
  return 'sum';
};

// A metric class alone is not sufficient to determine whether an aggregation is
// meaningful: for example, averaging boolean values can represent the true
// fraction. Metric producers can explicitly declare only combinations that are
// invalid for their metric, leaving unusual but intentional overrides to the
// caller's discretion.
getDisallowedAggregations = function (instance, run, source, type, yearDotMonth, periodId) {
  var q = {
    size: 10000,
    _source: ['metric_desc.class', 'metric_desc.disallowed-aggregations'],
    query: {
      bool: {
        filter: [
          { term: { 'run.run-uuid': run } },
          { term: { 'metric_desc.source': source } },
          { term: { 'metric_desc.type': type } }
        ]
      }
    }
  };
  var periodFilter = periodScopedMetricDescriptorFilter(periodId);
  if (periodFilter) q.query.bool.filter.push(periodFilter);
  var resp = esRequest(instance, 'metric_desc', '/_search', q, yearDotMonth);
  var data = JSON.parse(resp.getBody());
  var result = [];
  if (data.hits && data.hits.hits) {
    data.hits.hits.forEach((hit) => {
      var desc = hit._source && hit._source.metric_desc;
      if (desc && Array.isArray(desc['disallowed-aggregations'])) {
        result.push({ class: desc.class, aggregations: desc['disallowed-aggregations'] });
      }
    });
  }
  return result;
};
exports.getDisallowedAggregations = getDisallowedAggregations;

function metricIdChunks(metricIds) {
  const chunkSize = positiveIntegerOption('CDM_METRIC_ID_CHUNK_SIZE', 10000);
  const chunks = [];
  for (let index = 0; index < metricIds.length; index += chunkSize)
    chunks.push(metricIds.slice(index, index + chunkSize));
  return chunks.length > 0 ? chunks : [[]];
}

function requireMetricDataResponse(response, expected, slot) {
  if (!response || typeof response !== 'object') {
    throw createOpenSearchError(
      OPENSEARCH_UPSTREAM_MALFORMED,
      'OpenSearch metric-data response was missing',
      { type: 'missing_response', reason: 'expected a metric-data child response', slot: slot },
      { httpStatus: 502 }
    );
  }
  const problem = openSearchItemProblem(response);
  if (problem) {
    const classification = openSearchErrorClassification(problem);
    if (problem.status !== undefined) classification.httpStatus = problem.status;
    throw createOpenSearchError(
      classification.code,
      'OpenSearch metric-data query failed: ' + problem.reason,
      openSearchErrorDetails(problem, undefined, problem.status, slot),
      classification
    );
  }
  if (expected === 'aggregations') {
    if (!response.aggregations || typeof response.aggregations !== 'object') {
      throw createOpenSearchError(
        OPENSEARCH_UPSTREAM_MALFORMED,
        'OpenSearch metric-data response did not contain aggregations',
        { type: 'missing_aggregations', reason: 'expected aggregations for a metric-data child search', slot: slot },
        { httpStatus: 502 }
      );
    }
  } else if (expected === 'hits') {
    if (!response.hits || !Array.isArray(response.hits.hits) || !response.hits.total) {
      throw createOpenSearchError(
        OPENSEARCH_UPSTREAM_MALFORMED,
        'OpenSearch metric-data response did not contain complete hit data',
        { type: 'missing_hits', reason: 'expected hits, hits.hits, and hits.total', slot: slot },
        { httpStatus: 502 }
      );
    }
  }
}

function aggregateResponseValue(response, aggregation, slot) {
  if (aggregation === 'max' || aggregation === 'min') {
    const aggName = aggregation === 'max' ? 'metric_max' : 'metric_min';
    const agg = response.aggregations[aggName];
    if (!agg) {
      throw createOpenSearchError(
        OPENSEARCH_UPSTREAM_MALFORMED,
        'OpenSearch metric-data response did not contain the ' + aggName + ' aggregation',
        { type: 'missing_aggregation', reason: 'expected ' + aggName, slot: slot },
        { httpStatus: 502 }
      );
    }
    return agg.value === null || agg.value === undefined ? null : Number(agg.value);
  }

  const average = response.aggregations.metric_avg;
  const weight = response.aggregations.total_weight;
  if (!average || !weight) {
    throw createOpenSearchError(
      OPENSEARCH_UPSTREAM_MALFORMED,
      'OpenSearch metric-data response did not contain weighted-average aggregations',
      { type: 'missing_aggregation', reason: 'expected metric_avg and total_weight', slot: slot },
      { httpStatus: 502 }
    );
  }
  const averageValue = average.value;
  const totalWeight = Number(weight.value || 0);
  if (averageValue === null || averageValue === undefined) return { weightedSum: 0, weight: 0 };
  return { weightedSum: Number(averageValue) * totalWeight, weight: totalWeight };
}

function boundaryResponseDocuments(response, limit, slot) {
  if (response.hits.total.relation !== 'eq') {
    throw createOpenSearchError(
      OPENSEARCH_UPSTREAM_MALFORMED,
      'OpenSearch boundary response did not return an exact total',
      { type: 'non_exact_total', reason: 'hits.total.relation was not eq', slot: slot },
      { httpStatus: 502 }
    );
  }
  if (Number(response.hits.total.value) !== response.hits.hits.length) {
    throw createOpenSearchError(
      'OPENSEARCH_QUERY_TRUNCATED',
      'OpenSearch boundary response did not return every matching document',
      {
        type: 'truncated_boundary_hits',
        reason: 'hits.total did not equal returned boundary hits',
        slot: slot,
        total: response.hits.total,
        returned: response.hits.hits.length
      },
      { httpStatus: 413 }
    );
  }
  if (response.hits.hits.length >= limit) {
    throw createOpenSearchError(
      'METRIC_DATA_BOUNDARY_LIMIT',
      'Metric-data boundary query returned more documents than the expected maximum',
      {
        type: 'boundary_document_limit',
        reason: 'Each metric ID is expected to contribute at most two boundary documents',
        slot: slot,
        expectedLimit: limit,
        returned: response.hits.hits.length
      },
      { httpStatus: 422 }
    );
  }
  return response.hits.hits;
}

function reduceMetricWindowResponses(responses, trackers, defaultAggregation) {
  const first = trackers[0];
  const useMaxMin = defaultAggregation === 'max' || defaultAggregation === 'min';
  const windowDuration = first.end - first.begin + 1;
  if (!Number.isSafeInteger(first.numMetricIds) || first.numMetricIds <= 0) {
    throw createOpenSearchError(
      'METRIC_DATA_DATA_QUALITY',
      'Metric-data query has no metric IDs',
      { type: 'empty_metric_id_set', reason: 'A metric label must contain at least one metric ID' },
      { httpStatus: 422 }
    );
  }

  let aggregateWeightedSum = 0;
  const extremeValues = [];
  const partialDocuments = new Map();

  for (let chunkIndex = 0; chunkIndex < first.chunkCount; chunkIndex++) {
    const aggregateSlot = chunkIndex * 2;
    const boundarySlot = aggregateSlot + 1;
    const aggregateTracker = trackers[aggregateSlot];
    const boundaryTracker = trackers[boundarySlot];
    if (
      !aggregateTracker ||
      aggregateTracker.kind !== 'aggregate' ||
      aggregateTracker.chunkIndex !== chunkIndex ||
      !boundaryTracker ||
      boundaryTracker.kind !== 'boundary'
    ) {
      throw createOpenSearchError(
        OPENSEARCH_UPSTREAM_MALFORMED,
        'Metric-data response slots did not match their query trackers',
        { type: 'response_slot_mismatch', reason: 'Expected alternating aggregate and boundary responses' },
        { httpStatus: 502 }
      );
    }

    const aggregateResponse = responses[aggregateSlot];
    const boundaryResponse = responses[boundarySlot];
    requireMetricDataResponse(aggregateResponse, 'aggregations', aggregateSlot);
    requireMetricDataResponse(boundaryResponse, 'hits', boundarySlot);

    if (useMaxMin) {
      const extreme = aggregateResponseValue(aggregateResponse, defaultAggregation, aggregateSlot);
      if (extreme !== null) extremeValues.push(extreme);
    } else {
      const weighted = aggregateResponseValue(aggregateResponse, defaultAggregation, aggregateSlot);
      aggregateWeightedSum += weighted.weightedSum;
    }

    boundaryResponseDocuments(boundaryResponse, boundaryTracker.boundaryLimit, boundarySlot).forEach((hit) => {
      const document = hit && hit._source && hit._source.metric_data;
      if (!document || document.begin === undefined || document.end === undefined || document.value === undefined) {
        throw createOpenSearchError(
          OPENSEARCH_UPSTREAM_MALFORMED,
          'OpenSearch boundary hit did not contain metric-data fields',
          { type: 'missing_metric_data_fields', reason: 'expected begin, end, and value', slot: boundarySlot },
          { httpStatus: 502 }
        );
      }
      if (hit._id === undefined) {
        throw createOpenSearchError(
          OPENSEARCH_UPSTREAM_MALFORMED,
          'OpenSearch boundary hit did not contain a document ID',
          {
            type: 'missing_document_id',
            reason: 'A document ID is required for boundary deduplication',
            slot: boundarySlot
          },
          { httpStatus: 502 }
        );
      }
      partialDocuments.set(hit._id, {
        begin: Number(document.begin),
        end: Number(document.end),
        value: Number(document.value)
      });
    });
  }

  let result;
  if (useMaxMin) {
    partialDocuments.forEach((document) => extremeValues.push(document.value));
    result = extremeValues.length > 0 ? Math[defaultAggregation].apply(null, extremeValues) : 0;
  } else {
    let boundaryWeightedSum = 0;
    partialDocuments.forEach((document) => {
      let documentDuration = document.end - document.begin + 1;
      if (document.begin < first.begin) documentDuration -= first.begin - document.begin;
      if (document.end > first.end) documentDuration -= document.end - first.end;
      if (documentDuration <= 0) {
        throw createOpenSearchError(
          'METRIC_DATA_DATA_QUALITY',
          'Metric-data boundary document did not overlap its query window',
          {
            type: 'invalid_boundary_overlap',
            reason: 'Clipped inclusive duration was not positive',
            documentBegin: document.begin,
            documentEnd: document.end,
            windowBegin: first.begin,
            windowEnd: first.end
          },
          { httpStatus: 422 }
        );
      }
      boundaryWeightedSum += document.value * documentDuration;
    });
    result = (aggregateWeightedSum + boundaryWeightedSum) / (windowDuration * first.numMetricIds);
    if (defaultAggregation !== 'avg') result *= first.numMetricIds;
  }

  return { begin: first.begin, end: first.end, value: result };
}

function reduceMetricDataResponses(responses, trackers, defaultAggregation, valueSets) {
  let index = 0;
  while (index < trackers.length) {
    const tracker = trackers[index];
    if (!tracker || tracker.kind !== 'aggregate') {
      throw createOpenSearchError(
        OPENSEARCH_UPSTREAM_MALFORMED,
        'Metric-data response processing began at a non-aggregate slot',
        { type: 'response_slot_mismatch', reason: 'Expected an aggregate query tracker', slot: index },
        { httpStatus: 502 }
      );
    }
    const responseCount = tracker.chunkCount * 2;
    const groupTrackers = trackers.slice(index, index + responseCount);
    const groupResponses = responses.slice(index, index + responseCount);
    if (groupTrackers.length !== responseCount || groupResponses.length !== responseCount) {
      throw createOpenSearchError(
        OPENSEARCH_UPSTREAM_MALFORMED,
        'Metric-data response group was incomplete',
        { type: 'incomplete_response_group', reason: 'Expected aggregate and boundary responses for every ID chunk' },
        { httpStatus: 502 }
      );
    }
    if (!valueSets[tracker.set]) valueSets[tracker.set] = {};
    if (!valueSets[tracker.set][tracker.label]) valueSets[tracker.set][tracker.label] = [];
    valueSets[tracker.set][tracker.label].push(
      reduceMetricWindowResponses(groupResponses, groupTrackers, defaultAggregation)
    );
    index += responseCount;
  }
}

// --------------------------------------------------------------------------------------------------------------
// From a set of metric_desc ID's, return 1 or more values depending on resolution.
// For each metric ID, there should be exactly 1 metric_desc doc and at least 1 metric_data docs.
// A metric_data doc has a 'value', a 'begin' timestamp, and and 'end' timestamp (also a
// 'duration' to make weighted avgerage queries easier).
// The begin-end time range represented in a metric_data doc are inclusive, and the
// granularity is 1 millisecond.
// For any ID, there should be enough metric_data docs with that ID that have the function's
// 'begin' and 'end' time domain represented with no gap or overlaps.  For example, if this
// function is called with begin=5 and end=1005, and there are 2 metric_data documents [having the same
// metric_id in metricIds], and their respective (begin,end) are (0,500) and (501,2000),
// then there are enough metric_data documents to compute the results.
getMetricDataFromIdsSets = async function (instance, sets, metricGroupIdsByLabelSets, yearDotMonth) {
  const valueSets = [];
  let totalLabels = 0;
  const funcStart = Date.now();
  for (let index = 0; index < metricGroupIdsByLabelSets.length; index++) {
    totalLabels += Object.keys(metricGroupIdsByLabelSets[index]).length;
  }
  const initialResolution = sets[0] ? Number(sets[0].resolution) : 1;
  console.log(
    '[' +
      new Date().toISOString() +
      '] [PERF] getMetricDataFromIdsSets: ' +
      metricGroupIdsByLabelSets.length +
      ' set(s), ' +
      totalLabels +
      ' label(s), resolution=' +
      initialResolution
  );

  for (let setIndex = 0; setIndex < metricGroupIdsByLabelSets.length; setIndex++) {
    const begin = Number(sets[setIndex].begin);
    const end = Number(sets[setIndex].end);
    const resolution = Number(sets[setIndex].resolution);
    const duration = Math.floor((end - begin) / resolution);
    const defaultAggregation = sets[setIndex].defaultAggregation || 'sum';
    valueSets[setIndex] = {};

    // Native statistics reconstruct one exact timeline and resample it, avoiding
    // the legacy resolution-query path and a second fetch of the same documents.
    if (sets[setIndex].distributionStats) {
      valueSets[setIndex] = { distributionStats: {} };
      const sortedNativeLabels = Object.keys(metricGroupIdsByLabelSets[setIndex]).sort();
      const nativeStatsConcurrency = 4;
      for (let nativeStart = 0; nativeStart < sortedNativeLabels.length; nativeStart += nativeStatsConcurrency) {
        const nativeLabels = sortedNativeLabels.slice(nativeStart, nativeStart + nativeStatsConcurrency);
        const nativeResults = await Promise.all(
          nativeLabels.map(async (label) => {
            const native = await getNativeMetricStats(
              instance,
              metricGroupIdsByLabelSets[setIndex][label],
              begin,
              end,
              defaultAggregation,
              sets[setIndex].distributionStats,
              yearDotMonth,
              { includeTimeline: true }
            );
            return {
              label: label,
              values: resampleTimeline(native.timeline, begin, end, resolution, defaultAggregation),
              stats: native.stats
            };
          })
        );
        nativeResults.forEach((result) => {
          valueSets[setIndex][result.label] = result.values;
          valueSets[setIndex].distributionStats[result.label] = result.stats;
        });
      }
      continue;
    }

    const timeRangeTemplates = [];
    let thisBegin = begin;
    let thisEnd = begin + duration;
    while (true) {
      const windowBegin = thisBegin;
      const windowEnd = thisEnd;
      const aggregateQuery = (metricIds) => {
        const filters = [
          { range: { 'metric_data.end': { lte: windowEnd } } },
          { range: { 'metric_data.begin': { gte: windowBegin } } },
          { terms: { 'metric_desc.metric_desc-uuid': metricIds } }
        ];
        let aggs;
        if (defaultAggregation === 'max') {
          aggs = { metric_max: { max: { field: 'metric_data.value' } } };
        } else if (defaultAggregation === 'min') {
          aggs = { metric_min: { min: { field: 'metric_data.value' } } };
        } else {
          aggs = {
            metric_avg: {
              weighted_avg: { value: { field: 'metric_data.value' }, weight: { field: 'metric_data.duration' } }
            },
            total_weight: { sum: { field: 'metric_data.duration' } }
          };
        }
        return { size: 0, query: { bool: { filter: filters } }, aggs: aggs };
      };

      // One boundary search returns documents that overlap the window and cross
      // either boundary. Replacing the two former end/begin searches avoids both
      // duplicate work for a document spanning both boundaries and the very large
      // fixed top-hits collector used by the old bigQuerySize requests.
      const boundaryQuery = (metricIds) => {
        const boundaryLimit = metricIds.length * 2 + 1;
        return {
          size: boundaryLimit,
          track_total_hits: boundaryLimit,
          _source: ['metric_data.begin', 'metric_data.end', 'metric_data.value'],
          query: {
            bool: {
              filter: [
                { range: { 'metric_data.end': { gte: windowBegin } } },
                { range: { 'metric_data.begin': { lte: windowEnd } } },
                { terms: { 'metric_desc.metric_desc-uuid': metricIds } },
                {
                  bool: {
                    should: [
                      { range: { 'metric_data.begin': { lt: windowBegin } } },
                      { range: { 'metric_data.end': { gt: windowEnd } } }
                    ],
                    minimum_should_match: 1
                  }
                }
              ]
            }
          }
        };
      };

      timeRangeTemplates.push({
        thisBegin: thisBegin,
        thisEnd: thisEnd,
        aggregateQuery: aggregateQuery,
        boundaryQuery: boundaryQuery
      });
      thisBegin = thisEnd + 1;
      thisEnd += duration + 1;
      if (thisEnd > end) thisEnd = end;
      if (thisBegin > thisEnd) break;
    }

    const sortedKeys = Object.keys(metricGroupIdsByLabelSets[setIndex]).sort();
    let jsonArr = [];
    let jsonArrTracker = [];
    const flushLabelsEvery = positiveIntegerOption('CDM_METRIC_DATA_LABEL_BATCH_SIZE', 10);

    for (let labelIndex = 0; labelIndex < sortedKeys.length; labelIndex++) {
      const label = sortedKeys[labelIndex];
      const metricIds = metricGroupIdsByLabelSets[setIndex][label];
      const chunks = metricIdChunks(metricIds);

      for (let templateIndex = 0; templateIndex < timeRangeTemplates.length; templateIndex++) {
        const template = timeRangeTemplates[templateIndex];
        chunks.forEach((metricIdChunk, chunkIndex) => {
          const boundaryLimit = metricIdChunk.length * 2 + 1;
          jsonArr.push('{}', JSON.stringify(template.aggregateQuery(metricIdChunk)));
          jsonArrTracker.push({
            kind: 'aggregate',
            label: label,
            set: setIndex,
            begin: template.thisBegin,
            end: template.thisEnd,
            numMetricIds: metricIds.length,
            chunkCount: chunks.length,
            chunkIndex: chunkIndex,
            boundaryLimit: boundaryLimit
          });
          jsonArr.push('{}', JSON.stringify(template.boundaryQuery(metricIdChunk)));
          jsonArrTracker.push({
            kind: 'boundary',
            label: label,
            set: setIndex,
            begin: template.thisBegin,
            end: template.thisEnd,
            numMetricIds: metricIds.length,
            chunkCount: chunks.length,
            chunkIndex: chunkIndex,
            boundaryLimit: boundaryLimit
          });
        });
      }

      const lastLabelInSet = labelIndex + 1 >= sortedKeys.length;
      const shouldFlush = lastLabelInSet || (labelIndex + 1) % flushLabelsEvery === 0;
      if (shouldFlush && jsonArr.length > 0) {
        const esStart = Date.now();
        const responses = await esJsonArrRequest(instance, 'metric_data', '/_msearch', jsonArr, yearDotMonth);
        reduceMetricDataResponses(responses, jsonArrTracker, defaultAggregation, valueSets);
        console.log(
          '[' +
            new Date().toISOString() +
            '] [PERF] metric-data batch: labels=' +
            Math.min(flushLabelsEvery, labelIndex + 1) +
            ', child-searches=' +
            responses.length +
            ', elapsed=' +
            (Date.now() - esStart) +
            'ms'
        );
        jsonArr = [];
        jsonArrTracker = [];
      }
    }
  }

  console.log(
    '[' + new Date().toISOString() + '] [PERF] getMetricDataFromIdsSets total: ' + (Date.now() - funcStart) + 'ms'
  );
  return valueSets;
};
exports.getMetricDataFromIdsSets = getMetricDataFromIdsSets;

// Stream the documents needed to reconstruct one native aggregate timeline.
// This is deliberately separate from getMetricDataFromIdsSets(): resolution
// bucketing can use aggregations, while native statistics must see every
// boundary where any selected metric ID changes value.
async function getNativeMetricStats(
  instance,
  metricIds,
  begin,
  end,
  aggregation,
  requestedStats,
  yearDotMonth,
  options = {}
) {
  validateRequestedStats(requestedStats);
  const maxDocuments = options.maxDocuments || nativeStatsLimit('CDM_NATIVE_STATS_MAX_DOCUMENTS', 250000);
  const maxIntervals = options.maxIntervals || nativeStatsLimit('CDM_NATIVE_STATS_MAX_INTERVALS', 500000);
  const maxRuntimeMs = options.maxRuntimeMs || nativeStatsLimit('CDM_NATIVE_STATS_MAX_RUNTIME_MS', 300000);
  const pageSize = options.pageSize || nativeStatsLimit('CDM_NATIVE_STATS_PAGE_SIZE', 1000);
  const indexName = options.indexName || getIndexName('metric_data', instance, yearDotMonth);
  const baseUrl = 'http://' + instance.host;
  const headers = instance.header || { 'Content-Type': 'application/json' };
  const fetchImpl = options.fetch || fetch;
  let pitId;
  const deadline = Date.now() + maxRuntimeMs;

  async function send(method, url, body) {
    const response = await fetchImpl(url, {
      method: method,
      headers: headers,
      body: body === undefined ? undefined : JSON.stringify(body)
    });
    if (!response.ok) {
      throw new Error('OpenSearch request failed with HTTP status ' + response.status);
    }
    return response.json();
  }

  try {
    let pit;
    try {
      pit = await send('POST', baseUrl + '/' + indexName + '/_search/point_in_time?keep_alive=1m', {});
    } catch (error) {
      error.code = 'NATIVE_STATS_PIT_UNSUPPORTED';
      error.message =
        'native distribution statistics require OpenSearch Point-in-Time search support: ' + error.message;
      throw error;
    }
    pitId = pit.pit_id || pit.id;
    if (!pitId) {
      const error = new Error('OpenSearch did not return a point-in-time ID');
      error.code = 'NATIVE_STATS_PIT_UNSUPPORTED';
      throw error;
    }

    const documentsById = {};
    let searchAfter;
    let documentCount = 0;
    let firstPage = true;
    while (true) {
      if (Date.now() > deadline) {
        const error = new Error('native distribution statistics processing time limit exceeded');
        error.code = 'NATIVE_STATS_LIMIT';
        throw error;
      }
      const query = {
        size: pageSize,
        track_total_hits: firstPage ? maxDocuments + 1 : false,
        pit: { id: pitId, keep_alive: '1m' },
        sort: [{ 'metric_data.begin': 'asc' }, { 'metric_data.end': 'asc' }, { 'metric_desc.metric_desc-uuid': 'asc' }],
        docvalue_fields: [
          { field: 'metric_desc.metric_desc-uuid' },
          { field: 'metric_data.begin', format: 'epoch_millis' },
          { field: 'metric_data.end', format: 'epoch_millis' },
          { field: 'metric_data.value' }
        ],
        _source: false,
        query: {
          bool: {
            filter: [
              { range: { 'metric_data.end': { gte: begin } } },
              { range: { 'metric_data.begin': { lte: end } } },
              { terms: { 'metric_desc.metric_desc-uuid': metricIds } }
            ]
          }
        }
      };
      if (searchAfter) query.search_after = searchAfter;

      const response = await send('POST', baseUrl + '/_search', query);
      const total = response.hits && response.hits.total;
      if (firstPage && total && total.value > maxDocuments) {
        const error = new Error('native distribution statistics document limit exceeded');
        error.code = 'NATIVE_STATS_LIMIT';
        throw error;
      }

      const hits = (response.hits && response.hits.hits) || [];
      documentCount += hits.length;
      if (documentCount > maxDocuments) {
        const error = new Error('native distribution statistics document limit exceeded');
        error.code = 'NATIVE_STATS_LIMIT';
        throw error;
      }
      hits.forEach((hit) => {
        const fields = hit.fields || {};
        const valueOf = (name) => {
          const values = fields[name];
          return Array.isArray(values) ? values[0] : values;
        };
        const metricId = valueOf('metric_desc.metric_desc-uuid');
        if (!documentsById[metricId]) documentsById[metricId] = [];
        documentsById[metricId].push({
          begin: Number(valueOf('metric_data.begin')),
          end: Number(valueOf('metric_data.end')),
          value: Number(valueOf('metric_data.value'))
        });
      });

      if (hits.length < pageSize) break;
      searchAfter = hits[hits.length - 1].sort;
      if (!searchAfter) throw new Error('OpenSearch response did not include sort values for search_after');
      firstPage = false;
    }

    metricIds.forEach((metricId) => {
      if (!documentsById[metricId]) {
        const error = new Error('native distribution statistics missing metric ID ' + metricId);
        error.code = 'NATIVE_STATS_DATA_QUALITY';
        throw error;
      }
    });
    const timeline = reconstructTimeline(documentsById, Number(begin), Number(end), aggregation, { maxIntervals });
    const stats = calculateDistributionStats(timeline, requestedStats);
    return options.includeTimeline ? { timeline: timeline, stats: stats } : stats;
  } finally {
    if (pitId) {
      try {
        await send('DELETE', baseUrl + '/_search/point_in_time', { pit_id: pitId });
      } catch (error) {
        console.error('Failed to close OpenSearch point-in-time: ' + error.message);
      }
    }
  }
}

exports.getNativeMetricStats = getNativeMetricStats;

// --------------------------------------------------------------------------------------------------------------
// Generates 1 or more values for 1 or more groups for a metric of a particular source
// (tool or benchmark) and type (iops, l2-Gbps, ints/sec, etc).
// - The breakout determines if the metric is broken out into groups -if it is empty,
//   there is only 1 group.
// - The resolution determines the number of values for each group.  If you just need
//   a single average for the metric group, the resolution should be 1.
// - perId is optional, but should be used for benchmark metrics, as those metrics are
//   attributed to a period
// - The begin and end control the time domain, and must be within the time domain
//   from this [benchmark-iteration-sample-]period (from doc which contains the periId)
//   *if* the metric is from a benchmark.  If you want to query for corresponding
//   tool data, use the same begin and end as the benchmark-iteration-sample-period.
getMetricDataSets = async function (instance, sets, yearDotMonth) {
  var retCode = 0;
  var retMsg = '';
  for (var i = 0; i < sets.length; i++) {
    // Keep the public request spelling hyphenated while accepting the internal
    // camelCase form used by the query library during validation.
    if (isDefined(sets[i]['allow-incompatible-aggregation'])) {
      sets[i].allowIncompatibleAggregation = sets[i]['allow-incompatible-aggregation'];
    }
    // If a begin and end are not defined, get it from the period.begin & period.end.
    // If a begin and/or end are not defined, and the period is not defined, error out.
    // If a run is not defined, get it from the period.
    // If a run and period are not defined, error out.
    if (isUndefined(sets[i].run)) {
      if (isDefined(sets[i].period)) {
        sets[i].run = await getRunFromPeriod(instance, sets[i].period, yearDotMonth);
      } else {
        retMsg = 'ERROR: run and period was not defined';
        retCode = 1;
        return { 'data-sets': [], 'ret-code': retCode, 'ret-msg': retMsg };
      }
    }
    var periodRange;
    if (isUndefined(sets[i].begin)) {
      if (isDefined(sets[i].period)) {
        periodRange = await getPeriodRange(instance, sets[i].period, yearDotMonth);
        sets[i]['begin'] = periodRange['begin'];
      } else {
        retMsg = 'ERROR: begin is not defined or a period ID was not defined';
        retCode = 2;
        return { 'data-sets': [], 'ret-code': retCode, 'ret-msg': retMsg };
      }
    }
    if (isUndefined(sets[i].end)) {
      if (isDefined(sets[i].period)) {
        if (isUndefined(periodRange)) {
          periodRange = await getPeriodRange(instance, sets[i].period, yearDotMonth);
        }
        sets[i].end = periodRange.end;
      } else {
        retMsg = 'ERROR: end is not defined or a period was not defined';
        retCode = 2;
        return { 'data-sets': [], 'ret-code': retCode, 'ret-msg': retMsg };
      }
    }
    // Keep the period for descriptor selection. Period-scoped queries include
    // descriptors attached to this period and periodless continuous tool metrics,
    // while excluding descriptors attached to other benchmark periods.
  }

  // Rearrange data to call getMetricNames
  var runIds = [];
  var sources = [];
  var types = [];
  for (var i = 0; i < sets.length; i++) {
    runIds[i] = sets[i].run;
    sources[i] = sets[i].source;
    types[i] = sets[i].type;
  }

  // Ensure the metric sources exist in each set
  var metricSources = await mgetMetricSources(instance, runIds, yearDotMonth);
  for (var i = 0; i < sets.length; i++) {
    if (!metricSources[i].includes(sets[i].source)) {
      retMsg = 'ERROR: the metric-source [' + sets[i].source + '] was not found in run [' + sets[i].run + ']\n';
      retMsg += 'The available sources for this run are: ' + metricSources[i];
      retCode = 1;
      return { 'ret-code': retCode, 'ret-msg': retMsg };
    }
  }

  // Ensure the metric types exist for the sources in each set
  var metricTypes = await mgetMetricTypes(instance, runIds, sources, yearDotMonth);
  for (var i = 0; i < sets.length; i++) {
    if (!metricTypes[i].includes(sets[i].type)) {
      retMsg =
        'ERROR: the metric-type [' +
        sets[i].type +
        '] was not found for metric source [' +
        sets[i].source +
        '] in run [' +
        sets[i].run +
        ']\n';
      retMsg += 'The available types for this run and source are: ' + metricTypes[i];
      retCode = 1;
      return { 'ret-code': retCode, 'ret-msg': retMsg };
    }
  }

  var periodIds = sets.map((set) => set.period);
  var setBreakouts = await mgetMetricNames(instance, runIds, sources, types, yearDotMonth, periodIds);

  // Ensure that any breakouts are available for each set
  for (var i = 0; i < sets.length; i++) {
    if (isDefined(sets[i].breakout)) {
      for (var j = 0; j < sets[i].breakout.length; j++) {
        var breakout = parseBreakoutEntry(sets[i].breakout[j]).name;
        if (!setBreakouts[i].includes(breakout)) {
          retMsg +=
            'ERROR: the breakout [' +
            breakout +
            '] was not found for [' +
            sets[i].source +
            '::' +
            sets[i].type +
            '] in run [' +
            sets[i].run +
            ']\n';
          retCode = 1;
        }
      }
      if (retCode == 1) {
        retMsg += 'The available breakouts for this run and source are: ' + setBreakouts[i];
      }
    }
  }
  if (retCode == 1) {
    return { 'ret-code': retCode, 'ret-msg': retMsg };
  }

  var resp = await getMetricGroupsFromBreakouts(instance, sets, yearDotMonth);
  if (resp['ret-code'] != 0) {
    retMsg = 'ERROR: getMetricDataSets(): ' + resp['ret-msg'];
    retCode = resp['ret-code'];
    return {
      'ret-code': retCode,
      'ret-msg': retMsg,
      code: resp.code,
      details: resp.details,
      recoveryHint: resp.recoveryHint
    };
  }
  var metricGroupIdsByLabelSets = resp['metric-id-sets'];

  // Reject only combinations explicitly declared invalid by the metric
  // definition. A caller can bypass this check when the unusual aggregation
  // is intentional.
  for (var idx = 0; idx < sets.length; idx++) {
    if (sets[idx].aggregation && !sets[idx].allowIncompatibleAggregation) {
      var disallowed = getDisallowedAggregations(
        instance,
        sets[idx].run,
        sets[idx].source,
        sets[idx].type,
        yearDotMonth,
        sets[idx].period
      );
      var invalid = disallowed.filter((entry) => entry.aggregations.includes(sets[idx].aggregation));
      if (invalid.length > 0) {
        var classes = invalid
          .map((entry) => entry.class)
          .filter((value, position, values) => value && values.indexOf(value) === position)
          .join(', ');
        retMsg =
          'ERROR: aggregation [' +
          sets[idx].aggregation +
          '] is disallowed for [' +
          sets[idx].source +
          '::' +
          sets[idx].type +
          ']';
        if (classes) retMsg += ' (metric class: ' + classes + ')';
        retMsg += '. Use allow-incompatible-aggregation to run this query when the combination is intentional.';
        return { 'ret-code': 4, 'ret-msg': retMsg, code: 'INCOMPATIBLE_AGGREGATION' };
      }
    }
  }

  // Check if any regex filters resulted in zero matches
  for (var idx = 0; idx < metricGroupIdsByLabelSets.length; idx++) {
    if (Object.keys(metricGroupIdsByLabelSets[idx]).length === 0) {
      // This set has no metric groups - check if it was due to a regex or value filter
      var regexFilters = [];
      sets[idx].breakout.forEach((entry) => {
        var bp = parseBreakoutEntry(entry);
        if (bp.regex) {
          regexFilters.push({ field: bp.name, pattern: bp.regex });
        } else if (bp.values) {
          regexFilters.push({ field: bp.name, pattern: bp.values.join('+') });
        }
      });

      if (regexFilters.length > 0) {
        // Build helpful error message
        retMsg =
          'No metrics found matching the specified filter(s) for source=' +
          sets[idx].source +
          ', type=' +
          sets[idx].type;
        regexFilters.forEach((rf) => {
          retMsg += '\n  Regex filter ' + rf.field + '=' + rf.pattern + ' did not match any values.';
        });
        retMsg += '\nPlease verify:';
        retMsg += '\n  1. The regex pattern is correct';
        retMsg += '\n  2. Metrics exist for this source/type with the specified field';
        retMsg += '\n  3. The field values match the pattern';
        retCode = 1;
        return { 'ret-code': retCode, 'ret-msg': retMsg };
      }
      // If no regex filters, continue with existing error handling
    }
  }

  for (var idx = 0; idx < sets.length; idx++) {
    if (sets[idx].aggregation) {
      sets[idx].defaultAggregation = sets[idx].aggregation;
    } else {
      sets[idx].defaultAggregation = getDefaultAggregation(
        instance,
        sets[idx].run,
        sets[idx].source,
        sets[idx].type,
        yearDotMonth,
        sets[idx].period
      );
    }
  }

  var dataSets = await getMetricDataFromIdsSets(instance, sets, metricGroupIdsByLabelSets, yearDotMonth);

  if (dataSets.length != sets.length) {
    retMsg =
      'ERROR: number of generated data sets (' +
      dataSets.length +
      ') does not match the number of metric query sets (' +
      sets.length +
      ')';
    retCode = 1;
    return { 'ret-code': retCode, 'ret-msg': retMsg };
  }

  for (var i = 0; i < sets.length; i++) {
    // Rearrange the actual data into 'values' section
    Object.keys(dataSets[i])
      .filter((label) => label !== 'distributionStats')
      .forEach((label) => {
        if (isUndefined(dataSets[i].values)) {
          dataSets[i].values = {};
        }
        dataSets[i].values[label] = dataSets[i][label];
        delete dataSets[i][label];
      });
    // Build the label-decoder and the remaining breakouts
    dataSets[i].usedBreakouts = sets[i].breakout;
    dataSets[i].valueSeriesLabelDecoder = '';
    var usedNames = [];
    dataSets[i].usedBreakouts.forEach((entry) => {
      var bp = parseBreakoutEntry(entry);
      usedNames.push(bp.name);
      dataSets[i].valueSeriesLabelDecoder += '-' + '<' + bp.name + '>';
    });
    dataSets[i].valueSeriesLabelDecoder = dataSets[i].valueSeriesLabelDecoder.replace('-', '');
    dataSets[i].remainingBreakouts = setBreakouts[i].filter((n) => !usedNames.includes(n));
  }

  for (var i = 0; i < sets.length; i++) {
    var reg = /(\w+)\:([-+]?[0-9]*\.?[0-9]+)/;
    var m = reg.exec(sets[i].filter);
    if (sets[i].filter != null && m) {
      Object.keys(dataSets[i].values).forEach((metric) => {
        var metricValue = 1.0 * dataSets[i].values[metric][0].value;
        var condition = m[1];
        var value = m[2];
        if (
          !(
            (condition == 'gt' && metricValue > value) ||
            (condition == 'ge' && metricValue >= value) ||
            (condition == 'lt' && metricValue < value) ||
            (condition == 'le' && metricValue <= value)
          )
        ) {
          delete dataSets[i].values[metric];
          if (dataSets[i].distributionStats) delete dataSets[i].distributionStats[metric];
        }
      });
    }
  }
  return { 'data-sets': dataSets, 'ret-code': retCode, 'ret-msg': retMsg };
};
exports.getMetricDataSets = getMetricDataSets;

// --------------------------------------------------------------------------------------------------------------
async function waitForIndexedDocs(instance, runId, docTypeCounts, yearDotMonth) {
  var numAttempts = 1;
  var maxAttempts = 30;
  var remainingDocTypeCounts = Object.keys(docTypeCounts);
  var interval = 3;
  while (numAttempts <= maxAttempts && remainingDocTypeCounts.length > 0) {
    let promise = new Promise((resolve, reject) => {
      setTimeout(() => resolve('done!'), interval * 1000);
    });
    let result = await promise;

    docWaitStr = '';
    const cdmVer = instance['ver'];
    for (let i = 0; i < remainingDocTypeCounts.length; i++) {
      const docType = remainingDocTypeCounts[i];
      var thisNumDocs = getDocCount(instance, runId, docType, yearDotMonth);
      if (thisNumDocs < docTypeCounts[docType]) {
        docWaitStr +=
          '  ' +
          docType +
          ': indexed [so far] doc count: ' +
          thisNumDocs +
          '  expected doc count: ' +
          docTypeCounts[docType] +
          '\n';
      }
      if (thisNumDocs == docTypeCounts[docType]) {
        remainingDocTypeCounts = remainingDocTypeCounts.filter((val) => val !== remainingDocTypeCounts[i]);
      }
    }
    numAttempts++;
  }
  return remainingDocTypeCounts;
}
exports.waitForIndexedDocs = waitForIndexedDocs;

// --------------------------------------------------------------------------------------------------------------
async function waitForDeletedDocs(instance, runId, docTypes, yearDotMonth) {
  var numAttempts = 1;
  var maxAttempts = 100;
  var remainingDocTypes = docTypes;
  var totalDocCount = 0;
  var previousTotalDocCount = 0;
  var interval = 6;
  while (numAttempts <= maxAttempts && docTypes.length > 0) {
    let promise = new Promise((resolve, reject) => {
      setTimeout(() => resolve('done!'), interval * 1000);
    });
    let result = await promise;

    totalDocCount = 0;
    docWaitStr = '';
    for (let i = 0; i < docTypes.length; i++) {
      var thisNumDocs = getDocCount(instance, runId, docTypes[i], yearDotMonth);
      if (thisNumDocs > 0) {
        docWaitStr += '  ' + docTypes[i] + ': doc count: ' + thisNumDocs + '\n';
        totalDocCount += thisNumDocs;
      }
      if (thisNumDocs == 0) {
        remainingDocTypes = remainingDocTypes.filter((val) => val !== docTypes[i]);
      }
    }
    if (previousTotalDocCount != 0) {
      const deletionRate = (previousTotalDocCount - totalDocCount) / interval;
      console.log('Document deletion rate: ' + deletionRate + ' documents/sec');
      // If we are observing progress in deleting documents, then extend the maxAttempts
      if (deletionRate > 0) {
        maxAttempts++;
      }
    }
    if (totalDocCount > 0) {
      console.log('\nWaiting for the following documents to be deleted in OpenSearch (attempt #' + numAttempts + ')');
      console.log(docWaitStr);
    }
    docTypes = remainingDocTypes;
    previousTotalDocCount = totalDocCount;
    numAttempts++;
  }
  console.log('');
  return docTypes.length;
}
exports.waitForDeletedDocs = waitForDeletedDocs;
