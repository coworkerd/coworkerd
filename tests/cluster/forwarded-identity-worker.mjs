let instance;
let active = '';
let total = 0;
let records = new Map();
let overflow = false;
const CAP = 100000;

export default {
  fetch(request) {
    instance ??= crypto.randomUUID();
    const id = request.headers.get('x-diagnostic-id');
    const window = request.headers.get('x-diagnostic-window');
    const operation = request.headers.get('x-diagnostic-operation') || 'load';
    if (operation === 'begin' && active !== window) {
      active = window;
      records = new Map();
      total = 0;
      overflow = false;
    }
    total++;
    const key = id || '!unidentified-' + total;
    if (!records.has(key)) {
      if (records.size >= CAP) overflow = true;
      else records.set(key, { id, window, operation, count: 0, invocations: [], nodes: [] });
    }
    const record = records.get(key);
    if (record) {
      record.count++;
      if (record.invocations.length < 8) record.invocations.push(request.cf.invocationId);
      if (record.nodes.length < 8) record.nodes.push(request.cf.nodeId);
    }
    const headers = {
      'content-type': 'application/json',
      'x-diagnostic-id': id || 'unidentified',
      'x-diagnostic-count': String(record?.count || 0),
      'x-diagnostic-instance': instance,
      'x-diagnostic-invocation': request.cf.invocationId,
      'x-diagnostic-node': request.cf.nodeId,
    };
    if (operation === 'audit') {
      return Response.json({ active, instance, total, overflow, cap: CAP, records: [...records.values()] }, { headers });
    }
    return new Response('[{"value":1}]', { headers });
  },
};
